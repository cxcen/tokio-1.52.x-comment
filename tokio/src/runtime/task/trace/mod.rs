use crate::loom::sync::Arc;
use crate::runtime::context;
use crate::runtime::scheduler::{self, current_thread, Inject};
use crate::task::Id;

use backtrace::BacktraceFrame;
use std::cell::Cell;
use std::collections::VecDeque;
use std::ffi::c_void;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::ptr::NonNull;
use std::task::{self, Poll};

mod symbol;
mod trace_impl;
mod tree;

use symbol::Symbol;
use tree::Tree;

use super::{Notified, OwnedTasks, Schedule};

type Backtrace = Vec<BacktraceFrame>;
type SymbolTrace = Vec<Symbol>;

/// # 当前线程的 backtrace 采集上下文
///
/// `Context` 存在于 Tokio 的线程局部运行时上下文中，用于在 taskdump 采集期间保存：
///
/// - 当前 trace root 的栈帧边界。
/// - 到达 Tokio yield point 时需要调用的 leaf 回调。
pub(crate) struct Context {
    /// 当前 `Trace::root` 帧。
    ///
    /// 该地址作为 `Trace` 中 backtrace 展开时的上界。
    active_frame: Cell<Option<NonNull<Frame>>>,

    /// Tokio 内部 leaf future 到达 yield point 时调用的函数。
    ///
    /// 例如 `tokio::time::sleep`、socket 等等待点会通过它通知采集器。
    #[allow(clippy::type_complexity)]
    trace_leaf_fn: Cell<Option<NonNull<dyn FnMut(&TraceMeta)>>>,
}

/// intrusive trace 帧链表中的一个 `Frame`。
struct Frame {
    /// 与此 frame 关联的函数地址。
    inner_addr: *const c_void,

    /// 父 frame（如果存在）。
    ///
    /// 记录父节点让嵌套的 `Root` future 可以正确恢复各自的采集边界。
    parent: Option<NonNull<Frame>>,
}

/// # 树状执行 trace
///
/// `Trace` 由多条线性的 backtrace 组成，格式化时会被重新拼接成调用树。
///
/// - 通过 `Trace::capture` 开始采集。
/// - 通过 `Trace::root` 设置上界。
/// - 通过 `trace_leaf` 在 Tokio yield point 记录叶子。
#[derive(Clone, Debug)]
pub(crate) struct Trace {
    // 构成此 trace 的线性 backtrace 列表；格式化时会重新拼接为树。
    backtraces: Vec<Backtrace>,
}

pin_project_lite::pin_project! {
    #[derive(Debug, Clone)]
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    /// 设置 trace root 的 future 包装器。
    ///
    /// 由 `Trace::capture` 采集时，`Root` 的 `poll` 函数地址会作为栈展开上界。
    pub struct Root<T> {
        #[pin]
        future: T,
    }
}

const FAIL_NO_THREAD_LOCAL: &str = "The Tokio thread-local has been destroyed \
                                    as part of shutting down the current \
                                    thread, so collecting a taskdump is not \
                                    possible.";

impl Context {
    pub(crate) const fn new() -> Self {
        Context {
            active_frame: Cell::new(None),
            trace_leaf_fn: Cell::new(None),
        }
    }

    /// # Safety
    ///
    /// 调用者必须保证 trace frames 始终组成有效链表。
    unsafe fn try_with_current<F, R>(f: F) -> Option<R>
    where
        F: FnOnce(&Self) -> R,
    {
        unsafe { crate::runtime::context::with_trace(f) }
    }

    /// # Safety
    ///
    /// 调用者必须保证 trace frames 始终组成有效链表。
    unsafe fn with_current_frame<F, R>(f: F) -> R
    where
        F: FnOnce(&Cell<Option<NonNull<Frame>>>) -> R,
    {
        unsafe {
            Self::try_with_current(|context| f(&context.active_frame)).expect(FAIL_NO_THREAD_LOCAL)
        }
    }

    fn current_frame_addr() -> Option<*const c_void> {
        // SAFETY: 此调用只读取当前 frame 地址，不修改链表结构。
        unsafe {
            Context::try_with_current(|ctx| {
                ctx.active_frame
                    .get()
                    .map(|frame| frame.as_ref().inner_addr)
            })
            .flatten()
        }
    }

    /// 若当前任务正在被 trace，则调用提供的闭包。
    fn try_with_current_trace_leaf_fn<F, R>(f: F) -> Option<R>
    where
        F: for<'a> FnOnce(&'a mut dyn FnMut(&TraceMeta)) -> R,
    {
        let mut ret = None;

        let inner = |context: &Context| {
            if let Some(mut trace_leaf_fn) = context.trace_leaf_fn.replace(None) {
                let _restore = defer(move || {
                    context.trace_leaf_fn.set(Some(trace_leaf_fn));
                });

                // SAFETY: `trace_leaf_fn` 存储在线程局部上下文期间保持有效。
                // 获取可变引用前会先写入 `None`，阻止重入访问，因此这段时间内访问是独占的。
                ret = Some(f(unsafe { trace_leaf_fn.as_mut() }));
            }
        };

        // SAFETY: 此调用只访问 `trace_leaf_fn` 字段，不会破坏 trace frame 链表。
        unsafe { Self::try_with_current(inner) };

        ret
    }

    /// 当前任务正在被 trace 时返回 `true`。
    pub(crate) fn is_tracing() -> bool {
        // SAFETY: 此调用只访问 `trace_leaf_fn` 字段，不会破坏 trace frame 链表。
        unsafe { Self::try_with_current(|ctx| ctx.trace_leaf_fn.get().is_some()).unwrap_or(false) }
    }
}

/// 传给 `trace_with` 中 `trace_leaf` 回调的元数据。
#[non_exhaustive]
#[derive(Debug)]
pub struct TraceMeta {
    /// 由 `Root::poll` 设置的 root 边界地址（如果存在）。
    ///
    /// unwind 栈时，应在此地址停止向上遍历。它对应 `Root::poll` 函数指针。
    pub root_addr: Option<*const c_void>,

    /// 触发此回调的内部 `trace_leaf` 函数地址。
    ///
    /// 捕获 backtrace 时，它是下界；此地址及其以下的 frame 属于内部实现细节，应排除。
    pub trace_leaf_addr: *const c_void,
}

/// 运行 `f`，并在 `f` 到达 Tokio yield point 时调用 `trace_leaf`。
///
/// 这允许调用者用自定义 taskdump 采集逻辑生成任务 dump。若 `f` 是某个 future 的
/// `poll` 函数，且该 future 返回 `Poll::Pending`，则 `trace_leaf` 会被调用。
/// `trace_leaf` 可以随后捕获 backtrace，用于判断 yield 发生的准确位置。
///
/// # Example
///
/// ```
/// use std::future::Future;
/// use std::task::Poll;
/// use tokio::runtime::dump::{trace_with, Trace, TraceMeta};
///
/// fn my_trace_leaf(_meta: &TraceMeta, count: &mut u32) {
///     *count += 1;
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let mut fut = std::pin::pin!(async {
///     tokio::task::yield_now().await;
/// });
///
/// let mut leaf_count = 0;
///
/// Trace::root(std::future::poll_fn(|cx| {
///     trace_with(
///         || { let _ = fut.as_mut().poll(cx); },
///         |meta| my_trace_leaf(meta, &mut leaf_count),
///     );
///     Poll::Ready(())
/// })).await;
///
/// assert!(leaf_count > 0);
/// # }
/// ```
pub fn trace_with<FN, FT, R>(f: FN, mut trace_leaf: FT) -> R
where
    FN: FnOnce() -> R,
    FT: FnMut(&TraceMeta),
{
    let trace_leaf_dyn = (&mut trace_leaf) as &mut (dyn FnMut(&TraceMeta) + '_);
    // SAFETY: `trace_leaf` 被 drop 前，裸指针会先从线程局部上下文移除，
    // 因此该 `transmute` 不会破坏生命周期要求。
    let trace_leaf_dyn = unsafe {
        std::mem::transmute::<
            *mut (dyn FnMut(&TraceMeta) + '_),
            *mut (dyn FnMut(&TraceMeta) + 'static),
        >(trace_leaf_dyn)
    };
    // SAFETY: 指针来自引用，因此非空。
    let trace_leaf_dyn = unsafe { NonNull::new_unchecked(trace_leaf_dyn) };

    let mut old_trace_leaf_fn = None;

    // 即使访问线程局部上下文失败也没关系；这种情况下仍会调用闭包，只是不执行 trace。
    //
    // SAFETY: 此调用只访问 `trace_leaf_fn` 字段，不会破坏 trace frame 链表。
    unsafe {
        Context::try_with_current(|ctx| {
            old_trace_leaf_fn = ctx.trace_leaf_fn.replace(Some(trace_leaf_dyn));
        })
    };

    let _restore = defer(move || {
        // 确保此函数返回后 `trace_leaf_fn` 不再可访问。
        //
        // SAFETY: 此调用只访问 `trace_leaf_fn` 字段，不会破坏 trace frame 链表。
        unsafe {
            Context::try_with_current(|ctx| {
                ctx.trace_leaf_fn.set(old_trace_leaf_fn);
            })
        };
    });

    f()
}

impl Trace {
    /// 调用 `f`，返回 `f` 的结果以及每次 `trace_leaf` 子调用捕获到的 backtrace 集合。
    #[inline(never)]
    pub(crate) fn capture<F, R>(f: F) -> (R, Trace)
    where
        F: FnOnce() -> R,
    {
        trace_impl::capture(f)
    }

    pub(crate) fn empty() -> Self {
        Self { backtraces: vec![] }
    }

    fn push_backtrace(&mut self, bt: Vec<BacktraceFrame>) {
        self.backtraces.push(bt);
    }

    /// 创建一个 trace root。
    #[inline(never)]
    pub(crate) fn root<F>(future: F) -> Root<F> {
        Root { future }
    }

    pub(crate) fn backtraces(&self) -> &[Backtrace] {
        &self.backtraces
    }
}

/// 若当前调用处在 `Trace::capture` 内部，则捕获一条 backtrace。
///
/// 捕获到的 backtrace 会由 `Trace::capture` 返回。
///
/// 若当前调用不在 `Trace::capture` 的子调用中，则此函数不做任何事。
//
// 该函数标记为 `#[inline(never)]`，确保它在 backtrace 中有独立 frame。
// 其下方 frame 属于 crate 内部实现细节，不应包含在输出 backtrace 中。
#[inline(never)]
pub(crate) fn trace_leaf(cx: &mut task::Context<'_>) -> Poll<()> {
    let root_addr = Context::current_frame_addr();

    let ret = Context::try_with_current_trace_leaf_fn(|leaf_fn| {
        let meta = TraceMeta {
            root_addr,
            trace_leaf_addr: trace_leaf as *const c_void,
        };
        leaf_fn(&meta);

        // 复用 `yield_now` 在任务 yield 后发送 wakeup 的逻辑。
        context::with_scheduler(|scheduler| {
            if let Some(scheduler) = scheduler {
                match scheduler {
                    scheduler::Context::CurrentThread(s) => s.defer.defer(cx.waker()),
                    #[cfg(feature = "rt-multi-thread")]
                    scheduler::Context::MultiThread(s) => s.defer.defer(cx.waker()),
                }
            }
        });
    });

    match ret {
        Some(()) => Poll::Pending,
        None => Poll::Ready(()),
    }
}

impl fmt::Display for Trace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        Tree::from_trace(self.clone()).fmt(f)
    }
}

fn defer<F: FnOnce() -> R, R>(f: F) -> impl Drop {
    use std::mem::ManuallyDrop;

    struct Defer<F: FnOnce() -> R, R>(ManuallyDrop<F>);

    impl<F: FnOnce() -> R, R> Drop for Defer<F, R> {
        #[inline(always)]
        fn drop(&mut self) {
            unsafe {
                ManuallyDrop::take(&mut self.0)();
            }
        }
    }

    Defer(ManuallyDrop::new(f))
}

impl<T: Future> Future for Root<T> {
    type Output = T::Output;

    #[inline(never)]
    fn poll(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `frame` 被 drop 前，context 的 current frame 会恢复为原始状态。
        unsafe {
            let mut frame = Frame {
                inner_addr: Self::poll as *const c_void,
                parent: None,
            };

            Context::with_current_frame(|current| {
                frame.parent = current.take();
                current.set(Some(NonNull::from(&frame)));
            });

            let _restore = defer(|| {
                Context::with_current_frame(|current| {
                    current.set(frame.parent);
                });
            });

            let this = self.project();
            this.future.poll(cx)
        }
    }
}

/// trace 并 `poll` `current_thread` 运行时的所有任务。
pub(in crate::runtime) fn trace_current_thread(
    owned: &OwnedTasks<Arc<current_thread::Handle>>,
    local: &mut VecDeque<Notified<Arc<current_thread::Handle>>>,
    injection: &Inject<Arc<current_thread::Handle>>,
) -> Vec<(Id, Trace)> {
    // 清空 local 与 injection 队列。

    let mut dequeued = Vec::new();

    while let Some(task) = local.pop_back() {
        dequeued.push(task);
    }

    while let Some(task) = injection.pop() {
        dequeued.push(task);
    }

    // 前置条件：已经清空 injection 队列中的任务。
    trace_owned(owned, dequeued)
}

cfg_rt_multi_thread! {
    use crate::loom::sync::Mutex;
    use crate::runtime::scheduler::multi_thread;
    use crate::runtime::scheduler::multi_thread::Synced;
    use crate::runtime::scheduler::inject::Shared;

    /// trace 并 `poll` multi-thread 运行时的所有任务。
    ///
    /// # Safety
    ///
    /// 必须传入创建 `injection` 时对应的同一个 `synced`。
    pub(in crate::runtime) unsafe fn trace_multi_thread(
        owned: &OwnedTasks<Arc<multi_thread::Handle>>,
        local: &mut multi_thread::queue::Local<Arc<multi_thread::Handle>>,
        synced: &Mutex<Synced>,
        injection: &Shared<Arc<multi_thread::Handle>>,
    ) -> Vec<(Id, Trace)> {
        let mut dequeued = Vec::new();

        // 清空 local 队列。
        while let Some(notified) = local.pop() {
            dequeued.push(notified);
        }

        // 清空 injection 队列。
        let mut synced = synced.lock();
        // Safety: 与 `trace_multi_thread` 函数本身的 safety 要求完全一致。
        while let Some(notified) = unsafe { injection.pop(&mut synced.inject) } {
            dequeued.push(notified);
        }

        drop(synced);

        // 前置条件：已经清空 local 和 injection 队列中的任务。
        trace_owned(owned, dequeued)
    }
}

/// trace `OwnedTasks` 中的任务。
///
/// # Preconditions
///
/// 此辅助函数假设调用者对每个任务都有独占访问权。任务不能同时存在于其他队列中。
fn trace_owned<S: Schedule>(owned: &OwnedTasks<S>, dequeued: Vec<Notified<S>>) -> Vec<(Id, Trace)> {
    let mut tasks = dequeued;
    // 通知并 trace 所有未通知的任务。已从队列中取出的任务本来就处于 notified 状态，
    // 因此不需要重复通知。
    owned.for_each(|task| {
        // 通知任务，让它可以被 `poll`，然后暂存起来。
        // 如果任务已经是 notified，通知会失败；这种情况下跳过该任务。
        if let Some(notified) = task.notify_for_tracing() {
            tasks.push(notified);
        }
        // 这里不能 `poll` 任务，因为当前仍持有 `owned` 的锁。
        // 任务完成时可能需要从 `owned` 移除自身；在这里 `poll` 会导致死锁。
    });

    tasks
        .into_iter()
        .map(|task| {
            let local_notified = owned.assert_owner(task);
            let id = local_notified.task.id();
            let ((), trace) = Trace::capture(|| local_notified.run());
            (id, trace)
        })
        .collect()
}
