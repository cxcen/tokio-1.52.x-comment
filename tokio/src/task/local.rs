//! 在当前线程运行 `!Send` future。
use crate::loom::cell::UnsafeCell;
use crate::loom::sync::{Arc, Mutex};
use crate::runtime;
use crate::runtime::task::{
    self, JoinHandle, LocalOwnedTasks, SpawnLocation, Task, TaskHarnessScheduleHooks,
};
use crate::runtime::{context, ThreadId, BOX_FUTURE_THRESHOLD};
use crate::sync::AtomicWaker;
use crate::util::trace::SpawnMeta;
use crate::util::RcCell;

use std::cell::Cell;
use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::mem;
use std::pin::Pin;
use std::rc::Rc;
use std::task::Poll;

use pin_project_lite::pin_project;

cfg_rt! {
    /// 在同一线程上执行的一组本地任务。
    ///
    /// 有些 future 会持有 [`Rc`]、`RefCell` 或其它线程本地资源，因此不会实现
    /// [`Send`]，也不能安全地在线程之间迁移。`LocalSet` 为这类 `!Send` future
    /// 提供一个显式的调度边界：所有通过它生成的本地任务都会绑定到创建该
    /// `LocalSet` 的线程，运行队列也只允许该线程直接访问。
    ///
    /// 下面的示例不能通过编译，因为 `tokio::spawn` 要求被生成的任务实现
    /// [`Send`]：
    ///
    /// ```rust,compile_fail
    /// use std::rc::Rc;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     // `Rc` 没有实现 `Send`，不能作为可迁移任务的一部分被安全地发送到其它线程。
    ///     let nonsend_data = Rc::new("my nonsend data...");
    ///
    ///     let nonsend_data = nonsend_data.clone();
    ///     // 这个 `async` 块捕获了 `nonsend_data`，因此生成的 future 是 `!Send`。
    ///     // `tokio::spawn` 可能把任务交给其它工作线程执行，所以这里会被类型系统拒绝。
    ///     tokio::spawn(async move {
    ///         println!("{}", nonsend_data);
    ///         // ...
    ///     }).await.unwrap();
    /// }
    /// ```
    ///
    /// # 与 `run_until` 一起使用
    ///
    /// 要生成 `!Send` future，可以先创建一个本地任务集合，并在调用
    /// [`Runtime::block_on`] 的同一线程上驱动它。进入 `LocalSet` 的上下文后，
    /// [`task::spawn_local`] 会把任务放入该集合，而不是放入可跨线程迁移的全局调度器。
    /// 这样 `!Send` 数据只会在同一线程内被轮询：
    ///
    /// ```rust
    /// use std::rc::Rc;
    /// use tokio::task;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let nonsend_data = Rc::new("my nonsend data...");
    ///
    /// // 构造一个能够承载 `!Send` future 的本地任务集合。
    /// let local = task::LocalSet::new();
    ///
    /// // 在当前线程驱动本地任务集合。
    /// local.run_until(async move {
    ///     let nonsend_data = nonsend_data.clone();
    ///     // `spawn_local` 会把 future 绑定到当前 `LocalSet`，避免它被迁移到其它线程。
    ///     task::spawn_local(async move {
    ///         println!("{}", nonsend_data);
    ///         // ...
    ///     }).await.unwrap();
    /// }).await;
    /// # }
    /// ```
    /// **注意：** `run_until` 只能在 `#[tokio::main]`、`#[tokio::test]` 或
    /// [`Runtime::block_on`] 的直接调用内部使用。它不能在 `tokio::spawn`
    /// 生成的普通任务中使用，因为普通任务已经处于运行时调度上下文内，不能再嵌套驱动
    /// 一个本地执行器。
    ///
    /// ## 等待 `LocalSet`
    ///
    /// `LocalSet` 自身也实现了 [`Future`]。当该集合中生成的所有本地任务都完成时，
    /// 等待 `LocalSet` 的 future 才会完成。这个模式适合把多个本地任务作为一个整体
    /// 驱动到空闲状态，并且完成条件由集合中的任务生命周期决定，而不是由某个入口 future
    /// 单独决定：
    ///
    /// ```rust
    /// use tokio::{task, time};
    /// use std::rc::Rc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let nonsend_data = Rc::new("world");
    /// let local = task::LocalSet::new();
    ///
    /// let nonsend_data2 = nonsend_data.clone();
    /// local.spawn_local(async move {
    ///     // ...
    ///     println!("hello {}", nonsend_data2)
    /// });
    ///
    /// local.spawn_local(async move {
    ///     time::sleep(time::Duration::from_millis(100)).await;
    ///     println!("goodbye {}", nonsend_data)
    /// });
    ///
    /// // ...
    ///
    /// local.await;
    /// # }
    /// ```
    /// **注意：** 等待 `LocalSet` 只能发生在 `#[tokio::main]`、
    /// `#[tokio::test]` 或 [`Runtime::block_on`] 的直接调用内部。它不能用于
    /// `tokio::spawn` 生成的普通任务内，原因与 `run_until` 相同：普通任务已经由运行时
    /// 调度器驱动，不能再在其中阻塞式地驱动一个本地集合。
    ///
    /// ## 在 `tokio::spawn` 内使用
    ///
    /// 前面两个入口都不能直接放在 `tokio::spawn` 生成的任务中调用。如果普通任务需要请求
    /// 某个 `!Send` 操作，通常的做法是在另一个固定线程中创建并驱动 `LocalSet`，
    /// 再通过 [`mpsc`] channel 把工作描述发送给这个本地线程。这样普通任务只传递
    /// `Send` 的消息，本地线程负责实际访问 `!Send` 数据。
    ///
    /// 下面的示例把 `LocalSet` 放在一个新线程中运行：
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::runtime::Builder;
    /// use tokio::sync::{mpsc, oneshot};
    /// use tokio::task::LocalSet;
    ///
    /// // 这个枚举描述要在本地线程上执行的工作。
    /// // `oneshot` channel 用来把执行结果发送回提交任务的一侧。
    /// #[derive(Debug)]
    /// enum Task {
    ///     PrintNumber(u32),
    ///     AddOne(u32, oneshot::Sender<u32>),
    /// }
    ///
    /// #[derive(Clone)]
    /// struct LocalSpawner {
    ///    send: mpsc::UnboundedSender<Task>,
    /// }
    ///
    /// impl LocalSpawner {
    ///     pub fn new() -> Self {
    ///         let (send, mut recv) = mpsc::unbounded_channel();
    ///
    ///         let rt = Builder::new_current_thread()
    ///             .enable_all()
    ///             .build()
    ///             .unwrap();
    ///
    ///         std::thread::spawn(move || {
    ///             let local = LocalSet::new();
    ///
    ///             local.spawn_local(async move {
    ///                 while let Some(new_task) = recv.recv().await {
    ///                     tokio::task::spawn_local(run_task(new_task));
    ///                 }
    ///                 // 循环结束表示所有 `LocalSpawner` 都已丢弃，不会再提交新工作。
    ///             });
    ///
    ///             // 当所有发送端都被丢弃，并且已经生成的本地任务都完成后，这里才会返回。
    ///             rt.block_on(local);
    ///         });
    ///
    ///         Self {
    ///             send,
    ///         }
    ///     }
    ///
    ///     pub fn spawn(&self, task: Task) {
    ///         self.send.send(task).expect("Thread with LocalSet has shut down.");
    ///     }
    /// }
    ///
    /// // 这个任务可以执行 `!Send` 操作。这里用打印数字作为示例，
    /// // 实际代码中可以访问线程本地的 GUI、FFI 或引用计数状态。
    /// //
    /// // `Task` 使用枚举表示不同操作，便于把多种本地工作通过同一个 channel 分发。
    /// async fn run_task(task: Task) {
    ///     match task {
    ///         Task::PrintNumber(n) => {
    ///             println!("{}", n);
    ///         },
    ///         Task::AddOne(n, response) => {
    ///             // 如果请求方已经不再等待结果，发送失败可以直接忽略。
    ///             let _ = response.send(n + 1);
    ///         },
    ///     }
    /// }
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let spawner = LocalSpawner::new();
    ///
    ///     let (send, response) = oneshot::channel();
    ///     spawner.spawn(Task::AddOne(10, send));
    ///     let eleven = response.await.unwrap();
    ///     assert_eq!(eleven, 11);
    /// }
    /// # }
    /// ```
    ///
    /// [`Send`]: trait@std::marker::Send
    /// [local task set]: struct@LocalSet
    /// [`Runtime::block_on`]: method@crate::runtime::Runtime::block_on
    /// [`task::spawn_local`]: fn@spawn_local
    /// [`mpsc`]: mod@crate::sync::mpsc
    pub struct LocalSet {
        /// 当前本地调度器的轮次计数，用于周期性地优先检查远程队列。
        tick: Cell<u8>,

        /// 可从线程局部存储访问的本地执行上下文。
        context: Rc<Context>,

        /// 通过原始指针标记让 `LocalSet` 保持 `!Send`，防止它被移动到非拥有线程。
        _not_send: PhantomData<*const ()>,
    }
}

/// 进入 `LocalSet` 时写入线程局部存储的上下文。
///
/// 它把当前线程上可见的本地任务集合、未处理 panic 状态和调度唤醒策略连接起来。
/// `spawn_local` 通过该上下文判断应把新任务绑定到哪个 `LocalSet`。
struct Context {
    /// 可被远程线程持有的共享状态；远程线程只能通过受锁保护的队列提交唤醒。
    shared: Arc<Shared>,

    /// 当本地任务发生未捕获 panic，且配置为遇到未处理 panic 时关闭集合时置为 `true`。
    /// 调度 tick 会检查该位并停止继续轮询其它本地任务。
    unhandled_panic: Cell<bool>,
}

/// 可跨线程共享的 `LocalSet` 状态。
///
/// 远程线程可以持有 `Arc<Shared>` 来安排唤醒，但不能直接访问本地队列。
/// 只有拥有线程能够操作 `local_state` 中的 `UnsafeCell` 和任务集合。
struct Shared {
    /// # Safety
    ///
    /// 该字段只能由拥有 `LocalSet` 的线程访问，即当前线程的 [`ThreadId`] 必须等于
    /// `LocalState::owner`。跨线程调度必须走 `queue`，否则会破坏本地运行队列的别名
    /// 和 `!Send` future 的线程归属不变量。
    local_state: LocalState,

    /// 远程运行队列。非拥有线程会把任务通知放到这里，再唤醒拥有线程来转移执行。
    queue: Mutex<Option<VecDeque<task::Notified<Arc<Shared>>>>>,

    /// 唤醒正在驱动 `LocalSet` 的外层 future，使拥有线程重新检查本地/远程队列。
    waker: AtomicWaker,

    /// 本地任务发生未处理 panic 时的处理策略。
    #[cfg(tokio_unstable)]
    pub(crate) unhandled_panic: crate::runtime::UnhandledPanic,
}

/// 只允许创建 `LocalSet` 的线程访问的状态。
///
/// 这里保存本地运行队列和本地任务集合。它们可以包含 `!Send` future，因此所有访问点都必须
/// 先证明当前线程就是 `owner`。
struct LocalState {
    /// 拥有该 `LocalSet` 的线程 ID，用于调试断言和 unsafe 前置条件校验。
    owner: ThreadId,

    /// 本地运行队列。只有拥有线程能够 push/pop，因此使用 `UnsafeCell` 避免额外锁开销。
    local_queue: UnsafeCell<VecDeque<task::Notified<Arc<Shared>>>>,

    /// 绑定到该本地执行器的所有活跃任务集合，负责关闭、移除和所有权校验。
    owned: LocalOwnedTasks<Arc<Shared>>,
}

pin_project! {
    #[derive(Debug)]
    struct RunUntil<'a, F> {
        local_set: &'a LocalSet,
        #[pin]
        future: F,
    }
}

tokio_thread_local!(static CURRENT: LocalData = const { LocalData {
    ctx: RcCell::new(),
    wake_on_schedule: Cell::new(false),
} });

struct LocalData {
    ctx: RcCell<Context>,
    wake_on_schedule: Cell<bool>,
}

impl LocalData {
    /// 在轮询 `LocalSet` 或其入口 future 时安装当前上下文。
    ///
    /// `LocalSet::enter` 会使用不同的 `wake_on_schedule` 语义；除此之外，
    /// 轮询路径应通过这个 guard 暂时覆盖 TLS，并在退出时恢复旧上下文。
    #[must_use = "dropping this guard will reset the entered state"]
    fn enter(&self, ctx: Rc<Context>) -> LocalDataEnterGuard<'_> {
        let ctx = self.ctx.replace(Some(ctx));
        let wake_on_schedule = self.wake_on_schedule.replace(false);
        LocalDataEnterGuard {
            local_data_ref: self,
            ctx,
            wake_on_schedule,
        }
    }
}

/// `LocalData::enter()` 返回的恢复保护对象。
///
/// 丢弃时会把之前的 `Context` 和 `wake_on_schedule` 标志写回 TLS，避免嵌套
/// `LocalSet` 或 panic 展开后泄漏错误的本地任务上下文。
struct LocalDataEnterGuard<'a> {
    local_data_ref: &'a LocalData,
    ctx: Option<Rc<Context>>,
    wake_on_schedule: bool,
}

impl<'a> Drop for LocalDataEnterGuard<'a> {
    fn drop(&mut self) {
        self.local_data_ref.ctx.set(self.ctx.take());
        self.local_data_ref
            .wake_on_schedule
            .set(self.wake_on_schedule)
    }
}

cfg_rt! {
    /// 在当前 [`LocalSet`] 或 [`LocalRuntime`] 上生成一个 `!Send` future。
    ///
    /// 该函数依赖当前线程上的本地执行上下文。这个上下文可以来自显式进入的
    /// [`LocalSet`]，也可以来自 `tokio::main` 的 `"local"` runtime flavor：
    ///
    /// ```ignore
    /// #[tokio::main(flavor = "local")]
    /// ```
    ///
    /// 生成的 future 会在调用 `spawn_local` 的同一线程上运行，不会被迁移到多线程调度器。
    /// 因此它可以持有 `Rc` 等 `!Send` 状态，但也必须避免长时间阻塞该线程。
    ///
    /// 调用 `spawn_local` 后，future 会立即进入后台调度；即使不等待返回的
    /// `JoinHandle`，任务也会在本地执行器继续运行，直到完成、panic 或被取消。
    ///
    /// # 何时 panic
    ///
    /// 如果当前线程不在 [`LocalSet`] 或 [`LocalRuntime`] 的本地上下文中，该函数会 panic。
    ///
    /// 注意：即使代码正在 `LocalSet` 中运行，调用 [`tokio::spawn`] 生成的新任务也不会
    /// 自动留在该 `LocalSet` 内。需要保持 `!Send` 线程归属时，必须使用 `spawn_local`。
    ///
    /// # 示例
    ///
    /// 与 `LocalSet` 一起使用：
    ///
    /// ```rust
    /// use std::rc::Rc;
    /// use tokio::task;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let nonsend_data = Rc::new("my nonsend data...");
    ///
    /// let local = task::LocalSet::new();
    ///
    /// // 在当前线程驱动本地任务集合。
    /// local.run_until(async move {
    ///     let nonsend_data = nonsend_data.clone();
    ///     task::spawn_local(async move {
    ///         println!("{}", nonsend_data);
    ///         // ...
    ///     }).await.unwrap();
    /// }).await;
    /// # }
    /// ```
    /// 与 local runtime flavor 一起使用：
    ///
    /// ```rust
    /// #[tokio::main(flavor = "local")]
    /// async fn main() {
    ///     let join = tokio::task::spawn_local(async {
    ///         println!("my nonsend data...")
    ///     });
    ///
    ///    join.await.unwrap()
    ///  }
    ///
    /// ```
    ///
    /// [`LocalSet`]: struct@crate::task::LocalSet
    /// [`LocalRuntime`]: struct@crate::runtime::LocalRuntime
    /// [`tokio::spawn`]: fn@crate::task::spawn
    /// [unstable]: ../../tokio/index.html#unstable-features
    #[track_caller]
    pub fn spawn_local<F>(future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        let fut_size = std::mem::size_of::<F>();
        if fut_size > BOX_FUTURE_THRESHOLD {
            spawn_local_inner(Box::pin(future), SpawnMeta::new_unnamed(fut_size))
        } else {
            spawn_local_inner(future, SpawnMeta::new_unnamed(fut_size))
        }
    }


    #[track_caller]
    pub(super) fn spawn_local_inner<F>(future: F, meta: SpawnMeta<'_>) -> JoinHandle<F::Output>
    where F: Future + 'static,
          F::Output: 'static
    {
        use crate::runtime::{context, task};

        let mut future = Some(future);

        let res = context::with_current(|handle| {
            Some(if handle.is_local() {
                if !handle.can_spawn_local_on_local_runtime() {
                    return None;
                }

                let future = future.take().unwrap();

                #[cfg(all(
                    tokio_unstable,
                    feature = "taskdump",
                    feature = "rt",
                    target_os = "linux",
                    any(
                        target_arch = "aarch64",
                        target_arch = "x86",
                        target_arch = "x86_64"
                    )
                ))]
                let future = task::trace::Trace::root(future);
                let id = task::Id::next();
                let task = crate::util::trace::task(future, "task", meta, id.as_u64());

                // Safety: 上面的检查已经确认这是当前线程拥有的 `LocalRuntime`，
                // 因此把 `!Send` 任务绑定到它的本地调度器不会跨线程迁移 future。
                unsafe { handle.spawn_local(task, id, meta.spawned_at) }
            } else {
                match CURRENT.with(|LocalData { ctx, .. }| ctx.get()) {
                    None => panic!("`spawn_local` called from outside of a `task::LocalSet` or `runtime::LocalRuntime`"),
                    Some(cx) => cx.spawn(future.take().unwrap(), meta)
                }
            })
        });

        match res {
            Ok(None) => panic!("Local tasks can only be spawned on a LocalRuntime from the thread the runtime was created on"),
            Ok(Some(join_handle)) => join_handle,
            Err(_) => match CURRENT.with(|LocalData { ctx, .. }| ctx.get()) {
                None => panic!("`spawn_local` called from outside of a `task::LocalSet` or `runtime::LocalRuntime`"),
                Some(cx) => cx.spawn(future.unwrap(), meta)
            }
        }
    }
}

/// 本地队列和远程队列的初始容量，避免小型 `LocalSet` 频繁扩容。
const INITIAL_CAPACITY: usize = 64;

/// 每个调度 tick 最多轮询的任务数量，防止本地队列长期占用外层执行器。
const MAX_TASKS_PER_TICK: usize = 61;

/// 优先检查远程队列的间隔，确保跨线程提交的唤醒不会被本地队列持续饿死。
const REMOTE_FIRST_INTERVAL: u8 = 31;

/// `LocalSet` 的上下文进入保护对象。
///
/// 持有该对象期间，`spawn_local` 会把任务生成到对应 `LocalSet`。丢弃时恢复之前的 TLS
/// 状态，使嵌套进入和 panic 展开都不会污染外层上下文。
pub struct LocalEnterGuard {
    ctx: Option<Rc<Context>>,

    /// 区分当前上下文是显式进入还是正在被轮询。
    ///
    /// 显式 `enter` 时该值为 `true`：`spawn_local` 可以找到上下文，但 `LocalSet`
    /// 当前并未处于 poll 调用栈中，因此生成任务后需要唤醒外层 future。
    wake_on_schedule: bool,
}

impl Drop for LocalEnterGuard {
    fn drop(&mut self) {
        CURRENT.with(
            |LocalData {
                 ctx,
                 wake_on_schedule,
             }| {
                ctx.set(self.ctx.take());
                wake_on_schedule.set(self.wake_on_schedule);
            },
        );
    }
}

impl fmt::Debug for LocalEnterGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalEnterGuard").finish()
    }
}

impl LocalSet {
    /// 创建一个新的本地任务集合。
    ///
    /// 新集合会记录当前线程的 [`ThreadId`]，后续所有本地队列访问都以这个线程为所有者。
    /// 因此 `LocalSet` 应在将要驱动本地任务的线程上创建。
    pub fn new() -> LocalSet {
        let owner = context::thread_id().expect("cannot create LocalSet during thread shutdown");

        LocalSet {
            tick: Cell::new(0),
            context: Rc::new(Context {
                shared: Arc::new(Shared {
                    local_state: LocalState {
                        owner,
                        owned: LocalOwnedTasks::new(),
                        local_queue: UnsafeCell::new(VecDeque::with_capacity(INITIAL_CAPACITY)),
                    },
                    queue: Mutex::new(Some(VecDeque::with_capacity(INITIAL_CAPACITY))),
                    waker: AtomicWaker::new(),
                    #[cfg(tokio_unstable)]
                    unhandled_panic: crate::runtime::UnhandledPanic::Ignore,
                }),
                unhandled_panic: Cell::new(false),
            }),
            _not_send: PhantomData,
        }
    }

    /// 进入该 `LocalSet` 的上下文。
    ///
    /// 持有返回的 guard 时，当前线程上的 [`spawn_local`] 会把任务生成到这个
    /// `LocalSet`。该方法只安装 TLS 上下文，不会主动轮询任务；因此从这个上下文中生成的任务
    /// 会唤醒外层 `LocalSet` future，等待下一次驱动。
    ///
    /// [`spawn_local`]: fn@crate::task::spawn_local
    pub fn enter(&self) -> LocalEnterGuard {
        CURRENT.with(
            |LocalData {
                 ctx,
                 wake_on_schedule,
                 ..
             }| {
                let ctx = ctx.replace(Some(self.context.clone()));
                let wake_on_schedule = wake_on_schedule.replace(true);
                LocalEnterGuard {
                    ctx,
                    wake_on_schedule,
                }
            },
        )
    }

    /// 把一个 `!Send` 任务生成到该本地任务集合。
    ///
    /// 该任务保证在拥有该 `LocalSet` 的线程上运行，适合持有不能跨线程移动的状态。
    ///
    /// 与自由函数 [`spawn_local`] 不同，该方法可以在 `LocalSet` 尚未运行时调用。
    /// 提供的 future 会先记录在集合中，等下一次 `run_until`、`block_on` 或等待 `LocalSet`
    /// 时再开始被轮询；返回的 `JoinHandle` 是否被等待不会影响任务启动。
    ///
    /// # 示例
    ///
    /// ```rust
    /// use tokio::task;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let local = task::LocalSet::new();
    ///
    /// // 把 future 生成到本地集合。它会在后续 `run_until` 驱动集合时运行。
    /// local.spawn_local(async {
    ///     // ...
    /// });
    ///
    /// // 驱动本地任务集合。
    /// local.run_until(async move {
    ///     // ...
    /// }).await;
    ///
    /// // 本次驱动结束后仍可继续生成更多本地 future，
    /// // 它们会在后续 `run_until` 调用中运行。
    /// local.spawn_local(async {
    ///     // ...
    /// });
    ///
    /// local.run_until(async move {
    ///     // ...
    /// }).await;
    /// # }
    /// ```
    /// [`spawn_local`]: fn@spawn_local
    #[track_caller]
    pub fn spawn_local<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        let fut_size = mem::size_of::<F>();
        if fut_size > BOX_FUTURE_THRESHOLD {
            self.spawn_named(Box::pin(future), SpawnMeta::new_unnamed(fut_size))
        } else {
            self.spawn_named(future, SpawnMeta::new_unnamed(fut_size))
        }
    }

    /// 在给定运行时上把一个 future 驱动到完成，同时在当前线程驱动该集合中的本地任务。
    ///
    /// 该方法内部调用 [`Runtime::block_on`]，会阻塞当前线程直到入口 future 完成并返回其输出。
    /// 入口 future 生成的普通任务和 timer 仍由给定运行时执行；入口 future 也可以调用
    /// [`spawn_local`]，把额外的 `!Send` future 放到当前 `LocalSet`。
    ///
    /// 该方法不应在异步任务上下文中调用，因为它会同步阻塞并嵌套驱动运行时。
    ///
    /// # 何时 panic
    ///
    /// 如果执行器容量已满、入口 future panic，或者该方法在异步执行上下文中被调用，会 panic。
    ///
    /// # 说明
    ///
    /// 因为该方法在内部调用 [`Runtime::block_on`]，并在这个 `block_on` 调用中驱动本地任务，
    /// 本地任务不能使用 [in-place blocking]。如果本地任务需要执行阻塞操作，应使用
    /// [`spawn_blocking`] 把阻塞工作移到阻塞线程池。
    ///
    /// 下面的写法会 panic：
    /// ```should_panic,ignore-wasm
    /// use tokio::runtime::Runtime;
    /// use tokio::task;
    ///
    /// let rt  = Runtime::new().unwrap();
    /// let local = task::LocalSet::new();
    /// local.block_on(&rt, async {
    ///     let join = task::spawn_local(async {
    ///         let blocking_result = task::block_in_place(|| {
    ///             // ...
    ///         });
    ///         // ...
    ///     });
    ///     join.await.unwrap();
    /// })
    /// ```
    /// 下面的写法不会 panic：
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::runtime::Runtime;
    /// use tokio::task;
    ///
    /// let rt  = Runtime::new().unwrap();
    /// let local = task::LocalSet::new();
    /// local.block_on(&rt, async {
    ///     let join = task::spawn_local(async {
    ///         let blocking_result = task::spawn_blocking(|| {
    ///             // ...
    ///         }).await;
    ///         // ...
    ///     });
    ///     join.await.unwrap();
    /// })
    /// # }
    /// ```
    ///
    /// [`spawn_local`]: fn@spawn_local
    /// [`Runtime::block_on`]: method@crate::runtime::Runtime::block_on
    /// [in-place blocking]: fn@crate::task::block_in_place
    /// [`spawn_blocking`]: fn@crate::task::spawn_blocking
    #[track_caller]
    #[cfg(feature = "rt")]
    #[cfg_attr(docsrs, doc(cfg(feature = "rt")))]
    pub fn block_on<F>(&self, rt: &crate::runtime::Runtime, future: F) -> F::Output
    where
        F: Future,
    {
        rt.block_on(self.run_until(future))
    }

    /// 在本地任务集合上把一个 future 驱动到完成，并返回它的输出。
    ///
    /// 该方法返回的 future 会在轮询入口 future 的同时驱动本地队列。入口 future 可以通过
    /// [`spawn_local`] 继续生成 `!Send` 任务；这些本地任务会在后台推进，直到传给
    /// `run_until` 的入口 future 完成。当入口 future 完成时，尚未完成的本地任务会保留在
    /// `LocalSet` 中，并在后续 `run_until`、`block_on` 或 [等待本地集合] 时继续运行。
    ///
    /// # 取消安全性
    ///
    /// 当传入的 `future` 自身取消安全时，该方法也是取消安全的。取消 `run_until` 只会停止当前
    /// 入口 future 的驱动，不会丢弃已经生成在 `LocalSet` 中的本地任务。
    ///
    /// # 示例
    ///
    /// ```rust
    /// use tokio::task;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// task::LocalSet::new().run_until(async {
    ///     task::spawn_local(async move {
    ///         // ...
    ///     }).await.unwrap();
    ///     // ...
    /// }).await;
    /// # }
    /// ```
    ///
    /// [`spawn_local`]: fn@spawn_local
    /// [awaiting the local set]: #awaiting-a-localset
    pub async fn run_until<F>(&self, future: F) -> F::Output
    where
        F: Future,
    {
        let run_until = RunUntil {
            future,
            local_set: self,
        };
        run_until.await
    }

    #[track_caller]
    pub(in crate::task) fn spawn_named<F>(
        &self,
        future: F,
        meta: SpawnMeta<'_>,
    ) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        self.spawn_named_inner(future, meta)
    }

    #[track_caller]
    fn spawn_named_inner<F>(&self, future: F, meta: SpawnMeta<'_>) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        let handle = self.context.spawn(future, meta);

        // 任务是从 `LocalSet` 的外部入口生成的；如果驱动 `LocalSet` 的 future
        // 尚未被唤醒，需要主动唤醒它来处理新任务。
        //
        // 自由函数 `spawn_local` 的生成路径只能发生在 `LocalSet` 正在运行的 future 内，
        // 那种情况下集合已经处于唤醒/轮询路径中，不需要额外唤醒。
        self.context.shared.waker.wake();
        handle
    }

    /// 推进一次本地调度器。
    ///
    /// 返回值表示驱动 `LocalSet` 的外层 future 是否需要立即再次被唤醒。返回 `true`
    /// 说明本轮达到轮询上限后队列仍可能有任务；返回 `false` 说明当前已没有已通知任务，
    /// 可以等待后续唤醒。
    fn tick(&self) -> bool {
        for _ in 0..MAX_TASKS_PER_TICK {
            // 每次取任务前都检查未处理 panic，避免关闭策略已经触发后继续轮询其它本地任务。
            assert!(!self.context.unhandled_panic.get(), "a spawned task panicked and the LocalSet is configured to shutdown on unhandled panic");

            match self.next_task() {
                // 在协作式预算内运行任务，避免单个本地任务长时间占用当前线程。
                //
                // Safety: 本地任务可能是 `!Send`，因此必须使用 `run_unchecked`。
                // 这里的安全性依赖两个不变量：`LocalSet` 本身不能跨线程移动，
                // 且 `spawn_local` 只会把任务绑定到当前线程拥有的 `LocalSet`。
                // 所以任务总是在最初生成它的线程上被轮询。
                Some(task) => crate::task::coop::budget(|| task.run()),
                // 已通知任务队列已经排空；外层 future 可以保持 Pending，直到后续任务或远程队列
                // 再次唤醒该 `LocalSet`。
                None => return false,
            }
        }

        true
    }

    fn next_task(&self) -> Option<task::LocalNotified<Arc<Shared>>> {
        let tick = self.tick.get();
        self.tick.set(tick.wrapping_add(1));

        let task = if tick % REMOTE_FIRST_INTERVAL == 0 {
            self.context
                .shared
                .queue
                .lock()
                .as_mut()
                .and_then(|queue| queue.pop_front())
                .or_else(|| self.pop_local())
        } else {
            self.pop_local().or_else(|| {
                self.context
                    .shared
                    .queue
                    .lock()
                    .as_mut()
                    .and_then(VecDeque::pop_front)
            })
        };

        task.map(|task| unsafe {
            // Safety: 能访问 `&LocalSet` 说明当前仍在拥有线程，因为 `LocalSet` 是 `!Send`。
            // `assert_owner` 会把通用通知任务收窄成本地通知任务，并校验它确实属于本集合。
            self.context.shared.local_state.assert_owner(task)
        })
    }

    fn pop_local(&self) -> Option<task::Notified<Arc<Shared>>> {
        unsafe {
            // Safety: `LocalSet` 是 `!Send`，因此通过 `&self` 访问本地队列时仍在拥有线程。
            // 本地队列没有锁保护，必须保持这一线程归属不变量。
            self.context.shared.local_state.task_pop_front()
        }
    }

    fn with<T>(&self, f: impl FnOnce() -> T) -> T {
        CURRENT.with(|local_data| {
            let _guard = local_data.enter(self.context.clone());
            f()
        })
    }

    /// 在可访问 TLS 时按 `with` 的方式安装上下文；如果 TLS 已在销毁阶段，则直接执行闭包。
    ///
    /// 这个路径主要服务于 `Drop`：线程退出时 TLS 可能已经不可访问，但 `LocalSet` 仍需要完成
    /// 关闭清理，不能因为安装上下文失败而跳过任务释放。
    fn with_if_possible<T>(&self, f: impl FnOnce() -> T) -> T {
        let mut f = Some(f);

        let res = CURRENT.try_with(|local_data| {
            let _guard = local_data.enter(self.context.clone());
            (f.take().unwrap())()
        });

        match res {
            Ok(res) => res,
            Err(_access_error) => (f.take().unwrap())(),
        }
    }

    /// 返回当前 [`LocalSet`] 的运行时 [`Id`]。
    ///
    /// 该 ID 来自本地任务集合的 owned-task 容器，可用于诊断不同本地集合生成的任务归属。
    ///
    /// # 示例
    ///
    /// ```rust
    /// use tokio::task;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let local_set = task::LocalSet::new();
    /// println!("Local set id: {}", local_set.id());
    /// # }
    /// ```
    ///
    /// [`Id`]: struct@crate::runtime::Id
    pub fn id(&self) -> runtime::Id {
        runtime::Id::new(self.context.shared.local_state.owned.id)
    }
}

cfg_unstable! {
    impl LocalSet {
        /// 配置 `LocalSet` 如何响应本地任务中的未处理 panic。
        ///
        /// 默认情况下，未处理 panic（即没有被 [`std::panic::catch_unwind`] 捕获的 panic）
        /// 不会影响 `LocalSet` 的继续执行。panic 会作为错误传递给对应任务的
        /// [`JoinHandle`]，其它已经生成的本地任务继续运行。
        ///
        /// `unhandled_panic` 选项允许把该策略改成遇到 panic 后立即关闭本地集合。
        ///
        /// - `UnhandledPanic::Ignore` 是默认行为：本地任务 panic 不会影响 `LocalSet`
        ///   的调度，panic 只体现在该任务的 `JoinHandle` 上。
        /// - `UnhandledPanic::ShutdownRuntime` 会在任一本地任务 panic 时立即关闭
        ///   `LocalSet`，即使该任务的 `JoinHandle` 尚未被丢弃。其它本地任务会被终止，
        ///   后续调用 [`LocalSet::block_on`] 或 [`LocalSet::run_until`] 会 panic。
        ///
        /// # 何时 panic
        ///
        /// 如果在 `LocalSet` 已经开始运行后再调用该方法，会 panic。此时共享状态可能已经被
        /// 任务持有，不能再通过可变引用独占地修改策略。
        ///
        /// # 不稳定状态
        ///
        /// 该选项目前是不稳定 API，且实现尚未完成。未来版本可能修改或移除该 API。
        /// 详细背景见 tokio-rs/tokio#4516。
        ///
        /// # 示例
        ///
        /// 下面展示一个配置为遇到 panic 后关闭的 `LocalSet`。第一个任务 panic 后会触发
        /// 集合关闭；第二个任务不会获得继续执行的机会。由于运行时被强制关闭，
        /// `run_until` 的调用也会 panic。
        ///
        /// ```should_panic
        /// use tokio::runtime::UnhandledPanic;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// tokio::task::LocalSet::new()
        ///     .unhandled_panic(UnhandledPanic::ShutdownRuntime)
        ///     .run_until(async {
        ///         tokio::task::spawn_local(async { panic!("boom"); });
        ///         tokio::task::spawn_local(async {
        ///             // 这个任务不会完成。
        ///         });
        ///
        ///         // 执行一些工作，但 `run_until` 会在完成前 panic。
        /// # loop { tokio::task::yield_now().await; }
        ///     })
        ///     .await;
        /// # }
        /// ```
        ///
        /// [`JoinHandle`]: struct@crate::task::JoinHandle
        pub fn unhandled_panic(&mut self, behavior: crate::runtime::UnhandledPanic) -> &mut Self {
            // TODO: 这里最终应改成 builder 配置项，以便在 `LocalSet` 启动前完成设置。
            Rc::get_mut(&mut self.context)
                .and_then(|ctx| Arc::get_mut(&mut ctx.shared))
                .expect("Unhandled Panic behavior modified after starting LocalSet")
                .unhandled_panic = behavior;
            self
        }
    }
}

impl fmt::Debug for LocalSet {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("LocalSet").finish()
    }
}

impl Future for LocalSet {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let _no_blocking = crate::runtime::context::disallow_block_in_place();

        // 开始调度前先注册外层 waker，避免本轮轮询期间产生的新通知丢失唤醒。
        self.context.shared.waker.register_by_ref(cx.waker());

        if self.with(|| self.tick()) {
            // `tick` 返回 `true` 表示本轮达到轮询上限后可能仍有已通知任务。
            // 主动重新唤醒外层 future，继续分批推进本地队列。
            cx.waker().wake_by_ref();
            Poll::Pending

        // Safety: `poll` 持有 `Pin<&mut LocalSet>`，而 `LocalSet` 是 `!Send`，
        // 因此该调用仍发生在拥有线程上，可以读取本地任务集合状态。
        } else if unsafe { self.context.shared.local_state.owned_is_empty() } {
            // 没有已通知任务且 owned 集合为空，说明本地执行器已经没有剩余任务。
            Poll::Ready(())
        } else {
            // 集合中仍有任务，但当前已通知队列已经耗尽。剩余任务会在 I/O、timer
            // 或其它同步原语再次唤醒时重新入队，所以这里保持 Pending。
            Poll::Pending
        }
    }
}

impl Default for LocalSet {
    fn default() -> LocalSet {
        LocalSet::new()
    }
}

impl Drop for LocalSet {
    fn drop(&mut self) {
        self.with_if_possible(|| {
            let _no_blocking = crate::runtime::context::disallow_block_in_place();

            // 关闭 owned-task 集合并对其中所有任务发起 shutdown，阻止新的本地任务继续绑定。
            unsafe {
                // Safety: `Drop` 发生在拥有 `LocalSet` 的线程上，见下面访问本地队列的说明。
                self.context.shared.local_state.close_and_shutdown_all();
            }

            // 上面已经对所有 owned 任务调用 shutdown，后续只需要丢弃队列中的通知句柄。

            // Safety: 这里有意绕过需要读取当前线程 ID 的访问路径。某些平台上
            // （例如部分 macOS 版本），保存线程 ID 的 TLS 可能早于 `LocalSet`
            // 被销毁，此时尝试获取当前线程 ID 会 panic。
            //
            // 即使跳过调试断言，`Drop` 中访问本地队列仍然安全：`LocalSet` 本身是
            // `!Send`，不会被移动到其它线程后再丢弃；因此本地队列的拥有线程不变量仍成立。
            let local_queue = unsafe {
                // Safety: 同上，当前仍是拥有 `LocalSet` 的线程。
                self.context.shared.local_state.take_local_queue()
            };
            for task in local_queue {
                drop(task);
            }

            // 取走远程队列的 `Option`，让后续远程调度发现集合已丢弃并停止推入通知。
            let queue = self.context.shared.queue.lock().take().unwrap();
            for task in queue {
                drop(task);
            }

            // Safety: 关闭和清空队列后，拥有线程可以检查 owned 集合是否已经为空。
            assert!(unsafe { self.context.shared.local_state.owned_is_empty() });
        });
    }
}

// === impl Context ===

impl Context {
    #[track_caller]
    fn spawn<F>(&self, future: F, meta: SpawnMeta<'_>) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        let id = crate::runtime::task::Id::next();
        let future = crate::util::trace::task(future, "local", meta, id.as_u64());

        // Safety: `Context::spawn` 只在 `LocalSet` 的拥有线程上绑定本地任务。
        // `assert_called_from_owner_thread` 会在调试模式下验证线程归属。
        let (handle, notified) = {
            self.shared.local_state.assert_called_from_owner_thread();
            self.shared.local_state.owned.bind(
                future,
                self.shared.clone(),
                id,
                SpawnLocation::capture(),
            )
        };

        if let Some(notified) = notified {
            self.shared.schedule(notified);
        }

        handle
    }
}

// === impl LocalFuture ===

impl<T: Future> Future for RunUntil<'_, T> {
    type Output = T::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let me = self.project();

        me.local_set.with(|| {
            me.local_set
                .context
                .shared
                .waker
                .register_by_ref(cx.waker());

            let _no_blocking = crate::runtime::context::disallow_block_in_place();
            let f = me.future;

            if let Poll::Ready(output) = f.poll(cx) {
                return Poll::Ready(output);
            }

            if me.local_set.tick() {
                // `tick` 返回 `true` 表示已通知队列尚未完全消化，需要再次唤醒入口 future。
                cx.waker().wake_by_ref();
            }

            Poll::Pending
        })
    }
}

impl Shared {
    /// 将已通知任务安排到本地调度器。
    ///
    /// 如果调用发生在拥有线程且当前 `LocalSet` 正在被轮询，任务可以直接进入本地队列。
    /// 如果调用发生在拥有线程但集合没有处于 poll 调用栈中，需要入本地队列后唤醒外层 future。
    /// 其它线程只能写入受互斥锁保护的远程队列，再唤醒拥有线程来处理。
    fn schedule(&self, task: task::Notified<Arc<Self>>) {
        CURRENT.with(|localdata| {
            match localdata.ctx.get() {
                // 当前 `LocalSet` 正在 poll 调用栈中时，可以直接压入本地队列，不需要额外唤醒。
                // 显式 `enter` 只安装上下文但不代表正在 poll，此时 `wake_on_schedule` 为 true，
                // 会走后续分支并唤醒外层 future。
                Some(cx) if cx.shared.ptr_eq(self) && !localdata.wake_on_schedule.get() => unsafe {
                    // Safety: 当前 TLS 上下文指向这个 `LocalSet`，且它正在被轮询，
                    // 因此当前线程就是拥有线程，可以直接访问本地队列。
                    cx.shared.local_state.task_push_back(task);
                },

                // 当前线程是拥有线程，但 `LocalSet` 不在 poll 调用栈中；
                // 任务可以入本地队列，同时必须唤醒外层 future 来重新驱动。
                _ if context::thread_id().ok() == Some(self.local_state.owner) => {
                    unsafe {
                        // Safety: 已比较当前线程 ID 与 `LocalSet` owner，可以访问本地队列。
                        self.local_state.task_push_back(task);
                    }
                    // 集合当前没有被 poll，入队后必须触发外层 waker。
                    self.waker.wake();
                }

                // 当前线程不是拥有线程，只能把通知放入远程队列，不能触碰本地队列。
                _ => {
                    // 先检查远程队列是否仍存在；`None` 表示 `LocalSet` 正在或已经丢弃。
                    // 若集合仍存活，推入远程队列后唤醒拥有线程。
                    let mut lock = self.queue.lock();

                    if let Some(queue) = lock.as_mut() {
                        queue.push_back(task);
                        drop(lock);
                        self.waker.wake();
                    }
                }
            }
        });
    }

    fn ptr_eq(&self, other: &Shared) -> bool {
        std::ptr::eq(self, other)
    }
}

// Safety: `Shared` 可以被远程线程持有，用来把通知推入远程队列；但远程线程不能直接访问
// `local_state.local_queue`。所有本地队列操作都集中在 `LocalState` 的 unsafe 方法中，
// 并要求调用方证明当前线程就是 `LocalSet` 的 owner。
unsafe impl Sync for Shared {}

impl task::Schedule for Arc<Shared> {
    fn release(&self, task: &Task<Self>) -> Option<Task<Self>> {
        // Safety: 本地任务释放只会在拥有 `LocalSet` 的线程上执行，能够安全访问 owned 集合。
        unsafe { self.local_state.task_remove(task) }
    }

    fn schedule(&self, task: task::Notified<Self>) {
        Shared::schedule(self, task);
    }

    // `LocalSet` 当前不支持 task hook；本地任务的诊断 hook 不在此调度器中触发。
    fn hooks(&self) -> TaskHarnessScheduleHooks {
        TaskHarnessScheduleHooks {
            task_terminate_callback: None,
        }
    }

    cfg_unstable! {
        fn unhandled_panic(&self) {
            use crate::runtime::UnhandledPanic;

            match self.unhandled_panic {
                UnhandledPanic::Ignore => {
                    // 保持默认行为：panic 只返回到对应 `JoinHandle`，不影响集合中其它任务。
                }
                UnhandledPanic::ShutdownRuntime => {
                    // 该 hook 只会从运行时内部调用，`CURRENT` 应指向同一个 `Shared`。
                    // 这里不会穿过嵌套调度器边界，因此可以直接标记上下文并关闭所有本地任务。
                    CURRENT.with(|LocalData { ctx, .. }| match ctx.get() {
                        Some(cx) if Arc::ptr_eq(self, &cx.shared) => {
                            cx.unhandled_panic.set(true);
                            // Safety: panic hook 在拥有 `LocalSet` 的线程上执行，可以关闭 owned 集合。
                            unsafe { cx.shared.local_state.close_and_shutdown_all(); }
                        }
                        _ => unreachable!("runtime core not set in CURRENT thread-local"),
                    })
                }
            }
        }
    }
}

impl LocalState {
    /// # Safety
    ///
    /// 调用方必须保证当前线程的 [`ThreadId`] 与 [`Self::owner`] 相同。
    /// 该方法直接访问未加锁的本地运行队列，错误线程调用会破坏 `!Send` future 的线程归属。
    unsafe fn task_pop_front(&self) -> Option<task::Notified<Arc<Shared>>> {
        // 调用方已经证明当前线程拥有 `LocalSet`；这里再进行调试断言，帮助捕获误用。
        self.assert_called_from_owner_thread();

        self.local_queue
            .with_mut(|ptr| unsafe { (*ptr).pop_front() })
    }

    /// # Safety
    ///
    /// 调用方必须保证当前线程的 [`ThreadId`] 与 [`Self::owner`] 相同。
    /// 任务入队会把 `!Send` future 暴露给后续本地轮询，不能从远程线程直接写入。
    unsafe fn task_push_back(&self, task: task::Notified<Arc<Shared>>) {
        // 调用方已经证明当前线程拥有 `LocalSet`；这里再进行调试断言，帮助捕获误用。
        self.assert_called_from_owner_thread();

        self.local_queue
            .with_mut(|ptr| unsafe { (*ptr).push_back(task) });
    }

    /// # Safety
    ///
    /// 调用方必须保证当前线程的 [`ThreadId`] 与 [`Self::owner`] 相同。
    /// 该方法会整体取走本地队列，只能在关闭路径中使用，避免与正常调度并发访问。
    unsafe fn take_local_queue(&self) -> VecDeque<task::Notified<Arc<Shared>>> {
        // 调用方已经证明当前线程拥有 `LocalSet`；这里再进行调试断言，帮助捕获误用。
        self.assert_called_from_owner_thread();

        self.local_queue
            .with_mut(|ptr| std::mem::take(unsafe { &mut (*ptr) }))
    }

    unsafe fn task_remove(&self, task: &Task<Arc<Shared>>) -> Option<Task<Arc<Shared>>> {
        // 调用方已经证明当前线程拥有 `LocalSet`；移除 owned 任务时不会与远程线程并发访问。
        self.assert_called_from_owner_thread();

        self.owned.remove(task)
    }

    /// 返回 `LocalSet` 是否没有剩余已生成任务。
    ///
    /// 该检查读取 owned-task 集合，必须在拥有线程上执行，避免与本地任务释放路径重叠。
    unsafe fn owned_is_empty(&self) -> bool {
        // 调用方已经证明当前线程拥有 `LocalSet`；这里再进行调试断言，帮助捕获误用。
        self.assert_called_from_owner_thread();

        self.owned.is_empty()
    }

    unsafe fn assert_owner(
        &self,
        task: task::Notified<Arc<Shared>>,
    ) -> task::LocalNotified<Arc<Shared>> {
        // 调用方已经证明当前线程拥有 `LocalSet`；随后把通知任务收窄为本地任务句柄。
        self.assert_called_from_owner_thread();

        self.owned.assert_owner(task)
    }

    unsafe fn close_and_shutdown_all(&self) {
        // 调用方已经证明当前线程拥有 `LocalSet`；关闭 owned 集合会触发本地任务取消/析构。
        self.assert_called_from_owner_thread();

        self.owned.close_and_shutdown_all();
    }

    #[track_caller]
    fn assert_called_from_owner_thread(&self) {
        // FreeBSD/OpenBSD 在线程局部数据销毁阶段存在差异；此处保持平台例外，避免在
        // TLS 已不可用时为了调试断言而触发 panic。
        // TODO: 线程 ID 清理路径统一后移除这个平台特殊处理。
        #[cfg(not(any(target_os = "openbsd", target_os = "freebsd")))]
        debug_assert!(
            // 如果正在线程退出阶段丢弃本地数据，获取线程 ID 可能失败；这种情况下跳过断言。
            // `LocalSet` 是 `!Send`，它的 `Drop` 不会跑到其它线程上。
            context::thread_id()
                .map(|id| id == self.owner)
                .unwrap_or(true),
            "`LocalSet`'s local run queue must not be accessed by another thread!"
        );
    }
}

// Safety: `LocalState` 存放在可跨线程持有的 `Shared` 中，因此类型层面需要 `Send`。
// 实际访问受 unsafe 方法前置条件约束：调用方必须证明当前线程就是 `LocalSet` owner。
unsafe impl Send for LocalState {}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    // 验证 `LocalSet` 在当前线程运行时上的基本轮询路径。
    //
    // 该用例与 `tests/task_local_set.rs` 中的测试有重叠，但库内测试会在 Miri 下运行，
    // 可以捕获 `LocalSet` 实现中违反 stacked borrows 模型的访问。
    #[test]
    fn local_current_thread_scheduler() {
        let f = async {
            LocalSet::new()
                .run_until(async {
                    spawn_local(async {}).await.unwrap();
                })
                .await;
        };
        crate::runtime::Builder::new_current_thread()
            .build()
            .expect("rt")
            .block_on(f)
    }

    // 验证同一线程上的 I/O driver 唤醒 `LocalSet` 任务时，通知进入本地队列而不是远程队列。
    //
    // 该测试需要断言 `LocalSet` 的内部队列状态，因此必须放在 `local.rs` 的库内测试中，
    // 不能只放到外部 `tests/` 目录。
    #[test]
    fn wakes_to_local_queue() {
        use super::*;
        use crate::sync::Notify;
        let rt = crate::runtime::Builder::new_current_thread()
            .build()
            .expect("rt");
        rt.block_on(async {
            let local = LocalSet::new();
            let notify = Arc::new(Notify::new());
            let task = local.spawn_local({
                let notify = notify.clone();
                async move {
                    notify.notified().await;
                }
            });
            let mut run_until = Box::pin(local.run_until(async move {
                task.await.unwrap();
            }));

            // 先轮询一次 `run_until` future，让本地任务完成注册并等待通知。
            std::future::poll_fn(|cx| {
                let _ = run_until.as_mut().poll(cx);
                Poll::Ready(())
            })
            .await;

            notify.notify_one();
            let task = unsafe { local.context.shared.local_state.task_pop_front() };
            // TODO(eliza): 后续如果有合适的内部观测点，可以进一步断言这就是被唤醒的本地任务。
            assert!(
                task.is_some(),
                "task should have been notified to the LocalSet's local queue"
            );
        })
    }
}
