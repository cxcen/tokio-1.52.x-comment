use super::cancellation_queue::Sender;
use crate::loom::sync::{Arc, Mutex};
use crate::util::linked_list;

use std::marker::PhantomPinned;
use std::ptr::NonNull;
use std::task::Waker;

/// 替代时间驱动中的 intrusive list 条目链表。
///
/// `Entry` 自身携带指针字段，队列只保存指向条目的链接关系，不额外分配节点。
pub(super) type EntryList = linked_list::LinkedList<Entry, Entry>;

#[derive(Debug)]
struct State {
    /// timer 是否已经被取消。
    ///
    /// 一旦置为 `true`，后续唤醒路径不会再调用保存的 waker。
    cancelled: bool,

    /// timer 是否已经进入“到期并完成唤醒”的状态。
    woken_up: bool,

    /// 最近一次 poll 时登记的 waker。
    ///
    /// 唤醒时会被取走，避免重复唤醒同一个任务。
    waker: Option<Waker>,

    /// 已注册到时间轮后获得的取消队列发送端。
    ///
    /// `None` 表示条目还没有进入时间轮，或者已经取消/唤醒，不需要再通知取消队列。
    cancel_tx: Option<Sender>,
}

#[derive(Debug)]
pub(crate) struct Entry {
    /// 取消队列专用的 intrusive 指针。
    ///
    /// 取消路径和时间轮/唤醒路径可以并行存在，所以它不能复用
    /// [`Entry::extra_pointers`]。
    cancel_pointers: linked_list::Pointers<Entry>,

    /// 注册队列、时间轮和唤醒队列复用的 intrusive 指针。
    ///
    /// 同一时刻只能属于下面三者之一：
    ///
    /// - [`RegistrationQueue`]
    /// - [`Wheel`]
    /// - [`WakeQueue`]
    ///
    /// 生命周期路径：
    ///
    /// 1. timer 首次注册时进入 [`RegistrationQueue`]。
    /// 2. driver park 前由调度器从 [`RegistrationQueue`] 取出并插入 [`Wheel`]。
    /// 3. 到期后从 [`Wheel`] 移出并进入 [`WakeQueue`]。
    /// 4. [`WakeQueue`] 统一调用 waker。
    ///
    /// 这条单所有者路径是各个 `push_front`/`insert` unsafe 前置条件的依据。
    ///
    /// [`RegistrationQueue`]: super::RegistrationQueue
    /// [`Wheel`]: super::Wheel
    /// [`WakeQueue`]: super::WakeQueue
    extra_pointers: linked_list::Pointers<Entry>,

    /// 条目计划到期的 tick。
    deadline: u64,

    /// 取消、唤醒和 waker 更新共享的状态。
    ///
    /// 这里用互斥锁把跨线程状态收拢起来，避免 `Timer::drop`、driver 唤醒和重新 poll
    /// 同时操作同一个条目时出现重复唤醒或重复取消。
    state: Mutex<State>,

    /// 让类型成为 `!Unpin`，避免 LLVM 为可变引用发出 `noalias` 属性。
    ///
    /// intrusive list 会通过原始指针访问字段；这里沿用 linked-list 模块的别名模型。
    ///
    /// 参见 <https://github.com/rust-lang/rust/pull/82834>。
    _pin: PhantomPinned,
}

// Safety: `Entry` 总是由 `Arc` 持有，原始指针可还原为拥有引用计数的 `Handle`。
unsafe impl linked_list::Link for Entry {
    type Handle = Handle;
    type Target = Entry;

    fn as_raw(hdl: &Self::Handle) -> NonNull<Self::Target> {
        unsafe { NonNull::new_unchecked(Arc::as_ptr(&hdl.entry).cast_mut()) }
    }

    unsafe fn from_raw(ptr: NonNull<Self::Target>) -> Self::Handle {
        Handle {
            entry: unsafe { Arc::from_raw(ptr.as_ptr()) },
        }
    }

    unsafe fn pointers(
        target: NonNull<Self::Target>,
    ) -> NonNull<linked_list::Pointers<Self::Target>> {
        let this = target.as_ptr();
        let field = unsafe { std::ptr::addr_of_mut!((*this).extra_pointers) };
        unsafe { NonNull::new_unchecked(field) }
    }
}

/// 零大小标记类型，让 [`super::registration_queue`] 使用 [`Entry::extra_pointers`]。
///
/// 同一个 `Entry` 要以不同指针字段挂进不同链表，不能直接为 `Entry` 重复实现
/// [`linked_list::Link`]，所以这里用标记类型区分“注册队列视角”。
///
/// 这个类型只作为类型参数存在，不应该被实际构造。
pub(super) struct RegistrationQueueEntry;

// Safety: `Entry` 总是由 `Arc` 持有；该实现只暴露 `extra_pointers` 这一组链接指针。
unsafe impl linked_list::Link for RegistrationQueueEntry {
    type Handle = Handle;
    type Target = Entry;

    fn as_raw(hdl: &Self::Handle) -> NonNull<Self::Target> {
        unsafe { NonNull::new_unchecked(Arc::as_ptr(&hdl.entry).cast_mut()) }
    }

    unsafe fn from_raw(ptr: NonNull<Self::Target>) -> Self::Handle {
        Handle {
            entry: unsafe { Arc::from_raw(ptr.as_ptr()) },
        }
    }

    unsafe fn pointers(
        target: NonNull<Self::Target>,
    ) -> NonNull<linked_list::Pointers<Self::Target>> {
        let this = target.as_ptr();
        let field = unsafe { std::ptr::addr_of_mut!((*this).extra_pointers) };
        unsafe { NonNull::new_unchecked(field) }
    }
}

/// 零大小标记类型，让 [`super::cancellation_queue`] 使用 [`Entry::cancel_pointers`]。
///
/// 取消队列和时间轮路径可能短暂并存，因此取消队列必须使用独立指针字段。
///
/// 这个类型只作为类型参数存在，不应该被实际构造。
pub(super) struct CancellationQueueEntry;

// Safety: `Entry` 总是由 `Arc` 持有；该实现只暴露 `cancel_pointers` 这一组链接指针。
unsafe impl linked_list::Link for CancellationQueueEntry {
    type Handle = Handle;
    type Target = Entry;

    fn as_raw(hdl: &Self::Handle) -> NonNull<Self::Target> {
        unsafe { NonNull::new_unchecked(Arc::as_ptr(&hdl.entry).cast_mut()) }
    }

    unsafe fn from_raw(ptr: NonNull<Self::Target>) -> Self::Handle {
        Handle {
            entry: unsafe { Arc::from_raw(ptr.as_ptr()) },
        }
    }

    unsafe fn pointers(
        target: NonNull<Self::Target>,
    ) -> NonNull<linked_list::Pointers<Self::Target>> {
        let this = target.as_ptr();
        let field = unsafe { std::ptr::addr_of_mut!((*this).cancel_pointers) };
        unsafe { NonNull::new_unchecked(field) }
    }
}

/// 零大小标记类型，让 [`super::WakeQueue`] 使用 [`Entry::extra_pointers`]。
///
/// 唤醒队列接手时，条目已经不在注册队列或时间轮中，所以可以安全复用
/// `extra_pointers`。
///
/// 这个类型只作为类型参数存在，不应该被实际构造。
pub(super) struct WakeQueueEntry;

// Safety: `Entry` 总是由 `Arc` 持有；该实现只暴露 `extra_pointers` 这一组链接指针。
unsafe impl linked_list::Link for WakeQueueEntry {
    type Handle = Handle;
    type Target = Entry;

    fn as_raw(hdl: &Self::Handle) -> NonNull<Self::Target> {
        unsafe { NonNull::new_unchecked(Arc::as_ptr(&hdl.entry).cast_mut()) }
    }

    unsafe fn from_raw(ptr: NonNull<Self::Target>) -> Self::Handle {
        Handle {
            entry: unsafe { Arc::from_raw(ptr.as_ptr()) },
        }
    }

    unsafe fn pointers(
        target: NonNull<Self::Target>,
    ) -> NonNull<linked_list::Pointers<Self::Target>> {
        let this = target.as_ptr();
        let field = unsafe { std::ptr::addr_of_mut!((*this).extra_pointers) };
        unsafe { NonNull::new_unchecked(field) }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Handle {
    /// 实际 timer 条目的共享所有权。
    ///
    /// 队列之间移动的是 `Handle`，底层 `Entry` 地址保持稳定，满足 intrusive list
    /// 对节点地址稳定性的要求。
    pub(crate) entry: Arc<Entry>,
}

impl From<&Handle> for NonNull<Entry> {
    fn from(hdl: &Handle) -> Self {
        // Safety: entry is in an `Arc`, so the pointer is valid.
        unsafe { NonNull::new_unchecked(Arc::as_ptr(&hdl.entry) as *mut Entry) }
    }
}

impl Handle {
    /// ## 创建新的 timer 条目句柄
    ///
    /// 新条目还没有进入任何队列：
    ///
    /// - `waker` 保存首次 poll 的唤醒目标。
    /// - `cancel_tx` 为空，直到条目真正插入时间轮时才登记。
    /// - 两组 intrusive 指针都处于未链接状态。
    pub(crate) fn new(deadline: u64, waker: Waker) -> Self {
        let state = State {
            cancelled: false,
            woken_up: false,
            waker: Some(waker),
            cancel_tx: None,
        };

        let entry = Arc::new(Entry {
            cancel_pointers: linked_list::Pointers::new(),
            extra_pointers: linked_list::Pointers::new(),
            deadline,
            state: Mutex::new(state),
            _pin: PhantomPinned,
        });

        Handle { entry }
    }

    /// ## 唤醒已经到期的条目
    ///
    /// 只有未取消的条目会进入唤醒态。保存的 waker 会被取出并在释放锁后调用，
    /// 避免用户侧 wake 逻辑重入时继续持有 `state` 锁。
    pub(crate) fn wake(&self) {
        let mut lock = self.entry.state.lock();

        if !lock.cancelled {
            lock.woken_up = true;
            if let Some(waker) = lock.waker.take() {
                // 调用 waker 前释放锁，避免唤醒目标立即重新 poll 时发生锁重入。
                drop(lock);
                waker.wake();
            }
        }
    }

    /// ## 登记取消队列发送端
    ///
    /// 条目插入时间轮时调用一次。之后如果 `Timer` 被 drop，`cancel` 会通过这个
    /// `Sender` 把条目交给 driver 线程异步移除。
    pub(crate) fn register_cancel_tx(&self, cancel_tx: Sender) {
        let mut lock = self.entry.state.lock();
        if !lock.cancelled && !lock.woken_up {
            let old_tx = lock.cancel_tx.replace(cancel_tx);
            // 不提前解锁：如果这里违反“一次注册”约束，poison mutex 能阻止其他线程继续使用坏状态。
            assert!(old_tx.is_none(), "cancel_tx is already registered");
        }
    }

    /// ## 更新等待该 timer 的 waker
    ///
    /// timer 已注册但尚未到期时，每次 poll 都会用当前任务的 waker 替换旧值。
    /// 旧 waker 在释放锁后 drop，避免析构逻辑和状态锁耦合。
    pub(crate) fn register_waker(&self, waker: Waker) {
        let mut lock = self.entry.state.lock();
        if !lock.cancelled && !lock.woken_up {
            let maybe_old_waker = lock.waker.replace(waker);
            // 释放锁后再丢弃旧 waker，避免 waker 析构路径重入 timer 状态。
            drop(lock);
            drop(maybe_old_waker);
        }
    }

    /// ## 取消 timer 条目
    ///
    /// `Timer::drop` 会调用这里。若条目已经进入时间轮，则通过已登记的
    /// `cancel_tx` 发送到取消队列；真正从时间轮摘除由 driver 线程在后续轮询中完成。
    pub(crate) fn cancel(&self) {
        let mut lock = self.entry.state.lock();
        if !lock.cancelled {
            lock.cancelled = true;
            if let Some(cancel_tx) = lock.cancel_tx.take() {
                drop(lock);

                // Safety: `cancelled` 刚从 false 切到 true，只有本次调用会发送到取消队列。
                unsafe {
                    cancel_tx.send(self.clone());
                }
            }
        }
    }

    /// ## 返回条目到期 tick
    ///
    /// 时间轮只使用内部 tick 坐标系，不直接保存 `Instant`。
    pub(crate) fn deadline(&self) -> u64 {
        self.entry.deadline
    }

    /// ## 判断条目是否已经被唤醒
    ///
    /// 这是 `Timer::poll_elapsed` 的快路径：一旦为 true，future 可以直接返回 ready。
    pub(crate) fn is_woken_up(&self) -> bool {
        let lock = self.entry.state.lock();
        lock.woken_up
    }

    /// ## 判断条目是否已经取消
    ///
    /// driver 处理取消队列和 shutdown 时用它过滤不再需要唤醒的条目。
    pub(crate) fn is_cancelled(&self) -> bool {
        let lock = self.entry.state.lock();
        lock.cancelled
    }

    #[cfg(test)]
    /// Only used for unit tests.
    pub(crate) fn inner_strong_count(&self) -> usize {
        Arc::strong_count(&self.entry)
    }
}
