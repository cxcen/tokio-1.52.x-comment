// 当 sync 未启用时允许 `unreachable_pub` warning，因为 `rt` feature set 内部会使用
// `Notify`。当该模块在启用 `sync` 时编译时，我们仍会对这个 lint 发出 warning。
// 启用 `rt` 时会使用 `pub(crate)`，这会触发该 warning，但在这种场景下可以安全忽略。
#![cfg_attr(not(feature = "sync"), allow(unreachable_pub, dead_code))]

use crate::loom::cell::UnsafeCell;
use crate::loom::sync::atomic::AtomicUsize;
use crate::loom::sync::Mutex;
use crate::util::linked_list::{self, GuardedLinkedList, LinkedList};
use crate::util::WakeList;

use std::future::Future;
use std::marker::PhantomPinned;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::atomic::Ordering::{self, Acquire, Relaxed, Release, SeqCst};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

type WaitList = LinkedList<Waiter, <Waiter as linked_list::Link>::Target>;
type GuardedWaitList = GuardedLinkedList<Waiter, <Waiter as linked_list::Link>::Target>;

/// 通知单个任务唤醒。
///
/// `Notify` 提供一种基础机制，用于把某个事件通知给单个任务。`Notify` 本身不携带任何数据，
/// 而是用于向另一个任务发信号，让它执行某个操作。
///
/// 可以把 `Notify` 理解为一个初始 permit 数为 0 的 [`Semaphore`]。
/// [`notified().await`] 方法会等待 permit 可用；[`notify_one()`] 会在**当前没有可用
/// permit** 时设置一个 permit。
///
/// `Notify` 的同步细节类似标准库中的 [`thread::park`][park] 和
/// [`Thread::unpark`][unpark]。一个 [`Notify`] 值包含单个 permit。
/// [`notified().await`] 会等待该 permit 变为可用，消费 permit 后继续执行。
/// [`notify_one()`] 会设置 permit，并在存在 pending 任务时唤醒它。
///
/// 如果在 `notified().await` **之前**调用 `notify_one()`，下一次
/// `notified().await` 会立即完成并消费该 permit。之后再次调用 `notified().await`
/// 会等待新的 permit。
///
/// 如果在 `notified().await` 之前**多次**调用 `notify_one()`，也只会存储**一个** permit。
/// 下一次 `notified().await` 会立即完成，但再下一次会等待新的 permit。
///
/// # 示例
///
/// 基本用法。
///
/// ```
/// use tokio::sync::Notify;
/// use std::sync::Arc;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let notify = Arc::new(Notify::new());
/// let notify2 = notify.clone();
///
/// let handle = tokio::spawn(async move {
///     notify2.notified().await;
///     println!("received notification");
/// });
///
/// println!("sending notification");
/// notify.notify_one();
///
/// // 等待任务接收通知。
/// handle.await.unwrap();
/// # }
/// ```
///
/// 无界 multi-producer single-consumer（mpsc）channel。
///
/// 使用该 channel 时不会丢失 wakeup，因为 `notify_one()` 调用会在 `Notify` 中存储一个 permit，
/// 随后的 `notified()` 调用会消费这个 permit。
///
/// ```
/// use tokio::sync::Notify;
///
/// use std::collections::VecDeque;
/// use std::sync::Mutex;
///
/// struct Channel<T> {
///     values: Mutex<VecDeque<T>>,
///     notify: Notify,
/// }
///
/// impl<T> Channel<T> {
///     pub fn send(&self, value: T) {
///         self.values.lock().unwrap()
///             .push_back(value);
///
///         // 通知 consumer 有值可用。
///         self.notify.notify_one();
///     }
///
///     // 这是 single-consumer channel，因此不允许多个并发 `recv` 调用。
///     pub async fn recv(&self) -> T {
///         loop {
///             // 取出值。
///             if let Some(value) = self.values.lock().unwrap().pop_front() {
///                 return value;
///             }
///
///             // 等待值可用。
///             self.notify.notified().await;
///         }
///     }
/// }
/// ```
///
/// 无界 multi-producer multi-consumer（mpmc）channel。
///
/// [`enable`] 调用很重要。否则，如果两个 `recv` 调用和两个 `send` 调用并行执行，
/// 可能发生以下情况：
///
///  1. 两次 `try_recv` 调用都返回 `None`。
///  2. 两个新元素都被加入 vector。
///  3. `notify_one` 方法被调用两次，但只向 `Notify` 添加一个 permit。
///  4. 两次 `recv` 调用都抵达 `Notified` future。其中一个消费 permit，另一个永久休眠。
///
/// 在 `try_recv` 前调用 `enable`，把 `Notified` future 加入列表后，第三步中的
/// `notify_one` 调用会从列表中移除 future 并将其标记为 notified，而不是向 `Notify`
/// 添加 permit。这样可以确保两个 future 都被唤醒。
///
/// 注意，只有存在两个并发 `recv` 调用时才会发生这种失败。因此上面的 mpsc 示例不需要调用
/// `enable`。
///
/// ```
/// use tokio::sync::Notify;
///
/// use std::collections::VecDeque;
/// use std::sync::Mutex;
///
/// struct Channel<T> {
///     messages: Mutex<VecDeque<T>>,
///     notify_on_sent: Notify,
/// }
///
/// impl<T> Channel<T> {
///     pub fn send(&self, msg: T) {
///         let mut locked_queue = self.messages.lock().unwrap();
///         locked_queue.push_back(msg);
///         drop(locked_queue);
///
///         // 向当前正在 `recv` 调用中等待的某个调用发送通知。
///         self.notify_on_sent.notify_one();
///     }
///
///     pub fn try_recv(&self) -> Option<T> {
///         let mut locked_queue = self.messages.lock().unwrap();
///         locked_queue.pop_front()
///     }
///
///     pub async fn recv(&self) -> T {
///         let future = self.notify_on_sent.notified();
///         tokio::pin!(future);
///
///         loop {
///             // 确保从 `try_recv` 得到 `None` 时不会丢失 wakeup。
///             future.as_mut().enable();
///
///             if let Some(msg) = self.try_recv() {
///                 return msg;
///             }
///
///             // 等待一次 `notify_one` 调用。
///             //
///             // 这里使用 `.as_mut()` 避免消费 future，从而可以在下面调用 `Pin::set`。
///             future.as_mut().await;
///
///             // 重置 future，以防另一次 `try_recv` 调用先于当前调用取得了消息。
///             future.set(self.notify_on_sent.notified());
///         }
///     }
/// }
/// ```
///
/// [park]: std::thread::park
/// [unpark]: std::thread::Thread::unpark
/// [`notified().await`]: Notify::notified()
/// [`notify_one()`]: Notify::notify_one()
/// [`enable`]: Notified::enable()
/// [`Semaphore`]: crate::sync::Semaphore
#[derive(Debug)]
pub struct Notify {
    // # 状态布局
    //
    // `state` 的低 2 bit 保存 `EMPTY`、`WAITING` 或 `NOTIFIED`；其余 bit
    // 保存 `notify_waiters` 的调用次数，用于让尚未 poll 的 `Notified` 也能观察广播。
    //
    // 关键不变量：
    //
    // - 只有持有 `waiters` 锁时，才能从 `WAITING` 状态转换出去。
    // - 只有持有 `waiters` 锁时，才能修改 `notify_waiters` 调用次数。
    state: AtomicUsize,

    /// 等待 `notify_one`/`notify_waiters` 的 intrusive 队列。
    ///
    /// 该锁同时保护等待者 waker 以及 `WAITING` 状态下的队列成员关系。
    waiters: Mutex<WaitList>,
}

#[derive(Debug)]
struct Waiter {
    /// Intrusive linked-list 指针。
    pointers: linked_list::Pointers<Waiter>,

    /// 等待任务的 waker。根据 `notification` 的值，该字段要么受 `Notify` 中的
    /// `waiters` 锁保护，要么由外围 `Waiter` 独占拥有。
    waker: UnsafeCell<Option<Waker>>,

    /// 该 waiter 的通知。使用 2 个 bit 存储是否以及如何被通知，1 个 bit 存储它是通过
    /// FIFO 还是 LIFO 唤醒，其余 bit 未使用。
    ///
    /// 中文说明：
    ///
    /// - `None`：节点仍在某个受锁保护的队列里，`waker` 也受 `waiters` 锁保护。
    /// - `Some`：节点已脱链，`waker` 回到所属 future 独占访问。
    ///
    /// * 如果是 `None`，则 `waker` 受 `waiters` 锁保护。
    /// * 如果是 `Some`，则 `waker` 由外围 `Waiter` 独占拥有，可以不加锁访问。
    notification: AtomicNotification,

    /// 不应为 `Unpin`。
    _p: PhantomPinned,
}

impl Waiter {
    fn new() -> Waiter {
        Waiter {
            pointers: linked_list::Pointers::new(),
            waker: UnsafeCell::new(None),
            notification: AtomicNotification::none(),
            _p: PhantomPinned,
        }
    }
}

generate_addr_of_methods! {
    impl<> Waiter {
        unsafe fn addr_of_pointers(self: NonNull<Self>) -> NonNull<linked_list::Pointers<Waiter>> {
            &self.pointers
        }
    }
}

// 无通知。
const NOTIFICATION_NONE: usize = 0b000;

// `notify_one` 使用的通知类型。
const NOTIFICATION_ONE: usize = 0b001;

// `notify_last` 使用的通知类型。
const NOTIFICATION_LAST: usize = 0b101;

// `notify_waiters` 使用的通知类型。
const NOTIFICATION_ALL: usize = 0b010;

/// `Waiter` 的通知。
/// 该结构体等价于 `Option<Notification>`，但内部使用 `AtomicUsize` 执行原子操作。
#[derive(Debug)]
struct AtomicNotification(AtomicUsize);

impl AtomicNotification {
    fn none() -> Self {
        AtomicNotification(AtomicUsize::new(NOTIFICATION_NONE))
    }

    /// 以 store-release 写入一个通知。
    /// 该方法应且只应调用一次。
    fn store_release(&self, notification: Notification) {
        // Release 与 `NotifiedProject::poll_notified` 中的 Acquire load 配对，
        // 确保等待者观察到通知后，也能观察到它已经从队列脱链这一事实。
        let data: usize = match notification {
            Notification::All => NOTIFICATION_ALL,
            Notification::One(NotifyOneStrategy::Fifo) => NOTIFICATION_ONE,
            Notification::One(NotifyOneStrategy::Lifo) => NOTIFICATION_LAST,
        };
        self.0.store(data, Release);
    }

    fn load(&self, ordering: Ordering) -> Option<Notification> {
        let data = self.0.load(ordering);
        match data {
            NOTIFICATION_NONE => None,
            NOTIFICATION_ONE => Some(Notification::One(NotifyOneStrategy::Fifo)),
            NOTIFICATION_LAST => Some(Notification::One(NotifyOneStrategy::Lifo)),
            NOTIFICATION_ALL => Some(Notification::All),
            _ => unreachable!(),
        }
    }

    /// 清除通知。
    /// `Notified` future 使用该方法消费通知。它使用 relaxed ordering，并且只应在
    /// atomic notification 不再共享后使用。
    fn clear(&self) {
        self.0.store(NOTIFICATION_NONE, Relaxed);
    }
}

#[derive(Debug, PartialEq, Eq)]
#[repr(usize)]
enum NotifyOneStrategy {
    Fifo,
    Lifo,
}

#[derive(Debug, PartialEq, Eq)]
#[repr(usize)]
enum Notification {
    One(NotifyOneStrategy),
    All,
}

/// `Notify::notify_waiters` 使用的列表。
/// 它包装一个 guarded linked list，并通过 `notify.waiters` mutex 门控对它的访问。
/// drop 时也会清空该列表。
///
/// # 中文说明
///
/// `notify_waiters` 会把主队列整体移到一个临时 guarded list 中。该包装器保证：
///
/// - guarded list 的修改仍要求持有 `notify.waiters` 锁。
/// - 函数 panic 或提前返回时，Drop 会清空剩余节点，避免留下指向栈上 guard 的链表指针。
struct NotifyWaitersList<'a> {
    list: GuardedWaitList,
    is_empty: bool,
    notify: &'a Notify,
}

impl<'a> NotifyWaitersList<'a> {
    fn new(
        unguarded_list: WaitList,
        guard: Pin<&'a Waiter>,
        notify: &'a Notify,
    ) -> NotifyWaitersList<'a> {
        // `guard` 是 guarded list 的哨兵节点；它被 pin 在当前栈帧中，生命周期覆盖整个 list。
        let guard_ptr = NonNull::from(guard.get_ref());
        let list = unguarded_list.into_guarded(guard_ptr);
        NotifyWaitersList {
            list,
            is_empty: false,
            notify,
        }
    }

    /// 从 guarded list 中移除最后一个元素。
    /// 修改该列表需要独占访问 `Notify` 中的主列表。
    fn pop_back_locked(&mut self, _waiters: &mut WaitList) -> Option<NonNull<Waiter>> {
        let result = self.list.pop_back();
        if result.is_none() {
            // 保存空列表信息，避免在析构函数中等待锁。
            self.is_empty = true;
        }
        result
    }
}

impl Drop for NotifyWaitersList<'_> {
    fn drop(&mut self) {
        // 如果 guarded list 仍不为空，说明 `notify_waiters` 没有正常 drain 完。
        // Drop 只负责脱链和发布通知，不在析构路径里唤醒，避免 waker panic 造成双重 panic。
        if !self.is_empty {
            let _lock_guard = self.notify.waiters.lock();
            while let Some(waiter) = self.list.pop_back() {
                // Safety: 我们从不创建指向 waiter 的可变引用。
                let waiter = unsafe { waiter.as_ref() };
                waiter.notification.store_release(Notification::All);
            }
        }
    }
}

/// [`Notify::notified()`] 返回的 future。
///
/// 该 future 是 fused 的，因此一旦完成，后续任何 poll 调用都会立即返回 `Poll::Ready`。
#[derive(Debug)]
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Notified<'a> {
    /// 正在接收的 `Notify`。
    notify: &'a Notify,

    /// 接收过程的当前状态。
    state: State,

    /// 创建时 `notify_waiters` 的调用次数。
    ///
    /// 用于区分“创建 future 之后发生过广播”和普通 `notify_one` permit。
    notify_waiters_calls: usize,

    /// waiter `LinkedList` 中的条目。
    waiter: Waiter,
}

unsafe impl<'a> Send for Notified<'a> {}
unsafe impl<'a> Sync for Notified<'a> {}

/// [`Notify::notified_owned()`] 返回的 future。
///
/// 该 future 是 fused 的，因此一旦完成，后续任何 poll 调用都会立即返回 `Poll::Ready`。
#[derive(Debug)]
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct OwnedNotified {
    /// 正在接收的 `Notify`。
    notify: Arc<Notify>,

    /// 接收过程的当前状态。
    state: State,

    /// 创建时 `notify_waiters` 的调用次数。
    ///
    /// 与 `Notified` 相同，用于让 owned future 在首次 poll 前也不丢失广播。
    notify_waiters_calls: usize,

    /// waiter `LinkedList` 中的条目。
    waiter: Waiter,
}

unsafe impl Sync for OwnedNotified {}

/// 这里使用自定义 `project` 实现代替 `pin-project-lite`，因为需要为 [`Notified`] 和
/// [`OwnedNotified`] 实现自定义 drop。
struct NotifiedProject<'a> {
    notify: &'a Notify,
    state: &'a mut State,
    notify_waiters_calls: &'a usize,
    waiter: &'a Waiter,
}

#[derive(Debug)]
enum State {
    Init,
    Waiting,
    Done,
}

const NOTIFY_WAITERS_SHIFT: usize = 2;
const STATE_MASK: usize = (1 << NOTIFY_WAITERS_SHIFT) - 1;
const NOTIFY_WAITERS_CALLS_MASK: usize = !STATE_MASK;

/// 初始“空闲”状态。
const EMPTY: usize = 0;

/// 一个或多个线程当前正在等待通知。
const WAITING: usize = 1;

/// 待处理通知。
const NOTIFIED: usize = 2;

fn set_state(data: usize, state: usize) -> usize {
    (data & NOTIFY_WAITERS_CALLS_MASK) | (state & STATE_MASK)
}

fn get_state(data: usize) -> usize {
    data & STATE_MASK
}

fn get_num_notify_waiters_calls(data: usize) -> usize {
    (data & NOTIFY_WAITERS_CALLS_MASK) >> NOTIFY_WAITERS_SHIFT
}

fn inc_num_notify_waiters_calls(data: usize) -> usize {
    data + (1 << NOTIFY_WAITERS_SHIFT)
}

fn atomic_inc_num_notify_waiters_calls(data: &AtomicUsize) {
    data.fetch_add(1 << NOTIFY_WAITERS_SHIFT, SeqCst);
}

impl Notify {
    /// 创建一个新的 `Notify`，初始时没有 permit。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Notify;
    ///
    /// let notify = Notify::new();
    /// ```
    pub fn new() -> Notify {
        Notify {
            state: AtomicUsize::new(0),
            waiters: Mutex::new(LinkedList::new()),
        }
    }

    /// 创建一个新的 `Notify`，初始时没有 permit。
    ///
    /// 使用 `tracing` [unstable feature] 时，通过 `const_new` 创建的 `Notify`
    /// 不会被 instrument，因此不会显示在 [`tokio-console`] 中。如果需要创建被
    /// instrument 的对象，应改用 [`Notify::new`]。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Notify;
    ///
    /// static NOTIFY: Notify = Notify::const_new();
    /// ```
    ///
    /// [`tokio-console`]: https://github.com/tokio-rs/console
    /// [unstable feature]: crate#unstable-features
    #[cfg(not(all(loom, test)))]
    pub const fn const_new() -> Notify {
        Notify {
            state: AtomicUsize::new(0),
            waiters: Mutex::const_new(LinkedList::new()),
        }
    }

    /// 等待通知。
    ///
    /// 等价于：
    ///
    /// ```ignore
    /// async fn notified(&self);
    /// ```
    ///
    /// 每个 `Notify` 值持有单个 permit。如果更早的 [`notify_one()`] 调用留下了可用 permit，
    /// `notified().await` 会立即完成并消费该 permit。否则，`notified().await` 会等待下一次
    /// `notify_one()` 调用使 permit 可用。
    ///
    /// 如果 `Notified` future 尚未被 poll，不保证它能收到 `notify_one()` 调用产生的 wakeup。
    /// 更多细节见 [`Notified::enable()`] 文档。
    ///
    /// `Notified` future 一旦创建，就保证能收到 `notify_waiters()` 的 wakeup，
    /// 即使它尚未被 poll。
    ///
    /// [`notify_one()`]: Notify::notify_one
    /// [`Notified::enable()`]: Notified::enable
    ///
    /// # 取消安全性
    ///
    /// 该方法使用队列按请求顺序公平分发通知。取消一次 `notified` 调用会丢失其在队列中的位置。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Notify;
    /// use std::sync::Arc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let notify = Arc::new(Notify::new());
    /// let notify2 = notify.clone();
    ///
    /// tokio::spawn(async move {
    ///     notify2.notified().await;
    ///     println!("received notification");
    /// });
    ///
    /// println!("sending notification");
    /// notify.notify_one();
    /// # }
    /// ```
    pub fn notified(&self) -> Notified<'_> {
        // 记录当前 `notify_waiters` 计数。之后只要计数变化，这个 future 即使尚未入队也会完成。
        let state = self.state.load(SeqCst);
        Notified {
            notify: self,
            state: State::Init,
            notify_waiters_calls: get_num_notify_waiters_calls(state),
            waiter: Waiter::new(),
        }
    }

    /// 使用 owned `Future` 等待通知。
    ///
    /// [`Self::notified`] 返回的 future 绑定到 `Notify` 的生命周期；与之不同，
    /// `notified_owned` 会创建一个自包含 future，由它拥有自己的通知状态，因此可安全地在线程间移动。
    ///
    /// 更多细节见 [`Self::notified`]。
    ///
    /// # 取消安全性
    ///
    /// 该方法使用队列按请求顺序公平分发通知。取消一次 `notified_owned` 调用会丢失其在队列中的位置。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::Notify;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let notify = Arc::new(Notify::new());
    ///
    /// for _ in 0..10 {
    ///     let notified = notify.clone().notified_owned();
    ///     tokio::spawn(async move {
    ///         notified.await;
    ///         println!("received notification");
    ///     });
    /// }
    ///
    /// println!("sending notification");
    /// notify.notify_waiters();
    /// # }
    /// ```
    pub fn notified_owned(self: Arc<Self>) -> OwnedNotified {
        // 记录当前 `notify_waiters` 计数；`OwnedNotified` 可跨线程移动，但广播判定仍基于该快照。
        let state = self.state.load(SeqCst);
        OwnedNotified {
            notify: self,
            state: State::Init,
            notify_waiters_calls: get_num_notify_waiters_calls(state),
            waiter: Waiter::new(),
        }
    }
    /// 通知第一个等待任务。
    ///
    /// 如果当前有任务正在等待，则通知该任务。否则，会在这个 `Notify` 值中存储一个 permit，
    /// 而**下一次** [`notified().await`] 调用会立即完成，并消费本次 `notify_one()` 调用提供的 permit。
    ///
    /// `Notify` 最多只能存储一个 permit。连续多次调用 `notify_one` 只会存储一个 permit。
    /// 下一次 `notified().await` 会立即完成，但再下一次会继续等待。
    ///
    /// [`notified().await`]: Notify::notified()
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Notify;
    /// use std::sync::Arc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let notify = Arc::new(Notify::new());
    /// let notify2 = notify.clone();
    ///
    /// tokio::spawn(async move {
    ///     notify2.notified().await;
    ///     println!("received notification");
    /// });
    ///
    /// println!("sending notification");
    /// notify.notify_one();
    /// # }
    /// ```
    // 0.x 旧名称的别名。
    #[cfg_attr(docsrs, doc(alias = "notify"))]
    pub fn notify_one(&self) {
        self.notify_with_strategy(NotifyOneStrategy::Fifo);
    }

    /// 通知最后一个等待任务。
    ///
    /// 该函数的行为类似 `notify_one`。唯一差异是它会唤醒最近加入的 waiter，
    /// 而不是最早加入的 waiter。
    ///
    /// 更多信息和示例见 [`notify_one()`] 文档。
    ///
    /// [`notify_one()`]: Notify::notify_one
    pub fn notify_last(&self) {
        self.notify_with_strategy(NotifyOneStrategy::Lifo);
    }

    fn notify_with_strategy(&self, strategy: NotifyOneStrategy) {
        // 快路径：如果没有等待队列，则把单个 permit 存在 `state` 中。
        let mut curr = self.state.load(SeqCst);

        // 如果状态是 `EMPTY`，转换到 `NOTIFIED` 并返回。
        while let EMPTY | NOTIFIED = get_state(curr) {
            // 从 `NOTIFIED` 到 `NOTIFIED` 的 compare-exchange 是有意为之。
            // 该原子操作必须与调用 `notified().await` 的任务建立 happens-before 同步。
            let new = set_state(curr, NOTIFIED);
            let res = self.state.compare_exchange(curr, new, SeqCst, SeqCst);

            match res {
                // 没有 waiter，无需继续处理。
                Ok(_) => return,
                Err(actual) => {
                    curr = actual;
                }
            }
        }

        // 慢路径：存在等待者。进入 `WAITING` 后必须持有 `waiters` 锁才能出队和改状态。
        let mut waiters = self.waiters.lock();

        // 必须在持锁时重新加载状态。只有持有锁时，状态才可以从 WAITING 转出。
        curr = self.state.load(SeqCst);

        if let Some(waker) = notify_locked(&mut waiters, &self.state, curr, strategy) {
            drop(waiters);
            waker.wake();
        }
    }

    /// 通知所有等待任务。
    ///
    /// 如果当前有任务正在等待，则通知该任务。与 `notify_one()` 不同，它不会存储 permit
    /// 供下一次 `notified().await` 调用使用。该方法的目的是通知所有已经注册的 waiter。
    /// 通过调用 `notified()` 获得一个 `Notified` future 实例，即可注册通知。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Notify;
    /// use std::sync::Arc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let notify = Arc::new(Notify::new());
    /// let notify2 = notify.clone();
    ///
    /// let notified1 = notify.notified();
    /// let notified2 = notify.notified();
    ///
    /// let handle = tokio::spawn(async move {
    ///     println!("sending notifications");
    ///     notify2.notify_waiters();
    /// });
    ///
    /// notified1.await;
    /// notified2.await;
    /// println!("received notifications");
    /// # }
    /// ```
    pub fn notify_waiters(&self) {
        self.lock_waiter_list().notify_waiters();
    }

    fn inner_notify_waiters<'a>(
        &'a self,
        curr: usize,
        mut waiters: crate::loom::sync::MutexGuard<'a, LinkedList<Waiter, Waiter>>,
    ) {
        if matches!(get_state(curr), EMPTY | NOTIFIED) {
            // 没有等待任务。这里只需要递增该方法的调用次数。
            atomic_inc_num_notify_waiters_calls(&self.state);
            return;
        }

        // 广播会递增计数并把状态转回 `EMPTY`：
        //
        // - 已入队的等待者会在下面逐个脱链并唤醒。
        // - 尚未入队但已创建的 `Notified` 会通过计数变化完成。
        let new_state = set_state(inc_num_notify_waiters_calls(curr), EMPTY);
        self.state.store(new_state, SeqCst);

        // 对 `GuardedLinkedList` 的安全性来说，guard 节点必须 pin 在内存中，
        // 并且在 guarded list drop 之前不能被 drop。
        let guard = Waiter::new();
        pin!(guard);

        // 把全部 waiter 移到临时 guarded list。等待者取消时仍可能尝试从列表里移除自己，
        // 因此这里不能使用普通 `LinkedList`。
        //
        // * 该列表仍由 `waiters` 锁保护。`NotifyWaitersList` 包装器确保修改它时持有锁。
        // * 该包装器会在 drop 时清空列表。安全性的关键是：该函数返回或 panic 后，
        //   不会留下任何指向本地 guard 节点的列表条目。
        let mut list = NotifyWaitersList::new(std::mem::take(&mut *waiters), guard.as_ref(), self);

        let mut wakers = WakeList::new();
        'outer: loop {
            while wakers.can_push() {
                match list.pop_back_locked(&mut waiters) {
                    Some(waiter) => {
                        // Safety: 我们从不创建指向 waiter 的可变引用。
                        let waiter = unsafe { waiter.as_ref() };

                        // Safety: 我们持有锁，因此可以访问 waker。
                        if let Some(waker) =
                            unsafe { waiter.waker.with_mut(|waker| (*waker).take()) }
                        {
                            wakers.push(waker);
                        }

                        // 该 waiter 已脱链，且不会再共享；发布通知。
                        waiter.notification.store_release(Notification::All);
                    }
                    None => {
                        break 'outer;
                    }
                }
            }

            // 先释放锁再唤醒；`WakeList` 满时分批唤醒，剩余节点仍由 `NotifyWaitersList` 兜底清理。
            drop(waiters);

            // 某个 waker 可能 panic，但剩余 waiter 仍会在 `NotifyWaitersList` 析构函数中
            // 从列表脱链。
            wakers.wake_all();

            // 重新获取锁。
            waiters = self.waiters.lock();
        }

        // 通知前先释放锁。
        drop(waiters);

        wakers.wake_all();
    }

    pub(crate) fn lock_waiter_list(&self) -> NotifyGuard<'_> {
        let guarded_waiters = self.waiters.lock();

        // 必须在持锁时加载状态。只有持有锁时，状态才可以从 WAITING 转出。
        let current_state = self.state.load(SeqCst);

        NotifyGuard {
            guarded_notify: self,
            guarded_waiters,
            current_state,
        }
    }
}

impl Default for Notify {
    fn default() -> Notify {
        Notify::new()
    }
}

impl UnwindSafe for Notify {}
impl RefUnwindSafe for Notify {}

fn notify_locked(
    waiters: &mut WaitList,
    state: &AtomicUsize,
    curr: usize,
    strategy: NotifyOneStrategy,
) -> Option<Waker> {
    match get_state(curr) {
        EMPTY | NOTIFIED => {
            let res = state.compare_exchange(curr, set_state(curr, NOTIFIED), SeqCst, SeqCst);

            match res {
                Ok(_) => None,
                Err(actual) => {
                    let actual_state = get_state(actual);
                    assert!(actual_state == EMPTY || actual_state == NOTIFIED);
                    state.store(set_state(actual, NOTIFIED), SeqCst);
                    None
                }
            }
        }
        WAITING => {
            // 此时可以保证状态不会并发变化，因为从 `WAITING` **转出**需要持有锁。
            //
            // 使用可用的出队策略取得一个 pending waiter。
            //
            // `Fifo` 唤醒最早入队的 waiter；`Lifo` 只用于 `notify_last`，显式选择最近入队者。
            let waiter = match strategy {
                NotifyOneStrategy::Fifo => waiters.pop_back().unwrap(),
                NotifyOneStrategy::Lifo => waiters.pop_front().unwrap(),
            };

            // Safety: 我们从不创建指向 waiter 的可变引用。
            let waiter = unsafe { waiter.as_ref() };

            // Safety: 我们持有锁，因此可以访问 waker。
            let waker = unsafe { waiter.waker.with_mut(|waker| (*waker).take()) };

            // 该 waiter 已脱链，且不会再共享；发布通知。
            waiter
                .notification
                .store_release(Notification::One(strategy));

            if waiters.is_empty() {
                // 由于这是列表中的**最后一个** waiter，状态必须转为 `EMPTY`。
                // 从 `WAITING` **转出**需要持有锁，因此一次 `store` 已足够。
                state.store(set_state(curr, EMPTY), SeqCst);
            }
            waker
        }
        _ => unreachable!(),
    }
}

// ===== impl Notified =====

impl Notified<'_> {
    /// 将该 future 添加到可接收 [`notify_one`] 调用 wakeup 的 future 列表中。
    ///
    /// poll 该 future 也会把它添加到列表中，因此只有希望在首次 `poll` 前把 future
    /// 加入列表时才应使用该方法。（事实上，该方法等价于调用 `poll`，只是不会注册 `Waker`。）
    ///
    /// 这不影响通过 [`notify_waiters`] 发送的通知；只要通知发生在 `Notified` 创建之后，
    /// 无论是否调用过 `enable` 或 `poll`，都能收到它。
    ///
    /// 如果 `Notified` 已 ready，该方法返回 true。以下情况会发生这种结果：
    ///
    ///  1. `Notified` 创建之后、调用该方法之前，`notify_waiters` 方法被调用过。
    ///  2. 这是该 future 上首次调用 `enable` 或 `poll`，并且 `Notify` 持有先前
    ///     `notify_one` 调用留下的 permit。此时该调用会消费该 permit。
    ///  3. 该 future 此前已被 enable 或 poll，并且从那以后已被标记为 ready；
    ///     原因可能是从 `Notify` 消费了 permit，也可能是一次 `notify_one` 或
    ///     `notify_waiters` 调用把它从可接收 wakeup 的 future 列表中移除。
    ///
    /// 如果该方法返回 true，之后对同一个 future 的任何 poll 调用都会立即返回 `Poll::Ready`。
    ///
    /// # 示例
    ///
    /// 无界 multi-producer multi-consumer（mpmc）channel。
    ///
    /// `enable` 调用很重要。否则，如果两个 `recv` 调用和两个 `send` 调用并行执行，
    /// 可能发生以下情况：
    ///
    ///  1. 两次 `try_recv` 调用都返回 `None`。
    ///  2. 两个新元素都被加入 vector。
    ///  3. `notify_one` 方法被调用两次，但只向 `Notify` 添加一个 permit。
    ///  4. 两次 `recv` 调用都抵达 `Notified` future。其中一个消费 permit，另一个永久休眠。
    ///
    /// 在 `try_recv` 前调用 `enable`，把 `Notified` future 加入列表后，第三步中的
    /// `notify_one` 调用会从列表中移除 future 并将其标记为 notified，而不是向 `Notify`
    /// 添加 permit。这样可以确保两个 future 都被唤醒。
    ///
    /// ```
    /// use tokio::sync::Notify;
    ///
    /// use std::collections::VecDeque;
    /// use std::sync::Mutex;
    ///
    /// struct Channel<T> {
    ///     messages: Mutex<VecDeque<T>>,
    ///     notify_on_sent: Notify,
    /// }
    ///
    /// impl<T> Channel<T> {
    ///     pub fn send(&self, msg: T) {
    ///         let mut locked_queue = self.messages.lock().unwrap();
    ///         locked_queue.push_back(msg);
    ///         drop(locked_queue);
    ///
    ///         // 向当前正在 `recv` 调用中等待的某个调用发送通知。
    ///         self.notify_on_sent.notify_one();
    ///     }
    ///
    ///     pub fn try_recv(&self) -> Option<T> {
    ///         let mut locked_queue = self.messages.lock().unwrap();
    ///         locked_queue.pop_front()
    ///     }
    ///
    ///     pub async fn recv(&self) -> T {
    ///         let future = self.notify_on_sent.notified();
    ///         tokio::pin!(future);
    ///
    ///         loop {
    ///             // 确保从 `try_recv` 得到 `None` 时不会丢失 wakeup。
    ///             future.as_mut().enable();
    ///
    ///             if let Some(msg) = self.try_recv() {
    ///                 return msg;
    ///             }
    ///
    ///             // 等待一次 `notify_one` 调用。
    ///             //
    ///             // 这里使用 `.as_mut()` 避免消费 future，从而可以在下面调用 `Pin::set`。
    ///             future.as_mut().await;
    ///
    ///             // 重置 future，以防另一次 `try_recv` 调用先于当前调用取得了消息。
    ///             future.set(self.notify_on_sent.notified());
    ///         }
    ///     }
    /// }
    /// ```
    ///
    /// [`notify_one`]: Notify::notify_one()
    /// [`notify_waiters`]: Notify::notify_waiters()
    pub fn enable(self: Pin<&mut Self>) -> bool {
        self.poll_notified(None).is_ready()
    }

    fn project(self: Pin<&mut Self>) -> NotifiedProject<'_> {
        unsafe {
            // Safety: `notify`、`state` 和 `notify_waiters_calls` 都是 `Unpin`。

            is_unpin::<&Notify>();
            is_unpin::<State>();
            is_unpin::<usize>();

            let me = self.get_unchecked_mut();
            NotifiedProject {
                notify: me.notify,
                state: &mut me.state,
                notify_waiters_calls: &me.notify_waiters_calls,
                waiter: &me.waiter,
            }
        }
    }

    fn poll_notified(self: Pin<&mut Self>, waker: Option<&Waker>) -> Poll<()> {
        self.project().poll_notified(waker)
    }
}

impl Future for Notified<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.poll_notified(Some(cx.waker()))
    }
}

impl Drop for Notified<'_> {
    fn drop(&mut self) {
        // Safety: 该类型只有在 pinned 后才会转换到 "Waiting" 状态。
        unsafe { Pin::new_unchecked(self) }
            .project()
            .drop_notified();
    }
}

// ===== impl OwnedNotified =====

impl OwnedNotified {
    /// 将该 future 添加到可接收 [`notify_one`] 调用 wakeup 的 future 列表中。
    ///
    /// 更多细节见 [`Notified::enable`]。
    ///
    /// [`notify_one`]: Notify::notify_one()
    pub fn enable(self: Pin<&mut Self>) -> bool {
        self.poll_notified(None).is_ready()
    }

    /// 这里使用自定义 `project` 实现代替 `pin-project-lite`，因为需要自定义 drop 实现。
    fn project(self: Pin<&mut Self>) -> NotifiedProject<'_> {
        unsafe {
            // Safety: `notify`、`state` 和 `notify_waiters_calls` 都是 `Unpin`。

            is_unpin::<&Notify>();
            is_unpin::<State>();
            is_unpin::<usize>();

            let me = self.get_unchecked_mut();
            NotifiedProject {
                notify: &me.notify,
                state: &mut me.state,
                notify_waiters_calls: &me.notify_waiters_calls,
                waiter: &me.waiter,
            }
        }
    }

    fn poll_notified(self: Pin<&mut Self>, waker: Option<&Waker>) -> Poll<()> {
        self.project().poll_notified(waker)
    }
}

impl Future for OwnedNotified {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.poll_notified(Some(cx.waker()))
    }
}

impl Drop for OwnedNotified {
    fn drop(&mut self) {
        // Safety: 该类型只有在 pinned 后才会转换到 "Waiting" 状态。
        unsafe { Pin::new_unchecked(self) }
            .project()
            .drop_notified();
    }
}

// ===== impl NotifiedProject =====

impl NotifiedProject<'_> {
    fn poll_notified(self, waker: Option<&Waker>) -> Poll<()> {
        let NotifiedProject {
            notify,
            state,
            notify_waiters_calls,
            waiter,
        } = self;

        'outer_loop: loop {
            match *state {
                State::Init => {
                    let curr = notify.state.load(SeqCst);

                    // 尝试取得 `NOTIFIED` 状态前，先检查 `notify_waiters` 是否已被调用。
                    // 如果发生过广播，则由广播唤醒当前 future，把 `notify_one` permit
                    // 留给其他 waiter。
                    if get_num_notify_waiters_calls(curr) != *notify_waiters_calls {
                        *state = State::Done;
                        continue 'outer_loop;
                    }

                    // 乐观尝试取得一个 pending notification。
                    let res = notify.state.compare_exchange(
                        set_state(curr, NOTIFIED),
                        set_state(curr, EMPTY),
                        SeqCst,
                        SeqCst,
                    );

                    if res.is_ok() {
                        // 已取得通知。
                        *state = State::Done;
                        continue 'outer_loop;
                    }

                    // 加锁前 clone waker，因为 clone waker 可能触发任意代码。
                    let waker = waker.cloned();

                    // 获取锁，并尝试转换到 waiting 状态。
                    let mut waiters = notify.waiters.lock();

                    // 在持锁状态下重新加载状态。
                    let mut curr = notify.state.load(SeqCst);

                    // 持锁后再次检查广播计数，覆盖“读取快照之后、入队之前”发生的
                    // `notify_waiters`。这保证广播不会因为 future 尚未 poll 而丢失。
                    if get_num_notify_waiters_calls(curr) != *notify_waiters_calls {
                        *state = State::Done;
                        continue 'outer_loop;
                    }

                    // 将状态转换到 WAITING。
                    loop {
                        match get_state(curr) {
                            EMPTY => {
                                // 转换到 WAITING。
                                let res = notify.state.compare_exchange(
                                    set_state(curr, EMPTY),
                                    set_state(curr, WAITING),
                                    SeqCst,
                                    SeqCst,
                                );

                                if let Err(actual) = res {
                                    assert_eq!(get_state(actual), NOTIFIED);
                                    curr = actual;
                                } else {
                                    break;
                                }
                            }
                            WAITING => break,
                            NOTIFIED => {
                                // 尝试消费通知。
                                let res = notify.state.compare_exchange(
                                    set_state(curr, NOTIFIED),
                                    set_state(curr, EMPTY),
                                    SeqCst,
                                    SeqCst,
                                );

                                match res {
                                    Ok(_) => {
                                        // 已取得通知。
                                        *state = State::Done;
                                        continue 'outer_loop;
                                    }
                                    Err(actual) => {
                                        assert_eq!(get_state(actual), EMPTY);
                                        curr = actual;
                                    }
                                }
                            }
                            _ => unreachable!(),
                        }
                    }

                    let mut old_waker = None;
                    if waker.is_some() {
                        // Safety: 在持锁状态下调用。
                        //
                        // 这里使用 `old_waiter` 并非必要，因为抵达这一行时该字段总是 None。
                        unsafe {
                            old_waker =
                                waiter.waker.with_mut(|v| std::mem::replace(&mut *v, waker));
                        }
                    }

                    // 插入到队列前端；`notify_one` 的 FIFO 策略会从后端取出最早等待者。
                    waiters.push_front(NonNull::from(waiter));

                    *state = State::Waiting;

                    drop(waiters);
                    drop(old_waker);

                    return Poll::Pending;
                }
                State::Waiting => {
                    #[cfg(feature = "taskdump")]
                    if let Some(waker) = waker {
                        let mut ctx = Context::from_waker(waker);
                        std::task::ready!(crate::trace::trace_leaf(&mut ctx));
                    }

                    if waiter.notification.load(Acquire).is_some() {
                        // Safety: waiter 已经脱链，且不会再共享，因此我们对 `waker` 有独占访问权。
                        drop(unsafe { waiter.waker.with_mut(|waker| (*waker).take()) });

                        waiter.notification.clear();
                        *state = State::Done;
                        return Poll::Ready(());
                    }

                    // 当前 waiter 尚未被通知，说明它仍存储在某个 waiter list 中
                    //（由 `notify.waiters` 保护）。要访问 waker 字段，必须先获取锁。

                    let mut old_waker = None;
                    let mut waiters = notify.waiters.lock();

                    // 当前持有锁，且通知也只会在持锁时设置，因此这里可以使用 relaxed；
                    // happens-before 关系通过 mutex 建立。
                    if waiter.notification.load(Relaxed).is_some() {
                        // Safety: waiter 已经脱链，且不会再共享，因此我们对 `waker` 有独占访问权。
                        old_waker = unsafe { waiter.waker.with_mut(|waker| (*waker).take()) };

                        waiter.notification.clear();

                        // 释放锁后再 drop 旧 waker。
                        drop(waiters);
                        drop(old_waker);

                        *state = State::Done;
                        return Poll::Ready(());
                    }

                    // 在持锁状态下加载状态。
                    let curr = notify.state.load(SeqCst);

                    if get_num_notify_waiters_calls(curr) != *notify_waiters_calls {
                        // 把 waiter 加入列表前，我们会在持锁状态下检查这些数字是否不同。
                        // 如果现在不同，说明有一次 `notify_waiters` 调用正在进行，并且该 waiter
                        // 必然包含在 `notify_waiters` 使用的 guarded list 中。可以把该 waiter
                        // 视为已通知并从列表移除，因为它无论如何都会在 `notify_waiters` 调用中被通知。

                        // Safety: 我们持有锁，因此可以修改 waker。
                        old_waker = unsafe { waiter.waker.with_mut(|waker| (*waker).take()) };

                        // Safety: 我们持有锁，因此对列表有独占访问权。
                        // 该列表由 `notify_waiters` 使用，所以它一定是 guarded。
                        unsafe { waiters.remove(NonNull::from(waiter)) };

                        *state = State::Done;
                    } else {
                        // Safety: 我们持有锁，因此可以修改 waker。
                        unsafe {
                            waiter.waker.with_mut(|v| {
                                if let Some(waker) = waker {
                                    let should_update = match &*v {
                                        Some(current_waker) => !current_waker.will_wake(waker),
                                        None => true,
                                    };
                                    if should_update {
                                        old_waker = (*v).replace(waker.clone());
                                    }
                                }
                            });
                        }

                        // 释放锁后再 drop 旧 waker。
                        drop(waiters);
                        drop(old_waker);

                        return Poll::Pending;
                    }

                    // 显式 drop 锁，以标示锁的持有作用域。由于必须持有锁才能安全访问
                    // 未包含在锁内的字段，明确 critical section 的作用域有助于理解。
                    drop(waiters);

                    // 释放锁后再 drop 旧 waker。
                    drop(old_waker);
                }
                State::Done => {
                    #[cfg(feature = "taskdump")]
                    if let Some(waker) = waker {
                        let mut ctx = Context::from_waker(waker);
                        std::task::ready!(crate::trace::trace_leaf(&mut ctx));
                    }
                    return Poll::Ready(());
                }
            }
        }
    }

    fn drop_notified(self) {
        let NotifiedProject {
            notify,
            state,
            waiter,
            ..
        } = self;

        // 这里负责保证安全性。`Notified` 值正在被 drop，因此必须确保 waiter 条目
        // 不再存储在 linked list 中。
        if matches!(*state, State::Waiting) {
            let mut waiters = notify.waiters.lock();
            let mut notify_state = notify.state.load(SeqCst);

            // 我们持有锁，所以该字段不会被 `notify_*` 函数并发访问，可以使用 relaxed ordering。
            let notification = waiter.notification.load(Relaxed);

            // 从列表中移除该条目（如果尚未被移除）。
            //
            // Safety: 我们持有锁，因此对 waiter 可能所在的每个列表都有独占访问权。
            // 如果该节点不在 `waiters` 列表中，则它包含在 `notify_waiters` 使用的 guarded list 中。
            unsafe { waiters.remove(NonNull::from(waiter)) };

            if waiters.is_empty() && get_state(notify_state) == WAITING {
                notify_state = set_state(notify_state, EMPTY);
                notify.state.store(notify_state, SeqCst);
            }

            // 检查该节点是否已被通知但尚未接收。此时如果通知由 `notify_one` 触发，
            // 必须将它发送给下一个 waiter。
            if let Some(Notification::One(strategy)) = notification {
                // 取消已经收到 `notify_one` 的 future 时，单个通知不能丢失；
                // 它会按原策略转交给下一个等待者，或在没有等待者时存回 `NOTIFIED` permit。
                if let Some(waker) =
                    notify_locked(&mut waiters, &notify.state, notify_state, strategy)
                {
                    drop(waiters);
                    waker.wake();
                }
            }
        }
    }
}

/// # Safety
///
/// `Waiter` 被强制设为 !Unpin。
///
/// 等待节点在 `Notified`/`OwnedNotified` 被 pin 后地址稳定；所有 intrusive list
/// 访问都需要持有 `Notify::waiters` 锁或处于节点已脱链后的独占阶段。
unsafe impl linked_list::Link for Waiter {
    type Handle = NonNull<Waiter>;
    type Target = Waiter;

    fn as_raw(handle: &NonNull<Waiter>) -> NonNull<Waiter> {
        *handle
    }

    unsafe fn from_raw(ptr: NonNull<Waiter>) -> NonNull<Waiter> {
        ptr
    }

    unsafe fn pointers(target: NonNull<Waiter>) -> NonNull<linked_list::Pointers<Waiter>> {
        unsafe { Waiter::addr_of_pointers(target) }
    }
}

fn is_unpin<T: Unpin>() {}

/// 对 `Notify` 内部 waiter list 提供独占访问的 guard。
///
/// 持有该 guard 期间，`Notify` 实例的 waiter list 会保持锁定。
pub(crate) struct NotifyGuard<'a> {
    /// 被保护的 `Notify`，用于在持锁状态下执行广播。
    guarded_notify: &'a Notify,
    /// `Notify::waiters` 的锁守卫；持有期间允许修改 waiter list 与 `WAITING` 状态。
    guarded_waiters: crate::loom::sync::MutexGuard<'a, WaitList>,
    /// 加锁后读取到的 `state`，作为本次 `notify_waiters` 的一致性快照。
    current_state: usize,
}

impl NotifyGuard<'_> {
    pub(crate) fn notify_waiters(self) {
        self.guarded_notify
            .inner_notify_waiters(self.current_state, self.guarded_waiters);
    }
}
