//! 多生产者、多消费者广播队列。每个发送的值都会被所有消费者看见。
//!
//! [`Sender`] 用于向**所有**已连接的 [`Receiver`] 广播值。[`Sender`] 句柄可以克隆，
//! 因而允许并发发送和接收。只要 `T` 是 `Send`，[`Sender`] 和 [`Receiver`] 也都是
//! `Send` 与 `Sync`。
//!
//! 发送一个值时，**所有** [`Receiver`] 句柄都会收到通知并可接收该值。
//! 该值在通道内部只存储一次，并按需为每个 receiver 克隆。
//! 一旦所有 receiver 都已经收到该值的克隆，该值就会从通道中释放。
//!
//! 调用 [`channel`] 可以创建通道，并指定通道在任意时刻最多可保留的消息数量。
//!
//! 调用 [`Sender::subscribe`] 可以创建新的 [`Receiver`] 句柄。
//! 返回的 [`Receiver`] 只会接收 `subscribe` 调用**之后**发送的值。
//!
//! 该通道也适合单生产者、多消费者场景：一个 sender 向多个 receiver 广播值。
//!
//! ## 滞后
//!
//! 由于已发送消息必须保留到**所有** [`Receiver`] 句柄都收到克隆为止，
//! broadcast 通道容易遇到“慢 receiver”问题。此时，除了某一个 receiver 之外，
//! 其它 receiver 都能按发送速率接收值；因为那个 receiver 停滞，通道会开始填满。
//!
//! 该 broadcast 通道实现通过为通道可保留的值数量设置硬上限来处理这种情况。
//! 该上限通过参数传给 [`channel`] 函数。
//!
//! 如果通道满载时又发送新值，通道当前持有的最旧值会被释放，从而为新值腾出空间。
//! 任何尚未看见被释放值的 receiver，在下一次调用 [`recv`] 时都会返回
//! [`RecvError::Lagged`]。
//!
//! 一旦返回 [`RecvError::Lagged`]，滞后 receiver 的位置会更新到通道中仍保留的最旧值。
//! 下一次调用 [`recv`] 会返回这个值。
//!
//! 这种行为允许 receiver 检测自己已经滞后到有数据被丢弃。调用者可自行决定如何处理：
//! 中止任务，或容忍消息丢失并继续消费通道。
//!
//! ## 关闭
//!
//! 当**所有** [`Sender`] 句柄都被丢弃后，不能再发送新值。此时通道进入“已关闭”状态。
//! receiver 接收完通道中保留的所有值后，下一次调用 [`recv`] 会返回
//! [`RecvError::Closed`]。
//!
//! 当 [`Receiver`] 句柄被丢弃时，该 receiver 尚未读取的所有消息都会标记为已读。
//! 如果它是某条消息唯一尚未读取的 receiver，该消息会在此时被丢弃。
//!
//! [`Sender`]: crate::sync::broadcast::Sender
//! [`Sender::subscribe`]: crate::sync::broadcast::Sender::subscribe
//! [`Receiver`]: crate::sync::broadcast::Receiver
//! [`channel`]: crate::sync::broadcast::channel
//! [`RecvError::Lagged`]: crate::sync::broadcast::error::RecvError::Lagged
//! [`RecvError::Closed`]: crate::sync::broadcast::error::RecvError::Closed
//! [`recv`]: crate::sync::broadcast::Receiver::recv
//!
//! # 示例
//!
//! 基本用法：
//!
//! ```
//! use tokio::sync::broadcast;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let (tx, mut rx1) = broadcast::channel(16);
//! let mut rx2 = tx.subscribe();
//!
//! tokio::spawn(async move {
//!     assert_eq!(rx1.recv().await.unwrap(), 10);
//!     assert_eq!(rx1.recv().await.unwrap(), 20);
//! });
//!
//! tokio::spawn(async move {
//!     assert_eq!(rx2.recv().await.unwrap(), 10);
//!     assert_eq!(rx2.recv().await.unwrap(), 20);
//! });
//!
//! tx.send(10).unwrap();
//! tx.send(20).unwrap();
//! # }
//! ```
//!
//! 处理滞后：
//!
//! ```
//! use tokio::sync::broadcast;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let (tx, mut rx) = broadcast::channel(2);
//!
//! tx.send(10).unwrap();
//! tx.send(20).unwrap();
//! tx.send(30).unwrap();
//!
//! // receiver 已经滞后。
//! assert!(rx.recv().await.is_err());
//!
//! // 此时可以中止，也可以接受消息丢失并继续。
//!
//! assert_eq!(20, rx.recv().await.unwrap());
//! assert_eq!(30, rx.recv().await.unwrap());
//! # }
//! ```

use crate::loom::cell::UnsafeCell;
use crate::loom::sync::atomic::{AtomicBool, AtomicUsize};
use crate::loom::sync::{Arc, Mutex, MutexGuard};
use crate::task::coop::cooperative;
use crate::util::linked_list::{self, GuardedLinkedList, LinkedList};
use crate::util::WakeList;

use std::fmt;
use std::future::Future;
use std::marker::PhantomPinned;
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release, SeqCst};
use std::task::{ready, Context, Poll, Waker};

/// [`broadcast`] 通道的发送半边。
///
/// 可以从多个线程使用。消息可通过 [`send`][Sender::send] 发送。
///
/// # 示例
///
/// ```
/// use tokio::sync::broadcast;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (tx, mut rx1) = broadcast::channel(16);
/// let mut rx2 = tx.subscribe();
///
/// tokio::spawn(async move {
///     assert_eq!(rx1.recv().await.unwrap(), 10);
///     assert_eq!(rx1.recv().await.unwrap(), 20);
/// });
///
/// tokio::spawn(async move {
///     assert_eq!(rx2.recv().await.unwrap(), 10);
///     assert_eq!(rx2.recv().await.unwrap(), 20);
/// });
///
/// tx.send(10).unwrap();
/// tx.send(20).unwrap();
/// # }
/// ```
///
/// [`broadcast`]: crate::sync::broadcast
pub struct Sender<T> {
    shared: Arc<Shared<T>>,
}

/// 不会阻止通道关闭的 sender。
///
/// 如果某个通道的所有 [`Sender`] 实例都已丢弃，只剩 `WeakSender` 实例，
/// 该通道会关闭。
///
/// 如需发送消息，必须先用 [`WeakSender::upgrade`] 将 `WeakSender` 升级。
/// 该方法返回 `Option<Sender>`：如果所有 `Sender` 都已丢弃，则返回 `None`；
/// 否则返回一个 `Sender`。
///
/// [`Sender`]: Sender
/// [`WeakSender::upgrade`]: WeakSender::upgrade
///
/// # 示例
///
/// ```
/// use tokio::sync::broadcast::channel;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (tx, _rx) = channel::<i32>(15);
/// let tx_weak = tx.downgrade();
///
/// // `tx` 仍然存在，因此升级会成功。
/// assert!(tx_weak.upgrade().is_some());
///
/// // 如果丢弃 `tx`，升级就会失败。
/// drop(tx);
/// assert!(tx_weak.clone().upgrade().is_none());
/// # }
/// ```
pub struct WeakSender<T> {
    shared: Arc<Shared<T>>,
}

/// [`broadcast`] 通道的接收半边。
///
/// 不得并发使用。消息可通过 [`recv`][Receiver::recv] 获取。
///
/// 如需将此 receiver 转换为 `Stream`，可以使用 [`BroadcastStream`] 包装器。
///
/// [`BroadcastStream`]: https://docs.rs/tokio-stream/0.1/tokio_stream/wrappers/struct.BroadcastStream.html
///
/// # 示例
///
/// ```
/// use tokio::sync::broadcast;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (tx, mut rx1) = broadcast::channel(16);
/// let mut rx2 = tx.subscribe();
///
/// tokio::spawn(async move {
///     assert_eq!(rx1.recv().await.unwrap(), 10);
///     assert_eq!(rx1.recv().await.unwrap(), 20);
/// });
///
/// tokio::spawn(async move {
///     assert_eq!(rx2.recv().await.unwrap(), 10);
///     assert_eq!(rx2.recv().await.unwrap(), 20);
/// });
///
/// tx.send(10).unwrap();
/// tx.send(20).unwrap();
/// # }
/// ```
///
/// [`broadcast`]: crate::sync::broadcast
pub struct Receiver<T> {
    /// 所有 receiver 和 sender 共享的状态。
    shared: Arc<Shared<T>>,

    /// 下一次读取的位置。
    next: u64,
}

pub mod error {
    //! broadcast 错误类型。

    use std::fmt;

    /// [`Sender`] 上的 [`send`] 函数返回的错误。
    ///
    /// **发送**操作只有在没有活跃 receiver 时才会失败，这表示该消息永远无法被接收。
    /// 错误会把正在发送的消息作为载荷返回，以便调用者恢复它。
    ///
    /// [`send`]: crate::sync::broadcast::Sender::send
    /// [`Sender`]: crate::sync::broadcast::Sender
    #[derive(Debug)]
    pub struct SendError<T>(pub T);

    impl<T> fmt::Display for SendError<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "channel closed")
        }
    }

    impl<T: fmt::Debug> std::error::Error for SendError<T> {}

    /// [`Receiver`] 上的 [`recv`] 函数返回的错误。
    ///
    /// [`recv`]: crate::sync::broadcast::Receiver::recv
    /// [`Receiver`]: crate::sync::broadcast::Receiver
    #[derive(Debug, PartialEq, Eq, Clone)]
    pub enum RecvError {
        /// 已经没有活跃 sender，表示之后永远不会再发送消息。
        Closed,

        /// receiver 滞后太多。再次尝试接收会返回通道中仍保留的最旧消息。
        ///
        /// 包含跳过的消息数量。
        Lagged(u64),
    }

    impl fmt::Display for RecvError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                RecvError::Closed => write!(f, "channel closed"),
                RecvError::Lagged(amt) => write!(f, "channel lagged by {amt}"),
            }
        }
    }

    impl std::error::Error for RecvError {}

    /// [`Receiver`] 上的 [`try_recv`] 函数返回的错误。
    ///
    /// [`try_recv`]: crate::sync::broadcast::Receiver::try_recv
    /// [`Receiver`]: crate::sync::broadcast::Receiver
    #[derive(Debug, PartialEq, Eq, Clone)]
    pub enum TryRecvError {
        /// 通道当前为空。仍有活跃的 [`Sender`] 句柄，因此之后仍可能有数据可用。
        ///
        /// [`Sender`]: crate::sync::broadcast::Sender
        Empty,

        /// 已经没有活跃 sender，表示之后永远不会再发送消息。
        Closed,

        /// receiver 滞后太多，并已被强制移动到当前窗口。
        /// 再次尝试接收会返回通道中仍保留的最旧消息。
        ///
        /// 包含跳过的消息数量。
        Lagged(u64),
    }

    impl fmt::Display for TryRecvError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                TryRecvError::Empty => write!(f, "channel empty"),
                TryRecvError::Closed => write!(f, "channel closed"),
                TryRecvError::Lagged(amt) => write!(f, "channel lagged by {amt}"),
            }
        }
    }

    impl std::error::Error for TryRecvError {}
}

use self::error::{RecvError, SendError, TryRecvError};

use super::Notify;

/// sender 与 receiver 之间共享的数据。
struct Shared<T> {
    /// 通道中的槽位。
    buffer: Box<[Mutex<Slot<T>>]>,

    /// 将位置映射为索引的掩码。
    mask: usize,

    /// 队列尾部，同时包含 receiver 等待链表。
    tail: Mutex<Tail>,

    /// 存活的 `Sender` 句柄数量。
    num_tx: AtomicUsize,

    /// 存活的 weak sender 句柄数量。
    num_weak_tx: AtomicUsize,

    /// 最后一个已订阅 [`Receiver`] 丢弃时发出通知。
    notify_last_rx_drop: Notify,
}

/// 下一个写入值的位置，以及 receiver 等待状态。
struct Tail {
    /// 下一次写入的位置。
    pos: u64,

    /// 活跃 receiver 数量。
    rx_cnt: usize,

    /// 通道是否已关闭。
    closed: bool,

    /// 正在等待值的 receiver。
    waiters: LinkedList<Waiter, <Waiter as linked_list::Link>::Target>,
}

/// 缓冲区中的槽位。
struct Slot<T> {
    /// 预计仍需看见此值的 receiver 数量。
    ///
    /// 当该计数降为零时，值会被释放。
    ///
    /// 这里使用原子值，因为持有槽位读锁时该计数仍可能被并发修改。
    rem: AtomicUsize,

    /// 唯一标识槽位中保存的那次 `send`。
    pos: u64,

    /// 正在广播的值。
    ///
    /// `send` 在持有写锁时设置该值。reader 丢弃时递减 `rem`；
    /// 当 `rem` 降为零时，该值被丢弃。
    val: Option<T>,
}

/// 等待队列中的条目。
struct Waiter {
    /// 是否已经入队。
    queued: AtomicBool,

    /// 正在等待 broadcast 通道的任务。
    waker: Option<Waker>,

    /// 侵入式链表指针。
    pointers: linked_list::Pointers<Waiter>,

    /// 该节点不应为 `Unpin`。
    _p: PhantomPinned,
}

impl Waiter {
    fn new() -> Self {
        Self {
            queued: AtomicBool::new(false),
            waker: None,
            pointers: linked_list::Pointers::new(),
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

struct RecvGuard<'a, T> {
    slot: MutexGuard<'a, Slot<T>>,
}

/// 接收值的 future。
struct Recv<'a, T> {
    /// 正在等待的 receiver。
    receiver: &'a mut Receiver<T>,

    /// 等待者 `LinkedList` 中的条目。
    waiter: WaiterCell,
}

// 围绕 `UnsafeCell` 的包装类型，用于把 `Send` / `Sync` 的 unsafe impl 与 `Recv` 隔离。
struct WaiterCell(UnsafeCell<Waiter>);

unsafe impl Send for WaiterCell {}
unsafe impl Sync for WaiterCell {}

/// 最大 receiver 数量，预留部分空间给锁内部使用。
const MAX_RECEIVERS: usize = usize::MAX >> 2;

/// 创建有界、多生产者、多消费者通道，每个发送值都会广播给所有活跃 receiver。
///
/// **注意：** 实际容量可能大于传入的 `capacity`。
///
/// [`Sender`] 上发送的所有数据，都会按发送顺序对每个活跃 [`Receiver`] 可用。
///
/// `Sender` 可以克隆，从进程中的多个位置向同一个通道 `send`，
/// 也可以放在 `Arc` 中并发使用。新的 `Receiver` 句柄通过调用
/// [`Sender::subscribe`] 创建。
///
/// 如果所有 [`Receiver`] 句柄都被丢弃，`send` 方法会返回 [`SendError`]。
/// 类似地，如果所有 [`Sender`] 句柄都被丢弃，[`recv`] 方法会返回 [`RecvError`]。
///
/// [`Sender`]: crate::sync::broadcast::Sender
/// [`Sender::subscribe`]: crate::sync::broadcast::Sender::subscribe
/// [`Receiver`]: crate::sync::broadcast::Receiver
/// [`recv`]: crate::sync::broadcast::Receiver::recv
/// [`SendError`]: crate::sync::broadcast::error::SendError
/// [`RecvError`]: crate::sync::broadcast::error::RecvError
///
/// # 示例
///
/// ```
/// use tokio::sync::broadcast;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (tx, mut rx1) = broadcast::channel(16);
/// let mut rx2 = tx.subscribe();
///
/// tokio::spawn(async move {
///     assert_eq!(rx1.recv().await.unwrap(), 10);
///     assert_eq!(rx1.recv().await.unwrap(), 20);
/// });
///
/// tokio::spawn(async move {
///     assert_eq!(rx2.recv().await.unwrap(), 10);
///     assert_eq!(rx2.recv().await.unwrap(), 20);
/// });
///
/// tx.send(10).unwrap();
/// tx.send(20).unwrap();
/// # }
/// ```
///
/// # 触发 panic 的条件
///
/// 如果 `capacity` 等于 `0`，本函数会 panic。
///
/// 本函数会为 `capacity` 条消息预先分配空间。分配失败可能导致 panic，或触发
/// [分配错误](std::alloc::handle_alloc_error)。
#[track_caller]
pub fn channel<T: Clone>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    // SAFETY: 下面会额外创建一个 receiver，因此总 receiver 数量为 1。
    let tx = unsafe { Sender::new_with_receiver_count(1, capacity) };
    let rx = Receiver {
        shared: tx.shared.clone(),
        next: 0,
    };
    (tx, rx)
}

impl<T> Sender<T> {
    /// 创建 [`broadcast`] 通道的发送半边。
    ///
    /// 该方法的更多信息请参见 [`broadcast::channel`] 文档。
    ///
    /// [`broadcast`]: crate::sync::broadcast
    /// [`broadcast::channel`]: crate::sync::broadcast::channel
    #[track_caller]
    pub fn new(capacity: usize) -> Self {
        // SAFETY: 这里不会创建额外 receiver，因此 receiver 数量为 0。
        unsafe { Self::new_with_receiver_count(0, capacity) }
    }

    /// 创建 [`broadcast`](self) 通道的发送半边，并提供 receiver 数量。
    ///
    /// 调用该函数时的错误语义请参见 [`broadcast::channel`](self::channel) 文档。
    ///
    /// # Safety
    ///
    /// 调用方必须确保在使用通道功能前，此 `Sender` 的 receiver 数量是正确的。
    /// 该函数本身不会创建 receiver，因此默认数量为零。
    #[track_caller]
    unsafe fn new_with_receiver_count(receiver_count: usize, mut capacity: usize) -> Self {
        assert!(capacity > 0, "broadcast channel capacity cannot be zero");
        assert!(
            capacity <= usize::MAX >> 1,
            "broadcast channel capacity exceeded `usize::MAX / 2`"
        );

        // 向上取整到 2 的幂，便于用掩码定位槽位。
        capacity = capacity.next_power_of_two();

        let mut buffer = Vec::with_capacity(capacity);

        for i in 0..capacity {
            buffer.push(Mutex::new(Slot {
                rem: AtomicUsize::new(0),
                pos: (i as u64).wrapping_sub(capacity as u64),
                val: None,
            }));
        }

        let shared = Arc::new(Shared {
            buffer: buffer.into_boxed_slice(),
            mask: capacity - 1,
            tail: Mutex::new(Tail {
                pos: 0,
                rx_cnt: receiver_count,
                closed: receiver_count == 0,
                waiters: LinkedList::new(),
            }),
            num_tx: AtomicUsize::new(1),
            num_weak_tx: AtomicUsize::new(0),
            notify_last_rx_drop: Notify::new(),
        });

        Sender { shared }
    }

    /// 尝试向所有活跃 [`Receiver`] 句柄发送一个值；如果无法发送，则把值原样返回。
    ///
    /// 至少存在一个活跃 [`Receiver`] 句柄时，发送会成功。
    /// 如果所有关联 [`Receiver`] 句柄都已经丢弃，发送会失败。
    ///
    /// # 返回值
    ///
    /// 成功时返回已订阅 [`Receiver`] 句柄数量。这不表示一定会有这些数量的 receiver
    /// 看见消息，因为 receiver 可能在接收消息前丢弃或滞后（参见[滞后](self#lagging)）。
    ///
    /// # 注意
    ///
    /// 返回 `Ok` **不**表示已发送值一定会被所有或任一活跃 [`Receiver`] 句柄观察到。
    /// [`Receiver`] 句柄可能在接收该消息前被丢弃。
    ///
    /// 返回 `Err` **不**表示未来的 `send` 调用也会失败。
    /// 调用 [`subscribe`] 仍可创建新的 [`Receiver`] 句柄。
    ///
    /// [`Receiver`]: crate::sync::broadcast::Receiver
    /// [`subscribe`]: crate::sync::broadcast::Sender::subscribe
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::broadcast;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx1) = broadcast::channel(16);
    /// let mut rx2 = tx.subscribe();
    ///
    /// tokio::spawn(async move {
    ///     assert_eq!(rx1.recv().await.unwrap(), 10);
    ///     assert_eq!(rx1.recv().await.unwrap(), 20);
    /// });
    ///
    /// tokio::spawn(async move {
    ///     assert_eq!(rx2.recv().await.unwrap(), 10);
    ///     assert_eq!(rx2.recv().await.unwrap(), 20);
    /// });
    ///
    /// tx.send(10).unwrap();
    /// tx.send(20).unwrap();
    /// # }
    /// ```
    pub fn send(&self, value: T) -> Result<usize, SendError<T>> {
        let mut tail = self.shared.tail.lock();

        if tail.rx_cnt == 0 {
            return Err(SendError(value));
        }

        // 即将写入的位置。
        let pos = tail.pos;
        let rem = tail.rx_cnt;
        let idx = (pos & self.shared.mask as u64) as usize;

        // 更新尾部位置。
        tail.pos = tail.pos.wrapping_add(1);

        // 获取目标槽位。
        let mut slot = self.shared.buffer[idx].lock();

        // 记录该槽位对应的发送位置。
        slot.pos = pos;

        // 设置仍需读取该值的 receiver 数量。
        slot.rem.with_mut(|v| *v = rem);

        // 写入值。
        slot.val = Some(value);

        // 通知 receiver 前先释放槽位锁。
        drop(slot);

        // 通知并释放互斥锁。这里必须发生在槽位锁释放之后，
        // 否则写锁位可能在其它线程仍处于临界区时被清除。
        self.shared.notify_rx(tail);

        Ok(rem)
    }

    /// 创建新的 [`Receiver`] 句柄，它会接收本次 `subscribe` 调用**之后**发送的值。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::broadcast;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, _rx) = broadcast::channel(16);
    ///
    /// // 不会被新 receiver 看见。
    /// tx.send(10).unwrap();
    ///
    /// let mut rx = tx.subscribe();
    ///
    /// tx.send(20).unwrap();
    ///
    /// let value = rx.recv().await.unwrap();
    /// assert_eq!(20, value);
    /// # }
    /// ```
    pub fn subscribe(&self) -> Receiver<T> {
        let shared = self.shared.clone();
        new_receiver(shared)
    }

    /// 将 `Sender` 转换为不参与 RAII 关闭语义的 [`WeakSender`]。
    ///
    /// 换句话说，如果通道的所有 `Sender` 实例都已丢弃，只剩 [`WeakSender`] 实例，
    /// 通道会被关闭。
    #[must_use = "Downgrade creates a WeakSender without destroying the original non-weak sender."]
    pub fn downgrade(&self) -> WeakSender<T> {
        self.shared.num_weak_tx.fetch_add(1, Relaxed);
        WeakSender {
            shared: self.shared.clone(),
        }
    }

    /// 返回已入队的值数量。
    ///
    /// 一个值会保持入队状态，直到发送时存活的所有 receiver 都已经看见它，
    /// 或后续发送超过队列容量时将其逐出。
    ///
    /// # 注意
    ///
    /// 与 [`Receiver::len`] 不同，该方法只报告仍在队列中的值，
    /// 不包含那些尚未被所有 receiver 看见就已经被逐出的值。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::broadcast;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx1) = broadcast::channel(16);
    /// let mut rx2 = tx.subscribe();
    ///
    /// tx.send(10).unwrap();
    /// tx.send(20).unwrap();
    /// tx.send(30).unwrap();
    ///
    /// assert_eq!(tx.len(), 3);
    ///
    /// rx1.recv().await.unwrap();
    ///
    /// // rx2 尚未看见第一个值，因此 len 仍为 3。
    /// assert_eq!(tx.len(), 3);
    ///
    /// rx2.recv().await.unwrap();
    ///
    /// assert_eq!(tx.len(), 2);
    /// # }
    /// ```
    pub fn len(&self) -> usize {
        let tail = self.shared.tail.lock();

        let base_idx = (tail.pos & self.shared.mask as u64) as usize;
        let mut low = 0;
        let mut high = self.shared.buffer.len();
        while low < high {
            let mid = low + (high - low) / 2;
            let idx = base_idx.wrapping_add(mid) & self.shared.mask;
            if self.shared.buffer[idx].lock().rem.load(SeqCst) == 0 {
                low = mid + 1;
            } else {
                high = mid;
            }
        }

        self.shared.buffer.len() - low
    }

    /// 如果没有已入队的值，则返回 true。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::broadcast;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx1) = broadcast::channel(16);
    /// let mut rx2 = tx.subscribe();
    ///
    /// assert!(tx.is_empty());
    ///
    /// tx.send(10).unwrap();
    ///
    /// assert!(!tx.is_empty());
    ///
    /// rx1.recv().await.unwrap();
    ///
    /// // rx2 尚未看见该值，因此队列仍非空。
    /// assert!(!tx.is_empty());
    ///
    /// rx2.recv().await.unwrap();
    ///
    /// assert!(tx.is_empty());
    /// # }
    /// ```
    pub fn is_empty(&self) -> bool {
        let tail = self.shared.tail.lock();

        let idx = (tail.pos.wrapping_sub(1) & self.shared.mask as u64) as usize;
        self.shared.buffer[idx].lock().rem.load(SeqCst) == 0
    }

    /// 返回活跃 receiver 数量。
    ///
    /// 活跃 receiver 是由 [`channel`] 或 [`subscribe`] 返回的 [`Receiver`] 句柄。
    /// 这些句柄会接收此 [`Sender`] 发送的值。
    ///
    /// # 注意
    ///
    /// 不保证已发送消息一定会到达这些数量的 receiver。
    /// 活跃 receiver 可能在丢弃前再也不调用 [`recv`]。
    ///
    /// [`recv`]: crate::sync::broadcast::Receiver::recv
    /// [`Receiver`]: crate::sync::broadcast::Receiver
    /// [`Sender`]: crate::sync::broadcast::Sender
    /// [`subscribe`]: crate::sync::broadcast::Sender::subscribe
    /// [`channel`]: crate::sync::broadcast::channel
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::broadcast;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, _rx1) = broadcast::channel(16);
    ///
    /// assert_eq!(1, tx.receiver_count());
    ///
    /// let mut _rx2 = tx.subscribe();
    ///
    /// assert_eq!(2, tx.receiver_count());
    ///
    /// tx.send(10).unwrap();
    /// # }
    /// ```
    pub fn receiver_count(&self) -> usize {
        let tail = self.shared.tail.lock();
        tail.rx_cnt
    }

    /// 如果两个 sender 属于同一个通道，则返回 `true`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::broadcast;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, _rx) = broadcast::channel::<()>(16);
    /// let tx2 = tx.clone();
    ///
    /// assert!(tx.same_channel(&tx2));
    ///
    /// let (tx3, _rx3) = broadcast::channel::<()>(16);
    ///
    /// assert!(!tx3.same_channel(&tx2));
    /// # }
    /// ```
    pub fn same_channel(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
    }

    /// 当订阅到此 `Sender` 的 [Receiver] 数量变为零时完成的 future。
    ///
    /// # 示例
    ///
    /// ```
    /// use futures::FutureExt;
    /// use tokio::sync::broadcast;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx1) = broadcast::channel::<u32>(16);
    /// let mut rx2 = tx.subscribe();
    ///
    /// let _ = tx.send(10);
    ///
    /// assert_eq!(rx1.recv().await.unwrap(), 10);
    /// drop(rx1);
    /// assert!(tx.closed().now_or_never().is_none());
    ///
    /// assert_eq!(rx2.recv().await.unwrap(), 10);
    /// drop(rx2);
    /// assert!(tx.closed().now_or_never().is_some());
    /// # }
    /// ```
    pub async fn closed(&self) {
        loop {
            let notified = self.shared.notify_last_rx_drop.notified();

            {
                // 确保通道未关闭时锁会在此作用域结束处释放。
                let tail = self.shared.tail.lock();
                if tail.closed {
                    return;
                }
            }

            notified.await;
        }
    }

    fn close_channel(&self) {
        let mut tail = self.shared.tail.lock();
        tail.closed = true;

        self.shared.notify_rx(tail);
    }

    /// 返回 [`Sender`] 句柄数量。
    pub fn strong_count(&self) -> usize {
        self.shared.num_tx.load(Acquire)
    }

    /// 返回 [`WeakSender`] 句柄数量。
    pub fn weak_count(&self) -> usize {
        self.shared.num_weak_tx.load(Acquire)
    }
}

/// 创建从当前尾部开始读取的新 `Receiver`。
fn new_receiver<T>(shared: Arc<Shared<T>>) -> Receiver<T> {
    let mut tail = shared.tail.lock();

    assert!(tail.rx_cnt != MAX_RECEIVERS, "max receivers");

    if tail.rx_cnt == 0 {
        // 如果在两次 poll() 之间添加了新 receiver，可能需要重新打开通道。
        // 注意这里使用 rx_cnt == 0 而不是 is_closed，因为 sender 被丢弃时也会使 is_closed 为真。
        tail.closed = false;
    }

    tail.rx_cnt = tail.rx_cnt.checked_add(1).expect("overflow");
    let next = tail.pos;

    drop(tail);

    Receiver { shared, next }
}

/// `Shared::notify_rx` 使用的列表。
///
/// 它包装一个受保护的链表，并通过 `Shared.tail` 互斥锁限制访问。
/// drop 时还会清空列表。
struct WaitersList<'a, T> {
    list: GuardedLinkedList<Waiter, <Waiter as linked_list::Link>::Target>,
    is_empty: bool,
    shared: &'a Shared<T>,
}

impl<'a, T> Drop for WaitersList<'a, T> {
    fn drop(&mut self) {
        // 如果列表非空，将所有 waiter 从中解除链接。
        // 这里不唤醒 waiter，以避免双重 panic。
        if !self.is_empty {
            let _lock_guard = self.shared.tail.lock();
            while self.list.pop_back().is_some() {}
        }
    }
}

impl<'a, T> WaitersList<'a, T> {
    fn new(
        unguarded_list: LinkedList<Waiter, <Waiter as linked_list::Link>::Target>,
        guard: Pin<&'a Waiter>,
        shared: &'a Shared<T>,
    ) -> Self {
        let guard_ptr = NonNull::from(guard.get_ref());
        let list = unguarded_list.into_guarded(guard_ptr);
        WaitersList {
            list,
            is_empty: false,
            shared,
        }
    }

    /// 从受保护列表中移除最后一个元素。
    ///
    /// 修改该列表需要拥有 `Notify` 中主列表的独占访问权。
    fn pop_back_locked(&mut self, _tail: &mut Tail) -> Option<NonNull<Waiter>> {
        let result = self.list.pop_back();
        if result.is_none() {
            // 记录空列表信息，避免析构时再等待锁。
            self.is_empty = true;
        }
        result
    }
}

impl<T> Shared<T> {
    fn notify_rx<'a, 'b: 'a>(&'b self, mut tail: MutexGuard<'a, Tail>) {
        // 为保证 `GuardedLinkedList` 安全，guard 节点必须固定在内存中，
        // 并且必须等受保护列表先被丢弃后才能丢弃。
        let guard = Waiter::new();
        pin!(guard);

        // 将所有 waiter 移入一个辅助列表。辅助列表底层使用 `GuardedLinkedList`，
        // 使每个 waiter 都能安全地把自己从列表中移除。
        //
        // * 该列表仍由 `waiters` 锁保护。
        //   `NotifyWaitersList` 包装器确保修改它时我们持有锁。
        // * 该包装器会在 drop 时清空列表。为保证安全，在本函数返回或 panic 后，
        //   不能留下任何仍指向本地 guard 节点的列表条目。
        let mut list = WaitersList::new(std::mem::take(&mut tail.waiters), guard.as_ref(), self);

        let mut wakers = WakeList::new();
        'outer: loop {
            while wakers.can_push() {
                match list.pop_back_locked(&mut tail) {
                    Some(waiter) => {
                        unsafe {
                            // Safety: 持有 tail 锁时，访问 `waker` 是安全的。
                            if let Some(waker) = (*waiter.as_ptr()).waker.take() {
                                wakers.push(waker);
                            }

                            // Safety: `queued` 是原子值。
                            let queued = &(*waiter.as_ptr()).queued;
                            // 已持有 tail 锁，因此 `Relaxed` 足够。
                            assert!(queued.load(Relaxed));
                            // 需要 `Release` 与 `Recv::drop` 同步。
                            // 必须在取出 waker **之后**设置该变量，
                            // 否则可能与 `Recv::drop` 发生数据竞争。
                            queued.store(false, Release);
                        }
                    }
                    None => {
                        break 'outer;
                    }
                }
            }

            // 唤醒前释放锁。
            drop(tail);

            // 再次获取锁前可能发生各种变化：有些 waiter 可能自行从列表移除，
            // 也可能加入新的 waiter。这是可以接受的，最坏情况只是多唤醒某些 waiter，
            // 它们随后会再次把自己入队。

            wakers.wake_all();

            // 再次获取锁。
            tail = self.tail.lock();
        }

        // 唤醒前释放锁。
        drop(tail);

        wakers.wake_all();
    }
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Sender<T> {
        let shared = self.shared.clone();
        shared.num_tx.fetch_add(1, Relaxed);

        Sender { shared }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        if 1 == self.shared.num_tx.fetch_sub(1, AcqRel) {
            self.close_channel();
        }
    }
}

impl<T> WeakSender<T> {
    /// 尝试将 `WeakSender` 转换为 [`Sender`]。
    ///
    /// 如果仍有其它 `Sender` 实例存活，且通道此前没有被丢弃，则返回 `Some`；
    /// 否则返回 `None`。
    #[must_use]
    pub fn upgrade(&self) -> Option<Sender<T>> {
        let mut tx_count = self.shared.num_tx.load(Acquire);

        loop {
            if tx_count == 0 {
                // 通道已经关闭，因此这个 WeakSender 无法升级。
                return None;
            }

            match self
                .shared
                .num_tx
                .compare_exchange_weak(tx_count, tx_count + 1, Relaxed, Acquire)
            {
                Ok(_) => {
                    return Some(Sender {
                        shared: self.shared.clone(),
                    })
                }
                Err(prev_count) => tx_count = prev_count,
            }
        }
    }

    /// 返回 [`Sender`] 句柄数量。
    pub fn strong_count(&self) -> usize {
        self.shared.num_tx.load(Acquire)
    }

    /// 返回 [`WeakSender`] 句柄数量。
    pub fn weak_count(&self) -> usize {
        self.shared.num_weak_tx.load(Acquire)
    }
}

impl<T> Clone for WeakSender<T> {
    fn clone(&self) -> WeakSender<T> {
        let shared = self.shared.clone();
        shared.num_weak_tx.fetch_add(1, Relaxed);

        Self { shared }
    }
}

impl<T> Drop for WeakSender<T> {
    fn drop(&mut self) {
        self.shared.num_weak_tx.fetch_sub(1, AcqRel);
    }
}

impl<T> Receiver<T> {
    /// 返回已经发送进通道、但此 [`Receiver`] 尚未接收的消息数量。
    ///
    /// 如果 `len` 返回值大于通道容量向上取整后的 2 的幂，则任何 [`recv`] 调用都会返回
    /// `Err(RecvError::Lagged)`，任何 [`try_recv`] 调用都会返回
    /// `Err(TryRecvError::Lagged)`。例如，通道容量为 10 时，一旦 `len` 返回大于 16 的值，
    /// [`recv`] 就会开始返回 `Err(RecvError::Lagged)`。
    ///
    /// [`Receiver`]: crate::sync::broadcast::Receiver
    /// [`recv`]: crate::sync::broadcast::Receiver::recv
    /// [`try_recv`]: crate::sync::broadcast::Receiver::try_recv
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::broadcast;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx1) = broadcast::channel(16);
    ///
    /// tx.send(10).unwrap();
    /// tx.send(20).unwrap();
    ///
    /// assert_eq!(rx1.len(), 2);
    /// assert_eq!(rx1.recv().await.unwrap(), 10);
    /// assert_eq!(rx1.len(), 1);
    /// assert_eq!(rx1.recv().await.unwrap(), 20);
    /// assert_eq!(rx1.len(), 0);
    /// # }
    /// ```
    pub fn len(&self) -> usize {
        let next_send_pos = self.shared.tail.lock().pos;
        (next_send_pos - self.next) as usize
    }

    /// 如果通道中没有此 [`Receiver`] 尚未接收的消息，则返回 true。
    ///
    /// [`Receiver`]: crate::sync::broadcast::Receiver
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::broadcast;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx1) = broadcast::channel(16);
    ///
    /// assert!(rx1.is_empty());
    ///
    /// tx.send(10).unwrap();
    /// tx.send(20).unwrap();
    ///
    /// assert!(!rx1.is_empty());
    /// assert_eq!(rx1.recv().await.unwrap(), 10);
    /// assert_eq!(rx1.recv().await.unwrap(), 20);
    /// assert!(rx1.is_empty());
    /// # }
    /// ```
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 如果两个 receiver 属于同一个通道，则返回 `true`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::broadcast;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, rx) = broadcast::channel::<()>(16);
    /// let rx2 = tx.subscribe();
    ///
    /// assert!(rx.same_channel(&rx2));
    ///
    /// let (_tx3, rx3) = broadcast::channel::<()>(16);
    ///
    /// assert!(!rx3.same_channel(&rx2));
    /// # }
    /// ```
    pub fn same_channel(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
    }

    /// 如果存在下一个值，则锁定该值所在槽位。
    fn recv_ref(
        &mut self,
        waiter: Option<(&UnsafeCell<Waiter>, &Waker)>,
    ) -> Result<RecvGuard<'_, T>, TryRecvError> {
        let idx = (self.next & self.shared.mask as u64) as usize;

        // 保存下一个待读值的槽位。
        let mut slot = self.shared.buffer[idx].lock();

        if slot.pos != self.next {
            // 尝试获取 `tail` 锁前先释放 `slot` 锁。这是必要的，因为 `send`
            // 会先获取 tail 锁再获取 slot 锁。如果这里反向获取锁，就可能死锁：
            // `recv_ref` 持有 `slot` 锁并尝试获取 `tail` 锁，同时 `send` 持有 `tail`
            // 锁并尝试获取 `slot` 锁。
            drop(slot);

            let mut old_waker = None;

            let mut tail = self.shared.tail.lock();

            // 重新获取槽位锁。
            slot = self.shared.buffer[idx].lock();

            // 确保位置没有变化。在释放读锁到获取 tail 锁之间，
            // 缓冲区极少数情况下可能已经回绕。
            if slot.pos != self.next {
                let next_pos = slot.pos.wrapping_add(self.shared.buffer.len() as u64);

                if next_pos == self.next {
                    // 此时通道对*这个* receiver 来说为空。如果通道已关闭，
                    // 则返回关闭错误；否则注册 waker 并返回空。
                    if tail.closed {
                        return Err(TryRecvError::Closed);
                    }

                    // 保存 waker。
                    if let Some((waiter, waker)) = waiter {
                        // Safety: 调用时已持有锁。
                        unsafe {
                            // 仅在尚未入队时才入队。
                            waiter.with_mut(|ptr| {
                                // 如果没有 waker，或当前存储的 waker 指向**不同**任务，
                                // 则记录当前任务的 waker，用于收到新值时通知它。
                                match (*ptr).waker {
                                    Some(ref w) if w.will_wake(waker) => {}
                                    _ => {
                                        old_waker = (*ptr).waker.replace(waker.clone());
                                    }
                                }

                                // 如果 waiter 尚未入队，则将其入队。
                                // `Relaxed` 内存序足够：我们通过持有的 tail 锁与所有写入者同步。
                                if !(*ptr).queued.load(Relaxed) {
                                    // `Relaxed` 内存序足够：所有 reader 都会通过 tail 锁与该写入同步。
                                    (*ptr).queued.store(true, Relaxed);
                                    tail.waiters.push_front(NonNull::new_unchecked(&mut *ptr));
                                }
                            });
                        }
                    }

                    // 释放锁后再丢弃旧 waker。
                    drop(slot);
                    drop(tail);
                    drop(old_waker);

                    return Err(TryRecvError::Empty);
                }

                // 此时 receiver 已经落后 sender 超过通道容量。
                // receiver 会跳过已丢弃消息，并把内部游标设置到通道当前保存的**最旧**消息，
                // 以尝试追上发送端。
                let next = tail.pos.wrapping_sub(self.shared.buffer.len() as u64);

                let missed = next.wrapping_sub(self.next);

                drop(tail);

                // receiver 较慢，但还没有错过值。
                if missed == 0 {
                    self.next = self.next.wrapping_add(1);

                    return Ok(RecvGuard { slot });
                }

                self.next = next;

                return Err(TryRecvError::Lagged(missed));
            }
        }

        self.next = self.next.wrapping_add(1);

        Ok(RecvGuard { slot })
    }

    /// 返回 [`Sender`] 句柄数量。
    pub fn sender_strong_count(&self) -> usize {
        self.shared.num_tx.load(Acquire)
    }

    /// 返回 [`WeakSender`] 句柄数量。
    pub fn sender_weak_count(&self) -> usize {
        self.shared.num_weak_tx.load(Acquire)
    }

    /// 检查通道是否已经关闭。
    ///
    /// 如果通道已经关闭，本方法返回 `true`。当所有 [`Sender`] 都已丢弃时，通道会关闭。
    ///
    /// [`Sender`]: crate::sync::broadcast::Sender
    ///
    /// # 示例
    /// ```
    /// use tokio::sync::broadcast;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, rx) = broadcast::channel::<()>(10);
    /// assert!(!rx.is_closed());
    ///
    /// drop(tx);
    ///
    /// assert!(rx.is_closed());
    /// # }
    /// ```
    pub fn is_closed(&self) -> bool {
        // 没有活跃强 sender 时，通道视为关闭。
        self.shared.num_tx.load(Acquire) == 0
    }
}

impl<T: Clone> Receiver<T> {
    /// 从当前尾部元素开始重新订阅通道。
    ///
    /// 此 [`Receiver`] 句柄会接收重新订阅**之后**发送的所有值的克隆。
    /// 它不会包含当前 receiver 队列中已有的元素。请看下面的示例。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::broadcast;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = broadcast::channel(2);
    ///
    /// tx.send(1).unwrap();
    /// let mut rx2 = rx.resubscribe();
    /// tx.send(2).unwrap();
    ///
    /// assert_eq!(rx2.recv().await.unwrap(), 2);
    /// assert_eq!(rx.recv().await.unwrap(), 1);
    /// # }
    /// ```
    pub fn resubscribe(&self) -> Self {
        let shared = self.shared.clone();
        new_receiver(shared)
    }
    /// 接收此 receiver 的下一个值。
    ///
    /// 每个 [`Receiver`] 句柄都会接收其订阅**之后**发送的所有值的克隆。
    ///
    /// 当所有 `Sender` 半边都已丢弃时，返回 `Err(RecvError::Closed)`，
    /// 表示该通道上不会再发送更多值。
    ///
    /// 如果 [`Receiver`] 句柄落后，一旦通道填满，新发送的值会覆盖旧值。
    /// 此时调用 [`recv`] 会返回 `Err(RecvError::Lagged)`，并且 [`Receiver`] 的内部游标会更新为
    /// 指向通道仍保留的最旧值。后续再次调用 [`recv`] 会返回该值，
    /// **除非**它随后又被覆盖。
    ///
    /// # 取消安全
    ///
    /// 该方法是取消安全的。如果把 `recv` 作为 [`tokio::select!`](crate::select) 的分支使用，
    /// 而其他分支先完成，则可以保证该通道上没有消息被接收。
    ///
    /// [`Receiver`]: crate::sync::broadcast::Receiver
    /// [`recv`]: crate::sync::broadcast::Receiver::recv
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::broadcast;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx1) = broadcast::channel(16);
    /// let mut rx2 = tx.subscribe();
    ///
    /// tokio::spawn(async move {
    ///     assert_eq!(rx1.recv().await.unwrap(), 10);
    ///     assert_eq!(rx1.recv().await.unwrap(), 20);
    /// });
    ///
    /// tokio::spawn(async move {
    ///     assert_eq!(rx2.recv().await.unwrap(), 10);
    ///     assert_eq!(rx2.recv().await.unwrap(), 20);
    /// });
    ///
    /// tx.send(10).unwrap();
    /// tx.send(20).unwrap();
    /// # }
    /// ```
    ///
    /// 处理滞后：
    ///
    /// ```
    /// use tokio::sync::broadcast;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = broadcast::channel(2);
    ///
    /// tx.send(10).unwrap();
    /// tx.send(20).unwrap();
    /// tx.send(30).unwrap();
    ///
    /// // receiver 已经滞后。
    /// assert!(rx.recv().await.is_err());
    ///
    /// // 此时可以中止，也可以接受消息丢失并继续。
    ///
    /// assert_eq!(20, rx.recv().await.unwrap());
    /// assert_eq!(30, rx.recv().await.unwrap());
    /// # }
    /// ```
    pub async fn recv(&mut self) -> Result<T, RecvError> {
        cooperative(Recv::new(self)).await
    }

    /// 尝试在不等待的情况下返回此 receiver 上的待接收值。
    ///
    /// 这适合在决定 await receiver 前做一种“乐观检查”。
    ///
    /// 与 [`recv`] 相比，本函数有三类失败情况而不是两类：
    /// 通道关闭、缓冲区为空、receiver 滞后。
    ///
    /// 当所有 `Sender` 半边都已丢弃时，返回 `Err(TryRecvError::Closed)`，
    /// 表示该通道上不会再发送更多值。
    ///
    /// 如果 [`Receiver`] 句柄落后，一旦通道填满，新发送的值会覆盖旧值。
    /// 此时调用 [`recv`] 会返回 `Err(TryRecvError::Lagged)`，并且 [`Receiver`] 的内部游标会更新为
    /// 指向通道仍保留的最旧值。后续再次调用 [`try_recv`] 会返回该值，
    /// **除非**它随后又被覆盖。如果没有值可接收，则返回 `Err(TryRecvError::Empty)`。
    ///
    /// [`recv`]: crate::sync::broadcast::Receiver::recv
    /// [`try_recv`]: crate::sync::broadcast::Receiver::try_recv
    /// [`Receiver`]: crate::sync::broadcast::Receiver
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::broadcast;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = broadcast::channel(16);
    ///
    /// assert!(rx.try_recv().is_err());
    ///
    /// tx.send(10).unwrap();
    ///
    /// let value = rx.try_recv().unwrap();
    /// assert_eq!(10, value);
    /// # }
    /// ```
    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        let guard = self.recv_ref(None)?;
        guard.clone_value().ok_or(TryRecvError::Closed)
    }

    /// 用于异步上下文之外的阻塞接收。
    ///
    /// # 触发 panic 的条件
    ///
    /// 如果在异步执行上下文中调用该函数，则会 panic。
    ///
    /// # 示例
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use std::thread;
    /// use tokio::sync::broadcast;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let (tx, mut rx) = broadcast::channel(16);
    ///
    ///     let sync_code = thread::spawn(move || {
    ///         assert_eq!(rx.blocking_recv(), Ok(10));
    ///     });
    ///
    ///     let _ = tx.send(10);
    ///     sync_code.join().unwrap();
    /// }
    /// # }
    /// ```
    pub fn blocking_recv(&mut self) -> Result<T, RecvError> {
        crate::future::block_on(self.recv())
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        let mut tail = self.shared.tail.lock();

        tail.rx_cnt -= 1;
        let until = tail.pos;
        let remaining_rx = tail.rx_cnt;

        if remaining_rx == 0 {
            self.shared.notify_last_rx_drop.notify_waiters();
            tail.closed = true;
        }

        drop(tail);

        while self.next < until {
            match self.recv_ref(None) {
                Ok(_) => {}
                // 通道已经关闭。
                Err(TryRecvError::Closed) => break,
                // 忽略滞后，后续循环会追上。
                Err(TryRecvError::Lagged(..)) => {}
                // 不应为空。
                Err(TryRecvError::Empty) => panic!("unexpected empty broadcast channel"),
            }
        }
    }
}

impl<'a, T> Recv<'a, T> {
    fn new(receiver: &'a mut Receiver<T>) -> Recv<'a, T> {
        Recv {
            receiver,
            waiter: WaiterCell(UnsafeCell::new(Waiter {
                queued: AtomicBool::new(false),
                waker: None,
                pointers: linked_list::Pointers::new(),
                _p: PhantomPinned,
            })),
        }
    }

    /// 这里使用自定义 `project` 实现替代 `pin-project-lite`，因为需要自定义 drop 逻辑。
    fn project(self: Pin<&mut Self>) -> (&mut Receiver<T>, &UnsafeCell<Waiter>) {
        unsafe {
            // Safety: Receiver 是 Unpin。
            is_unpin::<&mut Receiver<T>>();

            let me = self.get_unchecked_mut();
            (me.receiver, &me.waiter.0)
        }
    }
}

impl<'a, T> Future for Recv<'a, T>
where
    T: Clone,
{
    type Output = Result<T, RecvError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<T, RecvError>> {
        ready!(crate::trace::trace_leaf(cx));

        let (receiver, waiter) = self.project();

        let guard = match receiver.recv_ref(Some((waiter, cx.waker()))) {
            Ok(value) => value,
            Err(TryRecvError::Empty) => return Poll::Pending,
            Err(TryRecvError::Lagged(n)) => return Poll::Ready(Err(RecvError::Lagged(n))),
            Err(TryRecvError::Closed) => return Poll::Ready(Err(RecvError::Closed)),
        };

        Poll::Ready(guard.clone_value().ok_or(RecvError::Closed))
    }
}

impl<'a, T> Drop for Recv<'a, T> {
    fn drop(&mut self) {
        // Safety: `waiter.queued` 是原子值。
        // 丢弃对象前，需要使用 Acquire 内存序与 `Shared::notify_rx` 同步。
        let queued = self
            .waiter
            .0
            .with(|ptr| unsafe { (*ptr).queued.load(Acquire) });

        // 如果 waiter 已入队，需要将其从 waiters 列表中解除链接。
        // 如果没有入队，则无需进一步同步，因为 waiter 不在列表中，
        // 也就不会与其它线程共享。
        if queued {
            // 访问 waiter 节点前必须获取 tail 锁，以保证安全。
            let mut tail = self.receiver.shared.tail.lock();

            // Safety: 已持有 tail 锁。
            // 持有 tail 锁时，`Relaxed` 内存序足够。
            let queued = self
                .waiter
                .0
                .with_mut(|ptr| unsafe { (*ptr).queued.load(Relaxed) });

            if queued {
                // 移除节点。
                //
                // Safety: 已持有 tail 锁，并且已经确认等待节点在列表中。
                unsafe {
                    self.waiter.0.with_mut(|ptr| {
                        tail.waiters.remove((&mut *ptr).into());
                    });
                }
            }
        }
    }
}

/// # Safety
///
/// `Waiter` 被强制为 `!Unpin`。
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

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(fmt, "broadcast::Sender")
    }
}

impl<T> fmt::Debug for WeakSender<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(fmt, "broadcast::WeakSender")
    }
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(fmt, "broadcast::Receiver")
    }
}

impl<'a, T> RecvGuard<'a, T> {
    fn clone_value(&self) -> Option<T>
    where
        T: Clone,
    {
        self.slot.val.clone()
    }
}

impl<'a, T> Drop for RecvGuard<'a, T> {
    fn drop(&mut self) {
        // 递减剩余 receiver 计数。
        if 1 == self.slot.rem.fetch_sub(1, SeqCst) {
            self.slot.val = None;
        }
    }
}

fn is_unpin<T: Unpin>() {}

#[cfg(not(loom))]
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receiver_count_on_sender_constructor() {
        let sender = Sender::<i32>::new(16);
        assert_eq!(sender.receiver_count(), 0);

        let rx_1 = sender.subscribe();
        assert_eq!(sender.receiver_count(), 1);

        let rx_2 = rx_1.resubscribe();
        assert_eq!(sender.receiver_count(), 2);

        let rx_3 = sender.subscribe();
        assert_eq!(sender.receiver_count(), 3);

        drop(rx_3);
        drop(rx_1);
        assert_eq!(sender.receiver_count(), 1);

        drop(rx_2);
        assert_eq!(sender.receiver_count(), 0);
    }

    #[cfg(not(loom))]
    #[test]
    fn receiver_count_on_channel_constructor() {
        let (sender, rx) = channel::<i32>(16);
        assert_eq!(sender.receiver_count(), 1);

        let _rx_2 = rx.resubscribe();
        assert_eq!(sender.receiver_count(), 2);
    }
}
