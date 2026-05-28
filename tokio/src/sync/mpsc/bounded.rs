use crate::loom::sync::Arc;
use crate::sync::batch_semaphore::{self as semaphore, TryAcquireError};
use crate::sync::mpsc::chan;
use crate::sync::mpsc::error::{SendError, TryRecvError, TrySendError};

cfg_time! {
    use crate::sync::mpsc::error::SendTimeoutError;
    use crate::time::Duration;
}

use std::fmt;
use std::task::{Context, Poll};

/// 向关联的 `Receiver` 发送值。
///
/// 实例由 [`channel`] 创建。
///
/// 如果需要把 `Sender` 转换为 `Sink`，或在 poll 函数中使用发送端，可使用
/// [`PollSender`] 工具。
///
/// [`PollSender`]: https://docs.rs/tokio-util/latest/tokio_util/sync/struct.PollSender.html
pub struct Sender<T> {
    chan: chan::Tx<T, Semaphore>,
}

/// 不会阻止通道关闭的弱发送端。
///
/// 如果某个通道的所有 [`Sender`] 都已丢弃，只剩 `WeakSender`，该通道会关闭。
///
/// 发送消息前必须先调用 [`WeakSender::upgrade`] 升级为 `Option<Sender>`。如果所有强
/// 发送端都已丢弃，返回 `None`；否则返回新的 `Sender`。
///
/// [`Sender`]: Sender
/// [`WeakSender::upgrade`]: WeakSender::upgrade
///
/// # 示例
///
/// ```
/// use tokio::sync::mpsc::channel;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (tx, _rx) = channel::<i32>(15);
/// let tx_weak = tx.downgrade();
///
/// // `tx` 仍然存在，因此升级成功。
/// assert!(tx_weak.upgrade().is_some());
///
/// // 丢弃最后一个强发送端后，升级失败。
/// drop(tx);
/// assert!(tx_weak.clone().upgrade().is_none());
/// # }
/// ```
pub struct WeakSender<T> {
    chan: Arc<chan::Chan<T, Semaphore>>,
}

/// 发送一个值所需的容量许可。
///
/// [`Sender::reserve()`] 和 [`Sender::try_reserve()`] 会返回 `Permit`。调用方可先预约
/// 容量，再生成要发送的消息，避免等待容量时丢弃已经生成的值。
///
/// [`Sender::reserve()`]: Sender::reserve
/// [`Sender::try_reserve()`]: Sender::try_reserve
pub struct Permit<'a, T> {
    chan: &'a chan::Tx<T, Semaphore>,
}

/// [`Permit`] 的迭代器，用于一次持有通道中的 `n` 个槽位。
///
/// [`Sender::reserve_many()`] 和 [`Sender::try_reserve_many()`] 会返回 `PermitIterator`。
/// 它用于在生成 `n` 条消息前先保证有 `n` 个可用容量。
///
/// [`Sender::reserve_many()`]: Sender::reserve_many
/// [`Sender::try_reserve_many()`]: Sender::try_reserve_many
pub struct PermitIterator<'a, T> {
    chan: &'a chan::Tx<T, Semaphore>,
    n: usize,
}

/// 拥有发送端所有权的单值发送许可。
///
/// 它与 [`Permit`] 语义相同，但会移动发送端，而不是借用发送端。
///
/// [`Sender::reserve_owned()`] 和 [`Sender::try_reserve_owned()`] 会返回 `OwnedPermit`。
/// 它用于在生成消息前先保证通道容量，并允许许可跨 `'static` 边界移动。
///
/// [`Permit`]: Permit
/// [`Sender::reserve_owned()`]: Sender::reserve_owned
/// [`Sender::try_reserve_owned()`]: Sender::try_reserve_owned
pub struct OwnedPermit<T> {
    chan: Option<chan::Tx<T, Semaphore>>,
}

/// 从关联的 `Sender` 接收值。
///
/// 实例由 [`channel`] 创建。
///
/// 可通过 [`ReceiverStream`] 把该接收端转换为 `Stream`。
///
/// [`ReceiverStream`]: https://docs.rs/tokio-stream/0.1/tokio_stream/wrappers/struct.ReceiverStream.html
pub struct Receiver<T> {
    /// 通道接收端。
    chan: chan::Rx<T, Semaphore>,
}

/// 创建带背压的有界 `mpsc` 通道，用于异步任务之间通信。
///
/// 通道最多缓冲 `buffer` 条消息。缓冲区满后，新的发送会等待接收端消费消息。提供的缓冲
/// 容量必须至少为 `1`。
///
/// 通过 `Sender` 发送的所有数据都会按发送顺序在 `Receiver` 上可见。
///
/// `Sender` 可以克隆，从多个位置向同一通道发送；接收端只支持一个 `Receiver`。
///
/// 如果发送时 `Receiver` 已断开，`send` 返回 `SendError`。类似地，如果接收时所有
/// `Sender` 都已断开，`recv` 返回 `None`。
///
/// # 触发 panic 的条件
///
/// 如果缓冲容量为 `0` 或过大，会 panic。当前最大容量为 [`Semaphore::MAX_PERMITS`]。
///
/// [`Semaphore::MAX_PERMITS`]: crate::sync::Semaphore::MAX_PERMITS
///
/// # 示例
///
/// ```rust
/// use tokio::sync::mpsc;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (tx, mut rx) = mpsc::channel(100);
///
/// tokio::spawn(async move {
///     for i in 0..10 {
///         if let Err(_) = tx.send(i).await {
///             println!("receiver dropped");
///             return;
///         }
///     }
/// });
///
/// while let Some(i) = rx.recv().await {
///      println!("got = {}", i);
/// }
/// # }
/// ```
#[track_caller]
pub fn channel<T>(buffer: usize) -> (Sender<T>, Receiver<T>) {
    assert!(buffer > 0, "mpsc bounded channel requires buffer > 0");
    let semaphore = Semaphore {
        semaphore: semaphore::Semaphore::new(buffer),
        bound: buffer,
    };
    let (tx, rx) = chan::channel(semaphore);

    let tx = Sender::new(tx);
    let rx = Receiver::new(rx);

    (tx, rx)
}

/// 有界通道的容量控制结构。
///
/// # 实现说明
///
/// `semaphore` 管理可用 permit；`bound` 保存初始容量，用于判断通道是否已经完全 idle。
#[derive(Debug)]
pub(crate) struct Semaphore {
    pub(crate) semaphore: semaphore::Semaphore,
    pub(crate) bound: usize,
}

impl<T> Receiver<T> {
    pub(crate) fn new(chan: chan::Rx<T, Semaphore>) -> Receiver<T> {
        Receiver { chan }
    }

    /// 接收该接收端的下一个值。
    ///
    /// 如果通道已经关闭，且缓冲区中没有剩余消息，则返回 `None`。这表示该 `Receiver`
    /// 后续不会再收到值。通道会在所有发送端丢弃或调用 [`close`] 后关闭。
    ///
    /// 如果缓冲区为空但通道尚未关闭，该方法会等待，直到新消息发送或通道关闭。注意：
    /// 如果已经调用 [`close`]，但关闭前仍有未释放的 [`Permits`]，则这些 permit 释放前，
    /// `recv` 不认为通道已完全关闭。
    ///
    /// # 取消安全
    ///
    /// 该方法取消安全。如果在 [`tokio::select!`](crate::select) 中把 `recv` 作为一个分支，
    /// 且其它分支先完成，可以保证本通道没有消息被该调用接收。
    ///
    /// [`close`]: Self::close
    /// [`Permits`]: struct@crate::sync::mpsc::Permit
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel(100);
    ///
    /// tokio::spawn(async move {
    ///     tx.send("hello").await.unwrap();
    /// });
    ///
    /// assert_eq!(Some("hello"), rx.recv().await);
    /// assert_eq!(None, rx.recv().await);
    /// # }
    /// ```
    ///
    /// 值会被缓冲：
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel(100);
    ///
    /// tx.send("hello").await.unwrap();
    /// tx.send("world").await.unwrap();
    ///
    /// assert_eq!(Some("hello"), rx.recv().await);
    /// assert_eq!(Some("world"), rx.recv().await);
    /// # }
    /// ```
    pub async fn recv(&mut self) -> Option<T> {
        use std::future::poll_fn;
        poll_fn(|cx| self.chan.recv(cx)).await
    }

    /// 接收多个值并追加到 `buffer`。
    ///
    /// 该方法最多向 `buffer` 追加 `limit` 个值。如果 `limit` 为 `0`，函数立即返回 `0`。
    /// 返回值表示实际追加到 `buffer` 的值数量。
    ///
    /// 当 `limit > 0` 且队列为空但通道尚未关闭时，该方法会等待，直到有消息发送或通道关闭。
    /// 注意：如果已经调用 [`close`]，但关闭前仍有未释放的 [`Permits`]，则这些 permit
    /// 释放前，`recv_many` 不认为通道已完全关闭。
    ///
    /// 对非零 `limit`，只有在通道关闭且队列中没有剩余消息时才会返回 `0`。这表示该
    /// `Receiver` 后续不会再收到值。通道会在所有发送端丢弃或调用 [`close`] 后关闭。
    ///
    /// `buffer` 的容量会按需增长。
    ///
    /// # 取消安全
    ///
    /// 该方法取消安全。如果在 [`tokio::select!`](crate::select) 中把 `recv_many` 作为分支，
    /// 且其它分支先完成，可以保证本通道没有消息被该调用接收。
    ///
    /// [`close`]: Self::close
    /// [`Permits`]: struct@crate::sync::mpsc::Permit
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut buffer: Vec<&str> = Vec::with_capacity(2);
    /// let limit = 2;
    /// let (tx, mut rx) = mpsc::channel(100);
    /// let tx2 = tx.clone();
    /// tx2.send("first").await.unwrap();
    /// tx2.send("second").await.unwrap();
    /// tx2.send("third").await.unwrap();
    ///
    /// // 调用 `recv_many`，最多接收 `limit` 个值。
    /// assert_eq!(2, rx.recv_many(&mut buffer, limit).await);
    /// assert_eq!(vec!["first", "second"], buffer);
    ///
    /// // 如果 `buffer` 已满，下次 `recv_many` 会追加容量。
    /// assert_eq!(1, rx.recv_many(&mut buffer, 1).await);
    ///
    /// tokio::spawn(async move {
    ///     tx.send("fourth").await.unwrap();
    /// });
    ///
    /// // `tx` 已丢弃，但通道尚未关闭，因此 `recv_many` 保证不会返回 `0`。
    /// assert_eq!(1, rx.recv_many(&mut buffer, 1).await);
    /// assert_eq!(vec!["first", "second", "third", "fourth"], buffer);
    ///
    /// // 最后一个发送端丢弃后通道关闭，`recv_many` 返回 `0`，容量不变。
    /// drop(tx2);
    /// assert_eq!(0, rx.recv_many(&mut buffer, limit).await);
    /// assert_eq!(vec!["first", "second", "third", "fourth"], buffer);
    /// # }
    /// ```
    pub async fn recv_many(&mut self, buffer: &mut Vec<T>, limit: usize) -> usize {
        use std::future::poll_fn;
        poll_fn(|cx| self.chan.recv_many(cx, buffer, limit)).await
    }

    /// 尝试为该接收端接收下一个值。
    ///
    /// 如果通道当前为空，但仍有存活的[发送端][senders]或 [permit][permits]，返回
    /// [`Empty`]。
    ///
    /// 如果通道当前为空，且没有存活的[发送端][senders]或 [permit][permits]，返回
    /// [`Disconnected`]。
    ///
    /// 与 [`poll_recv`] 不同，该方法不会伪造 [`Empty`] 错误。
    ///
    /// [`Empty`]: crate::sync::mpsc::error::TryRecvError::Empty
    /// [`Disconnected`]: crate::sync::mpsc::error::TryRecvError::Disconnected
    /// [`poll_recv`]: Self::poll_recv
    /// [senders]: crate::sync::mpsc::Sender
    /// [permits]: crate::sync::mpsc::Permit
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    /// use tokio::sync::mpsc::error::TryRecvError;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel(100);
    ///
    /// tx.send("hello").await.unwrap();
    ///
    /// assert_eq!(Ok("hello"), rx.try_recv());
    /// assert_eq!(Err(TryRecvError::Empty), rx.try_recv());
    ///
    /// tx.send("hello").await.unwrap();
    /// // 丢弃最后一个发送端，关闭通道。
    /// drop(tx);
    ///
    /// assert_eq!(Ok("hello"), rx.try_recv());
    /// assert_eq!(Err(TryRecvError::Disconnected), rx.try_recv());
    /// # }
    /// ```
    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        self.chan.try_recv()
    }

    /// 在异步上下文外调用的阻塞接收。
    ///
    /// 如果通道已经关闭，且缓冲区中没有剩余消息，则返回 `None`。这表示该 `Receiver`
    /// 后续不会再收到值。通道会在所有发送端丢弃或调用 [`close`] 后关闭。
    ///
    /// 如果缓冲区为空但通道尚未关闭，该方法会阻塞当前线程，直到有消息发送或通道关闭。
    ///
    /// 该方法适用于从异步代码发送到同步代码的场景；即使发送端没有使用
    /// [`blocking_send`] 发送消息，也可以正常工作。
    ///
    /// 注意：如果已经调用 [`close`]，但关闭前仍有未释放的 [`Permits`]，则这些 permit
    /// 释放前，`blocking_recv` 不认为通道已完全关闭。
    ///
    /// [`close`]: Self::close
    /// [`Permits`]: struct@crate::sync::mpsc::Permit
    /// [`blocking_send`]: fn@crate::sync::mpsc::Sender::blocking_send
    ///
    /// # 触发 panic 的条件
    ///
    /// 如果在异步执行上下文中调用该函数，会 panic。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use std::thread;
    /// use tokio::runtime::Runtime;
    /// use tokio::sync::mpsc;
    ///
    /// fn main() {
    ///     let (tx, mut rx) = mpsc::channel::<u8>(10);
    ///
    ///     let sync_code = thread::spawn(move || {
    ///         assert_eq!(Some(10), rx.blocking_recv());
    ///     });
    ///
    ///     Runtime::new()
    ///         .unwrap()
    ///         .block_on(async move {
    ///             let _ = tx.send(10).await;
    ///         });
    ///     sync_code.join().unwrap()
    /// }
    /// # }
    /// ```
    #[track_caller]
    #[cfg(feature = "sync")]
    #[cfg_attr(docsrs, doc(alias = "recv_blocking"))]
    pub fn blocking_recv(&mut self) -> Option<T> {
        crate::future::block_on(self.recv())
    }

    /// [`Self::recv_many`] 的阻塞上下文版本。
    ///
    /// 适用条件与 [`Self::blocking_recv`] 相同。
    #[track_caller]
    #[cfg(feature = "sync")]
    #[cfg_attr(docsrs, doc(alias = "recv_many_blocking"))]
    pub fn blocking_recv_many(&mut self, buffer: &mut Vec<T>, limit: usize) -> usize {
        crate::future::block_on(self.recv_many(buffer, limit))
    }

    /// 关闭通道接收半部，但不丢弃接收端。
    ///
    /// 这会阻止后续消息发送，同时允许接收端继续 drain 已缓冲的消息。任何已经存在的
    /// [`Permit`] 仍然可以发送消息。
    ///
    /// 为保证不丢消息，调用 `close()` 后必须持续调用 `recv()`，直到返回 `None`。如果仍有
    /// [`Permit`] 或 [`OwnedPermit`] 未释放，`recv` 不会返回 `None`。
    ///
    /// [`Permit`]: Permit
    /// [`OwnedPermit`]: OwnedPermit
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel(20);
    ///
    /// tokio::spawn(async move {
    ///     let mut i = 0;
    ///     while let Ok(permit) = tx.reserve().await {
    ///         permit.send(i);
    ///         i += 1;
    ///     }
    /// });
    ///
    /// rx.close();
    ///
    /// while let Some(msg) = rx.recv().await {
    ///     println!("got {}", msg);
    /// }
    ///
    /// // 通道已关闭，且没有消息丢失。
    /// # }
    /// ```
    pub fn close(&mut self) {
        self.chan.close();
    }

    /// 检查通道是否已经关闭。
    ///
    /// 当所有 [`Sender`] 都被丢弃，或调用 [`Receiver::close`] 后，通道视为关闭，此时返回
    /// `true`。
    ///
    /// [`Sender`]: crate::sync::mpsc::Sender
    /// [`Receiver::close`]: crate::sync::mpsc::Receiver::close
    ///
    /// # 示例
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (_tx, mut rx) = mpsc::channel::<()>(10);
    /// assert!(!rx.is_closed());
    ///
    /// rx.close();
    ///
    /// assert!(rx.is_closed());
    /// # }
    /// ```
    pub fn is_closed(&self) -> bool {
        self.chan.is_closed()
    }

    /// 检查通道是否为空。
    ///
    /// 通道中没有消息时返回 `true`。
    ///
    /// # 示例
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, rx) = mpsc::channel(10);
    /// assert!(rx.is_empty());
    ///
    /// tx.send(0).await.unwrap();
    /// assert!(!rx.is_empty());
    /// # }
    ///
    /// ```
    pub fn is_empty(&self) -> bool {
        self.chan.is_empty()
    }

    /// 返回通道中的消息数量。
    ///
    /// # 示例
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, rx) = mpsc::channel(10);
    /// assert_eq!(0, rx.len());
    ///
    /// tx.send(0).await.unwrap();
    /// assert_eq!(1, rx.len());
    /// # }
    /// ```
    pub fn len(&self) -> usize {
        self.chan.len()
    }

    /// 返回通道当前可用容量。
    ///
    /// 发送端调用 [`Sender::send`] 发送值或通过 [`Sender::reserve`] 预约容量时，当前容量会
    /// 减少；接收端收到值后，当前容量会增加。这不同于 [`max_capacity`]：后者始终返回
    /// 调用 [`channel`] 时指定的初始缓冲容量。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel::<()>(5);
    ///
    /// assert_eq!(rx.capacity(), 5);
    ///
    /// // 预约一个槽位会让当前容量减少 1。
    /// let permit = tx.reserve().await.unwrap();
    /// assert_eq!(rx.capacity(), 4);
    /// assert_eq!(rx.len(), 0);
    ///
    /// // 发送并接收一个值后，当前容量增加 1。
    /// permit.send(());
    /// assert_eq!(rx.len(), 1);
    /// rx.recv().await.unwrap();
    /// assert_eq!(rx.capacity(), 5);
    ///
    /// // 直接发送消息也会让当前容量减少 1。
    /// tx.send(()).await.unwrap();
    /// assert_eq!(rx.capacity(), 4);
    /// assert_eq!(rx.len(), 1);
    ///
    /// // 接收该消息后，当前容量增加 1。
    /// rx.recv().await.unwrap();
    /// assert_eq!(rx.capacity(), 5);
    /// assert_eq!(rx.len(), 0);
    /// # }
    /// ```
    /// [`capacity`]: Receiver::capacity
    /// [`max_capacity`]: Receiver::max_capacity
    pub fn capacity(&self) -> usize {
        self.chan.semaphore().semaphore.available_permits()
    }

    /// 返回通道的最大缓冲容量。
    ///
    /// 最大容量是调用 [`channel`] 时指定的初始缓冲容量。这不同于 [`capacity`]，后者返回
    /// 当前可用缓冲容量：随着消息发送和接收，[`capacity`] 返回值会上下变化，而
    /// [`max_capacity`] 返回值保持不变。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, rx) = mpsc::channel::<()>(5);
    ///
    /// // 初始状态下，最大容量和当前容量相同。
    /// assert_eq!(rx.max_capacity(), 5);
    /// assert_eq!(rx.capacity(), 5);
    ///
    /// // 预约容量不会改变最大容量。
    /// let permit = tx.reserve().await.unwrap();
    /// assert_eq!(rx.max_capacity(), 5);
    /// // 但会让当前容量减少 1。
    /// assert_eq!(rx.capacity(), 4);
    /// # }
    /// ```
    /// [`capacity`]: Receiver::capacity
    /// [`max_capacity`]: Receiver::max_capacity
    pub fn max_capacity(&self) -> usize {
        self.chan.semaphore().bound
    }

    /// 轮询接收该通道的下一条消息。
    ///
    /// 返回值：
    ///
    /// - `Poll::Pending`：暂无可用消息，但通道尚未关闭，或发生了可重试的伪失败。
    /// - `Poll::Ready(Some(message))`：有消息可接收。
    /// - `Poll::Ready(None)`：通道已关闭，且关闭前发送的所有消息都已接收。
    ///
    /// 返回 `Poll::Pending` 时，传入 `Context` 中的 `Waker` 会在任一发送端发送消息或通道
    /// 关闭时被唤醒。多次调用 `poll_recv` 或 `poll_recv_many` 时，只有最近一次调用传入
    /// 的 `Waker` 会被保留。
    ///
    /// 如果因为伪失败返回 `Poll::Pending`，导致伪失败的状态解决后会唤醒该 `Waker`。
    /// 收到唤醒不保证下一次调用一定成功；它仍可能再次遇到伪失败。
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        self.chan.recv(cx)
    }

    /// 轮询接收多条消息，并追加到给定 `buffer`。
    ///
    /// 返回值：
    ///
    /// - `Poll::Pending`：暂无可用消息，但通道尚未关闭，或发生了可重试的伪失败。
    /// - `Poll::Ready(count)`：`count` 是成功接收并写入 `buffer` 的消息数量，可能小于
    ///   或等于 `limit`。
    /// - `Poll::Ready(0)`：`limit` 为 `0`，或通道已关闭。
    ///
    /// 返回 `Poll::Pending` 时，传入 `Context` 中的 `Waker` 会在任一发送端发送消息或通道
    /// 关闭时被唤醒。多次调用 `poll_recv` 或 `poll_recv_many` 时，只有最近一次调用传入
    /// 的 `Waker` 会被保留。
    ///
    /// 该方法不保证正好接收 `limit` 条消息。只要至少有一条消息可用，它会在给定上限内
    /// 尽可能多地接收。只有通道关闭或 `limit` 为 `0` 时才返回 `0`。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::task::{Context, Poll};
    /// use std::pin::Pin;
    /// use tokio::sync::mpsc;
    /// use futures::Future;
    ///
    /// struct MyReceiverFuture<'a> {
    ///     receiver: mpsc::Receiver<i32>,
    ///     buffer: &'a mut Vec<i32>,
    ///     limit: usize,
    /// }
    ///
    /// impl<'a> Future for MyReceiverFuture<'a> {
    ///     type Output = usize; // 接收到的消息数量
    ///
    ///     fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    ///         let MyReceiverFuture { receiver, buffer, limit } = &mut *self;
    ///
    ///         // 此处 `receiver` 和 `buffer` 是可变引用，`limit` 已复制。
    ///         match receiver.poll_recv_many(cx, *buffer, *limit) {
    ///             Poll::Pending => Poll::Pending,
    ///             Poll::Ready(count) => Poll::Ready(count),
    ///         }
    ///     }
    /// }
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, rx) = mpsc::channel(32);
    /// let mut buffer = Vec::new();
    ///
    /// let my_receiver_future = MyReceiverFuture {
    ///     receiver: rx,
    ///     buffer: &mut buffer,
    ///     limit: 3,
    /// };
    ///
    /// for i in 0..10 {
    ///     tx.send(i).await.unwrap();
    /// }
    ///
    /// let count = my_receiver_future.await;
    /// assert_eq!(count, 3);
    /// assert_eq!(buffer, vec![0,1,2])
    /// # }
    /// ```
    pub fn poll_recv_many(
        &mut self,
        cx: &mut Context<'_>,
        buffer: &mut Vec<T>,
        limit: usize,
    ) -> Poll<usize> {
        self.chan.recv_many(cx, buffer, limit)
    }

    /// 返回 [`Sender`] 句柄数量。
    pub fn sender_strong_count(&self) -> usize {
        self.chan.sender_strong_count()
    }

    /// 返回 [`WeakSender`] 句柄数量。
    pub fn sender_weak_count(&self) -> usize {
        self.chan.sender_weak_count()
    }
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Receiver")
            .field("chan", &self.chan)
            .finish()
    }
}

impl<T> Unpin for Receiver<T> {}

impl<T> Sender<T> {
    pub(crate) fn new(chan: chan::Tx<T, Semaphore>) -> Sender<T> {
        Sender { chan }
    }

    /// 发送一个值，并在容量不足时等待可用槽位。
    ///
    /// 发送成功只表示调用时确认通道另一端尚未断开；发送失败表示对应的接收端已经关闭。
    /// 注意，返回 `Err` 表示该数据一定不会被接收，但返回 `Ok` 不保证数据最终会被接收，
    /// 因为接收端可能在本函数返回 `Ok` 后立刻关闭。
    ///
    /// # 错误
    ///
    /// 如果通道的接收半边已经关闭，即调用了 [`close`] 或 [`Receiver`] 句柄已被丢弃，
    /// 本函数会返回错误。错误中包含传给 `send` 的值。
    ///
    /// [`close`]: Receiver::close
    /// [`Receiver`]: Receiver
    ///
    /// # 取消安全
    ///
    /// 如果将 `send` 作为 [`tokio::select!`](crate::select) 的分支使用，而其他分支先完成，
    /// 则可以保证消息尚未发送。**但是在这种情况下，消息会被丢弃并丢失。**
    ///
    /// 如需避免消息丢失，请先用 [`reserve`](Self::reserve) 预留容量，
    /// 再使用返回的 [`Permit`] 发送消息。
    ///
    /// 该通道使用队列保证 `send` 和 `reserve` 按请求顺序完成。
    /// 取消一次 `send` 会失去它在队列中的位置。
    ///
    /// # 示例
    ///
    /// 在下面的示例中，每次调用 `send` 都会等待前一个已发送的值被接收。
    ///
    /// ```rust
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel(1);
    ///
    /// tokio::spawn(async move {
    ///     for i in 0..10 {
    ///         if let Err(_) = tx.send(i).await {
    ///             println!("receiver dropped");
    ///             return;
    ///         }
    ///     }
    /// });
    ///
    /// while let Some(i) = rx.recv().await {
    ///     println!("got = {}", i);
    /// }
    /// # }
    /// ```
    pub async fn send(&self, value: T) -> Result<(), SendError<T>> {
        match self.reserve().await {
            Ok(permit) => {
                permit.send(value);
                Ok(())
            }
            Err(_) => Err(SendError(value)),
        }
    }

    /// 在接收端被丢弃时完成。
    ///
    /// 这允许生产者在已生产值不再被消费时收到通知，并立即停止后续工作。
    ///
    /// # 取消安全
    ///
    /// 该方法是取消安全的。通道一旦关闭，就会永久保持关闭状态；
    /// 后续所有 `closed` 调用都会立即返回。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx1, rx) = mpsc::channel::<()>(1);
    /// let tx2 = tx1.clone();
    /// let tx3 = tx1.clone();
    /// let tx4 = tx1.clone();
    /// let tx5 = tx1.clone();
    /// tokio::spawn(async move {
    ///     drop(rx);
    /// });
    ///
    /// futures::join!(
    ///     tx1.closed(),
    ///     tx2.closed(),
    ///     tx3.closed(),
    ///     tx4.closed(),
    ///     tx5.closed()
    /// );
    /// println!("Receiver dropped");
    /// # }
    /// ```
    pub async fn closed(&self) {
        self.chan.closed().await;
    }

    /// 尝试通过此 `Sender` 立即发送一条消息。
    ///
    /// 与 [`send`] 不同，如果通道缓冲区已满，或当前没有接收端可接收数据，
    /// 该方法会立即返回。相比 [`send`]，它有两类失败情况：通道断开和缓冲区已满。
    ///
    /// # 错误
    ///
    /// 如果通道容量已经用尽，也就是通道中已经缓冲了 `n` 个值，
    /// 且 `n` 是传给 [`channel`] 的容量参数，则返回错误。
    ///
    /// 如果通道的接收半边已经关闭，即调用了 [`close`] 或 [`Receiver`] 句柄已被丢弃，
    /// 本函数会返回错误。错误中包含传给 `send` 的值。
    ///
    /// [`send`]: Sender::send
    /// [`channel`]: channel
    /// [`close`]: Receiver::close
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// // 创建缓冲区大小为 1 的通道。
    /// let (tx1, mut rx) = mpsc::channel(1);
    /// let tx2 = tx1.clone();
    ///
    /// tokio::spawn(async move {
    ///     tx1.send(1).await.unwrap();
    ///     tx1.send(2).await.unwrap();
    ///     // 任务会等待接收端接收一个值。
    /// });
    ///
    /// tokio::spawn(async move {
    ///     // 如果缓冲区已满，这里会返回错误且不会发送消息。
    ///     let _ = tx2.try_send(3);
    /// });
    ///
    /// let mut msg;
    /// msg = rx.recv().await.unwrap();
    /// println!("message {} received", msg);
    ///
    /// msg = rx.recv().await.unwrap();
    /// println!("message {} received", msg);
    ///
    /// // 第三条消息可能从未发送成功。
    /// match rx.recv().await {
    ///     Some(msg) => println!("message {} received", msg),
    ///     None => println!("the third message was never sent"),
    /// }
    /// # }
    /// ```
    pub fn try_send(&self, message: T) -> Result<(), TrySendError<T>> {
        match self.chan.semaphore().semaphore.try_acquire(1) {
            Ok(()) => {}
            Err(TryAcquireError::Closed) => return Err(TrySendError::Closed(message)),
            Err(TryAcquireError::NoPermits) => return Err(TrySendError::Full(message)),
        }

        // 许可证已经取得，此处只负责把消息写入通道队列。
        self.chan.send(message);
        Ok(())
    }

    /// 发送一个值，并在容量不足时最多等待指定时长。
    ///
    /// 成功和错误条件与 [`send`] 相同，但额外增加一种失败情况：
    /// 指定超时时间已经过去，且仍然没有可用容量。
    ///
    /// [`send`]: Sender::send
    ///
    /// # 错误
    ///
    /// 如果通道的接收半边已经关闭，即调用了 [`close`] 或 [`Receiver`] 已被丢弃，
    /// 本函数会返回错误。错误中包含传给 `send` 的值。
    ///
    /// [`close`]: Receiver::close
    /// [`Receiver`]: Receiver
    ///
    /// # 触发 panic 的条件
    ///
    /// 如果在未[启用时间驱动](crate::runtime::Builder::enable_time)的 Tokio runtime
    /// 上下文之外调用该函数，则会 panic。
    ///
    /// # 示例
    ///
    /// 在下面的示例中，每次调用 `send_timeout` 都会等待前一个已发送的值被接收；
    /// 如果等待超过超时时间，则返回超时错误。
    ///
    /// ```rust
    /// use tokio::sync::mpsc;
    /// use tokio::time::{sleep, Duration};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel(1);
    ///
    /// tokio::spawn(async move {
    ///     for i in 0..10 {
    ///         if let Err(e) = tx.send_timeout(i, Duration::from_millis(100)).await {
    ///             println!("send error: #{:?}", e);
    ///             return;
    ///         }
    ///     }
    /// });
    ///
    /// while let Some(i) = rx.recv().await {
    ///     println!("got = {}", i);
    ///     sleep(Duration::from_millis(200)).await;
    /// }
    /// # }
    /// ```
    #[cfg(feature = "time")]
    #[cfg_attr(docsrs, doc(cfg(feature = "time")))]
    pub async fn send_timeout(
        &self,
        value: T,
        timeout: Duration,
    ) -> Result<(), SendTimeoutError<T>> {
        let permit = match crate::time::timeout(timeout, self.reserve()).await {
            Err(_) => {
                return Err(SendTimeoutError::Timeout(value));
            }
            Ok(Err(_)) => {
                return Err(SendTimeoutError::Closed(value));
            }
            Ok(Ok(permit)) => permit,
        };

        permit.send(value);
        Ok(())
    }

    /// 用于异步上下文之外的阻塞发送。
    ///
    /// 该方法用于从同步代码向异步代码发送消息。即使接收端没有使用 [`blocking_recv`]
    /// 接收消息，它也可以正常工作。
    ///
    /// [`blocking_recv`]: fn@crate::sync::mpsc::Receiver::blocking_recv
    ///
    /// # 触发 panic 的条件
    ///
    /// 如果在异步执行上下文中调用该函数，则会 panic。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use std::thread;
    /// use tokio::runtime::Runtime;
    /// use tokio::sync::mpsc;
    ///
    /// fn main() {
    ///     let (tx, mut rx) = mpsc::channel::<u8>(1);
    ///
    ///     let sync_code = thread::spawn(move || {
    ///         tx.blocking_send(10).unwrap();
    ///     });
    ///
    ///     Runtime::new().unwrap().block_on(async move {
    ///         assert_eq!(Some(10), rx.recv().await);
    ///     });
    ///     sync_code.join().unwrap()
    /// }
    /// # }
    /// ```
    #[track_caller]
    #[cfg(feature = "sync")]
    #[cfg_attr(docsrs, doc(alias = "send_blocking"))]
    pub fn blocking_send(&self, value: T) -> Result<(), SendError<T>> {
        crate::future::block_on(self.send(value))
    }

    /// 检查通道是否已经关闭。
    ///
    /// 当 [`Receiver`] 被丢弃，或调用 [`Receiver::close`] 方法时，通道会进入关闭状态。
    ///
    /// [`Receiver`]: crate::sync::mpsc::Receiver
    /// [`Receiver::close`]: crate::sync::mpsc::Receiver::close
    ///
    /// ```
    /// let (tx, rx) = tokio::sync::mpsc::channel::<()>(42);
    /// assert!(!tx.is_closed());
    ///
    /// let tx2 = tx.clone();
    /// assert!(!tx2.is_closed());
    ///
    /// drop(rx);
    /// assert!(tx.is_closed());
    /// assert!(tx2.is_closed());
    /// ```
    pub fn is_closed(&self) -> bool {
        self.chan.is_closed()
    }

    /// 等待通道容量，并在一个消息槽位可用时为调用者预留该槽位。
    ///
    /// 如果通道已满，本函数会等待未接收消息数量低于通道容量。
    /// 当一个消息槽位可用后，该槽位会被调用者预留。返回的 [`Permit`] 用于跟踪这份已预留容量；
    /// 调用 [`Permit`] 上的 [`send`] 会消耗该容量。
    ///
    /// 如果丢弃 [`Permit`] 时还没有发送消息，预留容量会归还给通道。
    ///
    /// [`Permit`]: Permit
    /// [`send`]: Permit::send
    ///
    /// # 取消安全
    ///
    /// 该通道使用队列保证 `send` 和 `reserve` 按请求顺序完成。
    /// 取消一次 `reserve` 会失去它在队列中的位置。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel(1);
    ///
    /// // 预留容量。
    /// let permit = tx.reserve().await.unwrap();
    ///
    /// // 没有可用容量时，直接通过 `tx` 发送会失败。
    /// assert!(tx.try_send(123).is_err());
    ///
    /// // 通过 permit 发送会成功。
    /// permit.send(456);
    ///
    /// // 接收端会收到通过 permit 发送的值。
    /// assert_eq!(rx.recv().await.unwrap(), 456);
    /// # }
    /// ```
    pub async fn reserve(&self) -> Result<Permit<'_, T>, SendError<()>> {
        self.reserve_inner(1).await?;
        Ok(Permit { chan: &self.chan })
    }

    /// 等待通道容量，并在 `n` 个消息槽位可用时为调用者预留这些槽位。
    ///
    /// 如果通道已满，或当前可用 permit 少于 `n` 个，本函数会等待未接收消息数量比通道容量至少少 `n`。
    /// 随后，用于发送 `n` 条消息的容量会被调用者预留。
    ///
    /// 返回的 [`PermitIterator`] 用于跟踪已预留容量。可以不断调用该 [`Iterator`]，
    /// 直到它耗尽为止；每次迭代都会得到一个 [`Permit`]，之后可调用 [`Permit::send`]。
    /// 本函数类似 [`try_reserve_many`]，但会等待槽位变为可用。
    ///
    /// 如果通道已经关闭，本函数会返回 [`SendError`]。
    ///
    /// 如果丢弃 [`PermitIterator`] 时还没有完全消费它，剩余 permit 会归还给通道。
    ///
    /// [`PermitIterator`]: PermitIterator
    /// [`Permit`]: Permit
    /// [`send`]: Permit::send
    /// [`try_reserve_many`]: Sender::try_reserve_many
    ///
    /// # 取消安全
    ///
    /// 该通道使用队列保证 `send` 和 `reserve_many` 按请求顺序完成。
    /// 取消一次 `reserve_many` 会失去它在队列中的位置。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel(2);
    ///
    /// // 预留容量。
    /// let mut permit = tx.reserve_many(2).await.unwrap();
    ///
    /// // 没有可用容量时，直接通过 `tx` 发送会失败。
    /// assert!(tx.try_send(123).is_err());
    ///
    /// // 通过 permit 迭代器发送会成功。
    /// permit.next().unwrap().send(456);
    /// permit.next().unwrap().send(457);
    ///
    /// // 此时迭代器应已耗尽。
    /// assert!(permit.next().is_none());
    ///
    /// // 接收端会收到通过 permit 发送的值。
    /// assert_eq!(rx.recv().await.unwrap(), 456);
    /// assert_eq!(rx.recv().await.unwrap(), 457);
    /// # }
    /// ```
    pub async fn reserve_many(&self, n: usize) -> Result<PermitIterator<'_, T>, SendError<()>> {
        self.reserve_inner(n).await?;
        Ok(PermitIterator {
            chan: &self.chan,
            n,
        })
    }

    /// 等待通道容量，移动 `Sender`，并返回一个拥有所有权的 permit。
    ///
    /// 当一个消息槽位可用时，该槽位会被调用者预留。
    ///
    /// 该方法按值移动 sender，并返回一个可用于向通道发送消息的 owned permit。
    /// 与 [`Sender::reserve`] 不同，当 permit 必须在 `'static` 生命周期内有效时，
    /// 可以使用该方法。`Sender` 的克隆成本很低（`Sender::clone` 本质上只是递增引用计数，
    /// 类似 [`Arc::clone`]），所以当需要多个 [`OwnedPermit`]，或不能移动原始 `Sender` 时，
    /// 可以先克隆再调用 `reserve_owned`。
    ///
    /// 如果通道已满，本函数会等待未接收消息数量低于通道容量。
    /// 当一个消息槽位可用后，该槽位会被调用者预留。返回的 [`OwnedPermit`] 用于跟踪已预留容量；
    /// 调用 [`OwnedPermit`] 上的 [`send`] 会消耗该容量。
    ///
    /// 如果丢弃 [`OwnedPermit`] 时还没有发送消息，预留容量会归还给通道。
    ///
    /// # 取消安全
    ///
    /// 该通道使用队列保证 `send` 和 `reserve` 按请求顺序完成。
    /// 取消一次 `reserve_owned` 会失去它在队列中的位置。
    ///
    /// # 示例
    ///
    /// 使用 [`OwnedPermit`] 发送消息：
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel(1);
    ///
    /// // 预留容量，并移动 sender。
    /// let permit = tx.reserve_owned().await.unwrap();
    ///
    /// // 发送消息，消耗 permit，并返回此前被移动的 sender。
    /// let tx = permit.send(123);
    ///
    /// // 接收端会收到通过 permit 发送的值。
    /// assert_eq!(rx.recv().await.unwrap(), 123);
    ///
    /// // sender 现在可以再次使用。
    /// tx.send(456).await.unwrap();
    /// # }
    /// ```
    ///
    /// 当需要多个 [`OwnedPermit`]，或 sender 不能按值移动时，
    /// 可以在调用 `reserve_owned` 前低成本克隆它：
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel(1);
    ///
    /// // 克隆 sender 并预留容量。
    /// let permit = tx.clone().reserve_owned().await.unwrap();
    ///
    /// // 没有可用容量时，直接通过 `tx` 发送会失败。
    /// assert!(tx.try_send(123).is_err());
    ///
    /// // 通过 permit 发送会成功。
    /// permit.send(456);
    ///
    /// // 接收端会收到通过 permit 发送的值。
    /// assert_eq!(rx.recv().await.unwrap(), 456);
    /// # }
    /// ```
    ///
    /// [`Sender::reserve`]: Sender::reserve
    /// [`OwnedPermit`]: OwnedPermit
    /// [`send`]: OwnedPermit::send
    /// [`Arc::clone`]: std::sync::Arc::clone
    pub async fn reserve_owned(self) -> Result<OwnedPermit<T>, SendError<()>> {
        self.reserve_inner(1).await?;
        Ok(OwnedPermit {
            chan: Some(self.chan),
        })
    }

    async fn reserve_inner(&self, n: usize) -> Result<(), SendError<()>> {
        crate::trace::async_trace_leaf().await;

        if n > self.max_capacity() {
            return Err(SendError(()));
        }
        match self.chan.semaphore().semaphore.acquire(n).await {
            Ok(()) => Ok(()),
            Err(_) => Err(SendError(())),
        }
    }

    /// 尝试在不等待的情况下取得通道中的一个槽位。
    ///
    /// 如果通道已满，本函数会返回 [`TrySendError`]；否则，只要有可用槽位，
    /// 就会返回一个 [`Permit`]，调用者随后可用该 permit 调用 [`send`]，
    /// 并保证已经拥有一个发送槽位。本函数类似 [`reserve`]，但不会等待槽位变为可用。
    ///
    /// 如果丢弃 [`Permit`] 时还没有发送消息，预留容量会归还给通道。
    ///
    /// [`Permit`]: Permit
    /// [`send`]: Permit::send
    /// [`reserve`]: Sender::reserve
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel(1);
    ///
    /// // 预留容量。
    /// let permit = tx.try_reserve().unwrap();
    ///
    /// // 没有可用容量时，直接通过 `tx` 发送会失败。
    /// assert!(tx.try_send(123).is_err());
    ///
    /// // 没有可用容量时，继续通过 `tx` 预留额外槽位会失败。
    /// assert!(tx.try_reserve().is_err());
    ///
    /// // 通过 permit 发送会成功。
    /// permit.send(456);
    ///
    /// // 接收端会收到通过 permit 发送的值。
    /// assert_eq!(rx.recv().await.unwrap(), 456);
    ///
    /// # }
    /// ```
    pub fn try_reserve(&self) -> Result<Permit<'_, T>, TrySendError<()>> {
        match self.chan.semaphore().semaphore.try_acquire(1) {
            Ok(()) => {}
            Err(TryAcquireError::Closed) => return Err(TrySendError::Closed(())),
            Err(TryAcquireError::NoPermits) => return Err(TrySendError::Full(())),
        }

        Ok(Permit { chan: &self.chan })
    }

    /// 尝试在不等待的情况下取得通道中的 `n` 个槽位。
    ///
    /// 返回的 [`PermitIterator`] 用于跟踪已预留容量。可以不断调用该 [`Iterator`]，
    /// 直到它耗尽为止；每次迭代都会得到一个 [`Permit`]，之后可调用 [`Permit::send`]。
    /// 本函数类似 [`reserve_many`]，但不会等待槽位变为可用。
    ///
    /// 如果通道中的可用 permit 少于 `n` 个，本函数会返回 [`TrySendError::Full`]。
    /// 如果通道已经关闭，本函数会返回 [`TrySendError::Closed`]。
    ///
    /// 如果丢弃 [`PermitIterator`] 时还没有完全消费它，剩余 permit 会归还给通道。
    ///
    /// [`PermitIterator`]: PermitIterator
    /// [`send`]: Permit::send
    /// [`reserve_many`]: Sender::reserve_many
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel(2);
    ///
    /// // 预留容量。
    /// let mut permit = tx.try_reserve_many(2).unwrap();
    ///
    /// // 没有可用容量时，直接通过 `tx` 发送会失败。
    /// assert!(tx.try_send(123).is_err());
    ///
    /// // 没有可用容量时，继续通过 `tx` 预留额外槽位会失败。
    /// assert!(tx.try_reserve().is_err());
    ///
    /// // 通过 permit 迭代器发送会成功。
    /// permit.next().unwrap().send(456);
    /// permit.next().unwrap().send(457);
    ///
    /// // 此时迭代器应已耗尽。
    /// assert!(permit.next().is_none());
    ///
    /// // 接收端会收到通过 permit 发送的值。
    /// assert_eq!(rx.recv().await.unwrap(), 456);
    /// assert_eq!(rx.recv().await.unwrap(), 457);
    ///
    /// // 使用 0 调用 try_reserve_many 会返回空迭代器。
    /// let mut permit = tx.try_reserve_many(0).unwrap();
    /// assert!(permit.next().is_none());
    ///
    /// // 使用大于通道容量的数量调用 try_reserve_many 会返回错误。
    /// let permit = tx.try_reserve_many(3);
    /// assert!(permit.is_err());
    ///
    /// // 在已关闭通道上调用 try_reserve_many 会返回错误。
    /// drop(rx);
    /// let permit = tx.try_reserve_many(1);
    /// assert!(permit.is_err());
    ///
    /// let permit = tx.try_reserve_many(0);
    /// assert!(permit.is_err());
    /// # }
    /// ```
    pub fn try_reserve_many(&self, n: usize) -> Result<PermitIterator<'_, T>, TrySendError<()>> {
        if n > self.max_capacity() {
            return Err(TrySendError::Full(()));
        }

        match self.chan.semaphore().semaphore.try_acquire(n) {
            Ok(()) => {}
            Err(TryAcquireError::Closed) => return Err(TrySendError::Closed(())),
            Err(TryAcquireError::NoPermits) => return Err(TrySendError::Full(())),
        }

        Ok(PermitIterator {
            chan: &self.chan,
            n,
        })
    }

    /// 尝试在不等待槽位可用的情况下取得通道中的一个槽位，并返回 owned permit。
    ///
    /// 该方法按值移动 sender，并返回一个可用于向通道发送消息的 owned permit。
    /// 与 [`Sender::try_reserve`] 不同，当 permit 必须在 `'static` 生命周期内有效时，
    /// 可以使用该方法。`Sender` 的克隆成本很低（`Sender::clone` 本质上只是递增引用计数，
    /// 类似 [`Arc::clone`]），所以当需要多个 [`OwnedPermit`]，或不能移动原始 `Sender` 时，
    /// 可以先克隆再调用 `try_reserve_owned`。
    ///
    /// 如果通道已满，本函数会返回 [`TrySendError`]。由于 sender 是按值传入的，
    /// 此时返回的 `TrySendError` 会包含该 sender，调用者可以继续使用它。
    /// 否则，只要存在可用槽位，本函数就会返回一个 [`OwnedPermit`]，
    /// 随后可用它在已保证槽位的情况下调用 [`send`]。本函数类似 [`reserve_owned`]，
    /// 但不会等待槽位变为可用。
    ///
    /// 如果丢弃 [`OwnedPermit`] 时还没有发送消息，预留容量会归还给通道。
    ///
    /// [`OwnedPermit`]: OwnedPermit
    /// [`send`]: OwnedPermit::send
    /// [`reserve_owned`]: Sender::reserve_owned
    /// [`Arc::clone`]: std::sync::Arc::clone
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel(1);
    ///
    /// // 预留容量。
    /// let permit = tx.clone().try_reserve_owned().unwrap();
    ///
    /// // 没有可用容量时，直接通过 `tx` 发送会失败。
    /// assert!(tx.try_send(123).is_err());
    ///
    /// // 没有可用容量时，继续通过 `tx` 预留额外槽位会失败。
    /// assert!(tx.try_reserve().is_err());
    ///
    /// // 通过 permit 发送会成功。
    /// permit.send(456);
    ///
    /// // 接收端会收到通过 permit 发送的值。
    /// assert_eq!(rx.recv().await.unwrap(), 456);
    ///
    /// # }
    /// ```
    pub fn try_reserve_owned(self) -> Result<OwnedPermit<T>, TrySendError<Self>> {
        match self.chan.semaphore().semaphore.try_acquire(1) {
            Ok(()) => {}
            Err(TryAcquireError::Closed) => return Err(TrySendError::Closed(self)),
            Err(TryAcquireError::NoPermits) => return Err(TrySendError::Full(self)),
        }

        Ok(OwnedPermit {
            chan: Some(self.chan),
        })
    }

    /// 如果两个 sender 属于同一个通道，则返回 `true`。
    ///
    /// # 示例
    ///
    /// ```
    /// let (tx, rx) = tokio::sync::mpsc::channel::<()>(1);
    /// let  tx2 = tx.clone();
    /// assert!(tx.same_channel(&tx2));
    ///
    /// let (tx3, rx3) = tokio::sync::mpsc::channel::<()>(1);
    /// assert!(!tx3.same_channel(&tx2));
    /// ```
    pub fn same_channel(&self, other: &Self) -> bool {
        self.chan.same_channel(&other.chan)
    }

    /// 返回通道当前可用容量。
    ///
    /// 调用 [`send`] 发送值或调用 [`reserve`] 预留容量时，当前容量会减少。
    /// [`Receiver`] 接收值后，当前容量会增加。它不同于 [`max_capacity`]：
    /// 后者始终返回调用 [`channel`] 时指定的初始缓冲区容量。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel::<()>(5);
    ///
    /// assert_eq!(tx.capacity(), 5);
    ///
    /// // 预留一个槽位会让当前容量减少 1。
    /// let permit = tx.reserve().await.unwrap();
    /// assert_eq!(tx.capacity(), 4);
    ///
    /// // 发送并接收一个值后，当前容量会增加 1。
    /// permit.send(());
    /// rx.recv().await.unwrap();
    /// assert_eq!(tx.capacity(), 5);
    /// # }
    /// ```
    ///
    /// [`send`]: Sender::send
    /// [`reserve`]: Sender::reserve
    /// [`channel`]: channel
    /// [`max_capacity`]: Sender::max_capacity
    pub fn capacity(&self) -> usize {
        self.chan.semaphore().semaphore.available_permits()
    }

    /// 将 `Sender` 转换为不参与 RAII 关闭语义的 [`WeakSender`]。
    ///
    /// 换句话说，如果通道的所有 `Sender` 实例都已丢弃，只剩 [`WeakSender`] 实例，
    /// 通道会被关闭。
    #[must_use = "Downgrade creates a WeakSender without destroying the original non-weak sender."]
    pub fn downgrade(&self) -> WeakSender<T> {
        WeakSender {
            chan: self.chan.downgrade(),
        }
    }

    /// 返回通道最大缓冲区容量。
    ///
    /// 最大容量是调用 [`channel`] 时指定的初始缓冲区容量。它不同于 [`capacity`]，
    /// 后者返回*当前*可用缓冲区容量：随着消息发送和接收，[`capacity`] 的返回值会上下变化，
    /// 而 [`max_capacity`] 的返回值保持不变。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, _rx) = mpsc::channel::<()>(5);
    ///
    /// // 初始状态下，最大容量与当前容量相同。
    /// assert_eq!(tx.max_capacity(), 5);
    /// assert_eq!(tx.capacity(), 5);
    ///
    /// // 预留容量不会改变最大容量。
    /// let permit = tx.reserve().await.unwrap();
    /// assert_eq!(tx.max_capacity(), 5);
    /// // 但会让当前容量减少 1。
    /// assert_eq!(tx.capacity(), 4);
    /// # }
    /// ```
    ///
    /// [`channel`]: channel
    /// [`max_capacity`]: Sender::max_capacity
    /// [`capacity`]: Sender::capacity
    pub fn max_capacity(&self) -> usize {
        self.chan.semaphore().bound
    }

    /// 返回 [`Sender`] 句柄数量。
    pub fn strong_count(&self) -> usize {
        self.chan.strong_count()
    }

    /// 返回 [`WeakSender`] 句柄数量。
    pub fn weak_count(&self) -> usize {
        self.chan.weak_count()
    }
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        Sender {
            chan: self.chan.clone(),
        }
    }
}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Sender")
            .field("chan", &self.chan)
            .finish()
    }
}

impl<T> Clone for WeakSender<T> {
    fn clone(&self) -> Self {
        self.chan.increment_weak_count();

        WeakSender {
            chan: self.chan.clone(),
        }
    }
}

impl<T> Drop for WeakSender<T> {
    fn drop(&mut self) {
        self.chan.decrement_weak_count();
    }
}

impl<T> WeakSender<T> {
    /// 尝试将 `WeakSender` 转换为 [`Sender`]。
    ///
    /// 如果仍有其他 `Sender` 实例存活，且通道此前没有被丢弃，则返回 `Some`；
    /// 否则返回 `None`。
    pub fn upgrade(&self) -> Option<Sender<T>> {
        chan::Tx::upgrade(self.chan.clone()).map(Sender::new)
    }

    /// 返回 [`Sender`] 句柄数量。
    pub fn strong_count(&self) -> usize {
        self.chan.strong_count()
    }

    /// 返回 [`WeakSender`] 句柄数量。
    pub fn weak_count(&self) -> usize {
        self.chan.weak_count()
    }
}

impl<T> fmt::Debug for WeakSender<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("WeakSender").finish()
    }
}

// ===== Permit 实现 =====

impl<T> Permit<'_, T> {
    /// 使用已预留容量发送一个值。
    ///
    /// 该消息所需的容量已经提前预留。消息会被发送给接收端，permit 则被消耗。
    /// 即使接收半边已经关闭，该操作也会成功。有关干净关闭的更多细节，
    /// 请参见 [`Receiver::close`]。
    ///
    /// [`Receiver::close`]: Receiver::close
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel(1);
    ///
    /// // 预留容量。
    /// let permit = tx.reserve().await.unwrap();
    ///
    /// // 没有可用容量时，直接通过 `tx` 发送会失败。
    /// assert!(tx.try_send(123).is_err());
    ///
    /// // 通过 permit 发送消息。
    /// permit.send(456);
    ///
    /// // 接收端会收到通过 permit 发送的值。
    /// assert_eq!(rx.recv().await.unwrap(), 456);
    /// # }
    /// ```
    pub fn send(self, value: T) {
        use std::mem;

        self.chan.send(value);

        // 已经用掉 permit，避免 Drop 再把容量归还给信号量。
        mem::forget(self);
    }
}

impl<T> Drop for Permit<'_, T> {
    fn drop(&mut self) {
        use chan::Semaphore;

        let semaphore = self.chan.semaphore();

        // 未发送消息就丢弃 permit 时，把容量归还给信号量。
        semaphore.add_permit();

        // 如果这是通道最后一个 sender 相关的 permit，则唤醒接收端，
        // 使其能观察到通道已关闭且容量已经空闲。
        if semaphore.is_closed() && semaphore.is_idle() {
            self.chan.wake_rx();
        }
    }
}

impl<T> fmt::Debug for Permit<'_, T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Permit")
            .field("chan", &self.chan)
            .finish()
    }
}

// ===== PermitIterator 实现 =====

impl<'a, T> Iterator for PermitIterator<'a, T> {
    type Item = Permit<'a, T>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.n == 0 {
            return None;
        }

        self.n -= 1;
        Some(Permit { chan: self.chan })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.n;
        (n, Some(n))
    }
}
impl<T> ExactSizeIterator for PermitIterator<'_, T> {}
impl<T> std::iter::FusedIterator for PermitIterator<'_, T> {}

impl<T> Drop for PermitIterator<'_, T> {
    fn drop(&mut self) {
        use chan::Semaphore;

        if self.n == 0 {
            return;
        }

        let semaphore = self.chan.semaphore();

        // 把迭代器中尚未消费的 permit 全部归还给信号量。
        semaphore.add_permits(self.n);

        // 如果这是通道最后一个 sender 相关的 permit 迭代器，则唤醒接收端，
        // 使其能观察到通道已关闭且容量已经空闲。
        if semaphore.is_closed() && semaphore.is_idle() {
            self.chan.wake_rx();
        }
    }
}

impl<T> fmt::Debug for PermitIterator<'_, T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("PermitIterator")
            .field("chan", &self.chan)
            .field("capacity", &self.n)
            .finish()
    }
}

// ===== OwnedPermit 实现 =====

impl<T> OwnedPermit<T> {
    /// 使用已预留容量发送一个值。
    ///
    /// 该消息所需的容量已经提前预留。消息会被发送给接收端，permit 则被消耗。
    /// 即使接收半边已经关闭，该操作也会成功。有关干净关闭的更多细节，
    /// 请参见 [`Receiver::close`]。
    ///
    /// 与 [`Permit::send`] 不同，该方法会返回创建此 `OwnedPermit` 时使用的 [`Sender`]。
    ///
    /// [`Receiver::close`]: Receiver::close
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::channel(1);
    ///
    /// // 预留容量。
    /// let permit = tx.reserve_owned().await.unwrap();
    ///
    /// // 通过 permit 发送消息，并返回 sender。
    /// let tx = permit.send(456);
    ///
    /// // 接收端会收到通过 permit 发送的值。
    /// assert_eq!(rx.recv().await.unwrap(), 456);
    ///
    /// // 现在可以复用 `tx` 发送另一条消息。
    /// tx.send(789).await.unwrap();
    /// # }
    /// ```
    pub fn send(mut self, value: T) -> Sender<T> {
        let chan = self.chan.take().unwrap_or_else(|| {
            unreachable!("OwnedPermit channel is only taken when the permit is moved")
        });
        chan.send(value);

        Sender { chan }
    }

    /// 在*不发送消息*的情况下释放已预留容量，并返回 [`Sender`]。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, rx) = mpsc::channel(1);
    ///
    /// // 克隆 sender 并预留容量。
    /// let permit = tx.clone().reserve_owned().await.unwrap();
    ///
    /// // `permit` 已经预留全部可用容量，因此通过原始 `tx` 发送会失败。
    /// assert!(tx.try_send(123).is_err());
    ///
    /// // 不发送消息，释放 permit，并返回克隆出的 sender。
    /// let tx2 = permit.release();
    ///
    /// // 现在可以复用 `tx` 发送另一条消息。
    /// tx.send(789).await.unwrap();
    /// # drop(rx); drop(tx2);
    /// # }
    /// ```
    ///
    /// [`Sender`]: Sender
    pub fn release(mut self) -> Sender<T> {
        let chan = self.chan.take().unwrap_or_else(|| {
            unreachable!("OwnedPermit channel is only taken when the permit is moved")
        });

        // 复用非 owned permit 的 Drop 路径，把容量归还给信号量。
        drop(Permit { chan: &chan });
        Sender { chan }
    }

    /// 如果两个 permit 属于同一个通道，则返回 `true`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, rx) = mpsc::channel::<()>(2);
    ///
    /// let permit1 = tx.clone().reserve_owned().await.unwrap();
    /// let permit2 = tx.clone().reserve_owned().await.unwrap();
    /// assert!(permit1.same_channel(&permit2));
    ///
    /// let (tx2, rx2) = mpsc::channel::<()>(1);
    ///
    /// let permit3 = tx2.clone().reserve_owned().await.unwrap();
    /// assert!(!permit3.same_channel(&permit2));
    /// # }
    /// ```
    pub fn same_channel(&self, other: &Self) -> bool {
        self.chan
            .as_ref()
            .zip(other.chan.as_ref())
            .is_some_and(|(a, b)| a.same_channel(b))
    }

    /// 如果此 permit 与给定 [`Sender`] 属于同一个通道，则返回 `true`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, rx) = mpsc::channel::<()>(1);
    ///
    /// let permit = tx.clone().reserve_owned().await.unwrap();
    /// assert!(permit.same_channel_as_sender(&tx));
    ///
    /// let (tx2, rx2) = mpsc::channel::<()>(1);
    /// assert!(!permit.same_channel_as_sender(&tx2));
    /// # }
    /// ```
    pub fn same_channel_as_sender(&self, sender: &Sender<T>) -> bool {
        self.chan
            .as_ref()
            .is_some_and(|chan| chan.same_channel(&sender.chan))
    }
}

impl<T> Drop for OwnedPermit<T> {
    fn drop(&mut self) {
        // 如果仍持有 sender，说明 permit 尚未通过 send/release 消耗。
        if let Some(chan) = self.chan.take() {
            // 复用非 owned Permit 的 Drop 实现归还容量并处理必要唤醒。
            drop(Permit { chan: &chan });
        }

        // 否则 permit 已经被消耗，不需要再做任何事。
    }
}

impl<T> fmt::Debug for OwnedPermit<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("OwnedPermit")
            .field("chan", &self.chan)
            .finish()
    }
}
