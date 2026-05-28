use crate::loom::sync::{atomic::AtomicUsize, Arc};
use crate::sync::mpsc::chan;
use crate::sync::mpsc::error::{SendError, TryRecvError};

use std::fmt;
use std::task::{Context, Poll};

/// 向关联的 `UnboundedReceiver` 发送值。
///
/// 实例由 [`unbounded_channel`] 创建。
pub struct UnboundedSender<T> {
    chan: chan::Tx<T, Semaphore>,
}

/// 不会阻止通道关闭的无界弱发送端。
///
/// 如果某个通道的所有 [`UnboundedSender`] 都已丢弃，只剩 `WeakUnboundedSender`，
/// 该通道会关闭。
///
/// 发送消息前必须先调用 [`WeakUnboundedSender::upgrade`] 升级为
/// `Option<UnboundedSender>`。如果所有强发送端都已丢弃，返回 `None`；否则返回新的
/// `UnboundedSender`。
///
/// [`UnboundedSender`]: UnboundedSender
/// [`WeakUnboundedSender::upgrade`]: WeakUnboundedSender::upgrade
///
/// # 示例
///
/// ```
/// use tokio::sync::mpsc::unbounded_channel;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (tx, _rx) = unbounded_channel::<i32>();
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
pub struct WeakUnboundedSender<T> {
    chan: Arc<chan::Chan<T, Semaphore>>,
}

impl<T> Clone for UnboundedSender<T> {
    fn clone(&self) -> Self {
        UnboundedSender {
            chan: self.chan.clone(),
        }
    }
}

impl<T> fmt::Debug for UnboundedSender<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("UnboundedSender")
            .field("chan", &self.chan)
            .finish()
    }
}

/// 从关联的 `UnboundedSender` 接收值。
///
/// 实例由 [`unbounded_channel`] 创建。
///
/// 可通过 [`UnboundedReceiverStream`] 把该接收端转换为 `Stream`。
///
/// [`UnboundedReceiverStream`]: https://docs.rs/tokio-stream/0.1/tokio_stream/wrappers/struct.UnboundedReceiverStream.html
pub struct UnboundedReceiver<T> {
    /// 通道接收端。
    chan: chan::Rx<T, Semaphore>,
}

impl<T> fmt::Debug for UnboundedReceiver<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("UnboundedReceiver")
            .field("chan", &self.chan)
            .finish()
    }
}

/// 创建一个无背压的无界 `mpsc` 通道，用于异步任务之间通信。
///
/// 只要接收半部尚未关闭，该通道上的 `send` 就会成功。如果接收端落后，消息会持续缓冲。
///
/// **注意：** 可用系统内存是该通道的隐式上限。无界通道可能导致进程耗尽内存；发生时
/// 进程会 abort。
pub fn unbounded_channel<T>() -> (UnboundedSender<T>, UnboundedReceiver<T>) {
    let (tx, rx) = chan::channel(Semaphore(AtomicUsize::new(0)));

    let tx = UnboundedSender::new(tx);
    let rx = UnboundedReceiver::new(rx);

    (tx, rx)
}

/// 无界通道的计数器。
///
/// # 实现说明
///
/// 高位记录当前待接收消息数，最低位记录接收端是否关闭。发送端每成功发送一个消息加
/// `2`，接收端每消费一个消息减 `2`。
#[derive(Debug)]
pub(crate) struct Semaphore(pub(crate) AtomicUsize);

impl<T> UnboundedReceiver<T> {
    pub(crate) fn new(chan: chan::Rx<T, Semaphore>) -> UnboundedReceiver<T> {
        UnboundedReceiver { chan }
    }

    /// 接收该接收端的下一个值。
    ///
    /// 如果通道已经关闭，且缓冲区中没有剩余消息，则返回 `None`。这表示该 `Receiver`
    /// 后续不会再收到值。通道会在所有发送端丢弃或调用 [`close`] 后关闭。
    ///
    /// 如果缓冲区为空但通道尚未关闭，该方法会等待，直到新消息发送或通道关闭。
    ///
    /// # 取消安全
    ///
    /// 该方法取消安全。如果在 [`tokio::select!`](crate::select) 中把 `recv` 作为一个分支，
    /// 且其它分支先完成，可以保证本通道没有消息被该调用接收。
    ///
    /// [`close`]: Self::close
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = mpsc::unbounded_channel();
    ///
    /// tokio::spawn(async move {
    ///     tx.send("hello").unwrap();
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
    /// let (tx, mut rx) = mpsc::unbounded_channel();
    ///
    /// tx.send("hello").unwrap();
    /// tx.send("world").unwrap();
    ///
    /// assert_eq!(Some("hello"), rx.recv().await);
    /// assert_eq!(Some("world"), rx.recv().await);
    /// # }
    /// ```
    pub async fn recv(&mut self) -> Option<T> {
        use std::future::poll_fn;

        poll_fn(|cx| self.poll_recv(cx)).await
    }

    /// 接收多个值并追加到 `buffer`。
    ///
    /// 该方法最多向 `buffer` 追加 `limit` 个值。如果 `limit` 为 `0`，函数立即返回 `0`。
    /// 返回值表示实际追加到 `buffer` 的值数量。
    ///
    /// 当 `limit > 0` 且队列为空但通道尚未关闭时，该方法会等待，直到有消息发送或通道关闭。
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
    /// let (tx, mut rx) = mpsc::unbounded_channel();
    /// let tx2 = tx.clone();
    /// tx2.send("first").unwrap();
    /// tx2.send("second").unwrap();
    /// tx2.send("third").unwrap();
    ///
    /// // 调用 `recv_many`，最多接收 `limit` 个值。
    /// assert_eq!(2, rx.recv_many(&mut buffer, limit).await);
    /// assert_eq!(vec!["first", "second"], buffer);
    ///
    /// // 如果 `buffer` 已满，下次 `recv_many` 会追加容量。
    /// assert_eq!(1, rx.recv_many(&mut buffer, limit).await);
    ///
    /// tokio::spawn(async move {
    ///     tx.send("fourth").unwrap();
    /// });
    ///
    /// // `tx` 已丢弃，但通道尚未关闭，因此 `recv_many` 保证不会返回 `0`。
    /// assert_eq!(1, rx.recv_many(&mut buffer, limit).await);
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
    /// let (tx, mut rx) = mpsc::unbounded_channel();
    ///
    /// tx.send("hello").unwrap();
    ///
    /// assert_eq!(Ok("hello"), rx.try_recv());
    /// assert_eq!(Err(TryRecvError::Empty), rx.try_recv());
    ///
    /// tx.send("hello").unwrap();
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
    /// use tokio::sync::mpsc;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let (tx, mut rx) = mpsc::unbounded_channel::<u8>();
    ///
    ///     let sync_code = thread::spawn(move || {
    ///         assert_eq!(Some(10), rx.blocking_recv());
    ///     });
    ///
    ///     let _ = tx.send(10);
    ///     sync_code.join().unwrap();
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
    /// 这会阻止后续消息发送，同时允许接收端继续 drain 已缓冲的消息。
    ///
    /// 为保证不丢消息，调用 `close()` 后必须持续调用 `recv()`，直到返回 `None`。
    pub fn close(&mut self) {
        self.chan.close();
    }

    /// 检查通道是否已经关闭。
    ///
    /// 当所有 [`UnboundedSender`] 都被丢弃，或调用 [`UnboundedReceiver::close`] 后，通道
    /// 视为关闭，此时返回 `true`。
    ///
    /// [`UnboundedSender`]: crate::sync::mpsc::UnboundedSender
    /// [`UnboundedReceiver::close`]: crate::sync::mpsc::UnboundedReceiver::close
    ///
    /// # 示例
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (_tx, mut rx) = mpsc::unbounded_channel::<()>();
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
    /// let (tx, rx) = mpsc::unbounded_channel();
    /// assert!(rx.is_empty());
    ///
    /// tx.send(0).unwrap();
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
    /// let (tx, rx) = mpsc::unbounded_channel();
    /// assert_eq!(0, rx.len());
    ///
    /// tx.send(0).unwrap();
    /// assert_eq!(1, rx.len());
    /// # }
    /// ```
    pub fn len(&self) -> usize {
        self.chan.len()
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
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use std::task::{Context, Poll};
    /// use std::pin::Pin;
    /// use tokio::sync::mpsc;
    /// use futures::Future;
    ///
    /// struct MyReceiverFuture<'a> {
    ///     receiver: mpsc::UnboundedReceiver<i32>,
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
    /// let (tx, rx) = mpsc::unbounded_channel::<i32>();
    /// let mut buffer = Vec::new();
    ///
    /// let my_receiver_future = MyReceiverFuture {
    ///     receiver: rx,
    ///     buffer: &mut buffer,
    ///     limit: 3,
    /// };
    ///
    /// for i in 0..10 {
    ///     tx.send(i).expect("Unable to send integer");
    /// }
    ///
    /// let count = my_receiver_future.await;
    /// assert_eq!(count, 3);
    /// assert_eq!(buffer, vec![0,1,2])
    /// # }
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

    /// 返回 [`UnboundedSender`] 句柄数量。
    pub fn sender_strong_count(&self) -> usize {
        self.chan.sender_strong_count()
    }

    /// 返回 [`WeakUnboundedSender`] 句柄数量。
    pub fn sender_weak_count(&self) -> usize {
        self.chan.sender_weak_count()
    }
}

impl<T> UnboundedSender<T> {
    pub(crate) fn new(chan: chan::Tx<T, Semaphore>) -> UnboundedSender<T> {
        UnboundedSender { chan }
    }

    /// 尝试通过该 `UnboundedSender` 非阻塞发送消息。
    ///
    /// 该方法不是 `async`，因为向无界通道发送消息不需要等待容量，`send` 可以立即完成。
    /// 因此它可同时用于同步和异步代码。
    ///
    /// 如果接收半部已经因调用 [`close`] 或丢弃 [`UnboundedReceiver`] 而关闭，该函数返回
    /// 错误，错误中包含传给 `send` 的原始值。
    ///
    /// [`close`]: UnboundedReceiver::close
    /// [`UnboundedReceiver`]: UnboundedReceiver
    pub fn send(&self, message: T) -> Result<(), SendError<T>> {
        if !self.inc_num_messages() {
            return Err(SendError(message));
        }

        self.chan.send(message);
        Ok(())
    }

    fn inc_num_messages(&self) -> bool {
        use std::process;
        use std::sync::atomic::Ordering::{AcqRel, Acquire};

        let mut curr = self.chan.semaphore().0.load(Acquire);

        loop {
            if curr & 1 == 1 {
                return false;
            }

            if curr == usize::MAX ^ 1 {
                // 消息计数溢出后没有安全恢复方式，只能终止进程；实际运行中不应触发。
                process::abort()
            }

            match self
                .chan
                .semaphore()
                .0
                .compare_exchange(curr, curr + 2, AcqRel, Acquire)
            {
                Ok(_) => return true,
                Err(actual) => {
                    curr = actual;
                }
            }
        }
    }

    /// 在接收端丢弃后完成。
    ///
    /// 这允许生产者在消费者不再关心产出值时收到通知，并立即停止工作。
    ///
    /// # 取消安全
    ///
    /// 该方法取消安全。通道一旦关闭，就会保持关闭，后续所有 `closed` 调用都会立即返回。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::mpsc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx1, rx) = mpsc::unbounded_channel::<()>();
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

    /// 检查通道是否已经关闭。
    ///
    /// 当 [`UnboundedReceiver`] 被丢弃，或调用 [`UnboundedReceiver::close`] 时，通道关闭。
    ///
    /// [`UnboundedReceiver`]: crate::sync::mpsc::UnboundedReceiver
    /// [`UnboundedReceiver::close`]: crate::sync::mpsc::UnboundedReceiver::close
    ///
    /// ```
    /// let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<()>();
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

    /// 判断两个发送端是否属于同一个通道。
    ///
    /// # 示例
    ///
    /// ```
    /// let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<()>();
    /// let  tx2 = tx.clone();
    /// assert!(tx.same_channel(&tx2));
    ///
    /// let (tx3, rx3) = tokio::sync::mpsc::unbounded_channel::<()>();
    /// assert!(!tx3.same_channel(&tx2));
    /// ```
    pub fn same_channel(&self, other: &Self) -> bool {
        self.chan.same_channel(&other.chan)
    }

    /// 将 `UnboundedSender` 转换为不参与 RAII 关闭语义的 [`WeakUnboundedSender`]。
    ///
    /// 换言之，如果某个通道的所有 `UnboundedSender` 都已丢弃，只剩
    /// `WeakUnboundedSender`，该通道会关闭。
    #[must_use = "Downgrade creates a WeakSender without destroying the original non-weak sender."]
    pub fn downgrade(&self) -> WeakUnboundedSender<T> {
        WeakUnboundedSender {
            chan: self.chan.downgrade(),
        }
    }

    /// 返回 [`UnboundedSender`] 句柄数量。
    pub fn strong_count(&self) -> usize {
        self.chan.strong_count()
    }

    /// 返回 [`WeakUnboundedSender`] 句柄数量。
    pub fn weak_count(&self) -> usize {
        self.chan.weak_count()
    }
}

impl<T> Clone for WeakUnboundedSender<T> {
    fn clone(&self) -> Self {
        self.chan.increment_weak_count();

        WeakUnboundedSender {
            chan: self.chan.clone(),
        }
    }
}

impl<T> Drop for WeakUnboundedSender<T> {
    fn drop(&mut self) {
        self.chan.decrement_weak_count();
    }
}

impl<T> WeakUnboundedSender<T> {
    /// 尝试把 `WeakUnboundedSender` 转换为 [`UnboundedSender`]。
    ///
    /// 如果仍有其它强发送端存活，且通道没有关闭，返回 `Some`；否则返回 `None`。
    pub fn upgrade(&self) -> Option<UnboundedSender<T>> {
        chan::Tx::upgrade(self.chan.clone()).map(UnboundedSender::new)
    }

    /// 返回 [`UnboundedSender`] 句柄数量。
    pub fn strong_count(&self) -> usize {
        self.chan.strong_count()
    }

    /// 返回 [`WeakUnboundedSender`] 句柄数量。
    pub fn weak_count(&self) -> usize {
        self.chan.weak_count()
    }
}

impl<T> fmt::Debug for WeakUnboundedSender<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("WeakUnboundedSender").finish()
    }
}
