use std::pin::Pin;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::broadcast::Receiver;

use futures_core::Stream;
use tokio_util::sync::ReusableBoxFuture;

use std::fmt;
use std::task::{ready, Context, Poll};

/// 将 [`tokio::sync::broadcast::Receiver`] 适配为 [`Stream`] 的包装器。
///
/// broadcast 是「多生产者、多消费者」广播通道：每条消息都会被克隆并投递给
/// **所有**存活的接收端。`BroadcastStream` 把接收端 `recv().await` 的循环封装成
/// 标准的 `Stream`，于是可以直接套用 `StreamExt` 上的组合子（`map`、`merge` 等）。
///
/// 内部用 [`ReusableBoxFuture`] 缓存一个 `recv()` future：每次 `poll_next` 驱动它，
/// 完成后取出结果并立即用同一个 receiver 重建 future，从而在多次 poll 之间复用同一
/// 块堆分配，避免每条消息都重新装箱。
///
/// # 取值语义
///
/// - 收到消息 `T`：产出 `Some(Ok(T))`。
/// - 通道关闭（所有发送端被 drop 且缓冲耗尽，对应 [`RecvError::Closed`]）：产出 `None`，
///   流就此结束。
/// - 接收端滞后（[`RecvError::Lagged`]）：见下文 [`BroadcastStreamRecvError::Lagged`]。
///   该错误**不会**结束流，下次 poll 会从通道仍保留的最旧消息继续读取。
///
/// # Example
///
/// ```
/// use tokio::sync::broadcast;
/// use tokio_stream::wrappers::BroadcastStream;
/// use tokio_stream::StreamExt;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), tokio::sync::broadcast::error::SendError<u8>> {
/// let (tx, rx) = broadcast::channel(16);
/// tx.send(10)?;
/// tx.send(20)?;
/// # // 提前 drop 发送端，避免 doc test 在等待消息时挂起
/// drop(tx);
///
/// let mut stream = BroadcastStream::new(rx);
/// assert_eq!(stream.next().await, Some(Ok(10)));
/// assert_eq!(stream.next().await, Some(Ok(20)));
/// assert_eq!(stream.next().await, None);
/// # Ok(())
/// # }
/// ```
///
/// [`tokio::sync::broadcast::Receiver`]: struct@tokio::sync::broadcast::Receiver
/// [`Stream`]: trait@futures_core::Stream
#[cfg_attr(docsrs, doc(cfg(feature = "sync")))]
pub struct BroadcastStream<T> {
    inner: ReusableBoxFuture<'static, (Result<T, RecvError>, Receiver<T>)>,
}

/// `BroadcastStream` 内部流可能返回的错误。
#[derive(Debug, PartialEq, Eq, Clone)]
pub enum BroadcastStreamRecvError {
    /// 接收端落后得太远，部分消息已被通道的环形缓冲覆盖丢弃。
    ///
    /// broadcast 通道容量固定，当某个慢接收端还没读完旧消息、而发送端已经写入超过容量
    /// 的新消息时，最旧的、尚未被该接收端读取的消息会被覆盖。此时这一次 poll 返回
    /// `Lagged`，**并不结束流**；再次 poll 会从通道当前仍保留的最旧消息继续读取。
    ///
    /// 携带的 `u64` 是本次被跳过（丢失）的消息条数。
    Lagged(u64),
}

impl fmt::Display for BroadcastStreamRecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BroadcastStreamRecvError::Lagged(amt) => write!(f, "channel lagged by {amt}"),
        }
    }
}

impl std::error::Error for BroadcastStreamRecvError {}

async fn make_future<T: Clone>(mut rx: Receiver<T>) -> (Result<T, RecvError>, Receiver<T>) {
    let result = rx.recv().await;
    (result, rx)
}

impl<T: 'static + Clone + Send> BroadcastStream<T> {
    /// 创建一个 `BroadcastStream`。
    pub fn new(rx: Receiver<T>) -> Self {
        Self {
            inner: ReusableBoxFuture::new(make_future(rx)),
        }
    }
}

impl<T: 'static + Clone + Send> Stream for BroadcastStream<T> {
    type Item = Result<T, BroadcastStreamRecvError>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let (result, rx) = ready!(self.inner.poll(cx));
        self.inner.set(make_future(rx));
        match result {
            Ok(item) => Poll::Ready(Some(Ok(item))),
            Err(RecvError::Closed) => Poll::Ready(None),
            Err(RecvError::Lagged(n)) => {
                Poll::Ready(Some(Err(BroadcastStreamRecvError::Lagged(n))))
            }
        }
    }
}

impl<T> fmt::Debug for BroadcastStream<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BroadcastStream").finish()
    }
}

impl<T: 'static + Clone + Send> From<Receiver<T>> for BroadcastStream<T> {
    fn from(recv: Receiver<T>) -> Self {
        Self::new(recv)
    }
}
