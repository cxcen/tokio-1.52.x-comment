use crate::Stream;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::sync::mpsc::UnboundedReceiver;

/// 将 [`tokio::sync::mpsc::UnboundedReceiver`]（无界 mpsc 接收端）适配为 [`Stream`]
/// 的包装器。
///
/// 与有界的 `ReceiverStream` 相同地把 `recv().await` 封装成 `Stream`，区别在于通道
/// 容量无上限：发送端永不因满而阻塞，因此不存在 `Permit` 概念。
///
/// # 取值语义
///
/// - 收到消息：产出 `Some(T)`。
/// - 所有发送端被 drop 且缓冲耗尽：产出 `None`，流结束。
/// - 调用 [`close`](Self::close) 后仍可把缓冲中剩余消息读完，直到 `None`。
///
/// # Example
///
/// ```
/// use tokio::sync::mpsc;
/// use tokio_stream::wrappers::UnboundedReceiverStream;
/// use tokio_stream::StreamExt;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), tokio::sync::mpsc::error::SendError<u8>> {
/// let (tx, rx) = mpsc::unbounded_channel();
/// tx.send(10)?;
/// tx.send(20)?;
/// # // 提前 drop 发送端，避免 doc test 在等待消息时挂起
/// drop(tx);
///
/// let mut stream = UnboundedReceiverStream::new(rx);
/// assert_eq!(stream.next().await, Some(10));
/// assert_eq!(stream.next().await, Some(20));
/// assert_eq!(stream.next().await, None);
/// # Ok(())
/// # }
/// ```
///
/// [`tokio::sync::mpsc::UnboundedReceiver`]: struct@tokio::sync::mpsc::UnboundedReceiver
/// [`Stream`]: trait@crate::Stream
#[derive(Debug)]
pub struct UnboundedReceiverStream<T> {
    inner: UnboundedReceiver<T>,
}

impl<T> UnboundedReceiverStream<T> {
    /// 创建一个 `UnboundedReceiverStream`。
    pub fn new(recv: UnboundedReceiver<T>) -> Self {
        Self { inner: recv }
    }

    /// 取回内部的 `UnboundedReceiver`。
    pub fn into_inner(self) -> UnboundedReceiver<T> {
        self.inner
    }

    /// 关闭通道的接收端，但不丢弃它。
    ///
    /// 关闭后发送端无法再投递新消息，但接收端仍可把已缓冲的消息全部读出。
    pub fn close(&mut self) {
        self.inner.close();
    }
}

impl<T> Stream for UnboundedReceiverStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.poll_recv(cx)
    }

    /// 基于底层接收端返回流的长度边界。
    ///
    /// - 通道开启时返回 `(receiver.len(), None)`：上界未知。
    /// - 通道关闭时返回 `(receiver.len(), receiver.len())`：剩余条数已确定，
    ///   不会再有新消息进入，上下界相等。
    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.inner.is_closed() {
            let len = self.inner.len();
            (len, Some(len))
        } else {
            (self.inner.len(), None)
        }
    }
}

impl<T> AsRef<UnboundedReceiver<T>> for UnboundedReceiverStream<T> {
    fn as_ref(&self) -> &UnboundedReceiver<T> {
        &self.inner
    }
}

impl<T> AsMut<UnboundedReceiver<T>> for UnboundedReceiverStream<T> {
    fn as_mut(&mut self) -> &mut UnboundedReceiver<T> {
        &mut self.inner
    }
}

impl<T> From<UnboundedReceiver<T>> for UnboundedReceiverStream<T> {
    fn from(recv: UnboundedReceiver<T>) -> Self {
        Self::new(recv)
    }
}
