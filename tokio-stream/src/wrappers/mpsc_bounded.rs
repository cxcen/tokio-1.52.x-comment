use crate::Stream;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::sync::mpsc::Receiver;

/// 将 [`tokio::sync::mpsc::Receiver`]（有界 mpsc 接收端）适配为 [`Stream`] 的包装器。
///
/// 把 `Receiver::recv().await` 封装成 `Stream`，逐条产出通道中的消息。
///
/// # 取值语义
///
/// - 收到消息：产出 `Some(T)`。
/// - 所有发送端（含所有 `Sender` 克隆与未用尽的 `Permit`）都被 drop 且缓冲耗尽：
///   产出 `None`，流结束。
/// - 调用 [`close`](Self::close) 后仍可继续把缓冲中剩余消息读完，直到 `None`。
///
/// # Example
///
/// ```
/// use tokio::sync::mpsc;
/// use tokio_stream::wrappers::ReceiverStream;
/// use tokio_stream::StreamExt;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), tokio::sync::mpsc::error::SendError<u8>> {
/// let (tx, rx) = mpsc::channel(2);
/// tx.send(10).await?;
/// tx.send(20).await?;
/// # // 提前 drop 发送端，避免 doc test 在等待消息时挂起
/// drop(tx);
///
/// let mut stream = ReceiverStream::new(rx);
/// assert_eq!(stream.next().await, Some(10));
/// assert_eq!(stream.next().await, Some(20));
/// assert_eq!(stream.next().await, None);
/// # Ok(())
/// # }
/// ```
///
/// [`tokio::sync::mpsc::Receiver`]: struct@tokio::sync::mpsc::Receiver
/// [`Stream`]: trait@crate::Stream
#[derive(Debug)]
pub struct ReceiverStream<T> {
    inner: Receiver<T>,
}

impl<T> ReceiverStream<T> {
    /// 创建一个 `ReceiverStream`。
    pub fn new(recv: Receiver<T>) -> Self {
        Self { inner: recv }
    }

    /// 取回内部的 `Receiver`。
    pub fn into_inner(self) -> Receiver<T> {
        self.inner
    }

    /// 关闭通道的接收端，但不丢弃它。
    ///
    /// 关闭后，发送端无法再投递新消息，但接收端仍可把已缓冲的消息**全部读出**。
    /// 任何已签发但尚未使用的 [`Permit`] 仍能成功发送其那一条消息。
    ///
    /// 要保证不丢消息，调用 `close()` 之后必须继续从流中接收，直到返回 `None`。
    ///
    /// [`Permit`]: struct@tokio::sync::mpsc::Permit
    pub fn close(&mut self) {
        self.inner.close();
    }
}

impl<T> Stream for ReceiverStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.poll_recv(cx)
    }

    /// 基于底层接收端返回流的长度边界。
    ///
    /// - 通道开启时返回 `(receiver.len(), None)`：已知至少有 `len` 条缓冲消息，
    ///   但上界未知（发送端还可能继续投递）。
    /// - 通道已关闭时返回 `(receiver.len(), Some(used_capacity))`，其中
    ///   `used_capacity = receiver.max_capacity() - receiver.capacity()`。
    ///   这把仍能发送一条消息的未用尽 [`Permit`] 也计入了上界，因此上界可能大于当前
    ///   缓冲条数 `len`。
    ///
    /// [`Permit`]: struct@tokio::sync::mpsc::Permit
    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.inner.is_closed() {
            let used_capacity = self.inner.max_capacity() - self.inner.capacity();
            (self.inner.len(), Some(used_capacity))
        } else {
            (self.inner.len(), None)
        }
    }
}

impl<T> AsRef<Receiver<T>> for ReceiverStream<T> {
    fn as_ref(&self) -> &Receiver<T> {
        &self.inner
    }
}

impl<T> AsMut<Receiver<T>> for ReceiverStream<T> {
    fn as_mut(&mut self) -> &mut Receiver<T> {
        &mut self.inner
    }
}

impl<T> From<Receiver<T>> for ReceiverStream<T> {
    fn from(recv: Receiver<T>) -> Self {
        Self::new(recv)
    }
}
