use bytes::{Bytes, BytesMut};
use futures_core::stream::Stream;
use pin_project_lite::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::AsyncRead;

const DEFAULT_CAPACITY: usize = 4096;

pin_project! {
    /// 把一个 [`AsyncRead`] 转换成产出字节块的 [`Stream`]。
    ///
    /// 这是 [`StreamReader`] 的逆操作：`StreamReader` 把字节块 `Stream` 拼回
    /// `AsyncRead`，而 `ReaderStream` 把 `AsyncRead` 拆成 `Stream`，每次轮询产出
    /// 一块 `Bytes`。
    ///
    /// 该 stream 是 **fused（已熔断）**的：一旦底层 reader 返回 EOF（读到 0 字节）
    /// 或返回错误，内部 reader 会被置为 `None`，此后 `poll_next` 永远返回
    /// `Poll::Ready(None)`。注意错误也会终止 stream：错误作为最后一个
    /// `Some(Err(..))` 产出，之后流即结束。
    ///
    /// # Example
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> std::io::Result<()> {
    /// use tokio_stream::StreamExt;
    /// use tokio_util::io::ReaderStream;
    ///
    /// // Create a stream of data.
    /// let data = b"hello, world!";
    /// let mut stream = ReaderStream::new(&data[..]);
    ///
    /// // Read all of the chunks into a vector.
    /// let mut stream_contents = Vec::new();
    /// while let Some(chunk) = stream.next().await {
    ///    stream_contents.extend_from_slice(&chunk?);
    /// }
    ///
    /// // Once the chunks are concatenated, we should have the
    /// // original data.
    /// assert_eq!(stream_contents, data);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`AsyncRead`]: tokio::io::AsyncRead
    /// [`StreamReader`]: crate::io::StreamReader
    /// [`Stream`]: futures_core::Stream
    #[derive(Debug)]
    pub struct ReaderStream<R> {
        // 被包裹的 reader 本身。
        //
        // 当 stream 终止（EOF 或出错）后，此字段被置为 `None`，作为「已熔断」标记。
        #[pin]
        reader: Option<R>,
        // 工作缓冲区，用于复用分配、减少内存分配次数。
        buf: BytesMut,
        capacity: usize,
    }
}

impl<R: AsyncRead> ReaderStream<R> {
    /// 把一个 [`AsyncRead`] 转换成 item 类型为
    /// `Result<Bytes, std::io::Error>` 的 [`Stream`]。
    ///
    /// 当前默认容量为 4096 字节（4 KiB）。
    /// 该容量**不属于** semver 契约，未来版本可能在不触发主版本号变更的情况下调整。
    ///
    /// [`AsyncRead`]: tokio::io::AsyncRead
    /// [`Stream`]: futures_core::Stream
    pub fn new(reader: R) -> Self {
        ReaderStream {
            reader: Some(reader),
            buf: BytesMut::new(),
            capacity: DEFAULT_CAPACITY,
        }
    }

    /// 把一个 [`AsyncRead`] 转换成 item 类型为
    /// `Result<Bytes, std::io::Error>` 的 [`Stream`]，
    /// 并指定读缓冲区的初始容量。
    ///
    /// [`AsyncRead`]: tokio::io::AsyncRead
    /// [`Stream`]: futures_core::Stream
    pub fn with_capacity(reader: R, capacity: usize) -> Self {
        ReaderStream {
            reader: Some(reader),
            buf: BytesMut::with_capacity(capacity),
            capacity,
        }
    }
}

impl<R: AsyncRead> Stream for ReaderStream<R> {
    type Item = std::io::Result<Bytes>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        use crate::util::poll_read_buf;

        let mut this = self.as_mut().project();

        // reader 为 None 表示 stream 已熔断，直接返回 None。
        let reader = match this.reader.as_pin_mut() {
            Some(r) => r,
            None => return Poll::Ready(None),
        };

        // 缓冲区被前一次 `split` 取空后容量可能归零，这里按需重新预留 capacity 空间。
        if this.buf.capacity() == 0 {
            this.buf.reserve(*this.capacity);
        }

        match poll_read_buf(reader, cx, &mut this.buf) {
            Poll::Pending => Poll::Pending,
            // 出错：熔断 stream（reader 置 None），并把错误作为本次 item 产出。
            Poll::Ready(Err(err)) => {
                self.project().reader.set(None);
                Poll::Ready(Some(Err(err)))
            }
            // 读到 0 字节即 EOF：熔断 stream 并结束。
            Poll::Ready(Ok(0)) => {
                self.project().reader.set(None);
                Poll::Ready(None)
            }
            // 读到数据：用 `split` 把已填充部分从工作缓冲区切出（零拷贝转移所有权），
            // `freeze` 成不可变 `Bytes` 产出；剩下的空间留给下次读取继续复用。
            Poll::Ready(Ok(_)) => {
                let chunk = this.buf.split();
                Poll::Ready(Some(Ok(chunk.freeze())))
            }
        }
    }
}
