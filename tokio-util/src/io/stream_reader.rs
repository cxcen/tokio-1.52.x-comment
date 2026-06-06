use bytes::Buf;
use futures_core::stream::Stream;
use futures_sink::Sink;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncBufRead, AsyncRead, ReadBuf};

/// 把一个产出字节块的 [`Stream`] 转换成 [`AsyncRead`]。
///
/// 该类型执行 [`ReaderStream`] 的逆操作：`ReaderStream` 把 `AsyncRead` 拆成字节块
/// `Stream`，而 `StreamReader` 把字节块 `Stream` 重新拼成 `AsyncRead`。它内部缓存
/// 当前正在消费的「一块」数据（`chunk`），`poll_read` 时先尽量从这块里拷贝，拷空后
/// 才向底层 stream 拉取下一块。
///
/// 该类型同时实现了 [`AsyncBufRead`] trait，因此可以用它把字节块 `Stream` 逐行读取。
/// 见下方示例。
///
/// # Example
///
/// ```
/// use bytes::Bytes;
/// use tokio::io::{AsyncReadExt, Result};
/// use tokio_util::io::StreamReader;
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
///
/// // Create a stream from an iterator.
/// let stream = tokio_stream::iter(vec![
///     Result::Ok(Bytes::from_static(&[0, 1, 2, 3])),
///     Result::Ok(Bytes::from_static(&[4, 5, 6, 7])),
///     Result::Ok(Bytes::from_static(&[8, 9, 10, 11])),
/// ]);
///
/// // Convert it to an AsyncRead.
/// let mut read = StreamReader::new(stream);
///
/// // Read five bytes from the stream.
/// let mut buf = [0; 5];
/// read.read_exact(&mut buf).await?;
/// assert_eq!(buf, [0, 1, 2, 3, 4]);
///
/// // Read the rest of the current chunk.
/// assert_eq!(read.read(&mut buf).await?, 3);
/// assert_eq!(&buf[..3], [5, 6, 7]);
///
/// // Read the next chunk.
/// assert_eq!(read.read(&mut buf).await?, 4);
/// assert_eq!(&buf[..4], [8, 9, 10, 11]);
///
/// // We have now reached the end.
/// assert_eq!(read.read(&mut buf).await?, 0);
///
/// # Ok(())
/// # }
/// ```
///
/// 如果 stream 产出的错误类型不是 [`std::io::Error`]，可以先用 [`StreamExt`]
/// 对每个元素做 `map`，把错误转换过去：
///
/// ```
/// use bytes::Bytes;
/// use tokio::io::AsyncReadExt;
/// use tokio_util::io::StreamReader;
/// use tokio_stream::StreamExt;
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
///
/// // Create a stream from an iterator, including an error.
/// let stream = tokio_stream::iter(vec![
///     Result::Ok(Bytes::from_static(&[0, 1, 2, 3])),
///     Result::Ok(Bytes::from_static(&[4, 5, 6, 7])),
///     Result::Err("Something bad happened!")
/// ]);
///
/// // Use StreamExt to map the stream and error to a std::io::Error
/// let stream = stream.map(|result| result.map_err(|err| {
///     std::io::Error::new(std::io::ErrorKind::Other, err)
/// }));
///
/// // Convert it to an AsyncRead.
/// let mut read = StreamReader::new(stream);
///
/// // Read five bytes from the stream.
/// let mut buf = [0; 5];
/// read.read_exact(&mut buf).await?;
/// assert_eq!(buf, [0, 1, 2, 3, 4]);
///
/// // Read the rest of the current chunk.
/// assert_eq!(read.read(&mut buf).await?, 3);
/// assert_eq!(&buf[..3], [5, 6, 7]);
///
/// // Reading the next chunk will produce an error
/// let error = read.read(&mut buf).await.unwrap_err();
/// assert_eq!(error.kind(), std::io::ErrorKind::Other);
/// assert_eq!(error.into_inner().unwrap().to_string(), "Something bad happened!");
///
/// // We have now reached the end.
/// assert_eq!(read.read(&mut buf).await?, 0);
///
/// # Ok(())
/// # }
/// ```
///
/// 借助 [`AsyncBufRead`] 实现，你可以把字节块 `Stream` 逐行读取。注意这种场景下通常
/// 同样需要转换错误类型，做法见上面的第二个示例。
///
/// ```
/// use tokio::io::{Result, AsyncBufReadExt};
/// use tokio_util::io::StreamReader;
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
///
/// // Create a stream of byte chunks.
/// let stream = tokio_stream::iter(vec![
///     Result::Ok(b"The first line.\n".as_slice()),
///     Result::Ok(b"The second line.".as_slice()),
///     Result::Ok(b"\nThe third".as_slice()),
///     Result::Ok(b" line.\nThe fourth line.\nThe fifth line.\n".as_slice()),
/// ]);
///
/// // Convert it to an AsyncRead.
/// let mut read = StreamReader::new(stream);
///
/// // Loop through the lines from the `StreamReader`.
/// let mut line = String::new();
/// let mut lines = Vec::new();
/// loop {
///     line.clear();
///     let len = read.read_line(&mut line).await?;
///     if len == 0 { break; }
///     lines.push(line.clone());
/// }
///
/// // Verify that we got the lines we expected.
/// assert_eq!(
///     lines,
///     vec![
///         "The first line.\n",
///         "The second line.\n",
///         "The third line.\n",
///         "The fourth line.\n",
///         "The fifth line.\n",
///     ]
/// );
/// # Ok(())
/// # }
/// ```
///
/// [`AsyncRead`]: tokio::io::AsyncRead
/// [`AsyncBufRead`]: tokio::io::AsyncBufRead
/// [`Stream`]: futures_core::Stream
/// [`ReaderStream`]: crate::io::ReaderStream
/// [`StreamExt`]: https://docs.rs/tokio-stream/latest/tokio_stream/trait.StreamExt.html
#[derive(Debug)]
pub struct StreamReader<S, B> {
    // 这个字段是被 pin 的（底层 stream 需要按 pin 轮询）。
    inner: S,
    // 这个字段不被 pin。它缓存「当前块」：尚未被读完的那块数据，None 表示当前无缓存块。
    chunk: Option<B>,
}

impl<S, B, E> StreamReader<S, B>
where
    S: Stream<Item = Result<B, E>>,
    B: Buf,
    E: Into<std::io::Error>,
{
    /// 把字节块 stream 转换成 [`AsyncRead`]。
    ///
    /// stream 的 item 应是一个 [`Result`]，其 Ok 变体实现 [`Buf`] trait
    /// （例如 `Cursor<Vec<u8>>` 或 `Bytes`），Err 变体应可转换为 [io error]。
    ///
    /// [`Result`]: std::result::Result
    /// [`Buf`]: bytes::Buf
    /// [io error]: std::io::Error
    pub fn new(stream: S) -> Self {
        Self {
            inner: stream,
            chunk: None,
        }
    }

    /// 当前是否持有一块且其非空？（即缓存块存在且还有剩余字节可读。）
    fn has_chunk(&self) -> bool {
        if let Some(ref chunk) = self.chunk {
            chunk.remaining() > 0
        } else {
            false
        }
    }

    /// 消费该 `StreamReader`，返回一个二元组：底层 stream，以及内部缓冲块的 `Option`
    /// ——当缓冲块尚有未读元素时为 `Some`，否则为 `None`。
    pub fn into_inner_with_chunk(self) -> (S, Option<B>) {
        if self.has_chunk() {
            (self.inner, self.chunk)
        } else {
            (self.inner, None)
        }
    }
}

impl<S, B> StreamReader<S, B> {
    /// 获取底层 stream 的共享引用。
    ///
    /// 不建议直接从底层 stream 读取。
    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    /// 获取底层 stream 的可变引用。
    ///
    /// 不建议直接从底层 stream 读取。
    pub fn get_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    /// 获取底层 stream 的 pinned 可变引用。
    ///
    /// 不建议直接从底层 stream 读取。
    pub fn get_pin_mut(self: Pin<&mut Self>) -> Pin<&mut S> {
        self.project().inner
    }

    /// 消费该 `StreamReader`，返回底层 stream。
    ///
    /// 注意：内部缓冲区中任何残留的数据都会丢失。如果你还需要拿到内部缓冲区，
    /// 请改用 [`into_inner_with_chunk`]。
    ///
    /// [`into_inner_with_chunk`]: crate::io::StreamReader::into_inner_with_chunk
    pub fn into_inner(self) -> S {
        self.inner
    }
}

impl<S, B, E> AsyncRead for StreamReader<S, B>
where
    S: Stream<Item = Result<B, E>>,
    B: Buf,
    E: Into<std::io::Error>,
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        // 零长度目标缓冲区无需读取，直接成功返回（也避免无谓地向 stream 拉取数据）。
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        // 借助 AsyncBufRead::poll_fill_buf 拿到当前块可读的切片（必要时会拉取新块）。
        let inner_buf = match self.as_mut().poll_fill_buf(cx) {
            Poll::Ready(Ok(buf)) => buf,
            Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
            Poll::Pending => return Poll::Pending,
        };
        // 拷贝当前块与目标缓冲区两者剩余空间的较小值，并据此推进当前块的读游标。
        let len = std::cmp::min(inner_buf.len(), buf.remaining());
        buf.put_slice(&inner_buf[..len]);

        self.consume(len);
        Poll::Ready(Ok(()))
    }
}

impl<S, B, E> AsyncBufRead for StreamReader<S, B>
where
    S: Stream<Item = Result<B, E>>,
    B: Buf,
    E: Into<std::io::Error>,
{
    fn poll_fill_buf(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        loop {
            if self.as_mut().has_chunk() {
                // 已有非空缓存块，直接返回它当前可读的切片。
                // 这个 unwrap 很无奈，但无法避免：has_chunk 已确保 chunk 为 Some，
                // 借用检查器却要求重新 project 后再取，故只能再 unwrap 一次。
                let buf = self.project().chunk.as_ref().unwrap().chunk();
                return Poll::Ready(Ok(buf));
            } else {
                // 当前没有可读块，向底层 stream 拉取下一块。
                match self.as_mut().project().inner.poll_next(cx) {
                    Poll::Ready(Some(Ok(chunk))) => {
                        // 存下新块后回到循环顶部重判；这样万一拉到的是空块，会自动继续拉下一块。
                        *self.as_mut().project().chunk = Some(chunk);
                    }
                    // stream 产出错误：转换为 io::Error 返回。
                    Poll::Ready(Some(Err(err))) => return Poll::Ready(Err(err.into())),
                    // stream 结束：返回空切片，对外即表现为 EOF。
                    Poll::Ready(None) => return Poll::Ready(Ok(&[])),
                    Poll::Pending => return Poll::Pending,
                }
            }
        }
    }
    fn consume(self: Pin<&mut Self>, amt: usize) {
        if amt > 0 {
            // amt > 0 时必然有缓存块（调用方应在 poll_fill_buf 之后才 consume），
            // 否则 expect 触发 panic 以暴露误用。
            self.project()
                .chunk
                .as_mut()
                .expect("No chunk present")
                .advance(amt);
        }
    }
}

// 下面这段代码是对 pin-project-lite 本应生成的代码的手工展开。之所以手写，是因为
// pin-project-lite 在处理这个结构体时会触及递归深度上限而失败（该宏会逐行递归处理
// 文档注释，而本类型的文档极长）。

impl<S: Unpin, B> Unpin for StreamReader<S, B> {}

struct StreamReaderProject<'a, S, B> {
    inner: Pin<&'a mut S>,
    chunk: &'a mut Option<B>,
}

impl<S, B> StreamReader<S, B> {
    #[inline]
    fn project(self: Pin<&mut Self>) -> StreamReaderProject<'_, S, B> {
        // 安全性：我们规定当 `Self` 被 pin 时，只有 `inner` 字段需要保持 pin，并为此
        // 提供了对应的 `impl Unpin`（仅当 `S: Unpin` 时整体才 Unpin）。因此把 `inner`
        // 重新包成 `Pin<&mut S>`、而让 `chunk` 以普通可变引用暴露，是结构化 pinning 的
        // 合法投影：`chunk` 是 `Unpin` 字段，移动它不破坏任何 pin 不变量。
        let me = unsafe { Pin::into_inner_unchecked(self) };
        StreamReaderProject {
            inner: unsafe { Pin::new_unchecked(&mut me.inner) },
            chunk: &mut me.chunk,
        }
    }
}

impl<S: Sink<T, Error = E>, B, E, T> Sink<T> for StreamReader<S, B> {
    type Error = E;
    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.project().inner.poll_ready(cx)
    }

    fn start_send(self: Pin<&mut Self>, item: T) -> Result<(), Self::Error> {
        self.project().inner.start_send(item)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.project().inner.poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.project().inner.poll_close(cx)
    }
}
