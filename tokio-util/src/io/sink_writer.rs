use futures_sink::Sink;

use futures_core::stream::Stream;
use pin_project_lite::pin_project;
use std::io;
use std::pin::Pin;
use std::task::{ready, Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite};

pin_project! {
    /// 把一个产出字节块的 [`Sink`] 转换成 [`AsyncWrite`]。
    ///
    /// 每当你向这个 [`SinkWriter`] 写入数据时，传入的字节都会被转发给内部的
    /// [`Sink`]；当你对该 [`SinkWriter`] 调用 `shutdown` 时，内部 sink 被关闭
    /// （`poll_close`）。
    ///
    /// 该适配器接收一个 `Sink<&[u8]>` 并为其提供 [`AsyncWrite`] 实现。由于其中带有
    /// 生命周期参数（写入的是借用的切片而非自有数据），`Sink<&[u8]>` 这个 trait
    /// 相对少见、很少被直接实现。获得一个可用于此类型的 `Sink<&[u8]>` 主要有三种途径：
    ///
    ///  * 借助 codec 模块，为你的类型实现 [`Encoder`]`<&[u8]>` trait。
    ///  * 把一个 `Sink<Bytes>` 用 [`CopyToBytes`] 包裹起来（它会把切片复制成 `Bytes`）。
    ///  * 手动直接实现 `Sink<&[u8]>`。
    ///
    /// 相反方向的转换——为一个 [`AsyncWrite`] 实现 `Sink<_>`——则由 [`codec`] 模块完成。
    ///
    /// 关于写入语义：`poll_write` 先 `poll_ready` 等待内部 sink 就绪，再 `start_send`
    /// 把整个 `buf` 交出去，并直接返回 `buf.len()`——也就是说一次写入要么整块被接收、
    /// 要么因 sink 未就绪而挂起，不存在「部分写入」。`poll_flush` 转发到 sink 的
    /// `poll_flush`，`poll_shutdown` 转发到 sink 的 `poll_close`。内部 sink 的错误类型
    /// 通过 `Into<io::Error>` 转换为 I/O 错误向上传递。
    ///
    /// # Example
    ///
    /// ```
    /// use bytes::Bytes;
    /// use futures_util::SinkExt;
    /// use std::io::{Error, ErrorKind};
    /// use tokio::io::AsyncWriteExt;
    /// use tokio_util::io::{SinkWriter, CopyToBytes};
    /// use tokio_util::sync::PollSender;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Error> {
    /// // We use an mpsc channel as an example of a `Sink<Bytes>`.
    /// let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(1);
    /// let sink = PollSender::new(tx).sink_map_err(|_| Error::from(ErrorKind::BrokenPipe));
    ///
    /// // Wrap it in `CopyToBytes` to get a `Sink<&[u8]>`.
    /// let mut writer = SinkWriter::new(CopyToBytes::new(sink));
    ///
    /// // Write data to our interface...
    /// let data: [u8; 4] = [1, 2, 3, 4];
    /// let _ = writer.write(&data).await?;
    ///
    /// // ... and receive it.
    /// assert_eq!(data.as_slice(), &*rx.recv().await.unwrap());
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`AsyncWrite`]: tokio::io::AsyncWrite
    /// [`CopyToBytes`]: crate::io::CopyToBytes
    /// [`Encoder`]: crate::codec::Encoder
    /// [`Sink`]: futures_sink::Sink
    /// [`codec`]: crate::codec
    #[derive(Debug)]
    pub struct SinkWriter<S> {
        #[pin]
        inner: S,
    }
}

impl<S> SinkWriter<S> {
    /// 新建一个 [`SinkWriter`]。
    pub fn new(sink: S) -> Self {
        Self { inner: sink }
    }

    /// 获取底层 sink 的共享引用。
    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    /// 获取底层 sink 的可变引用。
    pub fn get_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    /// 消费该 [`SinkWriter`]，取回底层 sink。
    pub fn into_inner(self) -> S {
        self.inner
    }
}
impl<S, E> AsyncWrite for SinkWriter<S>
where
    for<'a> S: Sink<&'a [u8], Error = E>,
    E: Into<io::Error>,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        let mut this = self.project();

        ready!(this.inner.as_mut().poll_ready(cx).map_err(Into::into))?;
        match this.inner.as_mut().start_send(buf) {
            Ok(()) => Poll::Ready(Ok(buf.len())),
            Err(e) => Poll::Ready(Err(e.into())),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        self.project().inner.poll_flush(cx).map_err(Into::into)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        self.project().inner.poll_close(cx).map_err(Into::into)
    }
}

impl<S: Stream> Stream for SinkWriter<S> {
    type Item = S::Item;
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().inner.poll_next(cx)
    }
}

impl<S: AsyncRead> AsyncRead for SinkWriter<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.project().inner.poll_read(cx, buf)
    }
}
