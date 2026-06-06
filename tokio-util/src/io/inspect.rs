use pin_project_lite::pin_project;
use std::io::{IoSlice, Result};
use std::pin::Pin;
use std::task::{ready, Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

pin_project! {
    /// 一个让你「窥视」正在被读取的数据的适配器。
    ///
    /// 它包裹一个 [`AsyncRead`]，并在每次 `poll_read` 成功后，把这一次新读进
    /// 缓冲区的字节切片传给闭包 `f`。典型用途是边读边对数据做哈希、计数或日志记录。
    ///
    /// 闭包只观测增量：每次只看到本次 `poll_read` 新填入的那一段，而不是整个缓冲区。
    pub struct InspectReader<R, F> {
        #[pin]
        reader: R,
        f: F,
    }
}

impl<R, F> InspectReader<R, F> {
    /// 新建一个 `InspectReader`，包裹 `reader`，并在每次读取调用提供新数据时调用 `f`。
    ///
    /// 仅在以下两种情况下闭包会收到空切片：底层 reader 没有把任何数据写入缓冲区
    /// 就返回（即到达 EOF），或者 `poll_read` 是用一个零长度缓冲区调用的。
    pub fn new(reader: R, f: F) -> InspectReader<R, F>
    where
        R: AsyncRead,
        F: FnMut(&[u8]),
    {
        InspectReader { reader, f }
    }

    /// 消费该 `InspectReader`，取回被包裹的 reader。
    pub fn into_inner(self) -> R {
        self.reader
    }
}

impl<R: AsyncRead, F: FnMut(&[u8])> AsyncRead for InspectReader<R, F> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<Result<()>> {
        let me = self.project();
        // 记录读取前已填充长度，读取后用它切出「本次新增」的那一段交给闭包，
        // 从而保证 `f` 只看到增量数据而非整个缓冲区。
        let filled_length = buf.filled().len();
        ready!(me.reader.poll_read(cx, buf))?;
        (me.f)(&buf.filled()[filled_length..]);
        Poll::Ready(Ok(()))
    }
}

impl<R: AsyncWrite, F> AsyncWrite for InspectReader<R, F> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::result::Result<usize, std::io::Error>> {
        self.project().reader.poll_write(cx, buf)
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), std::io::Error>> {
        self.project().reader.poll_flush(cx)
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), std::io::Error>> {
        self.project().reader.poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<Result<usize>> {
        self.project().reader.poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.reader.is_write_vectored()
    }
}

pin_project! {
    /// 一个让你「窥视」正在被写出的数据的适配器。
    ///
    /// 它包裹一个 [`AsyncWrite`]，并在每次写入调用「成功写出」一段数据后，把这段
    /// 真正被底层接受的字节切片传给闭包 `f`。典型用途是边写边对数据做哈希、统计字节数等。
    pub struct InspectWriter<W, F> {
        #[pin]
        writer: W,
        f: F,
    }
}

impl<W, F> InspectWriter<W, F> {
    /// 新建一个 `InspectWriter`，包裹 `write`，并在每次写入调用成功写出数据后调用 `f`。
    ///
    /// 闭包 `f` 永远不会收到空切片。对于向量化写入，一次 `poll_write_vectored`
    /// 可能触发对 `f` 的多次调用——但每个传入的缓冲区最多只会触发一次。
    pub fn new(writer: W, f: F) -> InspectWriter<W, F>
    where
        W: AsyncWrite,
        F: FnMut(&[u8]),
    {
        InspectWriter { writer, f }
    }

    /// 消费该 `InspectWriter`，取回被包裹的 writer。
    pub fn into_inner(self) -> W {
        self.writer
    }
}

impl<W: AsyncWrite, F: FnMut(&[u8])> AsyncWrite for InspectWriter<W, F> {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<Result<usize>> {
        let me = self.project();
        let res = me.writer.poll_write(cx, buf);
        // 只有在底层确实接受了字节（count != 0）时才回调，因此 `f` 看到的始终是
        // 真正写出的前缀 `buf[..count]`，绝不会是空切片。
        if let Poll::Ready(Ok(count)) = res {
            if count != 0 {
                (me.f)(&buf[..count]);
            }
        }
        res
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        let me = self.project();
        me.writer.poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        let me = self.project();
        me.writer.poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<Result<usize>> {
        let me = self.project();
        let res = me.writer.poll_write_vectored(cx, bufs);
        // 底层返回的是「跨多个 buf 一共写出的总字节数」count。这里按顺序在各个
        // 缓冲区上分摊 count：对每个 buf 取 min(剩余 count, buf.len()) 作为本段
        // 实际写出的长度，回调一次后再从 count 中扣除；count 归零即停止。
        // 由此实现「每个缓冲区最多回调一次，且只回调真正写出的前缀」。
        if let Poll::Ready(Ok(mut count)) = res {
            for buf in bufs {
                if count == 0 {
                    break;
                }
                let size = count.min(buf.len());
                if size != 0 {
                    (me.f)(&buf[..size]);
                    count -= size;
                }
            }
        }
        res
    }

    fn is_write_vectored(&self) -> bool {
        self.writer.is_write_vectored()
    }
}

impl<W: AsyncRead, F> AsyncRead for InspectWriter<W, F> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        self.project().writer.poll_read(cx, buf)
    }
}
