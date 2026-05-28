//! 将分别实现 `AsyncRead` 和 `AsyncWrite` 的两个值组合成一个 I/O 句柄。

use crate::io::{AsyncBufRead, AsyncRead, AsyncWrite, ReadBuf};

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

/// 将一个读取端和一个写入端组合成单个句柄。
///
/// 组合后的值把读取操作转发给 `reader`，把写入、刷新和关闭操作转发给 `writer`。
/// 两个组件的所有权都保留在返回的 [`Join`] 中，可通过 `into_inner` 拆回。
pub fn join<R, W>(reader: R, writer: W) -> Join<R, W>
where
    R: AsyncRead,
    W: AsyncWrite,
{
    Join { reader, writer }
}

pin_project_lite::pin_project! {
    /// 组合读取端和写入端后得到的单个 I/O 句柄。
    ///
    /// 字段使用 pin 投影，以便在转发 poll 方法时不移动内部对象。
    #[derive(Debug)]
    pub struct Join<R, W> {
        #[pin]
        reader: R,
        #[pin]
        writer: W,
    }
}

impl<R, W> Join<R, W>
where
    R: AsyncRead,
    W: AsyncWrite,
{
    /// 将此 `Join` 拆回原始的 `AsyncRead` 和 `AsyncWrite` 组件。
    pub fn into_inner(self) -> (R, W) {
        (self.reader, self.writer)
    }

    /// 返回内部读取端的共享引用。
    pub fn reader(&self) -> &R {
        &self.reader
    }

    /// 返回内部写入端的共享引用。
    pub fn writer(&self) -> &W {
        &self.writer
    }

    /// 返回内部读取端的可变引用。
    pub fn reader_mut(&mut self) -> &mut R {
        &mut self.reader
    }

    /// 返回内部写入端的可变引用。
    pub fn writer_mut(&mut self) -> &mut W {
        &mut self.writer
    }

    /// 返回内部读取端的被固定可变引用。
    pub fn reader_pin_mut(self: Pin<&mut Self>) -> Pin<&mut R> {
        self.project().reader
    }

    /// 返回内部写入端的被固定可变引用。
    pub fn writer_pin_mut(self: Pin<&mut Self>) -> Pin<&mut W> {
        self.project().writer
    }
}

impl<R, W> AsyncRead for Join<R, W>
where
    R: AsyncRead,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<Result<(), io::Error>> {
        self.project().reader.poll_read(cx, buf)
    }
}

impl<R, W> AsyncWrite for Join<R, W>
where
    W: AsyncWrite,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        self.project().writer.poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        self.project().writer.poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        self.project().writer.poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<Result<usize, io::Error>> {
        self.project().writer.poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.writer.is_write_vectored()
    }
}

impl<R, W> AsyncBufRead for Join<R, W>
where
    R: AsyncBufRead,
{
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        self.project().reader.poll_fill_buf(cx)
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        self.project().reader.consume(amt)
    }
}
