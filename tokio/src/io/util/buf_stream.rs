use crate::io::util::{BufReader, BufWriter};
use crate::io::{AsyncBufRead, AsyncRead, AsyncSeek, AsyncWrite, ReadBuf};

use pin_project_lite::pin_project;
use std::io::{self, IoSlice, SeekFrom};
use std::pin::Pin;
use std::task::{Context, Poll};

pin_project! {
    /// 包装同时实现 [`AsyncWrite`] 和 [`AsyncRead`] 的类型，并同时缓冲输入与输出。
    ///
    /// 直接对双向 I/O 对象执行小块读写可能效率很低：每次 `write` 和每次 `read`
    /// 都可能进入系统调用路径。[`BufWriter`] 和 [`BufReader`] 分别缓解写方向和读方向
    /// 的问题，而 `BufStream` 将两者组合起来，使两个方向都拥有缓冲。
    #[derive(Debug)]
    #[cfg_attr(docsrs, doc(cfg(feature = "io-util")))]
    pub struct BufStream<RW> {
        #[pin]
        inner: BufReader<BufWriter<RW>>,
    }
}

impl<RW: AsyncRead + AsyncWrite> BufStream<RW> {
    /// 同时用 [`BufWriter`] 和 [`BufReader`] 包装一个双向 I/O 对象。
    ///
    /// 默认使用两个包装器各自的默认缓冲区容量。具体缓冲语义见 [`BufReader`]、
    /// [`BufWriter`] 和 [`BufStream`] 的文档。
    pub fn new(stream: RW) -> BufStream<RW> {
        BufStream {
            inner: BufReader::new(BufWriter::new(stream)),
        }
    }

    /// 使用指定的 [`BufReader`] 容量和 [`BufWriter`] 容量创建 `BufStream`。
    ///
    /// 读缓冲区和写缓冲区互不共享容量；读方向预读的数据和写方向尚未刷新的数据
    /// 分别由内部两个包装器维护。
    pub fn with_capacity(
        reader_capacity: usize,
        writer_capacity: usize,
        stream: RW,
    ) -> BufStream<RW> {
        BufStream {
            inner: BufReader::with_capacity(
                reader_capacity,
                BufWriter::with_capacity(writer_capacity, stream),
            ),
        }
    }

    /// 获取底层 I/O 对象的共享引用。
    ///
    /// 不建议直接读写底层对象，因为这会绕过 `BufStream` 已经预读或尚未刷新的缓冲区。
    pub fn get_ref(&self) -> &RW {
        self.inner.get_ref().get_ref()
    }

    /// 获取底层 I/O 对象的可变引用。
    ///
    /// 不建议直接读写底层对象，因为这会绕过 `BufStream` 已经预读或尚未刷新的缓冲区。
    pub fn get_mut(&mut self) -> &mut RW {
        self.inner.get_mut().get_mut()
    }

    /// 获取底层 I/O 对象的固定可变引用。
    ///
    /// 不建议直接读写底层对象，因为这会绕过 `BufStream` 已经预读或尚未刷新的缓冲区。
    pub fn get_pin_mut(self: Pin<&mut Self>) -> Pin<&mut RW> {
        self.project().inner.get_pin_mut().get_pin_mut()
    }

    /// 消费该 `BufStream`，返回底层 I/O 对象。
    ///
    /// 注意：读缓冲区中尚未消费的数据和写缓冲区中尚未刷新的数据都会丢失。
    pub fn into_inner(self) -> RW {
        self.inner.into_inner().into_inner()
    }
}

impl<RW> From<BufReader<BufWriter<RW>>> for BufStream<RW> {
    fn from(b: BufReader<BufWriter<RW>>) -> Self {
        BufStream { inner: b }
    }
}

impl<RW> From<BufWriter<BufReader<RW>>> for BufStream<RW> {
    fn from(b: BufWriter<BufReader<RW>>) -> Self {
        // 将 `BufWriter<BufReader<RW>>` 拆开并重组成内部统一使用的
        // `BufReader<BufWriter<RW>>` 形状，同时保留两个方向各自的缓冲状态。
        let BufWriter {
            inner:
                BufReader {
                    inner,
                    buf: rbuf,
                    pos,
                    cap,
                    seek_state: rseek_state,
                },
            buf: wbuf,
            written,
            seek_state: wseek_state,
        } = b;

        BufStream {
            inner: BufReader {
                inner: BufWriter {
                    inner,
                    buf: wbuf,
                    written,
                    seek_state: wseek_state,
                },
                buf: rbuf,
                pos,
                cap,
                seek_state: rseek_state,
            },
        }
    }
}

impl<RW: AsyncRead + AsyncWrite> AsyncWrite for BufStream<RW> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.project().inner.poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.project().inner.poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.project().inner.poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.project().inner.poll_shutdown(cx)
    }
}

impl<RW: AsyncRead + AsyncWrite> AsyncRead for BufStream<RW> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.project().inner.poll_read(cx, buf)
    }
}

/// 在底层流中按字节偏移执行 seek。
///
/// 使用 `SeekFrom::Current(_)` 时，当前位置按“没有 `BufStream` 内部读缓冲区时底层流
/// 应处于的位置”计算。尚未刷新的写缓冲区会在 seek 前先写出。
///
/// seek 总会丢弃读缓冲区，即使目标位置本来落在缓冲区内部。这样可以保证紧接着
/// 调用 `.into_inner()` 时，返回的底层流位于与 `BufStream` 观察到的一致位置。
///
/// 更多语义见 [`AsyncSeek`]。
///
/// 注意：当 `SeekFrom::Current(n)` 中的 `n` 减去内部读缓冲区剩余长度会让 `i64`
/// 下溢时，实现会拆成两次 seek。若第二次 seek 返回错误，底层流会停留在
/// 相当于调用 `SeekFrom::Current(0)` 后的位置。
impl<RW: AsyncRead + AsyncWrite + AsyncSeek> AsyncSeek for BufStream<RW> {
    fn start_seek(self: Pin<&mut Self>, position: SeekFrom) -> io::Result<()> {
        self.project().inner.start_seek(position)
    }

    fn poll_complete(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        self.project().inner.poll_complete(cx)
    }
}

impl<RW: AsyncRead + AsyncWrite> AsyncBufRead for BufStream<RW> {
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        self.project().inner.poll_fill_buf(cx)
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        self.project().inner.consume(amt);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assert_unpin() {
        crate::is_unpin::<BufStream<()>>();
    }
}
