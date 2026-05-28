use crate::io::util::DEFAULT_BUF_SIZE;
use crate::io::{AsyncBufRead, AsyncRead, AsyncSeek, AsyncWrite, ReadBuf};

use pin_project_lite::pin_project;
use std::io::{self, IoSlice, SeekFrom};
use std::pin::Pin;
use std::task::{ready, Context, Poll};
use std::{cmp, fmt, mem};

pin_project! {
    /// 为任意读取端增加缓冲能力。
    ///
    /// 直接频繁调用 [`AsyncRead`] 可能效率很低。`BufReader` 会对底层读取端执行较少次、
    /// 较大块的读取，并把结果保存在内存缓冲区中；后续小读取可以直接从缓冲区满足。
    ///
    /// 当程序对同一个文件或网络套接字进行*小块且重复*的读取时，`BufReader` 通常能
    /// 降低系统调用次数。若每次都读取大量数据，或者只读取一两次，它通常没有帮助；
    /// 对 `Vec<u8>` 这类已经在内存中的来源也没有额外优势。
    ///
    /// 丢弃 `BufReader` 时，内部尚未消费的缓冲数据会被丢弃。对同一个流创建多个
    /// `BufReader` 可能导致其中一个实例预读的数据被另一个实例看不见，从而造成数据丢失。
    #[cfg_attr(docsrs, doc(cfg(feature = "io-util")))]
    pub struct BufReader<R> {
        #[pin]
        pub(super) inner: R,
        pub(super) buf: Box<[u8]>,
        pub(super) pos: usize,
        pub(super) cap: usize,
        pub(super) seek_state: SeekState,
    }
}

impl<R: AsyncRead> BufReader<R> {
    /// 使用默认缓冲区容量创建 `BufReader`。
    ///
    /// 当前默认容量为 8 KB，但该值属于实现细节，未来版本可能调整。
    pub fn new(inner: R) -> Self {
        Self::with_capacity(DEFAULT_BUF_SIZE, inner)
    }

    /// 使用指定缓冲区容量创建 `BufReader`。
    pub fn with_capacity(capacity: usize, inner: R) -> Self {
        let buffer = vec![0; capacity];
        Self {
            inner,
            buf: buffer.into_boxed_slice(),
            pos: 0,
            cap: 0,
            seek_state: SeekState::Init,
        }
    }

    /// 获取底层读取端的共享引用。
    ///
    /// 不建议直接从底层读取端读取数据，因为这会绕过 `BufReader` 已经预读的缓冲区。
    pub fn get_ref(&self) -> &R {
        &self.inner
    }

    /// 获取底层读取端的可变引用。
    ///
    /// 不建议直接从底层读取端读取数据，因为这会绕过 `BufReader` 已经预读的缓冲区。
    pub fn get_mut(&mut self) -> &mut R {
        &mut self.inner
    }

    /// 获取底层读取端的固定可变引用。
    ///
    /// 不建议直接从底层读取端读取数据，因为这会绕过 `BufReader` 已经预读的缓冲区。
    pub fn get_pin_mut(self: Pin<&mut Self>) -> Pin<&mut R> {
        self.project().inner
    }

    /// 消费该 `BufReader`，返回底层读取端。
    ///
    /// 注意：内部缓冲区中尚未消费的数据会丢失。
    pub fn into_inner(self) -> R {
        self.inner
    }

    /// 返回当前内部缓冲区中尚未消费的数据。
    ///
    /// 与 `fill_buf` 不同，即使缓冲区为空，该方法也不会尝试从底层读取端补充数据。
    pub fn buffer(&self) -> &[u8] {
        &self.buf[self.pos..self.cap]
    }

    /// 丢弃内部缓冲区中的所有数据。
    #[inline]
    fn discard_buffer(self: Pin<&mut Self>) {
        let me = self.project();
        *me.pos = 0;
        *me.cap = 0;
    }
}

impl<R: AsyncRead> AsyncRead for BufReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        // 没有已缓冲数据且调用方读取容量大于内部缓冲区时，直接读到底层输出缓冲区；
        // 这样可以避免先读进内部缓冲区再复制一次。
        if self.pos == self.cap && buf.remaining() >= self.buf.len() {
            let res = ready!(self.as_mut().get_pin_mut().poll_read(cx, buf));
            self.discard_buffer();
            return Poll::Ready(res);
        }
        let rem = ready!(self.as_mut().poll_fill_buf(cx))?;
        let amt = std::cmp::min(rem.len(), buf.remaining());
        buf.put_slice(&rem[..amt]);
        self.consume(amt);
        Poll::Ready(Ok(()))
    }
}

impl<R: AsyncRead> AsyncBufRead for BufReader<R> {
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        let me = self.project();

        // 已经消费到内部缓冲区末尾时，需要从底层读取端补充数据。
        // 这里使用 `>=` 而不是语义上更精确的 `==`，是为了让编译器确认
        // `pos..cap` 切片始终有效。
        if *me.pos >= *me.cap {
            debug_assert!(*me.pos == *me.cap);
            let mut buf = ReadBuf::new(me.buf);
            ready!(me.inner.poll_read(cx, &mut buf))?;
            *me.cap = buf.filled().len();
            *me.pos = 0;
        }
        Poll::Ready(Ok(&me.buf[*me.pos..*me.cap]))
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        let me = self.project();
        *me.pos = cmp::min(*me.pos + amt, *me.cap);
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum SeekState {
    /// 尚未调用 `start_seek`。
    Init,
    /// 已经调用 `start_seek`，但尚未调用 `poll_complete` 推进。
    Start(SeekFrom),
    /// 在 `n.checked_sub(remainder).is_none()` 分支中，等待第一次 `poll_complete` 完成。
    PendingOverflowed(i64),
    /// 正在等待 `poll_complete` 完成。
    Pending,
}

/// 在底层读取端中按字节偏移执行 seek。
///
/// 使用 `SeekFrom::Current(_)` 时，当前位置按“没有 `BufReader` 内部缓冲区时底层读取端
/// 应处于的位置”计算。也就是说，已经预读但尚未消费的字节会从当前偏移中扣除。
///
/// seek 总会丢弃内部缓冲区，即使目标位置本来落在缓冲区内部。这样可以保证紧接着
/// 调用 `.into_inner()` 时，返回的底层读取端位于与 `BufReader` 观察到的一致位置。
///
/// 更多语义见 [`AsyncSeek`]。
///
/// 注意：当 `SeekFrom::Current(n)` 中的 `n` 减去内部缓冲区剩余长度会让 `i64`
/// 下溢时，实现会拆成两次 seek。若第二次 seek 返回错误，底层读取端会停留在
/// 相当于调用 `SeekFrom::Current(0)` 后的位置。
impl<R: AsyncRead + AsyncSeek> AsyncSeek for BufReader<R> {
    fn start_seek(self: Pin<&mut Self>, pos: SeekFrom) -> io::Result<()> {
        // seek 可能需要拆成多步执行。`start_seek` 只能提交请求，不能保证操作完成；
        // `poll_complete` 需要 `Context` 并返回 `Poll`，因此必须把状态保存下来，
        // 由后续 `poll_complete` 真正推进。
        *self.project().seek_state = SeekState::Start(pos);
        Ok(())
    }

    fn poll_complete(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        let res = match mem::replace(self.as_mut().project().seek_state, SeekState::Init) {
            SeekState::Init => {
                // 1.x AsyncSeek 建议在 start_seek 前调用 poll_complete。
                // 没有 start_seek 时，poll_complete 的返回位置不需要保证准确；
                // 因此这里返回 0。
                return Poll::Ready(Ok(0));
            }
            SeekState::Start(SeekFrom::Current(n)) => {
                let remainder = (self.cap - self.pos) as i64;
                // 可以认为 remainder 能放进 i64；否则意味着分配了 8 EiB 级别的缓冲区。
                // 但某些底层读取端可能支持 `i64::MIN` 级别的相对 seek，
                // 因此仍要处理减去 remainder 时的下溢。
                if let Some(offset) = n.checked_sub(remainder) {
                    self.as_mut()
                        .get_pin_mut()
                        .start_seek(SeekFrom::Current(offset))?;
                } else {
                    // 先按内部缓冲区剩余量向后 seek，再应用原始偏移。
                    self.as_mut()
                        .get_pin_mut()
                        .start_seek(SeekFrom::Current(-remainder))?;
                    if self.as_mut().get_pin_mut().poll_complete(cx)?.is_pending() {
                        *self.as_mut().project().seek_state = SeekState::PendingOverflowed(n);
                        return Poll::Pending;
                    }

                    // https://github.com/rust-lang/rust/pull/61157#issuecomment-495932676
                    self.as_mut().discard_buffer();

                    self.as_mut()
                        .get_pin_mut()
                        .start_seek(SeekFrom::Current(n))?;
                }
                self.as_mut().get_pin_mut().poll_complete(cx)?
            }
            SeekState::PendingOverflowed(n) => {
                if self.as_mut().get_pin_mut().poll_complete(cx)?.is_pending() {
                    *self.as_mut().project().seek_state = SeekState::PendingOverflowed(n);
                    return Poll::Pending;
                }

                // https://github.com/rust-lang/rust/pull/61157#issuecomment-495932676
                self.as_mut().discard_buffer();

                self.as_mut()
                    .get_pin_mut()
                    .start_seek(SeekFrom::Current(n))?;
                self.as_mut().get_pin_mut().poll_complete(cx)?
            }
            SeekState::Start(pos) => {
                // Start/End seek 不依赖当前缓冲区剩余长度。
                self.as_mut().get_pin_mut().start_seek(pos)?;
                self.as_mut().get_pin_mut().poll_complete(cx)?
            }
            SeekState::Pending => self.as_mut().get_pin_mut().poll_complete(cx)?,
        };

        match res {
            Poll::Ready(res) => {
                self.discard_buffer();
                Poll::Ready(Ok(res))
            }
            Poll::Pending => {
                *self.as_mut().project().seek_state = SeekState::Pending;
                Poll::Pending
            }
        }
    }
}

impl<R: AsyncRead + AsyncWrite> AsyncWrite for BufReader<R> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_pin_mut().poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.get_pin_mut().poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.get_ref().is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_pin_mut().poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_pin_mut().poll_shutdown(cx)
    }
}

impl<R: fmt::Debug> fmt::Debug for BufReader<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BufReader")
            .field("reader", &self.inner)
            .field(
                "buffer",
                &format_args!("{}/{}", self.cap - self.pos, self.buf.len()),
            )
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assert_unpin() {
        crate::is_unpin::<BufReader<()>>();
    }
}
