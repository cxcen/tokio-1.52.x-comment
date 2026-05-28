use crate::io::AsyncRead;

use std::io;
use std::ops::DerefMut;
use std::pin::Pin;
use std::task::{Context, Poll};

/// 异步读取并缓冲字节。
///
/// 该特征类似 [`std::io::BufRead`]，但与异步任务系统集成。
/// 与会阻塞当前线程的 [`BufRead::fill_buf`] 不同，[`poll_fill_buf`] 在数据尚不可用时会注册
/// 当前任务的唤醒器并返回。
///
/// 操作 `AsyncBufRead` 值的便捷方法由 [`AsyncBufReadExt`] 提供。
///
/// [`std::io::BufRead`]: std::io::BufRead
/// [`poll_fill_buf`]: AsyncBufRead::poll_fill_buf
/// [`BufRead::fill_buf`]: std::io::BufRead::fill_buf
/// [`AsyncBufReadExt`]: crate::io::AsyncBufReadExt
pub trait AsyncBufRead: AsyncRead {
    /// 尝试返回内部缓冲区的内容；如果缓冲区为空，则从内部读取端读取更多数据。
    ///
    /// 成功时返回 `Poll::Ready(Ok(buf))`。
    ///
    /// 如果当前没有可读数据，该方法返回 `Poll::Pending`，并通过
    /// `cx.waker().wake_by_ref()` 安排当前任务在对象变为可读或关闭时收到通知。
    ///
    /// 这是一个较底层的接口，必须与 [`consume`] 配套使用。调用此方法本身并不会把返回的字节
    /// 标记为“已读”；如果之后直接调用 [`poll_read`]，仍可能再次得到相同内容。
    /// 因此，消费了返回切片中的多少字节，就必须用相同数量调用 [`consume`]，
    /// 避免同一批字节被返回两次。
    ///
    /// 返回空缓冲区表示流已经到达 EOF。
    ///
    /// [`poll_read`]: AsyncRead::poll_read
    /// [`consume`]: AsyncBufRead::consume
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>>;

    /// 告知缓冲区已有 `amt` 字节被消费，后续 [`poll_read`] 不应再返回这些字节。
    ///
    /// 这是一个较底层的接口，必须与 [`poll_fill_buf`] 配套使用。
    /// 该函数不执行任何 I/O，只更新内部缓冲区的消费位置，表示上一次
    /// [`poll_fill_buf`] 返回的部分内容已经被调用方处理完毕。
    /// 如果没有先调用 [`poll_fill_buf`] 就调用它，具体行为取决于实现。
    ///
    /// `amt` 必须小于或等于最近一次 [`poll_fill_buf`] 返回缓冲区的字节数。
    ///
    /// [`poll_read`]: AsyncRead::poll_read
    /// [`poll_fill_buf`]: AsyncBufRead::poll_fill_buf
    fn consume(self: Pin<&mut Self>, amt: usize);
}

macro_rules! deref_async_buf_read {
    () => {
        fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
            Pin::new(&mut **self.get_mut()).poll_fill_buf(cx)
        }

        fn consume(mut self: Pin<&mut Self>, amt: usize) {
            Pin::new(&mut **self).consume(amt)
        }
    };
}

impl<T: ?Sized + AsyncBufRead + Unpin> AsyncBufRead for Box<T> {
    deref_async_buf_read!();
}

impl<T: ?Sized + AsyncBufRead + Unpin> AsyncBufRead for &mut T {
    deref_async_buf_read!();
}

impl<P> AsyncBufRead for Pin<P>
where
    P: DerefMut,
    P::Target: AsyncBufRead,
{
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        crate::util::pin_as_deref_mut(self).poll_fill_buf(cx)
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        crate::util::pin_as_deref_mut(self).consume(amt);
    }
}

impl AsyncBufRead for &[u8] {
    fn poll_fill_buf(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        Poll::Ready(Ok(*self))
    }

    fn consume(mut self: Pin<&mut Self>, amt: usize) {
        *self = &self[amt..];
    }
}

impl<T: AsRef<[u8]> + Unpin> AsyncBufRead for io::Cursor<T> {
    fn poll_fill_buf(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        Poll::Ready(io::BufRead::fill_buf(self.get_mut()))
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        io::BufRead::consume(self.get_mut(), amt);
    }
}
