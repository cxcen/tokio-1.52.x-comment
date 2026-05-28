use std::io::{self, SeekFrom};
use std::ops::DerefMut;
use std::pin::Pin;
use std::task::{Context, Poll};

/// 异步调整流的位置。
///
/// 该特征类似 [`std::io::Seek`]，但与异步任务系统集成。
/// 与可能阻塞调用线程的 [`Seek::seek`] 不同，`start_seek` 只提交 seek 请求；
/// 真实完成状态由后续 `poll_complete` 观察。
///
/// 操作 `AsyncSeek` 值的便捷方法由 [`AsyncSeekExt`] 提供。
///
/// [`std::io::Seek`]: std::io::Seek
/// [`Seek::seek`]: std::io::Seek::seek()
/// [`AsyncSeekExt`]: crate::io::AsyncSeekExt
pub trait AsyncSeek {
    /// 尝试把流定位到指定字节偏移。
    ///
    /// 允许 seek 到流末尾之后的位置，但具体语义由实现决定。
    ///
    /// 如果该函数成功返回，表示 seek 任务已经提交。要判断它何时完成，应继续调用
    /// `poll_complete`。
    ///
    /// # 错误
    ///
    /// 如果已经有另一个 seek 正在进行，该函数可以返回 [`io::ErrorKind::Other`]。
    /// 为避免该错误，建议每次调用 `start_seek` 之前都先调用 `poll_complete`，
    /// 确认之前提交的 seek 已经完成。
    fn start_seek(self: Pin<&mut Self>, position: SeekFrom) -> io::Result<()>;

    /// 等待 seek 操作完成。
    ///
    /// 如果 seek 操作成功完成，该方法返回从流起始位置计算的新位置。
    /// 该位置之后可用于 [`SeekFrom::Start`]。
    ///
    /// 该返回位置只应在紧接 `start_seek` 之后信任。如果调用 `start_seek` 后又通过读写等操作
    /// 改变了当前位置，则返回值是否包含这些位置变化并未规定。同样，如果从未调用
    /// `start_seek`，`poll_complete` 返回真实位置还是某个占位值（例如 0）也未规定。
    ///
    /// # 错误
    ///
    /// seek 到负偏移会被视为错误。
    fn poll_complete(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>>;
}

macro_rules! deref_async_seek {
    () => {
        fn start_seek(mut self: Pin<&mut Self>, pos: SeekFrom) -> io::Result<()> {
            Pin::new(&mut **self).start_seek(pos)
        }

        fn poll_complete(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
            Pin::new(&mut **self).poll_complete(cx)
        }
    };
}

impl<T: ?Sized + AsyncSeek + Unpin> AsyncSeek for Box<T> {
    deref_async_seek!();
}

impl<T: ?Sized + AsyncSeek + Unpin> AsyncSeek for &mut T {
    deref_async_seek!();
}

impl<P> AsyncSeek for Pin<P>
where
    P: DerefMut,
    P::Target: AsyncSeek,
{
    fn start_seek(self: Pin<&mut Self>, pos: SeekFrom) -> io::Result<()> {
        crate::util::pin_as_deref_mut(self).start_seek(pos)
    }

    fn poll_complete(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        crate::util::pin_as_deref_mut(self).poll_complete(cx)
    }
}

impl<T: AsRef<[u8]> + Unpin> AsyncSeek for io::Cursor<T> {
    fn start_seek(mut self: Pin<&mut Self>, pos: SeekFrom) -> io::Result<()> {
        io::Seek::seek(&mut *self, pos).map(drop)
    }
    fn poll_complete(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<u64>> {
        Poll::Ready(Ok(self.get_mut().position()))
    }
}
