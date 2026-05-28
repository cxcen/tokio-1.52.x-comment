use super::ReadBuf;
use std::io;
use std::ops::DerefMut;
use std::pin::Pin;
use std::task::{Context, Poll};

/// 从数据源异步读取字节。
///
/// 该特征类似 [`std::io::Read`]，但与异步任务系统集成。
/// 与会阻塞当前线程的 [`Read::read`] 不同，[`poll_read`] 在数据尚不可用时会注册当前任务的
/// 唤醒器并返回，让执行器可以继续推进其它任务。
///
/// `poll_read` 的返回值语义如下：
///
/// - `Poll::Ready(Ok(()))` 表示本次 poll 已把数据放入输出缓冲区。
///   实际读取字节数可通过 [`ReadBuf::filled`] 长度的增长量判断。
///   如果增长量为 0，表示到达 EOF，或输出缓冲区没有剩余容量
///   （即 `buf.remaining() == 0`）。
///
/// - `Poll::Pending` 表示没有向提供的缓冲区写入数据。I/O 对象当前不可读，但以后可能变为可读。
///   最重要的是：**当前任务已经安排在对象可读时被唤醒**。这与 `Future::poll`
///   的约定一致，调用方收到唤醒后应再次 poll。
///
/// - `Poll::Ready(Err(e))` 表示底层对象返回了标准 I/O 错误。
///
/// 该特征的方法只应在异步任务的 poll 上下文中使用。脱离任务上下文调用时，
/// 实现可以 `panic`，因为它无法取得用于注册唤醒的唤醒器。
///
/// 操作 `AsyncRead` 值的便捷方法由 [`AsyncReadExt`] 提供。
///
/// [`poll_read`]: AsyncRead::poll_read
/// [`std::io::Read`]: std::io::Read
/// [`Read::read`]: std::io::Read::read
/// [`AsyncReadExt`]: crate::io::AsyncReadExt
pub trait AsyncRead {
    /// 尝试从 `AsyncRead` 读取数据到 `buf`。
    ///
    /// 成功时返回 `Poll::Ready(Ok(()))`，并把数据写入 `buf` 尚未填充的区域。
    /// 如果没有读到数据（`buf.filled().len()` 没有变化），表示已经到达 EOF，
    /// 或输出缓冲区没有剩余容量（即 `buf.remaining() == 0`）。
    ///
    /// 如果当前没有可读数据，该方法返回 `Poll::Pending`，并通过 `cx.waker()`
    /// 安排当前任务在对象变为可读或关闭时收到通知。
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>>;
}

macro_rules! deref_async_read {
    () => {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut **self).poll_read(cx, buf)
        }
    };
}

impl<T: ?Sized + AsyncRead + Unpin> AsyncRead for Box<T> {
    deref_async_read!();
}

impl<T: ?Sized + AsyncRead + Unpin> AsyncRead for &mut T {
    deref_async_read!();
}

impl<P> AsyncRead for Pin<P>
where
    P: DerefMut,
    P::Target: AsyncRead,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        crate::util::pin_as_deref_mut(self).poll_read(cx, buf)
    }
}

impl AsyncRead for &[u8] {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let amt = std::cmp::min(self.len(), buf.remaining());
        let (a, b) = self.split_at(amt);
        buf.put_slice(a);
        *self = b;
        Poll::Ready(Ok(()))
    }
}

impl<T: AsRef<[u8]> + Unpin> AsyncRead for io::Cursor<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let pos = self.position();
        let slice: &[u8] = (*self).get_ref().as_ref();

        // 位置可能已经越过切片末尾；按 EOF 处理，不因为游标状态异常而 panic。
        if pos > slice.len() as u64 {
            return Poll::Ready(Ok(()));
        }

        let start = pos as usize;
        let amt = std::cmp::min(slice.len() - start, buf.remaining());
        // 上面对 `pos` 的边界检查保证这里的加法不会溢出。
        let end = start + amt;
        buf.put_slice(&slice[start..end]);
        self.set_position(end as u64);

        Poll::Ready(Ok(()))
    }
}
