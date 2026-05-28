use std::io::{self, IoSlice};
use std::ops::DerefMut;
use std::pin::Pin;
use std::task::{Context, Poll};

/// 异步写入字节。
///
/// 该特征类似 [`std::io::Write`]，但与异步任务系统集成。
/// 与会阻塞当前线程的 [`Write::write`] 不同，[`poll_write`] 在目标暂时不可写时会注册当前任务
/// 的唤醒器并返回，让执行器继续推进其它任务。
///
/// [`poll_write`] 的返回值语义如下：
///
/// - `Poll::Ready(Ok(n))` 表示本次 poll 已立即写入 `n` 字节。
///
/// - `Poll::Pending` 表示没有从提供的缓冲区写出数据。I/O 对象当前不可写，但以后可能变为可写。
///   最重要的是：**当前任务已经安排在对象可写时被唤醒**。这与 `Future::poll`
///   的约定一致，调用方收到唤醒后应再次 poll。
///
/// - `Poll::Ready(Err(e))` 表示底层对象返回了标准 I/O 错误。
///
/// 操作 `AsyncWrite` 值的便捷方法由 [`AsyncWriteExt`] 提供。
/// 大多数使用者会通过这些扩展方法调用 `write_all`、`flush` 等异步函数，
/// 而不是直接手写 poll 循环。
///
/// [`std::io::Write`]: std::io::Write
/// [`Write::write`]: std::io::Write::write()
/// [`poll_write`]: AsyncWrite::poll_write()
/// [`AsyncWriteExt`]: crate::io::AsyncWriteExt
pub trait AsyncWrite {
    /// 尝试把 `buf` 中的字节写入该对象。
    ///
    /// 成功时返回 `Poll::Ready(Ok(num_bytes_written))`。实现必须保证
    /// `num_bytes_written <= buf.len()`。返回 `0` 通常表示底层对象已经不能继续接收字节，
    /// 或者提供的缓冲区本身为空。
    ///
    /// 如果对象当前不可写，该方法返回 `Poll::Pending`，并通过 `cx.waker()`
    /// 安排当前任务在对象变为可写或关闭时收到通知。
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>>;

    /// 尝试刷新该对象，确保已经缓冲的数据被推进到底层目标。
    ///
    /// 成功时返回 `Poll::Ready(Ok(()))`。
    ///
    /// 如果刷新不能立即完成，该方法返回 `Poll::Pending`，并通过 `cx.waker()`
    /// 安排当前任务在对象能继续推进刷新时收到通知。
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>>;

    /// 发起或推进写半边关闭，并在 I/O 连接完全关闭后返回成功。
    ///
    /// 该方法用于异步关闭 I/O 连接。例如 TLS 连接关闭、代理连接上的 `TcpStream::shutdown`
    /// 或需要优雅关闭握手的协议，都可以在这里刷新最后的数据、继续读写握手消息，
    /// 并最终关闭底层流。
    ///
    /// `AsyncWrite` 实现者必须提供此方法。包装类型通常会把调用转发给内部对象；
    /// 基础类型则在这里实现真实关闭逻辑，或在无需关闭动作时直接返回 `Ok(().into())`。
    /// 如果包装了另一个 `AsyncWrite`，调用外层 `shutdown` 表示整个写链路都应关闭；
    /// 外层关闭逻辑执行后，还应继续关闭底层流。
    ///
    /// 调用 `shutdown` 隐含一次 `flush`。当此方法返回 `Ready` 时，表示关闭前已经成功完成刷新。
    /// 调用方不需要在 `shutdown` 前手动调用 `flush`，可以依赖 `shutdown` 写出所有待刷新的数据。
    ///
    /// # 返回值
    ///
    /// 此函数返回的 `Poll<io::Result<()>>` 含义如下：
    ///
    /// - `Poll::Ready(Ok(()))` 表示连接已经成功关闭，可以安全释放、drop 或关闭相关资源。
    ///   当前任务不会再因为这个关闭操作收到通知，I/O 对象本身通常也不再可用。
    ///
    /// - `Poll::Pending` 表示关闭已经开始但尚未完成，可能还需要更多 I/O 才能推进。
    ///   当前任务会在关闭操作可以继续时收到通知；被唤醒后应再次调用该方法。
    ///
    /// - `Poll::Ready(Err(e))` 表示关闭期间发生致命错误，关闭未能成功完成。
    ///   这通常意味着 I/O 对象已经不可继续使用。
    ///
    /// # 错误
    ///
    /// 此函数可以通过 `Err` 返回上面描述的普通 I/O 错误。此外，调用该方法后底层
    /// `Write::write` 可能不再可用，例如后续写入都会返回错误。建议一旦调用
    /// `shutdown`，就不要再调用 `write`。
    ///
    /// # 何时 panic
    ///
    /// 如果不在异步任务的 poll 上下文中调用，该函数可以 `panic`，因为无法注册后续唤醒。
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>>;

    /// 类似 [`poll_write`]，但从一组缓冲区切片中写入。
    ///
    /// 数据按缓冲区顺序写出，最后一个被读取的缓冲区可能只被部分消费。
    /// 该方法的行为必须等同于把所有缓冲区拼接后调用 [`write`]。
    ///
    /// 默认实现会选择第一个非空缓冲区调用 [`poll_write`]；如果没有非空缓冲区，
    /// 则传入空缓冲区。
    ///
    /// 成功时返回 `Poll::Ready(Ok(num_bytes_written))`。
    ///
    /// 如果对象当前不可写，该方法返回 `Poll::Pending`，并通过 `cx.waker()`
    /// 安排当前任务在对象变为可写或关闭时收到通知。
    ///
    /// # 说明
    ///
    /// 该方法应表现为一次单独的“原子”写动作。如果已经部分写入数据，就不能再返回错误或
    /// `Pending`，否则调用方无法判断哪些字节已经被消费。
    ///
    /// [`poll_write`]: AsyncWrite::poll_write
    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let buf = bufs
            .iter()
            .find(|b| !b.is_empty())
            .map_or(&[][..], |b| &**b);
        self.poll_write(cx, buf)
    }

    /// 判断该写入端是否提供高效的 [`poll_write_vectored`] 实现。
    ///
    /// 如果写入端没有覆盖默认 [`poll_write_vectored`] 实现，调用方为了性能可能应避免使用
    /// 分散写入，并把数据合并成单个缓冲区后再写入。
    ///
    /// 默认实现返回 `false`。
    ///
    /// [`poll_write_vectored`]: AsyncWrite::poll_write_vectored
    fn is_write_vectored(&self) -> bool {
        false
    }
}

macro_rules! deref_async_write {
    () => {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut **self).poll_write(cx, buf)
        }

        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bufs: &[IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut **self).poll_write_vectored(cx, bufs)
        }

        fn is_write_vectored(&self) -> bool {
            (**self).is_write_vectored()
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut **self).poll_flush(cx)
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut **self).poll_shutdown(cx)
        }
    };
}

impl<T: ?Sized + AsyncWrite + Unpin> AsyncWrite for Box<T> {
    deref_async_write!();
}

impl<T: ?Sized + AsyncWrite + Unpin> AsyncWrite for &mut T {
    deref_async_write!();
}

impl<P> AsyncWrite for Pin<P>
where
    P: DerefMut,
    P::Target: AsyncWrite,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        crate::util::pin_as_deref_mut(self).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        crate::util::pin_as_deref_mut(self).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        (**self).is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        crate::util::pin_as_deref_mut(self).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        crate::util::pin_as_deref_mut(self).poll_shutdown(cx)
    }
}

impl AsyncWrite for Vec<u8> {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(io::Write::write_vectored(&mut *self, bufs))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for io::Cursor<&mut [u8]> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(io::Write::write(&mut *self, buf))
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(io::Write::write_vectored(&mut *self, bufs))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(io::Write::flush(&mut *self))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}

impl AsyncWrite for io::Cursor<&mut Vec<u8>> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(io::Write::write(&mut *self, buf))
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(io::Write::write_vectored(&mut *self, bufs))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(io::Write::flush(&mut *self))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}

impl AsyncWrite for io::Cursor<Vec<u8>> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(io::Write::write(&mut *self, buf))
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(io::Write::write_vectored(&mut *self, bufs))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(io::Write::flush(&mut *self))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}

impl AsyncWrite for io::Cursor<Box<[u8]>> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(io::Write::write(&mut *self, buf))
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(io::Write::write_vectored(&mut *self, bufs))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(io::Write::flush(&mut *self))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}
