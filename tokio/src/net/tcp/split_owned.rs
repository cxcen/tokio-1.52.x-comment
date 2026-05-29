//! `TcpStream` 的拥有型拆分支持。
//!
//! `TcpStream::into_split` 会消耗原始 `TcpStream`，并返回可独立移动到不同任务中的
//! `OwnedReadHalf` 和 `OwnedWriteHalf`。两个 half 通过同一个 `Arc<TcpStream>`
//! 共享底层 socket：读半部实现 `AsyncRead`，写半部实现 `AsyncWrite`。
//!
//! 与通用的 `AsyncRead + AsyncWrite` split 相比，这个专用 split 仍复用底层
//! `TcpStream` 的 readiness registration，不引入额外 I/O 状态机；`Arc` 指针相等性用于
//! `reunite` 校验两个 half 是否来自同一次拆分。

use crate::io::{AsyncRead, AsyncWrite, Interest, ReadBuf, Ready};
use crate::net::TcpStream;

use std::error::Error;
use std::future::poll_fn;
use std::net::{Shutdown, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::{fmt, io};

cfg_io_util! {
    use bytes::BufMut;
}

/// [`TcpStream`] 的拥有型读半部，由 [`into_split`] 创建。
///
/// 该类型通过 `Arc` 持有底层 stream，可跨任务移动。实际 readiness、waker 注册和
/// `WouldBlock` 清理仍由共享的 `TcpStream` 维护；通常通过 [`AsyncReadExt`] 上的便捷方法读取。
///
/// [`TcpStream`]: TcpStream
/// [`into_split`]: TcpStream::into_split()
/// [`AsyncReadExt`]: trait@crate::io::AsyncReadExt
#[derive(Debug)]
pub struct OwnedReadHalf {
    inner: Arc<TcpStream>,
}

/// [`TcpStream`] 的拥有型写半部，由 [`into_split`] 创建。
///
/// 在该类型的 [`AsyncWrite`] 实现中，[`poll_shutdown`] 只关闭 TCP stream 的写方向。
/// 默认丢弃写半部时也会关闭写方向；调用 [`forget`](OwnedWriteHalf::forget) 可以把这个关闭动作推迟到
/// 最后一个 half 被释放时。
///
/// 该类型与读半部共享同一个 readiness registration。通常通过 [`AsyncWriteExt`] 上的便捷方法写入。
///
/// [`TcpStream`]: TcpStream
/// [`into_split`]: TcpStream::into_split()
/// [`AsyncWrite`]: trait@crate::io::AsyncWrite
/// [`poll_shutdown`]: fn@crate::io::AsyncWrite::poll_shutdown
/// [`AsyncWriteExt`]: trait@crate::io::AsyncWriteExt
#[derive(Debug)]
pub struct OwnedWriteHalf {
    inner: Arc<TcpStream>,
    shutdown_on_drop: bool,
}

pub(crate) fn split_owned(stream: TcpStream) -> (OwnedReadHalf, OwnedWriteHalf) {
    let arc = Arc::new(stream);
    let read = OwnedReadHalf {
        inner: Arc::clone(&arc),
    };
    let write = OwnedWriteHalf {
        inner: arc,
        shutdown_on_drop: true,
    };
    (read, write)
}

pub(crate) fn reunite(
    read: OwnedReadHalf,
    write: OwnedWriteHalf,
) -> Result<TcpStream, ReuniteError> {
    if Arc::ptr_eq(&read.inner, &write.inner) {
        write.forget();
        // API 只会暴露这两个 `Arc` half；上面已经丢弃写半部，所以这里的
        // `try_unwrap` 不应失败。
        Ok(Arc::try_unwrap(read.inner).expect("TcpStream: try_unwrap failed in reunite"))
    } else {
        Err(ReuniteError(read, write))
    }
}

/// 表示两个 half 不是来自同一个 socket，因此不能重新合并。
#[derive(Debug)]
pub struct ReuniteError(pub OwnedReadHalf, pub OwnedWriteHalf);

impl fmt::Display for ReuniteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "tried to reunite halves that are not from the same socket"
        )
    }
}

impl Error for ReuniteError {}

impl OwnedReadHalf {
    /// 尝试把两个拥有型 half 重新合并为原始 `TcpStream`。
    ///
    /// 只有当两个 half 来自同一次 [`into_split`] 调用时才会成功。成功路径会先取消写半部的
    /// drop-shutdown 行为，再通过 `Arc::try_unwrap` 收回唯一的底层 stream 所有权。
    ///
    /// [`into_split`]: TcpStream::into_split()
    pub fn reunite(self, other: OwnedWriteHalf) -> Result<TcpStream, ReuniteError> {
        reunite(self, other)
    }

    /// 尝试窥视 socket 中的数据，但不从接收队列移除这些数据。
    ///
    /// 如果当前没有数据可读，本方法会把当前任务注册到读 readiness 上。与
    /// `poll_read` 一样，多次调用 `poll_peek` 时只有最近一次调用传入的
    /// `Context` 中的 `Waker` 会被保留并在后续 readiness 到来时唤醒。
    ///
    /// 更多语义见 [`TcpStream::poll_peek`] 的文档。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::io::{self, ReadBuf};
    /// use tokio::net::TcpStream;
    ///
    /// use std::future::poll_fn;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let stream = TcpStream::connect("127.0.0.1:8000").await?;
    ///     let (mut read_half, _) = stream.into_split();
    ///     let mut buf = [0; 10];
    ///     let mut buf = ReadBuf::new(&mut buf);
    ///
    ///     poll_fn(|cx| {
    ///         read_half.poll_peek(cx, &mut buf)
    ///     }).await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    ///
    /// [`TcpStream::poll_peek`]: TcpStream::poll_peek
    pub fn poll_peek(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<usize>> {
        self.inner.poll_peek(cx, buf)
    }

    /// 从已连接的远端窥视数据，但不从 socket 接收队列中移除。
    ///
    /// 成功时返回实际窥视到的字节数；下一次读取仍会看到同一段数据。更多语义见
    /// [`TcpStream::peek`] 的文档。
    ///
    /// [`TcpStream::peek`]: TcpStream::peek
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpStream;
    /// use tokio::io::AsyncReadExt;
    /// use std::error::Error;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     // 连接到对端
    ///     let stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///     let (mut read_half, _) = stream.into_split();
    ///
    ///     let mut b1 = [0; 10];
    ///     let mut b2 = [0; 10];
    ///
    ///     // 窥视数据
    ///     let n = read_half.peek(&mut b1).await?;
    ///
    ///     // 读取同一段数据
    ///     assert_eq!(n, read_half.read(&mut b2[..n]).await?);
    ///     assert_eq!(&b1[..n], &b2[..n]);
    ///
    ///     Ok(())
    /// }
    /// ```
    ///
    /// [`read`] 方法由 [`AsyncReadExt`] trait 提供。
    ///
    /// [`read`]: fn@crate::io::AsyncReadExt::read
    /// [`AsyncReadExt`]: trait@crate::io::AsyncReadExt
    pub async fn peek(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let mut buf = ReadBuf::new(buf);
        poll_fn(|cx| self.poll_peek(cx, &mut buf)).await
    }

    /// 等待任意一个请求的 readiness 状态出现。
    ///
    /// 本方法通常与 [`try_read()`] 搭配使用。相比 [`readable()`]，它会返回完整的
    /// [`Ready`] 集合，因此调用者可以同时检查 [`Ready::READABLE`] 和
    /// [`Ready::READ_CLOSED`]。
    ///
    /// readiness 是边沿触发缓存，可能出现假阳性：本方法完成后实际 I/O 仍可能返回
    /// `io::ErrorKind::WouldBlock`。它也可能返回空的 [`Ready`] 集合，所以调用者应始终
    /// 检查返回值；如果目标状态未置位，需要再次等待。
    ///
    /// 本方法等价于在底层 [`TcpStream::ready`] 上等待。
    ///
    /// [`try_read()`]: Self::try_read
    /// [`readable()`]: Self::readable
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦 readiness 事件被缓存，在一次读写尝试因
    /// `WouldBlock` 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    pub async fn ready(&self, interest: Interest) -> io::Result<Ready> {
        self.inner.ready(interest).await
    }

    /// 等待 socket 变为可读。
    ///
    /// 本方法等价于 `ready(Interest::READABLE)`，通常与 `try_read()` 搭配使用。
    ///
    /// 本方法也等价于在底层 [`TcpStream::ready`] 上等待可读状态。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦可读事件被缓存，在一次读取尝试因 `WouldBlock`
    /// 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    pub async fn readable(&self) -> io::Result<()> {
        self.inner.readable().await
    }

    /// 尝试把 stream 中的数据读入提供的缓冲区，并返回读取的字节数。
    ///
    /// 本方法只读取 socket 中已经到达的数据，不会等待新数据。由于 `try_read()` 是
    /// 非阻塞调用，缓冲区不需要被 future 保存，可以完全位于当前栈帧。
    ///
    /// 通常先等待 [`readable()`] 或 [`ready()`]，再调用本方法消耗 readiness。
    ///
    /// [`readable()`]: Self::readable()
    /// [`ready()`]: Self::ready()
    ///
    /// # 返回值
    ///
    /// 成功读取时返回 `Ok(n)`，其中 `n` 是读取的字节数。`n == 0` 表示以下两种情况之一：
    ///
    /// 1. stream 的读半部已经关闭，不会再产生数据。
    /// 2. 调用者传入的缓冲区长度为 0。
    ///
    /// 如果 stream 当前没有可读数据，返回 `Err(io::ErrorKind::WouldBlock)`，并清理已缓存的读
    /// readiness。
    pub fn try_read(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.inner.try_read(buf)
    }

    /// 尝试把 stream 中的数据读入一组缓冲区，并返回读取的总字节数。
    ///
    /// 数据会按顺序填充每个缓冲区，最后一个被写入的缓冲区可能只填充一部分。语义等价于把这些
    /// buffer 拼接后调用一次 [`try_read()`]。
    ///
    /// 本方法只读取已经到达的数据，不会等待新数据。由于 `try_read_vectored()` 是非阻塞调用，
    /// 缓冲区数组不需要被 future 保存，可以完全位于当前栈帧。
    ///
    /// 通常先等待 [`readable()`] 或 [`ready()`]，再调用本方法消耗 readiness。
    ///
    /// [`try_read()`]: Self::try_read()
    /// [`readable()`]: Self::readable()
    /// [`ready()`]: Self::ready()
    ///
    /// # 返回值
    ///
    /// 成功读取时返回 `Ok(n)`，其中 `n` 是读取的字节数。`Ok(0)` 表示 stream 的读半部已经关闭，
    /// 不会再产生数据。如果 stream 当前没有可读数据，返回
    /// `Err(io::ErrorKind::WouldBlock)`。
    pub fn try_read_vectored(&self, bufs: &mut [io::IoSliceMut<'_>]) -> io::Result<usize> {
        self.inner.try_read_vectored(bufs)
    }

    cfg_io_util! {
        /// 尝试把 stream 中的数据读入实现 [`BufMut`] 的缓冲区，推进缓冲区内部游标，并返回读取的字节数。
        ///
        /// 本方法只读取已经到达的数据，不会等待新数据。由于 `try_read_buf()` 是非阻塞调用，缓冲区
        /// 不需要被 future 保存，可以完全位于当前栈帧。
        ///
        /// 通常先等待 [`readable()`] 或 [`ready()`]，再调用本方法消耗 readiness。
        ///
        /// [`readable()`]: Self::readable()
        /// [`ready()`]: Self::ready()
        ///
        /// # 返回值
        ///
        /// 成功读取时返回 `Ok(n)`，其中 `n` 是读取的字节数。`Ok(0)` 表示 stream 的读半部已经关闭，
        /// 不会再产生数据。如果 stream 当前没有可读数据，返回
        /// `Err(io::ErrorKind::WouldBlock)`。
        pub fn try_read_buf<B: BufMut>(&self, buf: &mut B) -> io::Result<usize> {
            self.inner.try_read_buf(buf)
        }
    }

    /// 返回该 stream 当前连接的远端地址。
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.inner.peer_addr()
    }

    /// 返回该 stream 当前绑定的本地地址。
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }
}

impl AsyncRead for OwnedReadHalf {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.inner.poll_read_priv(cx, buf)
    }
}

impl OwnedWriteHalf {
    /// 尝试把两个拥有型 half 重新合并为原始 `TcpStream`。
    ///
    /// 只有当两个 half 来自同一次 [`into_split`] 调用时才会成功。
    ///
    /// [`into_split`]: TcpStream::into_split()
    pub fn reunite(self, other: OwnedReadHalf) -> Result<TcpStream, ReuniteError> {
        reunite(other, self)
    }

    /// 销毁写半部，但不立即关闭 stream 的写方向。
    ///
    /// 这会清除 `shutdown_on_drop` 标志，使写方向保持到读半部也释放为止；如果读半部已经被释放，
    /// 丢弃这个写半部会释放最后一个 `Arc`，从而关闭整个 stream。
    pub fn forget(mut self) {
        self.shutdown_on_drop = false;
        drop(self);
    }

    /// 等待任意一个请求的 readiness 状态出现。
    ///
    /// 本方法通常与 [`try_write()`] 搭配使用。相比 [`writable()`]，它会返回完整的
    /// [`Ready`] 集合，因此调用者可以同时检查 [`Ready::WRITABLE`] 和
    /// [`Ready::WRITE_CLOSED`]。
    ///
    /// readiness 是边沿触发缓存，可能出现假阳性：本方法完成后实际 I/O 仍可能返回
    /// `io::ErrorKind::WouldBlock`。它也可能返回空的 [`Ready`] 集合，所以调用者应始终
    /// 检查返回值；如果目标状态未置位，需要再次等待。
    ///
    /// 本方法等价于在底层 [`TcpStream::ready`] 上等待。
    ///
    /// [`try_write()`]: Self::try_write
    /// [`writable()`]: Self::writable
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦 readiness 事件被缓存，在一次读写尝试因
    /// `WouldBlock` 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    pub async fn ready(&self, interest: Interest) -> io::Result<Ready> {
        self.inner.ready(interest).await
    }

    /// 等待 socket 变为可写。
    ///
    /// 本方法等价于 `ready(Interest::WRITABLE)`，通常与 `try_write()` 搭配使用。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦可写事件被缓存，在一次写入尝试因 `WouldBlock`
    /// 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    pub async fn writable(&self) -> io::Result<()> {
        self.inner.writable().await
    }

    /// 尝试把一个缓冲区写入 stream，并返回写入的字节数。
    ///
    /// 本方法会尝试写入 `buf` 的全部内容，但底层 socket 可能只接受其中一部分。
    ///
    /// 通常先等待 `writable()`，再调用本方法消耗写 readiness。
    ///
    /// # 返回值
    ///
    /// 成功写入时返回 `Ok(n)`，其中 `n` 是写入的字节数。如果 stream 当前不可写，返回
    /// `Err(io::ErrorKind::WouldBlock)`，并清理已缓存的写 readiness。
    pub fn try_write(&self, buf: &[u8]) -> io::Result<usize> {
        self.inner.try_write(buf)
    }

    /// 尝试把一组缓冲区写入 stream，并返回写入的总字节数。
    ///
    /// 数据会按顺序从每个缓冲区写出，最后一个被读取的缓冲区可能只消耗一部分。语义等价于把这些
    /// buffer 拼接后调用一次 [`try_write()`]。
    ///
    /// 通常先等待 `writable()`，再调用本方法消耗写 readiness。
    ///
    /// [`try_write()`]: Self::try_write()
    ///
    /// # 返回值
    ///
    /// 成功写入时返回 `Ok(n)`，其中 `n` 是写入的字节数。如果 stream 当前不可写，返回
    /// `Err(io::ErrorKind::WouldBlock)`。
    pub fn try_write_vectored(&self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        self.inner.try_write_vectored(bufs)
    }

    /// 返回该 stream 当前连接的远端地址。
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.inner.peer_addr()
    }

    /// 返回该 stream 当前绑定的本地地址。
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }
}

impl Drop for OwnedWriteHalf {
    fn drop(&mut self) {
        if self.shutdown_on_drop {
            let _ = self.inner.shutdown_std(Shutdown::Write);
        }
    }
}

impl AsyncWrite for OwnedWriteHalf {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.inner.poll_write_priv(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.inner.poll_write_vectored_priv(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    #[inline]
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        // TCP 没有用户态刷新缓冲区，flush 对底层 socket 是空操作。
        Poll::Ready(Ok(()))
    }

    // 写半部上的 `poll_shutdown` 只关闭 stream 的写方向。
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        let res = self.inner.shutdown_std(Shutdown::Write);
        if res.is_ok() {
            Pin::into_inner(self).shutdown_on_drop = false;
        }
        res.into()
    }
}

impl AsRef<TcpStream> for OwnedReadHalf {
    fn as_ref(&self) -> &TcpStream {
        &self.inner
    }
}

impl AsRef<TcpStream> for OwnedWriteHalf {
    fn as_ref(&self) -> &TcpStream {
        &self.inner
    }
}
