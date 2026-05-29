//! `UnixStream` 的借用拆分支持。
//!
//! `UnixStream::split` 会在不转移 socket 所有权的情况下，把一个 `UnixStream`
//! 临时拆成读半部和写半部。读半部实现 `AsyncRead`，写半部实现 `AsyncWrite`；
//! 两个 half 的生命周期都被原始 stream 的可变借用约束。
//!
//! 与通用的 `AsyncRead + AsyncWrite` split 相比，这个专用 split 不需要额外分配或锁；
//! 类型系统保证读写 half 指向同一个已注册的 Unix stream，并把 readiness 缓存、waker 和
//! 关闭方向继续委托给底层 `UnixStream`。

use crate::io::{AsyncRead, AsyncWrite, Interest, ReadBuf, Ready};
use crate::net::UnixStream;

use crate::net::unix::SocketAddr;
use std::io;
use std::net::Shutdown;
use std::pin::Pin;
use std::task::{Context, Poll};

cfg_io_util! {
    use bytes::BufMut;
}

/// [`UnixStream`] 的借用读半部，由 [`split`] 创建。
///
/// `ReadHalf` 只持有原始 stream 的共享引用；实际 readiness、waker 注册和
/// `WouldBlock` 清理仍由底层 `UnixStream` 维护。通常通过 [`AsyncReadExt`]
/// 上的便捷方法执行读取。
///
/// [`UnixStream`]: UnixStream
/// [`split`]: UnixStream::split()
/// [`AsyncReadExt`]: trait@crate::io::AsyncReadExt
#[derive(Debug)]
pub struct ReadHalf<'a>(&'a UnixStream);

/// [`UnixStream`] 的借用写半部，由 [`split`] 创建。
///
/// 在该类型的 [`AsyncWrite`] 实现中，[`poll_shutdown`] 只关闭 [`UnixStream`] 的写方向；
/// 读方向仍可继续接收对端已经发送的数据，直到底层 socket 本身关闭。
///
/// `WriteHalf` 与读半部共享同一个 readiness registration。通常通过
/// [`AsyncWriteExt`] 上的便捷方法执行写入。
///
/// [`UnixStream`]: UnixStream
/// [`split`]: UnixStream::split()
/// [`AsyncWrite`]: trait@crate::io::AsyncWrite
/// [`poll_shutdown`]: fn@crate::io::AsyncWrite::poll_shutdown
/// [`AsyncWriteExt`]: trait@crate::io::AsyncWriteExt
#[derive(Debug)]
pub struct WriteHalf<'a>(&'a UnixStream);

pub(crate) fn split(stream: &mut UnixStream) -> (ReadHalf<'_>, WriteHalf<'_>) {
    (ReadHalf(stream), WriteHalf(stream))
}

impl ReadHalf<'_> {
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
    /// 本方法等价于在底层 [`UnixStream::ready`] 上等待。
    ///
    /// [`try_read()`]: Self::try_read
    /// [`readable()`]: Self::readable
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦 readiness 事件被缓存，在一次读写尝试因
    /// `WouldBlock` 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    pub async fn ready(&self, interest: Interest) -> io::Result<Ready> {
        self.0.ready(interest).await
    }

    /// 等待 socket 变为可读。
    ///
    /// 本方法等价于 `ready(Interest::READABLE)`，通常与 `try_read()` 搭配使用。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦可读事件被缓存，在一次读取尝试因 `WouldBlock`
    /// 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    pub async fn readable(&self) -> io::Result<()> {
        self.0.readable().await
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
        self.0.try_read(buf)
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
            self.0.try_read_buf(buf)
        }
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
        self.0.try_read_vectored(bufs)
    }

    /// 返回该连接远端 half 的 socket 地址。
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.0.peer_addr()
    }

    /// 返回该连接本地 half 的 socket 地址。
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
}

impl WriteHalf<'_> {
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
    /// 本方法等价于在底层 [`UnixStream::ready`] 上等待。
    ///
    /// [`try_write()`]: Self::try_write
    /// [`writable()`]: Self::writable
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦 readiness 事件被缓存，在一次读写尝试因
    /// `WouldBlock` 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    pub async fn ready(&self, interest: Interest) -> io::Result<Ready> {
        self.0.ready(interest).await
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
        self.0.writable().await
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
        self.0.try_write(buf)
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
    pub fn try_write_vectored(&self, buf: &[io::IoSlice<'_>]) -> io::Result<usize> {
        self.0.try_write_vectored(buf)
    }

    /// 返回该连接远端 half 的 socket 地址。
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.0.peer_addr()
    }

    /// 返回该连接本地 half 的 socket 地址。
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
}

impl AsyncRead for ReadHalf<'_> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.0.poll_read_priv(cx, buf)
    }
}

impl AsyncWrite for WriteHalf<'_> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.0.poll_write_priv(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.0.poll_write_vectored_priv(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.shutdown_std(Shutdown::Write).into()
    }
}

impl AsRef<UnixStream> for ReadHalf<'_> {
    fn as_ref(&self) -> &UnixStream {
        self.0
    }
}

impl AsRef<UnixStream> for WriteHalf<'_> {
    fn as_ref(&self) -> &UnixStream {
        self.0
    }
}
