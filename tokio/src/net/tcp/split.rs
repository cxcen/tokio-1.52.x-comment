//! `TcpStream` 的借用拆分支持。
//!
//! `TcpStream::split` 会在不转移 socket 所有权的情况下，把一个
//! `TcpStream` 临时拆成 `ReadHalf` 和 `WriteHalf`。读半部实现
//! `AsyncRead`，写半部实现 `AsyncWrite`，两个 half 的生命周期都被原始
//! stream 的可变借用约束，因此不能比原始 stream 活得更久。
//!
//! 与通用的 `AsyncRead + AsyncWrite` split 相比，这个专用 split 不需要额外
//! 分配或锁；类型系统保证读写 half 指向同一个已注册的 TCP socket，并把唤醒、
//! readiness 缓存和关闭方向继续委托给底层 `TcpStream`。

use crate::io::{AsyncRead, AsyncWrite, Interest, ReadBuf, Ready};
use crate::net::TcpStream;

use std::future::poll_fn;
use std::io;
use std::net::{Shutdown, SocketAddr};
use std::pin::Pin;
use std::task::{Context, Poll};

cfg_io_util! {
    use bytes::BufMut;
}

/// [`TcpStream`] 的借用读半部，由 [`split`] 创建。
///
/// `ReadHalf` 只持有原始 stream 的共享引用；实际 readiness、waker 注册和
/// `WouldBlock` 清理仍由底层 `TcpStream` 维护。通常通过 [`AsyncReadExt`]
/// 上的便捷方法执行读取。
///
/// [`TcpStream`]: TcpStream
/// [`split`]: TcpStream::split()
/// [`AsyncReadExt`]: trait@crate::io::AsyncReadExt
#[derive(Debug)]
pub struct ReadHalf<'a>(&'a TcpStream);

/// [`TcpStream`] 的借用写半部，由 [`split`] 创建。
///
/// 在该类型的 [`AsyncWrite`] 实现中，[`poll_shutdown`] 只关闭 TCP stream 的写方向；
/// 读方向仍可继续接收对端已经发送的数据，直到底层 socket 本身关闭。
///
/// `WriteHalf` 与读半部共享同一个 readiness registration。通常通过
/// [`AsyncWriteExt`] 上的便捷方法执行写入。
///
/// [`TcpStream`]: TcpStream
/// [`split`]: TcpStream::split()
/// [`AsyncWrite`]: trait@crate::io::AsyncWrite
/// [`poll_shutdown`]: fn@crate::io::AsyncWrite::poll_shutdown
/// [`AsyncWriteExt`]: trait@crate::io::AsyncWriteExt
#[derive(Debug)]
pub struct WriteHalf<'a>(&'a TcpStream);

pub(crate) fn split(stream: &mut TcpStream) -> (ReadHalf<'_>, WriteHalf<'_>) {
    (ReadHalf(&*stream), WriteHalf(&*stream))
}

impl ReadHalf<'_> {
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
    ///     let mut stream = TcpStream::connect("127.0.0.1:8000").await?;
    ///     let (mut read_half, _) = stream.split();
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
        self.0.poll_peek(cx, buf)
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
    ///     let mut stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///     let (mut read_half, _) = stream.split();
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
        self.0.ready(interest).await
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

    /// 返回该 stream 当前连接的远端地址。
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.0.peer_addr()
    }

    /// 返回该 stream 当前绑定的本地地址。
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
    pub fn try_write_vectored(&self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        self.0.try_write_vectored(bufs)
    }

    /// 返回该 stream 当前连接的远端地址。
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.0.peer_addr()
    }

    /// 返回该 stream 当前绑定的本地地址。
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

    #[inline]
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        // TCP 没有用户态刷新缓冲区，flush 对底层 socket 是空操作。
        Poll::Ready(Ok(()))
    }

    // 写半部上的 `poll_shutdown` 只关闭 stream 的写方向。
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.shutdown_std(Shutdown::Write).into()
    }
}

impl AsRef<TcpStream> for ReadHalf<'_> {
    fn as_ref(&self) -> &TcpStream {
        self.0
    }
}

impl AsRef<TcpStream> for WriteHalf<'_> {
    fn as_ref(&self) -> &TcpStream {
        self.0
    }
}
