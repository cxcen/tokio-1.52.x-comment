//! `UnixStream` 的拥有型拆分支持。
//!
//! `UnixStream::into_split` 会消耗原始 `UnixStream`，并返回可独立移动到不同任务中的
//! `OwnedReadHalf` 和 `OwnedWriteHalf`。两个 half 通过同一个 `Arc<UnixStream>`
//! 共享底层 socket：读半部实现 `AsyncRead`，写半部实现 `AsyncWrite`。
//!
//! 与通用的 `AsyncRead + AsyncWrite` split 相比，这个专用 split 仍复用底层
//! `UnixStream` 的 readiness registration，不引入额外 I/O 状态机；`Arc` 指针相等性用于
//! `reunite` 校验两个 half 是否来自同一次拆分。

use crate::io::{AsyncRead, AsyncWrite, Interest, ReadBuf, Ready};
use crate::net::UnixStream;

use crate::net::unix::SocketAddr;
use std::error::Error;
use std::net::Shutdown;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::{fmt, io};

cfg_io_util! {
    use bytes::BufMut;
}

/// [`UnixStream`] 的拥有型读半部，由 [`into_split`] 创建。
///
/// 该类型通过 `Arc` 持有底层 stream，可跨任务移动。实际 readiness、waker 注册和
/// `WouldBlock` 清理仍由共享的 `UnixStream` 维护；通常通过 [`AsyncReadExt`] 上的便捷方法读取。
///
/// [`UnixStream`]: crate::net::UnixStream
/// [`into_split`]: crate::net::UnixStream::into_split()
/// [`AsyncReadExt`]: trait@crate::io::AsyncReadExt
#[derive(Debug)]
pub struct OwnedReadHalf {
    inner: Arc<UnixStream>,
}

/// [`UnixStream`] 的拥有型写半部，由 [`into_split`] 创建。
///
/// 在该类型的 [`AsyncWrite`] 实现中，[`poll_shutdown`] 只关闭 stream 的写方向。
/// 默认丢弃写半部时也会关闭写方向；调用 [`forget`](OwnedWriteHalf::forget) 可以把这个关闭动作推迟到
/// 最后一个 half 被释放时。
///
/// 该类型与读半部共享同一个 readiness registration。通常通过 [`AsyncWriteExt`] 上的便捷方法写入。
///
/// [`UnixStream`]: crate::net::UnixStream
/// [`into_split`]: crate::net::UnixStream::into_split()
/// [`AsyncWrite`]: trait@crate::io::AsyncWrite
/// [`poll_shutdown`]: fn@crate::io::AsyncWrite::poll_shutdown
/// [`AsyncWriteExt`]: trait@crate::io::AsyncWriteExt
#[derive(Debug)]
pub struct OwnedWriteHalf {
    inner: Arc<UnixStream>,
    shutdown_on_drop: bool,
}

pub(crate) fn split_owned(stream: UnixStream) -> (OwnedReadHalf, OwnedWriteHalf) {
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
) -> Result<UnixStream, ReuniteError> {
    if Arc::ptr_eq(&read.inner, &write.inner) {
        write.forget();
        // API 只会暴露这两个 `Arc` half；上面已经丢弃写半部，所以这里的
        // `try_unwrap` 不应失败。
        Ok(Arc::try_unwrap(read.inner).expect("UnixStream: try_unwrap failed in reunite"))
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
    /// 尝试把两个拥有型 half 重新合并为原始 `UnixStream`。
    ///
    /// 只有当两个 half 来自同一次 [`into_split`] 调用时才会成功。成功路径会先取消写半部的
    /// drop-shutdown 行为，再通过 `Arc::try_unwrap` 收回唯一的底层 stream 所有权。
    ///
    /// [`into_split`]: crate::net::UnixStream::into_split()
    pub fn reunite(self, other: OwnedWriteHalf) -> Result<UnixStream, ReuniteError> {
        reunite(self, other)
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
        self.inner.ready(interest).await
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

    /// 返回该连接远端 half 的 socket 地址。
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.inner.peer_addr()
    }

    /// 返回该连接本地 half 的 socket 地址。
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
    /// 尝试把两个拥有型 half 重新合并为原始 `UnixStream`。
    ///
    /// 只有当两个 half 来自同一次 [`into_split`] 调用时才会成功。
    ///
    /// [`into_split`]: crate::net::UnixStream::into_split()
    pub fn reunite(self, other: OwnedReadHalf) -> Result<UnixStream, ReuniteError> {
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
    pub fn try_write_vectored(&self, buf: &[io::IoSlice<'_>]) -> io::Result<usize> {
        self.inner.try_write_vectored(buf)
    }

    /// 返回该连接远端 half 的 socket 地址。
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.inner.peer_addr()
    }

    /// 返回该连接本地 half 的 socket 地址。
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
        // Unix stream 没有用户态刷新缓冲区，flush 对底层 socket 是空操作。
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

impl AsRef<UnixStream> for OwnedReadHalf {
    fn as_ref(&self) -> &UnixStream {
        &self.inner
    }
}

impl AsRef<UnixStream> for OwnedWriteHalf {
    fn as_ref(&self) -> &UnixStream {
        &self.inner
    }
}
