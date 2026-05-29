use std::io;
use std::path::Path;

use std::os::unix::io::{AsFd, AsRawFd, BorrowedFd, FromRawFd, IntoRawFd, RawFd};

use crate::net::{UnixDatagram, UnixListener, UnixStream};

cfg_net_unix! {
    /// 尚未转换为 [`UnixStream`]、[`UnixDatagram`] 或 [`UnixListener`] 的 Unix socket。
    ///
    /// `UnixSocket` 直接持有操作系统 socket，提供“先配置、再连接、监听或转成 datagram”的
    /// 构建路径。调用方可以在 socket 交给 Tokio I/O driver 之前设置选项，并显式绑定到
    /// Unix socket 地址。
    ///
    /// `UnixSocket` 被丢弃时会关闭底层 socket。如果 socket 还没有转换为 stream、datagram
    /// 或 listener，则不会有 Tokio readiness registration 需要清理。
    ///
    /// 只有当 [`UnixStream::connect`]、[`UnixDatagram::bind`] 或 [`UnixListener::bind`]
    /// 的默认配置无法满足需求时，才需要直接使用 `UnixSocket`。普通连接、绑定和监听应优先使用
    /// 更高层 API，以减少平台 socket 选项和地址形式带来的差异。
    ///
    /// 调用 `UnixStream::connect(path)` 大致等价于：
    ///
    /// ```no_run
    /// use tokio::net::UnixSocket;
    /// use std::error::Error;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let dir = tempfile::tempdir().unwrap();
    ///     let path = dir.path().join("bind_path");
    ///     let socket = UnixSocket::new_stream()?;
    ///
    ///     let stream = socket.connect(path).await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    ///
    /// 调用 `UnixDatagram::bind(path)` 大致等价于：
    ///
    /// ```no_run
    /// use tokio::net::UnixSocket;
    /// use std::error::Error;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let dir = tempfile::tempdir().unwrap();
    ///     let path = dir.path().join("bind_path");
    ///     let socket = UnixSocket::new_datagram()?;
    ///     socket.bind(path)?;
    ///
    ///     let datagram = socket.datagram()?;
    ///
    ///     Ok(())
    /// }
    /// ```
    ///
    /// 调用 `UnixListener::bind(path)` 大致等价于：
    ///
    /// ```no_run
    /// use tokio::net::UnixSocket;
    /// use std::error::Error;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let dir = tempfile::tempdir().unwrap();
    ///     let path = dir.path().join("bind_path");
    ///     let socket = UnixSocket::new_stream()?;
    ///     socket.bind(path)?;
    ///
    ///     let listener = socket.listen(1024)?;
    ///
    ///     Ok(())
    /// }
    /// ```
    ///
    /// `UnixSocket` 没有直接暴露的 socket 选项，可以通过 [`AsRawFd`] 取得文件描述符，
    /// 再配合 [`socket2`] 或平台 API 设置。调用方需要保证这些设置发生在 socket 被转移给
    /// `UnixStream` / `UnixDatagram` / `UnixListener` 之前，并理解目标平台的 Unix socket
    /// 选项语义。
    ///
    /// [`RawFd`]: std::os::fd::RawFd
    /// [`RawSocket`]: https://doc.rust-lang.org/std/os/windows/io/type.RawSocket.html
    /// [`AsRawFd`]: std::os::fd::AsRawFd
    /// [`AsRawSocket`]: https://doc.rust-lang.org/std/os/windows/io/trait.AsRawSocket.html
    /// [`socket2`]: https://docs.rs/socket2/
    #[derive(Debug)]
    pub struct UnixSocket {
        inner: socket2::Socket,
    }
}

impl UnixSocket {
    fn ty(&self) -> socket2::Type {
        self.inner.r#type().unwrap()
    }

    /// 创建一个新的 Unix datagram socket。
    ///
    /// 这会以 `AF_UNIX` 和 `SOCK_DGRAM` 调用 `socket(2)`，并把结果设置为适合 Tokio 后续使用的
    /// nonblocking 状态。
    ///
    /// # 返回值
    ///
    /// 成功时返回新建的 [`UnixSocket`]；失败时返回操作系统创建 socket 时产生的错误。
    pub fn new_datagram() -> io::Result<UnixSocket> {
        UnixSocket::new(socket2::Type::DGRAM)
    }

    /// 创建一个新的 Unix stream socket。
    ///
    /// 这会以 `AF_UNIX` 和 `SOCK_STREAM` 调用 `socket(2)`，并把结果设置为适合 Tokio 后续连接或监听的
    /// nonblocking 状态。
    ///
    /// # 返回值
    ///
    /// 成功时返回新建的 [`UnixSocket`]；失败时返回操作系统创建 socket 时产生的错误。
    pub fn new_stream() -> io::Result<UnixSocket> {
        UnixSocket::new(socket2::Type::STREAM)
    }

    fn new(ty: socket2::Type) -> io::Result<UnixSocket> {
        #[cfg(any(
            target_os = "android",
            target_os = "dragonfly",
            target_os = "freebsd",
            target_os = "fuchsia",
            target_os = "illumos",
            target_os = "linux",
            target_os = "netbsd",
            target_os = "openbsd"
        ))]
        let ty = ty.nonblocking();
        let inner = socket2::Socket::new(socket2::Domain::UNIX, ty, None)?;
        #[cfg(not(any(
            target_os = "android",
            target_os = "dragonfly",
            target_os = "freebsd",
            target_os = "fuchsia",
            target_os = "illumos",
            target_os = "linux",
            target_os = "netbsd",
            target_os = "openbsd"
        )))]
        inner.set_nonblocking(true)?;
        Ok(UnixSocket { inner })
    }

    /// 将 socket 绑定到给定 Unix socket 路径。
    ///
    /// 这会调用操作系统的 `bind(2)`。绑定成功后，该 socket 的本地地址被固定；后续可调用
    /// [`listen`](Self::listen) 变成监听器，或调用 [`datagram`](Self::datagram) 变成
    /// datagram socket。
    pub fn bind(&self, path: impl AsRef<Path>) -> io::Result<()> {
        let addr = socket2::SockAddr::unix(path)?;
        self.inner.bind(&addr)
    }

    /// 将 socket 转换为 `UnixListener`。
    ///
    /// `backlog` 定义操作系统 accept 队列中最多保留多少个待接受连接。连接会在调用
    /// [`UnixListener::accept`] 时从队列中移出；当队列已满时，操作系统会开始拒绝或延迟新的
    /// 入站连接，具体表现取决于平台 Unix socket 实现。
    ///
    /// 对 [`new_datagram`] 创建的 socket 调用本函数会返回错误。
    ///
    /// 该方法调用 `listen(2)`，把已绑定 socket 标记为被动监听 socket。成功后底层 socket
    /// 的所有权转移给 `UnixListener` 并注册到 Tokio I/O driver。
    ///
    /// [`new_datagram`]: `UnixSocket::new_datagram`
    pub fn listen(self, backlog: u32) -> io::Result<UnixListener> {
        if self.ty() == socket2::Type::DGRAM {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                "listen cannot be called on a datagram socket",
            ));
        }

        self.inner.listen(backlog as i32)?;
        let mio = {
            use std::os::unix::io::{FromRawFd, IntoRawFd};

            let raw_fd = self.inner.into_raw_fd();
            unsafe { mio::net::UnixListener::from_raw_fd(raw_fd) }
        };

        UnixListener::new(mio)
    }

    /// 与指定 Unix socket 地址上的对端建立连接。
    ///
    /// 调用会消耗 `UnixSocket`。连接建立成功后，底层 socket 所有权转移给返回的
    /// [`UnixStream`]；如果连接失败，返回操作系统报告的错误。对于 nonblocking connect，
    /// 平台通常先返回 `EINPROGRESS`，Tokio 随后把 socket 注册到 I/O driver，并在可写
    /// readiness 到来后完成连接结果检查。
    ///
    /// 对 [`new_datagram`] 创建的 socket 调用本函数会返回错误。
    ///
    /// 该方法调用 `connect(2)`。取消等待连接的 future 会丢弃正在构建的 `UnixStream`，
    /// 底层 socket 随之关闭。
    ///
    /// [`new_datagram`]: `UnixSocket::new_datagram`
    pub async fn connect(self, path: impl AsRef<Path>) -> io::Result<UnixStream> {
        if self.ty() == socket2::Type::DGRAM {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                "connect cannot be called on a datagram socket",
            ));
        }

        let addr = socket2::SockAddr::unix(path)?;
        if let Err(err) = self.inner.connect(&addr) {
            if err.raw_os_error() != Some(libc::EINPROGRESS) {
                return Err(err);
            }
        }
        let mio = {
            use std::os::unix::io::{FromRawFd, IntoRawFd};

            let raw_fd = self.inner.into_raw_fd();
            unsafe { mio::net::UnixStream::from_raw_fd(raw_fd) }
        };

        UnixStream::connect_mio(mio).await
    }

    /// 将 socket 转换为 [`UnixDatagram`]。
    ///
    /// 对 [`new_stream`] 创建的 socket 调用本函数会返回错误。成功后底层 socket 的所有权转移给
    /// `UnixDatagram` 并注册到 Tokio I/O driver。
    ///
    /// [`new_stream`]: `UnixSocket::new_stream`
    pub fn datagram(self) -> io::Result<UnixDatagram> {
        if self.ty() == socket2::Type::STREAM {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                "datagram cannot be called on a stream socket",
            ));
        }
        let mio = {
            use std::os::unix::io::{FromRawFd, IntoRawFd};

            let raw_fd = self.inner.into_raw_fd();
            unsafe { mio::net::UnixDatagram::from_raw_fd(raw_fd) }
        };

        UnixDatagram::from_mio(mio)
    }
}

impl AsRawFd for UnixSocket {
    fn as_raw_fd(&self) -> RawFd {
        self.inner.as_raw_fd()
    }
}

impl AsFd for UnixSocket {
    fn as_fd(&self) -> BorrowedFd<'_> {
        unsafe { BorrowedFd::borrow_raw(self.as_raw_fd()) }
    }
}

impl FromRawFd for UnixSocket {
    unsafe fn from_raw_fd(fd: RawFd) -> UnixSocket {
        // 安全性：这里完全继承 `FromRawFd::from_raw_fd` 的前置条件；调用方已经保证
        // `fd` 是有效且唯一拥有的 Unix socket 描述符，`socket2::Socket` 接管后不会重复关闭。
        let inner = unsafe { socket2::Socket::from_raw_fd(fd) };
        UnixSocket { inner }
    }
}

impl IntoRawFd for UnixSocket {
    fn into_raw_fd(self) -> RawFd {
        self.inner.into_raw_fd()
    }
}
