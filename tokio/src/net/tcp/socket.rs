use crate::net::{TcpListener, TcpStream};

use std::fmt;
use std::io;
use std::net::SocketAddr;

#[cfg(not(windows))]
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, IntoRawFd, RawFd};
use std::time::Duration;

cfg_windows! {
    use crate::os::windows::io::{AsRawSocket, FromRawSocket, IntoRawSocket, RawSocket, AsSocket, BorrowedSocket};
}

cfg_net! {
    /// 尚未转换为 `TcpStream` 或 `TcpListener` 的 TCP socket。
    ///
    /// `TcpSocket` 直接持有操作系统 socket，提供“先配置、再连接或监听”的构建路径。
    /// 调用方可以在 socket 交给 Tokio I/O driver 之前设置选项、绑定本地地址、调整 buffer
    /// 或使用平台专属能力；一旦调用 [`connect`](Self::connect) 或 [`listen`](Self::listen)，
    /// 底层 socket 的所有权会转移到 `TcpStream` 或 `TcpListener`。
    ///
    /// `TcpSocket` 被丢弃时会关闭底层 socket。如果 socket 还没有进入 `connect` 或 `listen`
    /// 阶段，则不会有 Tokio readiness registration 需要清理。
    ///
    /// 只有当 [`TcpStream::connect`] 和 [`TcpListener::bind`] 的默认配置无法满足需求时，
    /// 才需要直接使用 `TcpSocket`。普通客户端连接和服务端监听应优先使用更高层 API，以减少
    /// 平台 socket 选项带来的差异。
    ///
    /// 调用 `TcpStream::connect("127.0.0.1:8080")` 大致等价于：
    ///
    /// ```no_run
    /// use tokio::net::TcpSocket;
    ///
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let addr = "127.0.0.1:8080".parse().unwrap();
    ///
    ///     let socket = TcpSocket::new_v4()?;
    ///     let stream = socket.connect(addr).await?;
    /// # drop(stream);
    ///
    ///     Ok(())
    /// }
    /// ```
    ///
    /// 调用 `TcpListener::bind("127.0.0.1:8080")` 大致等价于：
    ///
    /// ```no_run
    /// use tokio::net::TcpSocket;
    ///
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let addr = "127.0.0.1:8080".parse().unwrap();
    ///
    ///     let socket = TcpSocket::new_v4()?;
    ///     // 在 Berkeley socket 派生平台上，这允许进程更快地重新绑定同一地址，
    ///     // 不必等待操作系统完全清理前一个 socket。
    ///     //
    ///     // Windows 上该选项可能允许重新绑定仍在使用的 socket，带来
    ///     // “socket hijacking” 风险，因此这里不会显式设置它。
    ///     // https://docs.microsoft.com/en-us/windows/win32/winsock/using-so-reuseaddr-and-so-exclusiveaddruse
    ///     socket.set_reuseaddr(true)?;
    ///     socket.bind(addr)?;
    ///
    ///     // 注意：`TcpListener::bind` 实际使用的 backlog 取决于平台和 Mio 默认值。
    ///     // 这里的 `1024` 只是演示如何显式传入 backlog，并不代表 Tokio 默认值。
    ///     let listener = socket.listen(1024)?;
    /// # drop(listener);
    ///
    ///     Ok(())
    /// }
    /// ```
    ///
    /// `TcpSocket` 没有直接暴露的 socket 选项，可以通过 [`AsRawFd`] / [`AsRawSocket`]
    /// 取得平台句柄，再配合 [`socket2`] 或平台 API 设置。调用方需要保证这些设置发生在
    /// socket 被转移给 `TcpStream` / `TcpListener` 之前，并理解平台选项是否会影响连接后
    /// 的行为。
    ///
    /// [`RawFd`]: https://doc.rust-lang.org/std/os/fd/type.RawFd.html
    /// [`RawSocket`]: https://doc.rust-lang.org/std/os/windows/io/type.RawSocket.html
    /// [`AsRawFd`]: https://doc.rust-lang.org/std/os/fd/trait.AsRawFd.html
    /// [`AsRawSocket`]: https://doc.rust-lang.org/std/os/windows/io/trait.AsRawSocket.html
    /// [`socket2`]: https://docs.rs/socket2/
    #[cfg_attr(docsrs, doc(alias = "connect_std"))]
    pub struct TcpSocket {
        inner: socket2::Socket,
    }
}

impl TcpSocket {
    /// 创建一个 IPv4 TCP socket。
    ///
    /// 该函数以 `AF_INET` 和 `SOCK_STREAM` 创建系统 socket，并把它设置为适合 Tokio
    /// 后续异步连接或监听的 nonblocking 状态。
    ///
    /// # 返回值
    ///
    /// 成功时返回新建的 `TcpSocket`；失败时返回操作系统创建 socket 时产生的错误。
    ///
    /// # 示例
    ///
    /// 创建 IPv4 socket 并开始监听。
    ///
    /// ```no_run
    /// use tokio::net::TcpSocket;
    ///
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let addr = "127.0.0.1:8080".parse().unwrap();
    ///     let socket = TcpSocket::new_v4()?;
    ///     socket.bind(addr)?;
    ///
    ///     let listener = socket.listen(128)?;
    /// # drop(listener);
    ///     Ok(())
    /// }
    /// ```
    pub fn new_v4() -> io::Result<TcpSocket> {
        TcpSocket::new(socket2::Domain::IPV4)
    }

    /// 创建一个 IPv6 TCP socket。
    ///
    /// 该函数以 `AF_INET6` 和 `SOCK_STREAM` 创建系统 socket，并把它设置为适合 Tokio
    /// 后续异步连接或监听的 nonblocking 状态。是否启用双栈行为取决于平台默认值和后续
    /// 选项配置。
    ///
    /// # 返回值
    ///
    /// 成功时返回新建的 `TcpSocket`；失败时返回操作系统创建 socket 时产生的错误。
    ///
    /// # 示例
    ///
    /// 创建 IPv6 socket 并开始监听。
    ///
    /// ```no_run
    /// use tokio::net::TcpSocket;
    ///
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let addr = "[::1]:8080".parse().unwrap();
    ///     let socket = TcpSocket::new_v6()?;
    ///     socket.bind(addr)?;
    ///
    ///     let listener = socket.listen(128)?;
    /// # drop(listener);
    ///     Ok(())
    /// }
    /// ```
    pub fn new_v6() -> io::Result<TcpSocket> {
        TcpSocket::new(socket2::Domain::IPV6)
    }

    fn new(domain: socket2::Domain) -> io::Result<TcpSocket> {
        let ty = socket2::Type::STREAM;
        #[cfg(any(
            target_os = "android",
            target_os = "dragonfly",
            target_os = "freebsd",
            target_os = "fuchsia",
            target_os = "illumos",
            target_os = "linux",
            target_os = "netbsd",
            target_os = "openbsd",
            target_os = "wasi",
        ))]
        let ty = ty.nonblocking();
        let inner = socket2::Socket::new(domain, ty, Some(socket2::Protocol::TCP))?;
        #[cfg(not(any(
            target_os = "android",
            target_os = "dragonfly",
            target_os = "freebsd",
            target_os = "fuchsia",
            target_os = "illumos",
            target_os = "linux",
            target_os = "netbsd",
            target_os = "openbsd",
            target_os = "wasi",
        )))]
        inner.set_nonblocking(true)?;
        Ok(TcpSocket { inner })
    }

    /// 设置该 socket 的 `SO_KEEPALIVE` 选项。
    ///
    /// 启用后，操作系统可以在连接长时间空闲时发送 keepalive 探测包。探测间隔、重试次数和
    /// 失败后的错误呈现方式通常由平台全局设置或额外 socket 选项控制，Tokio 不在此处增加
    /// 额外调度逻辑。
    pub fn set_keepalive(&self, keepalive: bool) -> io::Result<()> {
        self.inner.set_keepalive(keepalive)
    }

    /// 读取该 socket 当前的 `SO_KEEPALIVE` 选项值。
    pub fn keepalive(&self) -> io::Result<bool> {
        self.inner.keepalive()
    }

    /// 设置是否允许 socket 绑定到已使用的地址。
    ///
    /// 该选项通常映射到 `SO_REUSEADDR`，但具体语义高度依赖平台：Unix 系统常用于服务重启后
    /// 快速重新绑定本地地址，Windows 上则可能允许更宽松的地址复用。跨平台代码应只依赖
    /// 自己明确验证过的行为。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpSocket;
    ///
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let addr = "127.0.0.1:8080".parse().unwrap();
    ///
    ///     let socket = TcpSocket::new_v4()?;
    ///     socket.set_reuseaddr(true)?;
    ///     socket.bind(addr)?;
    ///
    ///     let listener = socket.listen(1024)?;
    /// # drop(listener);
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn set_reuseaddr(&self, reuseaddr: bool) -> io::Result<()> {
        self.inner.set_reuse_address(reuseaddr)
    }

    /// 读取该 socket 当前的 `SO_REUSEADDR` 选项值。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpSocket;
    ///
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let addr = "127.0.0.1:8080".parse().unwrap();
    ///
    ///     let socket = TcpSocket::new_v4()?;
    ///     socket.set_reuseaddr(true)?;
    ///     assert!(socket.reuseaddr().unwrap());
    ///     socket.bind(addr)?;
    ///
    ///     let listener = socket.listen(1024)?;
    ///     Ok(())
    /// }
    /// ```
    pub fn reuseaddr(&self) -> io::Result<bool> {
        self.inner.reuse_address()
    }

    /// 设置是否允许多个 socket 绑定到同一端口。
    ///
    /// 该选项通常映射到 `SO_REUSEPORT`，只在部分 Unix 系统上可用（不包括 Solaris、
    /// Illumos 和 Cygwin）。它常用于多进程或多线程服务把连接分摊到多个监听 socket；
    /// 实际负载分配、权限要求和与 `SO_REUSEADDR` 的组合行为由目标平台决定。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpSocket;
    ///
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let addr = "127.0.0.1:8080".parse().unwrap();
    ///
    ///     let socket = TcpSocket::new_v4()?;
    ///     socket.set_reuseport(true)?;
    ///     socket.bind(addr)?;
    ///
    ///     let listener = socket.listen(1024)?;
    ///     Ok(())
    /// }
    /// ```
    #[cfg(all(
        unix,
        not(target_os = "solaris"),
        not(target_os = "illumos"),
        not(target_os = "cygwin"),
    ))]
    #[cfg_attr(
        docsrs,
        doc(cfg(all(
            unix,
            not(target_os = "solaris"),
            not(target_os = "illumos"),
            not(target_os = "cygwin"),
        )))
    )]
    pub fn set_reuseport(&self, reuseport: bool) -> io::Result<()> {
        self.inner.set_reuse_port(reuseport)
    }

    /// 读取该 socket 当前的 `SO_REUSEPORT` 选项值。
    ///
    /// 该方法只在部分 Unix 系统上可用（不包括 Solaris、Illumos 和 Cygwin）。返回值只表示
    /// socket 当前选项状态，不保证其它 socket 也以兼容方式配置。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpSocket;
    ///
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let addr = "127.0.0.1:8080".parse().unwrap();
    ///
    ///     let socket = TcpSocket::new_v4()?;
    ///     socket.set_reuseport(true)?;
    ///     assert!(socket.reuseport().unwrap());
    ///     socket.bind(addr)?;
    ///
    ///     let listener = socket.listen(1024)?;
    ///     Ok(())
    /// }
    /// ```
    #[cfg(all(
        unix,
        not(target_os = "solaris"),
        not(target_os = "illumos"),
        not(target_os = "cygwin"),
    ))]
    #[cfg_attr(
        docsrs,
        doc(cfg(all(
            unix,
            not(target_os = "solaris"),
            not(target_os = "illumos"),
            not(target_os = "cygwin"),
        )))
    )]
    pub fn reuseport(&self) -> io::Result<bool> {
        self.inner.reuse_port()
    }

    /// 设置该 socket 的 TCP 发送缓冲区大小。
    ///
    /// 在大多数操作系统上，这会设置 `SO_SNDBUF`。内核可能根据最小值、最大值或内部记账需求
    /// 调整实际大小，因此后续读取到的值不一定等于传入值。
    pub fn set_send_buffer_size(&self, size: u32) -> io::Result<()> {
        self.inner.set_send_buffer_size(size as usize)
    }

    /// 返回该 socket 当前的 TCP 发送缓冲区大小。
    ///
    /// 在大多数操作系统上，这是 `SO_SNDBUF` 的当前值。
    ///
    /// 如果此前调用过 [`set_send_buffer_size`]，这里返回的值可能不同于传入参数，常见原因包括：
    ///
    /// * 操作系统可能对发送缓冲区设置平台相关的最小值和最大值，并对传入值进行截断。
    /// * Linux 会为了内部记账把传入值加倍，并从 `getsockopt(2)` 返回加倍后的结果。
    ///
    /// [`set_send_buffer_size`]: #method.set_send_buffer_size
    pub fn send_buffer_size(&self) -> io::Result<u32> {
        self.inner.send_buffer_size().map(|n| n as u32)
    }

    /// 设置该 socket 的 TCP 接收缓冲区大小。
    ///
    /// 在大多数操作系统上，这会设置 `SO_RCVBUF`。内核可能根据平台限制调整实际大小，因此
    /// 后续读取到的值不一定等于传入值。
    pub fn set_recv_buffer_size(&self, size: u32) -> io::Result<()> {
        self.inner.set_recv_buffer_size(size as usize)
    }

    /// 返回该 socket 当前的 TCP 接收缓冲区大小。
    ///
    /// 在大多数操作系统上，这是 `SO_RCVBUF` 的当前值。
    ///
    /// 如果此前调用过 [`set_recv_buffer_size`]，这里返回的值可能不同于传入参数，常见原因包括：
    ///
    /// * 操作系统可能对接收缓冲区设置平台相关的最小值和最大值，并对传入值进行截断。
    /// * Linux 会为了内部记账把传入值加倍，并从 `getsockopt(2)` 返回加倍后的结果。
    ///
    /// [`set_recv_buffer_size`]: #method.set_recv_buffer_size
    pub fn recv_buffer_size(&self) -> io::Result<u32> {
        self.inner.recv_buffer_size().map(|n| n as u32)
    }

    /// 通过 `SO_LINGER` 设置该 socket 的 linger 时长。
    ///
    /// `SO_LINGER` 控制连接关闭时仍有未发送数据的处理方式。非零 linger 可能要求系统在关闭
    /// socket 时等待数据发送完成或等待超时；这与 Tokio 的异步模型冲突，因为 drop 路径不能
    /// 阻塞运行时工作线程。
    ///
    /// 如果没有设置 `SO_LINGER`，关闭通常会尽快返回，剩余传输由内核按 TCP 规则继续处理。
    ///
    /// # 弃用原因
    ///
    /// 对 Tokio 管理的 socket 设置非零 `SO_LINGER` 通常是不正确的：关闭 socket 时可能阻塞
    /// 当前线程，进而阻塞同一线程上的其它异步任务。需要可靠完成写入和关闭协商时，应在协议
    /// 层显式调用 `shutdown()`，并按需读取 EOF 或等待对端确认。更多背景可参考：
    /// [The ultimate `SO_LINGER` page, or: why is my tcp not reliable](https://blog.netherlabs.nl/articles/2009/01/18/the-ultimate-so_linger-page-or-why-is-my-tcp-not-reliable)。
    ///
    /// 虽然该方法已弃用，但 Tokio 不会移除它，以保持已有代码的兼容性。
    ///
    /// 将 `SO_LINGER` 设置为零是特殊情况，不会产生等待发送完成的阻塞语义。需要这种强制复位
    /// 行为时，请使用 [`set_zero_linger`](Self::set_zero_linger)。
    #[deprecated = "`SO_LINGER` causes the socket to block the thread on drop"]
    pub fn set_linger(&self, dur: Option<Duration>) -> io::Result<()> {
        self.inner.set_linger(dur)
    }

    /// 把该 socket 的 `SO_LINGER` 设置为零。
    ///
    /// 这会让连接在 socket 被丢弃或关闭时执行强制中止（abortive close）。与正常的
    /// `FIN` / `ACK` 关闭握手不同，内核会向对端发送 TCP `RST`，并立即丢弃发送缓冲区中
    /// 尚未传输的数据。这样通常可以避免本端进入 `TIME_WAIT` 状态。
    ///
    /// # 破坏性语义
    ///
    /// 这是破坏性操作：操作系统中已经排队但尚未发出的数据会丢失，对端通常会看到
    /// "Connection Reset" 一类错误，而不是干净的 EOF。只有在协议允许丢弃未发送数据、
    /// 且调用方明确希望复位连接时才应使用它。关于 `SO_LINGER` 的更多背景见
    /// [`set_linger`](Self::set_linger)。
    pub fn set_zero_linger(&self) -> io::Result<()> {
        self.inner.set_linger(Some(Duration::ZERO))
    }

    /// 读取该 socket 当前的 `SO_LINGER` 设置。
    ///
    /// 返回值为 `None` 表示未启用 linger。关于 Tokio 中该选项的阻塞风险和零 linger 的
    /// 复位语义，参见 [`set_linger`] 与 [`set_zero_linger`]。
    ///
    /// [`set_linger`]: TcpSocket::set_linger
    /// [`set_zero_linger`]: TcpSocket::set_zero_linger
    pub fn linger(&self) -> io::Result<Option<Duration>> {
        self.inner.linger()
    }

    /// 设置该 socket 的 `TCP_NODELAY` 选项。
    ///
    /// 启用后会禁用 Nagle 算法，使小块数据也尽快发送；未启用时，内核可能暂存小包以减少
    /// 频繁发送。低延迟交互式协议常启用该选项，吞吐优先或批量传输协议则需要结合自身写入
    /// 聚合策略权衡。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpSocket;
    ///
    /// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
    /// let socket = TcpSocket::new_v4()?;
    ///
    /// socket.set_nodelay(true)?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        self.inner.set_tcp_nodelay(nodelay)
    }

    /// 读取该 socket 当前的 `TCP_NODELAY` 选项值。
    ///
    /// 关于该选项对小包发送时机的影响，参见 [`set_nodelay`]。
    ///
    /// [`set_nodelay`]: TcpSocket::set_nodelay
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpSocket;
    ///
    /// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
    /// let socket = TcpSocket::new_v4()?;
    ///
    /// println!("{:?}", socket.nodelay()?);
    /// # Ok(())
    /// # }
    /// ```
    pub fn nodelay(&self) -> io::Result<bool> {
        self.inner.tcp_nodelay()
    }

    /// 读取该 socket 的 `IPV6_TCLASS` 选项值。
    ///
    /// 关于写入该选项时的流量类别语义，参见 [`set_tclass_v6`]。
    ///
    /// [`set_tclass_v6`]: Self::set_tclass_v6
    // https://docs.rs/socket2/0.6.1/src/socket2/sys/unix.rs.html#2541
    #[cfg(any(
        target_os = "android",
        target_os = "dragonfly",
        target_os = "freebsd",
        target_os = "fuchsia",
        target_os = "linux",
        target_os = "macos",
        target_os = "netbsd",
        target_os = "openbsd",
        target_os = "cygwin",
    ))]
    #[cfg_attr(
        docsrs,
        doc(cfg(any(
            target_os = "android",
            target_os = "dragonfly",
            target_os = "freebsd",
            target_os = "fuchsia",
            target_os = "linux",
            target_os = "macos",
            target_os = "netbsd",
            target_os = "openbsd",
            target_os = "cygwin",
        )))
    )]
    pub fn tclass_v6(&self) -> io::Result<u32> {
        self.inner.tclass_v6()
    }

    /// 设置该 socket 的 `IPV6_TCLASS` 选项。
    ///
    /// 该值指定从该 socket 发出的 IPv6 包的 traffic class 字段。操作系统可能根据权限、
    /// 路由策略或网络接口能力忽略或调整这个值。
    ///
    /// # 注意
    ///
    /// 该设置通常不会影响 IPv4 socket。
    // https://docs.rs/socket2/0.6.1/src/socket2/sys/unix.rs.html#2566
    #[cfg(any(
        target_os = "android",
        target_os = "dragonfly",
        target_os = "freebsd",
        target_os = "fuchsia",
        target_os = "linux",
        target_os = "macos",
        target_os = "netbsd",
        target_os = "openbsd",
        target_os = "cygwin",
    ))]
    #[cfg_attr(
        docsrs,
        doc(cfg(any(
            target_os = "android",
            target_os = "dragonfly",
            target_os = "freebsd",
            target_os = "fuchsia",
            target_os = "linux",
            target_os = "macos",
            target_os = "netbsd",
            target_os = "openbsd",
            target_os = "cygwin",
        )))
    )]
    pub fn set_tclass_v6(&self, tclass: u32) -> io::Result<()> {
        self.inner.set_tclass_v6(tclass)
    }

    /// 读取该 socket 的 `IP_TOS` 选项值。
    ///
    /// 关于写入该选项时的 IPv4 服务类型语义，参见 [`set_tos_v4`]。
    ///
    /// [`set_tos_v4`]: Self::set_tos_v4
    // https://docs.rs/socket2/0.6.1/src/socket2/socket.rs.html#1585
    #[cfg(not(any(
        target_os = "fuchsia",
        target_os = "redox",
        target_os = "solaris",
        target_os = "illumos",
        target_os = "haiku",
        target_os = "wasi",
    )))]
    #[cfg_attr(
        docsrs,
        doc(cfg(not(any(
            target_os = "fuchsia",
            target_os = "redox",
            target_os = "solaris",
            target_os = "illumos",
            target_os = "haiku",
            target_os = "wasi",
        ))))
    )]
    pub fn tos_v4(&self) -> io::Result<u32> {
        self.inner.tos_v4()
    }

    /// 已弃用，请改用 [`tos_v4()`]。
    ///
    /// [`tos_v4()`]: Self::tos_v4
    #[deprecated(
        note = "`tos` related methods have been renamed `tos_v4` since they are IPv4-specific."
    )]
    #[doc(hidden)]
    #[cfg(not(any(
        target_os = "fuchsia",
        target_os = "redox",
        target_os = "solaris",
        target_os = "illumos",
        target_os = "haiku",
        target_os = "wasi",
    )))]
    #[cfg_attr(
        docsrs,
        doc(cfg(not(any(
            target_os = "fuchsia",
            target_os = "redox",
            target_os = "solaris",
            target_os = "illumos",
            target_os = "haiku",
            target_os = "wasi",
        ))))
    )]
    pub fn tos(&self) -> io::Result<u32> {
        self.tos_v4()
    }

    /// 设置该 socket 的 `IP_TOS` 选项。
    ///
    /// 该值指定从该 socket 发出的 IPv4 包的 type-of-service 字段。操作系统可能根据权限、
    /// QoS 策略或网络接口能力忽略或调整这个值。
    ///
    /// # 注意
    ///
    /// - 该设置通常不会影响 IPv6 socket。
    /// - Windows 上 `IP_TOS` 只在 [Windows 8+ 或 Windows Server 2012+](https://docs.microsoft.com/en-us/windows/win32/winsock/ipproto-ip-socket-options)
    ///   支持。
    // https://docs.rs/socket2/0.6.1/src/socket2/socket.rs.html#1566
    #[cfg(not(any(
        target_os = "fuchsia",
        target_os = "redox",
        target_os = "solaris",
        target_os = "illumos",
        target_os = "haiku",
        target_os = "wasi",
    )))]
    #[cfg_attr(
        docsrs,
        doc(cfg(not(any(
            target_os = "fuchsia",
            target_os = "redox",
            target_os = "solaris",
            target_os = "illumos",
            target_os = "haiku",
            target_os = "wasi",
        ))))
    )]
    pub fn set_tos_v4(&self, tos: u32) -> io::Result<()> {
        self.inner.set_tos_v4(tos)
    }

    /// 已弃用，请改用 [`set_tos_v4()`]。
    ///
    /// [`set_tos_v4()`]: Self::set_tos_v4
    #[deprecated(
        note = "`tos` related methods have been renamed `tos_v4` since they are IPv4-specific."
    )]
    #[doc(hidden)]
    #[cfg(not(any(
        target_os = "fuchsia",
        target_os = "redox",
        target_os = "solaris",
        target_os = "illumos",
        target_os = "haiku",
        target_os = "wasi",
    )))]
    #[cfg_attr(
        docsrs,
        doc(cfg(not(any(
            target_os = "fuchsia",
            target_os = "redox",
            target_os = "solaris",
            target_os = "illumos",
            target_os = "haiku",
            target_os = "wasi",
        ))))
    )]
    pub fn set_tos(&self, tos: u32) -> io::Result<()> {
        self.set_tos_v4(tos)
    }

    /// 读取该 socket 的 `SO_BINDTODEVICE` 选项值。
    ///
    /// 返回值是 socket 当前绑定的网络接口名称。`None` 表示没有绑定到特定设备。
    #[cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux",))]
    #[cfg_attr(
        docsrs,
        doc(cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux",)))
    )]
    pub fn device(&self) -> io::Result<Option<Vec<u8>>> {
        self.inner.device()
    }

    /// 设置该 socket 的 `SO_BINDTODEVICE` 选项。
    ///
    /// socket 绑定到接口后，只处理从该接口收到的包，并且发包路径也会受平台路由策略影响。
    /// 该选项只对部分 socket 类型有效，尤其是 `AF_INET` socket；权限要求和接口名称格式由
    /// 目标平台决定。
    ///
    /// 如果 `interface` 为 `None` 或空字符串，则移除已有设备绑定。
    #[cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux"))]
    #[cfg_attr(
        docsrs,
        doc(cfg(all(any(target_os = "android", target_os = "fuchsia", target_os = "linux"))))
    )]
    pub fn bind_device(&self, interface: Option<&[u8]>) -> io::Result<()> {
        self.inner.bind_device(interface)
    }

    /// 返回该 socket 当前的本地地址。
    ///
    /// 在 Windows 上，如果 socket 尚未调用 `bind`，该方法会失败。其它平台是否能返回自动分配
    /// 地址取决于系统 socket 状态。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpSocket;
    ///
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let addr = "127.0.0.1:8080".parse().unwrap();
    ///
    ///     let socket = TcpSocket::new_v4()?;
    ///     socket.bind(addr)?;
    ///     assert_eq!(socket.local_addr().unwrap().to_string(), "127.0.0.1:8080");
    ///     let listener = socket.listen(1024)?;
    ///     Ok(())
    /// }
    /// ```
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr().and_then(convert_address)
    }

    /// 读取并清除该 socket 的 `SO_ERROR` 选项。
    ///
    /// 这通常用于检查之前异步 connect 或 socket 操作留下的延迟错误。操作系统会在读取后清除
    /// 已记录错误，因此多次调用不一定返回同一个错误。
    pub fn take_error(&self) -> io::Result<Option<io::Error>> {
        self.inner.take_error()
    }

    /// 将 socket 绑定到给定本地地址。
    ///
    /// 这会调用操作系统的 `bind(2)` 或等价 API。绑定成功后，该 socket 的本地地址被固定；
    /// 后续可调用 [`listen`](Self::listen) 变成监听器，或调用 [`connect`](Self::connect)
    /// 作为带有指定本地地址的客户端连接。平台会决定地址复用、权限和 wildcard 地址的具体行为。
    ///
    /// # 示例
    ///
    /// 在监听前绑定 socket。
    ///
    /// ```no_run
    /// use tokio::net::TcpSocket;
    ///
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let addr = "127.0.0.1:8080".parse().unwrap();
    ///
    ///     let socket = TcpSocket::new_v4()?;
    ///     socket.bind(addr)?;
    ///
    ///     let listener = socket.listen(1024)?;
    /// # drop(listener);
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn bind(&self, addr: SocketAddr) -> io::Result<()> {
        self.inner.bind(&addr.into())
    }

    /// 与指定远端地址建立 TCP 连接。
    ///
    /// 调用会消耗 `TcpSocket`。连接建立成功后，底层 socket 所有权转移给返回的 [`TcpStream`]；
    /// 如果连接失败，返回操作系统报告的错误。对于 nonblocking connect，平台通常先返回
    /// `EINPROGRESS` 或 `WouldBlock`，Tokio 随后把 socket 注册到 I/O driver，并在可写
    /// readiness 到来后完成连接结果检查。
    ///
    /// [`TcpStream`]: TcpStream
    ///
    /// 该方法调用 `connect(2)` 或等价平台 API。取消等待连接的 future 会丢弃正在构建的
    /// `TcpStream`，底层 socket 随之关闭；已经由内核发出的 SYN 或错误处理遵循操作系统语义。
    ///
    /// # 示例
    ///
    /// 连接到远端。
    ///
    /// ```no_run
    /// use tokio::net::TcpSocket;
    ///
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let addr = "127.0.0.1:8080".parse().unwrap();
    ///
    ///     let socket = TcpSocket::new_v4()?;
    ///     let stream = socket.connect(addr).await?;
    /// # drop(stream);
    ///
    ///     Ok(())
    /// }
    /// ```
    pub async fn connect(self, addr: SocketAddr) -> io::Result<TcpStream> {
        if let Err(err) = self.inner.connect(&addr.into()) {
            #[cfg(not(windows))]
            if err.raw_os_error() != Some(libc::EINPROGRESS) {
                return Err(err);
            }
            #[cfg(windows)]
            if err.kind() != io::ErrorKind::WouldBlock {
                return Err(err);
            }
        }
        #[cfg(not(windows))]
        let mio = {
            use std::os::fd::{FromRawFd, IntoRawFd};

            let raw_fd = self.inner.into_raw_fd();
            unsafe { mio::net::TcpStream::from_raw_fd(raw_fd) }
        };

        #[cfg(windows)]
        let mio = {
            use std::os::windows::io::{FromRawSocket, IntoRawSocket};

            let raw_socket = self.inner.into_raw_socket();
            unsafe { mio::net::TcpStream::from_raw_socket(raw_socket) }
        };

        TcpStream::connect_mio(mio).await
    }

    /// 将 socket 转换为 `TcpListener`。
    ///
    /// `backlog` 定义操作系统 accept 队列中最多保留多少个待接受连接。连接会在调用
    /// [`TcpListener::accept`] 时从队列中移出；当队列已满时，操作系统会开始拒绝或延迟新的
    /// 入站连接，具体表现取决于平台 TCP 栈。
    ///
    /// [`TcpListener::accept`]: TcpListener::accept
    ///
    /// 该方法调用 `listen(2)` 或等价平台 API，把已绑定 socket 标记为被动监听 socket。
    /// 成功后底层 socket 的所有权转移给 `TcpListener` 并注册到 Tokio I/O driver；失败时
    /// 返回平台错误。
    ///
    /// # 示例
    ///
    /// 创建 `TcpListener`。
    ///
    /// ```no_run
    /// use tokio::net::TcpSocket;
    ///
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let addr = "127.0.0.1:8080".parse().unwrap();
    ///
    ///     let socket = TcpSocket::new_v4()?;
    ///     socket.bind(addr)?;
    ///
    ///     let listener = socket.listen(1024)?;
    /// # drop(listener);
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn listen(self, backlog: u32) -> io::Result<TcpListener> {
        self.inner.listen(backlog as i32)?;
        #[cfg(not(windows))]
        let mio = {
            use std::os::fd::{FromRawFd, IntoRawFd};

            let raw_fd = self.inner.into_raw_fd();
            unsafe { mio::net::TcpListener::from_raw_fd(raw_fd) }
        };

        #[cfg(windows)]
        let mio = {
            use std::os::windows::io::{FromRawSocket, IntoRawSocket};

            let raw_socket = self.inner.into_raw_socket();
            unsafe { mio::net::TcpListener::from_raw_socket(raw_socket) }
        };

        TcpListener::new(mio)
    }

    /// 将 [`std::net::TcpStream`] 转换为 `TcpSocket`。
    ///
    /// 传入的标准库 stream 在语义上必须还没有完成连接；这个入口主要用于配合 [`socket2`]
    /// 等库创建并配置 socket，然后把它放回 `TcpSocket` 的构建流程中。转换会移交底层
    /// 句柄所有权，原 `std::net::TcpStream` 不再可用。
    ///
    /// [`std::net::TcpStream`]: struct@std::net::TcpStream
    /// [`socket2`]: https://docs.rs/socket2/
    ///
    /// # 前置条件
    ///
    /// 调用方必须保证传入 socket 已经处于 nonblocking 模式。后续如果把它连接或监听并注册到
    /// Tokio，blocking socket 会阻塞运行时线程。可以使用 [`set_nonblocking`] 设置该模式。
    ///
    /// [`set_nonblocking`]: std::net::TcpStream::set_nonblocking
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::net::TcpSocket;
    /// use socket2::{Domain, Socket, Type};
    ///
    /// #[tokio::main]
    /// async fn main() -> std::io::Result<()> {
    /// #   if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
    ///     let socket2_socket = Socket::new(Domain::IPV4, Type::STREAM, None)?;
    ///     socket2_socket.set_nonblocking(true)?;
    ///
    ///     let socket = TcpSocket::from_std_stream(socket2_socket.into());
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn from_std_stream(std_stream: std::net::TcpStream) -> TcpSocket {
        #[cfg(not(windows))]
        {
            use std::os::fd::{FromRawFd, IntoRawFd};

            let raw_fd = std_stream.into_raw_fd();
            unsafe { TcpSocket::from_raw_fd(raw_fd) }
        }

        #[cfg(windows)]
        {
            use std::os::windows::io::{FromRawSocket, IntoRawSocket};

            let raw_socket = std_stream.into_raw_socket();
            unsafe { TcpSocket::from_raw_socket(raw_socket) }
        }
    }
}

fn convert_address(address: socket2::SockAddr) -> io::Result<SocketAddr> {
    match address.as_socket() {
        Some(address) => Ok(address),
        None => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid address family (not IPv4 or IPv6)",
        )),
    }
}

impl fmt::Debug for TcpSocket {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(fmt)
    }
}

// 这些 trait 实现不能在 Windows 上构建，因此即使生成文档时也完全排除。
#[cfg(any(unix, target_os = "wasi"))]
cfg_unix_or_wasi! {
    impl AsRawFd for TcpSocket {
        fn as_raw_fd(&self) -> RawFd {
            self.inner.as_raw_fd()
        }
    }

    impl AsFd for TcpSocket {
        fn as_fd(&self) -> BorrowedFd<'_> {
            unsafe { BorrowedFd::borrow_raw(self.as_raw_fd()) }
        }
    }

    impl FromRawFd for TcpSocket {
        /// 将 `RawFd` 转换为 `TcpSocket`。
        ///
        /// # 前置条件
        ///
        /// 调用方必须保证该文件描述符表示一个尚未连接或监听的 TCP socket，且已经处于
        /// nonblocking 模式。转换后 `TcpSocket` 接管描述符所有权，并会在 drop 或成功转移给
        /// `TcpStream` / `TcpListener` 时负责关闭。
        unsafe fn from_raw_fd(fd: RawFd) -> TcpSocket {
            // 安全性：这里完全继承 `FromRawFd::from_raw_fd` 的前置条件；调用方已经保证
            // `fd` 是有效且唯一拥有的 socket 描述符，`socket2::Socket` 接管后不会出现重复关闭。
            let inner = unsafe { socket2::Socket::from_raw_fd(fd) };
            TcpSocket { inner }
        }
    }

    impl IntoRawFd for TcpSocket {
        fn into_raw_fd(self) -> RawFd {
            self.inner.into_raw_fd()
        }
    }
}

cfg_windows! {
    impl IntoRawSocket for TcpSocket {
        fn into_raw_socket(self) -> RawSocket {
            self.inner.into_raw_socket()
        }
    }

    impl AsRawSocket for TcpSocket {
        fn as_raw_socket(&self) -> RawSocket {
            self.inner.as_raw_socket()
        }
    }

    impl AsSocket for TcpSocket {
        fn as_socket(&self) -> BorrowedSocket<'_> {
            unsafe { BorrowedSocket::borrow_raw(self.as_raw_socket()) }
        }
    }

    impl FromRawSocket for TcpSocket {
        /// 将 `RawSocket` 转换为 `TcpSocket`。
        ///
        /// # 前置条件
        ///
        /// 调用方必须保证该 raw socket 表示一个尚未连接或监听的 TCP socket，且已经处于
        /// nonblocking 模式。转换后 `TcpSocket` 接管 socket 所有权，并会在 drop 或成功转移给
        /// `TcpStream` / `TcpListener` 时负责关闭。
        unsafe fn from_raw_socket(socket: RawSocket) -> TcpSocket {
            let inner = unsafe { socket2::Socket::from_raw_socket(socket) };
            TcpSocket { inner }
        }
    }
}
