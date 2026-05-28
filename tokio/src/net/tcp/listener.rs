use crate::io::{Interest, PollEvented};
use crate::net::tcp::TcpStream;
use crate::util::check_socket_for_blocking;

cfg_not_wasip1! {
    use crate::net::{to_socket_addrs, ToSocketAddrs};
}

use std::fmt;
use std::io;
use std::net::{self, SocketAddr};
use std::task::{ready, Context, Poll};

cfg_net! {
    /// 监听入站连接的 TCP socket。
    ///
    /// `TcpListener` 持有已经绑定并进入监听状态的系统 socket，并通过 Tokio 的 I/O
    /// driver 等待可读 readiness；当内核 accept 队列中出现新连接时，
    /// [`accept`](`TcpListener::accept`) 会构造对应的 [`TcpStream`] 并返回远端地址。
    ///
    /// 需要把监听器作为 `Stream` 使用时，可以通过 [`TcpListenerStream`] 适配。该适配器
    /// 不会改变底层 socket 的所有权语义：监听器被丢弃后，系统 socket 会关闭，后续连接
    /// 不再被接受。
    ///
    /// # 错误处理
    ///
    /// `accept` 可能返回多种 I/O 错误，这些错误不一定都表示监听器已经不可用。例如：
    ///
    /// * 进程暂时耗尽文件描述符或句柄。
    /// * 对端在连接仍排队等待 `accept` 时关闭。
    /// * 平台网络栈返回瞬时错误。
    ///
    /// 因此把 `TcpListener` 转成 stream 后，调用方通常应显式决定哪些错误需要重试、
    /// 记录或终止服务，而不是把所有错误都当成监听循环的永久失败。
    ///
    /// [`TcpListenerStream`]: https://docs.rs/tokio-stream/0.1/tokio_stream/wrappers/struct.TcpListenerStream.html
    /// [`TcpStream`]: struct@crate::net::TcpStream
    ///
    /// # 示例
    ///
    /// 使用 `accept`：
    ///
    /// ```no_run
    /// use tokio::net::TcpListener;
    ///
    /// use std::io;
    ///
    /// async fn process_socket<T>(socket: T) {
    ///     # drop(socket);
    ///     // 在这里处理新连接。
    /// }
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let listener = TcpListener::bind("127.0.0.1:8080").await?;
    ///
    ///     loop {
    ///         let (socket, _) = listener.accept().await?;
    ///         process_socket(socket).await;
    ///     }
    /// }
    /// ```
    pub struct TcpListener {
        io: PollEvented<mio::net::TcpListener>,
    }
}

impl TcpListener {
    cfg_not_wasip1! {
        /// 创建并绑定一个新的 `TcpListener`。
        ///
        /// 返回的监听器已经完成 `bind` 和 `listen`，可以立即调用 [`accept`] 等待入站连接。
        /// 地址参数会通过 [`ToSocketAddrs`] 解析；如果解析得到多个地址，Tokio 会按迭代器
        /// 顺序逐个尝试绑定，直到某个地址成功。所有地址都失败时，返回最后一次绑定失败的
        /// 错误；如果解析没有产生任何地址，则返回 `InvalidInput`。
        ///
        /// 端口号为 `0` 时表示请求操作系统分配临时端口。实际分配的端口需要在绑定成功后
        /// 通过 [`local_addr`](Self::local_addr) 查询；不要在调用前假设端口值。
        ///
        /// Unix 平台上此函数会设置 `SO_REUSEADDR`，以匹配常见服务器快速重启场景。需要在
        /// 绑定前精细配置 socket 选项（例如 `SO_REUSEPORT`、双栈、buffer 大小或其它
        /// 平台专属选项）时，请改用 [`TcpSocket`]，先配置再调用 `bind` / `listen`。
        ///
        /// [`accept`]: Self::accept
        ///
        /// [`ToSocketAddrs`]: trait@crate::net::ToSocketAddrs
        /// [`TcpSocket`]: struct@crate::net::TcpSocket
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::net::TcpListener;
        /// use std::io;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        /// #   if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
        ///     let listener = TcpListener::bind("127.0.0.1:2345").await?;
        ///
        ///     // 使用监听器接受连接。
        ///
        ///     # let _ = listener;
        ///     Ok(())
        /// }
        /// ```
        pub async fn bind<A: ToSocketAddrs>(addr: A) -> io::Result<TcpListener> {
            let addrs = to_socket_addrs(addr).await?;

            let mut last_err = None;

            for addr in addrs {
                match TcpListener::bind_addr(addr) {
                    Ok(listener) => return Ok(listener),
                    Err(e) => last_err = Some(e),
                }
            }

            Err(last_err.unwrap_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "could not resolve to any address",
                )
            }))
        }

        fn bind_addr(addr: SocketAddr) -> io::Result<TcpListener> {
            let listener = mio::net::TcpListener::bind(addr)?;
            TcpListener::new(listener)
        }
    }

    /// 从监听器接受一个新的入站 TCP 连接。
    ///
    /// 当内核 accept 队列为空时，future 会等待 socket 的可读 readiness；当连接已经完成
    /// TCP 握手并可被接受时，返回对应的 [`TcpStream`] 和远端地址。返回的 stream 已注册到
    /// 当前运行时的 I/O driver，后续读写遵循 Tokio 的 readiness 与 `WouldBlock` 清理规则。
    ///
    /// # 取消安全性
    ///
    /// 该方法是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的某个分支参与竞争，
    /// 且其它分支先完成，则可以保证这个调用没有从 accept 队列中取走连接。已经由内核排队的
    /// 连接仍留给后续 `accept` 调用处理。
    ///
    /// [`TcpStream`]: struct@crate::net::TcpStream
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpListener;
    ///
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let listener = TcpListener::bind("127.0.0.1:8080").await?;
    ///
    ///     match listener.accept().await {
    ///         Ok((_socket, addr)) => println!("new client: {:?}", addr),
    ///         Err(e) => println!("couldn't get client: {:?}", e),
    ///     }
    ///
    ///     Ok(())
    /// }
    /// ```
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let (mio, addr) = self
            .io
            .registration()
            .async_io(Interest::READABLE, || self.io.accept())
            .await?;

        let stream = TcpStream::new(mio)?;
        Ok((stream, addr))
    }

    /// 轮询接受一个新的入站连接。
    ///
    /// 这是 [`accept`](Self::accept) 的底层 poll 入口。没有连接可接受时会注册当前
    /// `Context` 中的 `Waker` 并返回 `Poll::Pending`；如果后续多次调用 `poll_accept`，
    /// 只有最近一次调用提供的 `Waker` 会被安排唤醒。遇到 `WouldBlock` 会清理已消费的
    /// readiness 并重新等待，避免旧的 readiness 缓存导致忙轮询。
    pub fn poll_accept(&self, cx: &mut Context<'_>) -> Poll<io::Result<(TcpStream, SocketAddr)>> {
        loop {
            let ev = ready!(self.io.registration().poll_read_ready(cx))?;

            match self.io.accept() {
                Ok((io, addr)) => {
                    let io = TcpStream::new(io)?;
                    return Poll::Ready(Ok((io, addr)));
                }
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.io.registration().clear_readiness(ev);
                }
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
    }

    /// 从已有的 [`std::net::TcpListener`] 创建 Tokio `TcpListener`。
    ///
    /// 这个入口适合先用标准库、`socket2` 或平台 API 完成 socket 创建、绑定和选项配置，
    /// 再把监听器交给 Tokio 运行时驱动。转换不会重新绑定地址，也不会修改 backlog；
    /// 它只负责把已有 listener 注册到当前运行时的 I/O driver。
    ///
    /// 常见用法是配合 `socket2::Socket` 设置 `SO_REUSEPORT`、多地址绑定策略或其它 Tokio
    /// 默认构造器没有暴露的选项，然后再调用本函数完成异步化。
    ///
    /// # 前置条件
    ///
    /// 调用方必须保证传入的 listener 已经处于 nonblocking 模式。否则任意一次 accept
    /// 都可能阻塞运行时工作线程，导致同一线程上的其它任务无法推进。可以使用
    /// [`set_nonblocking`] 设置该模式。
    ///
    /// 传入 blocking listener 始终是错误用法；未来版本可能把这种情况改为 panic 或其它
    /// 更早暴露的失败形式。
    ///
    /// [`set_nonblocking`]: std::net::TcpListener::set_nonblocking
    ///
    /// # 示例
    ///
    /// ```rust,no_run
    /// use std::error::Error;
    /// use tokio::net::TcpListener;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let std_listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    ///     std_listener.set_nonblocking(true)?;
    ///     let listener = TcpListener::from_std(std_listener)?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// # Panics
    ///
    /// 如果当前线程没有进入启用了 I/O 的 Tokio runtime，本函数会 panic。
    ///
    /// 在 Tokio runtime 驱动的 future 中调用时，运行时上下文通常已经隐式设置；在其它线程
    /// 中调用时，需要先使用 [`Runtime::enter`](crate::runtime::Runtime::enter) 显式进入
    /// 对应 runtime。
    #[track_caller]
    pub fn from_std(listener: net::TcpListener) -> io::Result<TcpListener> {
        check_socket_for_blocking(&listener)?;

        let io = mio::net::TcpListener::from_std(listener);
        let io = PollEvented::new(io)?;
        Ok(TcpListener { io })
    }

    /// 将 [`tokio::net::TcpListener`] 转回 [`std::net::TcpListener`]。
    ///
    /// 转换会移出底层系统 socket 并注销 Tokio 的 I/O registration。返回的标准库 listener
    /// 仍保持 nonblocking 模式；如果后续要在同步代码中使用，需要按需调用
    /// [`set_nonblocking`] 调整。调用本函数后，原 Tokio listener 的异步 readiness 状态和
    /// 已注册 waker 都不再可用。
    ///
    /// # 示例
    ///
    /// ```rust,no_run
    /// use std::error::Error;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let tokio_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    ///     let std_listener = tokio_listener.into_std()?;
    ///     std_listener.set_nonblocking(false)?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// [`tokio::net::TcpListener`]: TcpListener
    /// [`std::net::TcpListener`]: std::net::TcpListener
    /// [`set_nonblocking`]: fn@std::net::TcpListener::set_nonblocking
    pub fn into_std(self) -> io::Result<std::net::TcpListener> {
        #[cfg(unix)]
        {
            use std::os::unix::io::{FromRawFd, IntoRawFd};
            self.io
                .into_inner()
                .map(IntoRawFd::into_raw_fd)
                .map(|raw_fd| unsafe { std::net::TcpListener::from_raw_fd(raw_fd) })
        }

        #[cfg(windows)]
        {
            use std::os::windows::io::{FromRawSocket, IntoRawSocket};
            self.io
                .into_inner()
                .map(|io| io.into_raw_socket())
                .map(|raw_socket| unsafe { std::net::TcpListener::from_raw_socket(raw_socket) })
        }

        #[cfg(target_os = "wasi")]
        {
            use std::os::fd::{FromRawFd, IntoRawFd};
            self.io
                .into_inner()
                .map(|io| io.into_raw_fd())
                .map(|raw_fd| unsafe { std::net::TcpListener::from_raw_fd(raw_fd) })
        }
    }

    cfg_not_wasip1! {
        pub(crate) fn new(listener: mio::net::TcpListener) -> io::Result<TcpListener> {
            let io = PollEvented::new(listener)?;
            Ok(TcpListener { io })
        }
    }

    /// 返回监听器绑定的本地地址。
    ///
    /// 这通常用于端口为 `0` 的绑定场景：系统会选择一个可用端口，调用方需要在绑定成功后
    /// 查询实际端口，再把它发布给客户端、测试夹具或其它进程。
    ///
    /// # 示例
    ///
    /// ```rust,no_run
    /// use tokio::net::TcpListener;
    ///
    /// use std::io;
    /// use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let listener = TcpListener::bind("127.0.0.1:8080").await?;
    ///
    ///     assert_eq!(listener.local_addr()?,
    ///                SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 8080)));
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.io.local_addr()
    }

    /// 读取该 socket 的 `IP_TTL` 选项。
    ///
    /// `IP_TTL` 影响从该监听 socket 派生出的网络包生存时间。关于写入该选项的语义，
    /// 参见 [`set_ttl`]。
    ///
    /// [`set_ttl`]: method@Self::set_ttl
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpListener;
    ///
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///    let listener = TcpListener::bind("127.0.0.1:0").await?;
    ///
    ///    listener.set_ttl(100).expect("could not set TTL");
    ///    assert_eq!(listener.ttl()?, 100);
    ///
    ///    Ok(())
    /// }
    /// ```
    pub fn ttl(&self) -> io::Result<u32> {
        self.io.ttl()
    }

    /// 设置该 socket 的 `IP_TTL` 选项。
    ///
    /// 该值会作为从该 socket 发送的数据包的 time-to-live 字段。实际接受范围和是否可继承到
    /// 已接受连接由操作系统网络栈决定；设置失败会按平台错误原样返回。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpListener;
    ///
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let listener = TcpListener::bind("127.0.0.1:0").await?;
    ///
    ///     listener.set_ttl(100).expect("could not set TTL");
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn set_ttl(&self, ttl: u32) -> io::Result<()> {
        self.io.set_ttl(ttl)
    }
}

impl TryFrom<net::TcpListener> for TcpListener {
    type Error = io::Error;

    /// 消耗标准库监听器并返回 Tokio I/O 对象。
    ///
    /// 这等价于 [`TcpListener::from_std(stream)`](TcpListener::from_std)，包括 nonblocking
    /// 前置条件和必须处于启用 I/O 的 runtime 上下文中的要求。
    fn try_from(stream: net::TcpListener) -> Result<Self, Self::Error> {
        Self::from_std(stream)
    }
}

impl fmt::Debug for TcpListener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        (*self.io).fmt(f)
    }
}

#[cfg(unix)]
mod sys {
    use super::TcpListener;
    use std::os::unix::prelude::*;

    impl AsRawFd for TcpListener {
        fn as_raw_fd(&self) -> RawFd {
            self.io.as_raw_fd()
        }
    }

    impl AsFd for TcpListener {
        fn as_fd(&self) -> BorrowedFd<'_> {
            unsafe { BorrowedFd::borrow_raw(self.as_raw_fd()) }
        }
    }
}

cfg_unstable! {
    #[cfg(target_os = "wasi")]
    mod sys {
        use super::TcpListener;
        use std::os::fd::{RawFd, BorrowedFd, AsRawFd, AsFd};

        impl AsRawFd for TcpListener {
            fn as_raw_fd(&self) -> RawFd {
                self.io.as_raw_fd()
            }
        }

        impl AsFd for TcpListener {
            fn as_fd(&self) -> BorrowedFd<'_> {
                unsafe { BorrowedFd::borrow_raw(self.as_raw_fd()) }
            }
        }
    }
}

cfg_windows! {
    use crate::os::windows::io::{AsRawSocket, RawSocket, AsSocket, BorrowedSocket};

    impl AsRawSocket for TcpListener {
        fn as_raw_socket(&self) -> RawSocket {
            self.io.as_raw_socket()
        }
    }

    impl AsSocket for TcpListener {
        fn as_socket(&self) -> BorrowedSocket<'_> {
            unsafe { BorrowedSocket::borrow_raw(self.as_raw_socket()) }
        }
    }
}
