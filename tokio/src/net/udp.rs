use crate::io::{Interest, PollEvented, ReadBuf, Ready};
use crate::net::{to_socket_addrs, ToSocketAddrs};
use crate::util::check_socket_for_blocking;

use std::fmt;
use std::io;
use std::net::{self, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::task::{ready, Context, Poll};

cfg_io_util! {
    use bytes::BufMut;
}

cfg_net! {
    /// UDP socket。
    ///
    /// UDP 与 TCP 不同，是无连接协议。无论 `UdpSocket` 绑定到哪个本地地址，它都可以与多个远端
    /// 地址交换 datagram。在 Tokio 中主要有两种使用方式：
    ///
    /// * 一对多：调用 [`bind`](`UdpSocket::bind`) 绑定本地地址，再用
    ///   [`send_to`](`UdpSocket::send_to`) 和 [`recv_from`](`UdpSocket::recv_from`) 与不同远端通信。
    /// * 一对一：调用 [`connect`](`UdpSocket::connect`) 关联单个远端地址，再用
    ///   [`send`](`UdpSocket::send`) 和 [`recv`](`UdpSocket::recv`) 只与该远端通信。
    ///
    /// 该类型不提供 `split` 方法，因为所有 I/O 方法都接收 `&self`，可以直接把 socket 放入
    /// [`Arc`] 后在多个任务间共享，不需要额外 `Mutex`。多个 `Arc<UdpSocket>` clone 指向同一个
    /// readiness registration，读写方向各自维护独立 waker。
    ///
    /// [`Arc`]: std::sync::Arc
    ///
    /// # Stream 适配
    ///
    /// 如果需要把 UDP 接收包装成 [`Stream`]，可以使用 [`UdpFramed`]。
    ///
    /// [`UdpFramed`]: https://docs.rs/tokio-util/latest/tokio_util/udp/struct.UdpFramed.html
    /// [`Stream`]: https://docs.rs/futures/0.3/futures/stream/trait.Stream.html
    ///
    /// # 示例：一对多（bind）
    ///
    /// 使用 `bind` 可以创建一个简单 echo server，与多个客户端收发 datagram：
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let sock = UdpSocket::bind("0.0.0.0:8080").await?;
    ///     let mut buf = [0; 1024];
    ///     loop {
    ///         let (len, addr) = sock.recv_from(&mut buf).await?;
    ///         println!("{:?} bytes received from {:?}", len, addr);
    ///
    ///         let len = sock.send_to(&buf[..len], addr).await?;
    ///         println!("{:?} bytes sent", len);
    ///     }
    /// }
    /// ```
    ///
    /// # 示例：一对一（connect）
    ///
    /// 使用 `connect` 可以把 socket 关联到单个远端，再通过 `send` 和 `recv` 与该远端通信：
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let sock = UdpSocket::bind("0.0.0.0:8080").await?;
    ///
    ///     let remote_addr = "127.0.0.1:59611";
    ///     sock.connect(remote_addr).await?;
    ///     let mut buf = [0; 1024];
    ///     loop {
    ///         let len = sock.recv(&mut buf).await?;
    ///         println!("{:?} bytes received from {:?}", len, remote_addr);
    ///
    ///         let len = sock.send(&buf[..len]).await?;
    ///         println!("{:?} bytes sent", len);
    ///     }
    /// }
    /// ```
    ///
    /// # 示例：用 `Arc` 共享
    ///
    /// 因为 `send_to` 和 `recv_from` 都接收 `&self`，可以用 `Arc<UdpSocket>` 在多个任务间共享
    /// 同一个 socket。下面是支持并发收发的 echo 示例：
    ///
    /// ```no_run
    /// use tokio::{net::UdpSocket, sync::mpsc};
    /// use std::{io, net::SocketAddr, sync::Arc};
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let sock = UdpSocket::bind("0.0.0.0:8080".parse::<SocketAddr>().unwrap()).await?;
    ///     let r = Arc::new(sock);
    ///     let s = r.clone();
    ///     let (tx, mut rx) = mpsc::channel::<(Vec<u8>, SocketAddr)>(1_000);
    ///
    ///     tokio::spawn(async move {
    ///         while let Some((bytes, addr)) = rx.recv().await {
    ///             let len = s.send_to(&bytes, &addr).await.unwrap();
    ///             println!("{:?} bytes sent", len);
    ///         }
    ///     });
    ///
    ///     let mut buf = [0; 1024];
    ///     loop {
    ///         let (len, addr) = r.recv_from(&mut buf).await?;
    ///         println!("{:?} bytes received from {:?}", len, addr);
    ///         tx.send((buf[..len].to_vec(), addr)).await.unwrap();
    ///     }
    /// }
    /// ```
    ///
    pub struct UdpSocket {
        io: PollEvented<mio::net::UdpSocket>,
    }
}

impl UdpSocket {
    /// 创建新的 UDP socket，并尝试绑定到 `addr`。
    ///
    /// `addr` 会通过 [`ToSocketAddrs`] 解析；如果解析得到多个地址，Tokio 会按顺序逐个尝试绑定，
    /// 直到某个地址成功。端口号为 `0` 时表示请求操作系统分配临时端口，实际端口可通过
    /// [`local_addr`](Self::local_addr) 查询。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    /// #   if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
    ///     let sock = UdpSocket::bind("0.0.0.0:8080").await?;
    ///     // 使用 `sock`
    /// #   let _ = sock;
    ///     Ok(())
    /// }
    /// ```
    pub async fn bind<A: ToSocketAddrs>(addr: A) -> io::Result<UdpSocket> {
        let addrs = to_socket_addrs(addr).await?;
        let mut last_err = None;

        for addr in addrs {
            match UdpSocket::bind_addr(addr) {
                Ok(socket) => return Ok(socket),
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

    fn bind_addr(addr: SocketAddr) -> io::Result<UdpSocket> {
        let sys = mio::net::UdpSocket::bind(addr)?;
        UdpSocket::new(sys)
    }

    #[track_caller]
    fn new(socket: mio::net::UdpSocket) -> io::Result<UdpSocket> {
        let io = PollEvented::new(socket)?;
        Ok(UdpSocket { io })
    }

    /// 从已经绑定的 [`std::net::UdpSocket`] 创建 Tokio `UdpSocket`。
    ///
    /// 这个入口适合先用标准库、`socket2` 或平台 API 完成 socket 创建、绑定和选项配置，再把 socket
    /// 交给 Tokio 运行时驱动。
    ///
    /// 常见用法是配合 `socket2::Socket` 设置 `reuse_address`、多播、buffer 大小或其它 Tokio
    /// 默认构造器没有暴露的选项，然后再调用本函数完成异步化。
    ///
    /// # 前置条件
    ///
    /// 调用方必须保证传入的 socket 已经处于 nonblocking 模式。否则任意 I/O 操作都可能阻塞运行时
    /// 工作线程，导致同一线程上的其它任务无法推进。可以使用 [`set_nonblocking`] 设置该模式。
    ///
    /// 传入 blocking socket 始终是错误用法；未来版本可能把这种情况改为 panic 或其它更早暴露的
    /// 失败形式。
    ///
    /// [`set_nonblocking`]: std::net::UdpSocket::set_nonblocking
    ///
    /// # Panic
    ///
    /// 如果当前线程没有进入 Tokio runtime，本函数会 panic。
    ///
    /// 在 Tokio runtime 驱动的 future 中调用时，运行时上下文通常已经隐式设置；在其它线程中调用时，
    /// 需要先使用 [`Runtime::enter`](crate::runtime::Runtime::enter) 显式进入对应 runtime。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// # use std::{io, net::SocketAddr};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> io::Result<()> {
    /// let addr = "0.0.0.0:8080".parse::<SocketAddr>().unwrap();
    /// let std_sock = std::net::UdpSocket::bind(addr)?;
    /// std_sock.set_nonblocking(true)?;
    /// let sock = UdpSocket::from_std(std_sock)?;
    /// // 使用 `sock`
    /// # Ok(())
    /// # }
    /// ```
    #[track_caller]
    pub fn from_std(socket: net::UdpSocket) -> io::Result<UdpSocket> {
        check_socket_for_blocking(&socket)?;

        let io = mio::net::UdpSocket::from_std(socket);
        UdpSocket::new(io)
    }

    /// 将 [`tokio::net::UdpSocket`] 转回 [`std::net::UdpSocket`]。
    ///
    /// 转换会移出底层系统 socket 并注销 Tokio 的 I/O registration。返回的标准库 socket 仍保持
    /// nonblocking 模式；如果后续要在同步代码中使用，需要按需调用 [`set_nonblocking`] 调整。
    ///
    /// # 示例
    ///
    /// ```rust,no_run
    /// use std::error::Error;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let tokio_socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await?;
    ///     let std_socket = tokio_socket.into_std()?;
    ///     std_socket.set_nonblocking(false)?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// [`tokio::net::UdpSocket`]: UdpSocket
    /// [`std::net::UdpSocket`]: std::net::UdpSocket
    /// [`set_nonblocking`]: fn@std::net::UdpSocket::set_nonblocking
    pub fn into_std(self) -> io::Result<std::net::UdpSocket> {
        #[cfg(not(windows))]
        {
            use std::os::fd::{FromRawFd, IntoRawFd};
            self.io
                .into_inner()
                .map(IntoRawFd::into_raw_fd)
                .map(|raw_fd| unsafe { std::net::UdpSocket::from_raw_fd(raw_fd) })
        }

        #[cfg(windows)]
        {
            use std::os::windows::io::{FromRawSocket, IntoRawSocket};
            self.io
                .into_inner()
                .map(|io| io.into_raw_socket())
                .map(|raw_socket| unsafe { std::net::UdpSocket::from_raw_socket(raw_socket) })
        }
    }

    fn as_socket(&self) -> socket2::SockRef<'_> {
        socket2::SockRef::from(self)
    }

    /// 返回该 socket 当前绑定的本地地址。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// # use std::{io, net::SocketAddr};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> io::Result<()> {
    /// let addr = "0.0.0.0:8080".parse::<SocketAddr>().unwrap();
    /// let sock = UdpSocket::bind(addr).await?;
    /// // socket 绑定的地址
    /// let local_addr = sock.local_addr()?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.io.local_addr()
    }

    /// 返回该 socket 通过 `connect` 关联的远端地址。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::net::UdpSocket;
    ///
    /// # use std::{io, net::SocketAddr};
    /// # #[tokio::main]
    /// # async fn main() -> io::Result<()> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
    /// let addr = "0.0.0.0:8080".parse::<SocketAddr>().unwrap();
    /// let peer = "127.0.0.1:11100".parse::<SocketAddr>().unwrap();
    /// let sock = UdpSocket::bind(addr).await?;
    /// sock.connect(peer).await?;
    /// assert_eq!(peer, sock.peer_addr()?);
    /// #    Ok(())
    /// # }
    /// ```
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.io.peer_addr()
    }

    /// 连接 UDP socket，设置默认发送目标，并限制 `recv` 只接收来自该地址的包。
    ///
    /// UDP 的 `connect` 不建立 TCP 那样的连接；它只是让内核记录默认远端地址，并在接收路径中过滤
    /// 其它来源的 datagram。`addr` 解析出多个地址时，Tokio 会按顺序尝试，直到某个地址成功。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// # use std::{io, net::SocketAddr};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> io::Result<()> {
    /// let sock = UdpSocket::bind("0.0.0.0:8080".parse::<SocketAddr>().unwrap()).await?;
    ///
    /// let remote_addr = "127.0.0.1:59600".parse::<SocketAddr>().unwrap();
    /// sock.connect(remote_addr).await?;
    /// let mut buf = [0u8; 32];
    /// // 从 `remote_addr` 接收
    /// let len = sock.recv(&mut buf).await?;
    /// // 发送到 `remote_addr`
    /// let _len = sock.send(&buf[..len]).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn connect<A: ToSocketAddrs>(&self, addr: A) -> io::Result<()> {
        let addrs = to_socket_addrs(addr).await?;
        let mut last_err = None;

        for addr in addrs {
            match self.io.connect(addr) {
                Ok(()) => return Ok(()),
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

    /// 等待任意一个请求的 readiness 状态出现。
    ///
    /// 本方法通常与 `try_recv()` 或 `try_send()` 搭配使用。它也可用于在同一个任务中同时等待
    /// 同一个 socket 的收发 readiness，而无需拆分 socket。
    ///
    /// readiness 是边沿触发缓存，可能出现假阳性：本方法完成后实际 I/O 仍可能返回
    /// `io::ErrorKind::WouldBlock`。它也可能返回空的 [`Ready`] 集合，所以调用者应始终检查返回值；
    /// 如果目标状态未置位，需要再次等待。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦 readiness 事件被缓存，在一次读写尝试因
    /// `WouldBlock` 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    ///
    /// # 示例
    ///
    /// 在同一个任务中并发等待 socket 的收发 readiness，无需拆分 socket。
    ///
    /// ```no_run
    /// use tokio::io::{self, Interest};
    /// use tokio::net::UdpSocket;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
    ///     socket.connect("127.0.0.1:8081").await?;
    ///
    ///     loop {
    ///         let ready = socket.ready(Interest::READABLE | Interest::WRITABLE).await?;
    ///
    ///         if ready.is_readable() {
    ///             // 缓冲区不会被保存进异步任务状态，只存在于当前栈帧。
    ///             let mut data = [0; 1024];
    ///             match socket.try_recv(&mut data[..]) {
    ///                 Ok(n) => {
    ///                     println!("received {:?}", &data[..n]);
    ///                 }
    ///                 // readiness 假阳性，继续等待。
    ///                 Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {}
    ///                 Err(e) => {
    ///                     return Err(e);
    ///                 }
    ///             }
    ///         }
    ///
    ///         if ready.is_writable() {
    ///             // 写入一些数据。
    ///             match socket.try_send(b"hello world") {
    ///                 Ok(n) => {
    ///                     println!("sent {} bytes", n);
    ///                 }
    ///                 // readiness 假阳性，继续等待。
    ///                 Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {}
    ///                 Err(e) => {
    ///                     return Err(e);
    ///                 }
    ///             }
    ///         }
    ///     }
    /// }
    /// ```
    pub async fn ready(&self, interest: Interest) -> io::Result<Ready> {
        let event = self.io.registration().readiness(interest).await?;
        Ok(event.ready)
    }

    /// 等待 socket 变为可写。
    ///
    /// 本方法等价于 `ready(Interest::WRITABLE)`，通常与 `try_send()` 或 `try_send_to()` 搭配使用。
    ///
    /// 本方法可能在 socket 实际还不可写时完成。遇到这种 readiness 假阳性时，后续
    /// `try_send()` 会返回 `io::ErrorKind::WouldBlock` 并清理已缓存的写 readiness。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦可写事件被缓存，在一次写入尝试因 `WouldBlock`
    /// 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     // 绑定 socket
    ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
    ///     socket.connect("127.0.0.1:8081").await?;
    ///
    ///     loop {
    ///         // 等待 socket 变为可写
    ///         socket.writable().await?;
    ///
    ///         // 尝试发送数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match socket.try_send(b"hello world") {
    ///             Ok(n) => {
    ///                 break;
    ///             }
    ///             Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                 continue;
    ///             }
    ///             Err(e) => {
    ///                 return Err(e);
    ///             }
    ///         }
    ///     }
    ///
    ///     Ok(())
    /// }
    /// ```
    pub async fn writable(&self) -> io::Result<()> {
        self.ready(Interest::WRITABLE).await?;
        Ok(())
    }

    /// 轮询写入/发送 readiness。
    ///
    /// 如果 UDP socket 当前不可发送，本方法会保存传入 `Context` 中的 `Waker`。当 socket
    /// 之后变为可发送时，该 waker 会被唤醒。
    ///
    /// 多次调用 `poll_send_ready` 或 `poll_send` 时，只有最近一次调用传入的 `Context`
    /// 中的 `Waker` 会被保留。接收方向保留独立的 waker，不受发送方向覆盖影响。
    ///
    /// 本函数用于无法创建并 pin 住 [`writable`] future 的场景。只要可行，应优先使用
    /// [`writable`]，因为它支持多个任务同时等待。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * UDP socket 当前不可发送时返回 `Poll::Pending`。
    /// * UDP socket 可发送时返回 `Poll::Ready(Ok(()))`。
    /// * 遇到错误时返回 `Poll::Ready(Err(e))`。
    ///
    /// # 错误
    ///
    /// 本函数可能遇到除 `WouldBlock` 之外的任何标准 I/O 错误。
    ///
    /// [`writable`]: method@Self::writable
    pub fn poll_send_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io.registration().poll_write_ready(cx).map_ok(|_| ())
    }

    /// 向该 socket 已连接的远端地址发送数据。
    ///
    /// [`connect`] 会为该 socket 设置远端地址；如果 socket 尚未连接，本方法会失败。
    ///
    /// 如果远端对之前发送的包回复了 ICMP Unreachable，本方法可能返回 [`ConnectionRefused`]；
    /// 具体行为取决于操作系统。
    ///
    /// [`connect`]: method@Self::connect
    /// [`ConnectionRefused`]: std::io::ErrorKind::ConnectionRefused
    ///
    /// # 返回值
    ///
    /// 成功时返回发送的字节数；失败时返回遇到的 I/O 错误。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。如果 `send` 作为 [`tokio::select!`](crate::select) 的某个分支参与竞争，
    /// 且其它分支先完成，则可以保证消息没有被发送。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::io;
    /// use tokio::net::UdpSocket;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     // 绑定 socket
    ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
    ///     socket.connect("127.0.0.1:8081").await?;
    ///
    ///     // 发送消息
    ///     socket.send(b"hello world").await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    pub async fn send(&self, buf: &[u8]) -> io::Result<usize> {
        self.io
            .registration()
            .async_io(Interest::WRITABLE, || self.io.send(buf))
            .await
    }

    /// 尝试向该 socket 之前通过 `connect` 关联的远端地址发送数据。
    ///
    /// [`connect`] 会为该 socket 设置远端地址；如果 socket 尚未连接，本方法会失败。
    ///
    /// 多次调用发送方向的 `poll_*` 方法时，只有最近一次调用传入的 `Context` 中的 `Waker`
    /// 会被安排唤醒。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * socket 当前不可写时返回 `Poll::Pending`。
    /// * 发送成功时返回 `Poll::Ready(Ok(n))`，其中 `n` 是发送的字节数。
    /// * 遇到错误时返回 `Poll::Ready(Err(e))`。
    ///
    /// # 错误
    ///
    /// 本函数可能遇到除 `WouldBlock` 之外的任何标准 I/O 错误。
    ///
    /// [`connect`]: method@Self::connect
    pub fn poll_send(&self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        self.io
            .registration()
            .poll_write_io(cx, || self.io.send(buf))
    }

    /// 尝试向该 socket 已连接的远端地址发送数据。
    ///
    /// 当 socket 发送缓冲区已满时返回 `Err(io::ErrorKind::WouldBlock)`。本函数通常与
    /// `writable()` 搭配使用。
    ///
    /// # 返回值
    ///
    /// 成功时返回 `Ok(n)`，其中 `n` 是发送的字节数。如果 socket 当前不可发送，返回
    /// `Err(ErrorKind::WouldBlock)`。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     // 绑定 UDP socket
    ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
    ///
    ///     // 连接到对端
    ///     socket.connect("127.0.0.1:8081").await?;
    ///
    ///     loop {
    ///         // 等待 socket 变为可写
    ///         socket.writable().await?;
    ///
    ///         // 尝试发送数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match socket.try_send(b"hello world") {
    ///             Ok(n) => {
    ///                 break;
    ///             }
    ///             Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                 continue;
    ///             }
    ///             Err(e) => {
    ///                 return Err(e);
    ///             }
    ///         }
    ///     }
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn try_send(&self, buf: &[u8]) -> io::Result<usize> {
        self.io
            .registration()
            .try_io(Interest::WRITABLE, || self.io.send(buf))
    }

    /// 等待 socket 变为可读。
    ///
    /// 本方法等价于 `ready(Interest::READABLE)`，通常与 `try_recv()` 搭配使用。
    ///
    /// 本方法可能在 socket 实际还不可读时完成。遇到这种 readiness 假阳性时，后续
    /// `try_recv()` 会返回 `io::ErrorKind::WouldBlock` 并清理已缓存的读 readiness。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦可读事件被缓存，在一次读取尝试因 `WouldBlock`
    /// 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     // 连接到对端
    ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
    ///     socket.connect("127.0.0.1:8081").await?;
    ///
    ///     loop {
    ///         // 等待 socket 变为可读
    ///         socket.readable().await?;
    ///
    ///         // 缓冲区不会被保存进异步任务状态，只存在于当前栈帧。
    ///         let mut buf = [0; 1024];
    ///
    ///         // 尝试接收数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match socket.try_recv(&mut buf) {
    ///             Ok(n) => {
    ///                 println!("GOT {:?}", &buf[..n]);
    ///                 break;
    ///             }
    ///             Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                 continue;
    ///             }
    ///             Err(e) => {
    ///                 return Err(e);
    ///             }
    ///         }
    ///     }
    ///
    ///     Ok(())
    /// }
    /// ```
    pub async fn readable(&self) -> io::Result<()> {
        self.ready(Interest::READABLE).await?;
        Ok(())
    }

    /// 轮询读取/接收 readiness。
    ///
    /// 如果 UDP socket 当前不可接收，本方法会保存传入 `Context` 中的 `Waker`。当 socket
    /// 之后变为可接收时，该 waker 会被唤醒。
    ///
    /// 多次调用 `poll_recv_ready`、`poll_recv` 或 `poll_peek` 时，只有最近一次调用传入的
    /// `Context` 中的 `Waker` 会被保留。发送方向保留独立的 waker，不受接收方向覆盖影响。
    ///
    /// 本函数用于无法创建并 pin 住 [`readable`] future 的场景。只要可行，应优先使用
    /// [`readable`]，因为它支持多个任务同时等待。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * UDP socket 当前不可接收时返回 `Poll::Pending`。
    /// * UDP socket 可接收时返回 `Poll::Ready(Ok(()))`。
    /// * 遇到错误时返回 `Poll::Ready(Err(e))`。
    ///
    /// # 错误
    ///
    /// 本函数可能遇到除 `WouldBlock` 之外的任何标准 I/O 错误。
    ///
    /// [`readable`]: method@Self::readable
    pub fn poll_recv_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io.registration().poll_read_ready(cx).map_ok(|_| ())
    }

    /// 从该 socket 已连接的远端地址接收一个 datagram。
    ///
    /// 成功时返回读取的字节数。调用方必须提供足够容纳消息的有效字节缓冲区 `buf`；如果消息长度
    /// 超过缓冲区容量，超出的字节可能被操作系统丢弃。
    ///
    /// [`connect`] 会为该 socket 设置远端地址；如果 socket 尚未连接，本方法会失败。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。如果 `recv` 作为 [`tokio::select!`](crate::select) 的某个分支参与竞争，
    /// 且其它分支先完成，则可以保证该 socket 没有接收消息。
    ///
    /// [`connect`]: method@Self::connect
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     // Bind socket
    ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
    ///     socket.connect("127.0.0.1:8081").await?;
    ///
    ///     let mut buf = vec![0; 10];
    ///     let n = socket.recv(&mut buf).await?;
    ///
    ///     println!("received {} bytes {:?}", n, &buf[..n]);
    ///
    ///     Ok(())
    /// }
    /// ```
    pub async fn recv(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.io
            .registration()
            .async_io(Interest::READABLE | Interest::ERROR, || self.io.recv(buf))
            .await
    }

    /// 尝试从该 socket 已连接的远端地址接收一个 datagram。
    ///
    /// [`connect`] 会为该 socket 设置远端地址；如果 socket 尚未连接，本方法会返回错误。
    ///
    /// 多次调用接收方向的 `poll_*` 方法时，只有最近一次调用传入的 `Context` 中的 `Waker`
    /// 会被安排唤醒。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * socket 当前不可读时返回 `Poll::Pending`。
    /// * socket 可读且已把数据写入 `ReadBuf` 时返回 `Poll::Ready(Ok(()))`。
    /// * 遇到错误时返回 `Poll::Ready(Err(e))`。
    ///
    /// # 错误
    ///
    /// 本函数可能遇到除 `WouldBlock` 之外的任何标准 I/O 错误。
    ///
    /// [`connect`]: method@Self::connect
    pub fn poll_recv(&self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        #[allow(clippy::blocks_in_conditions)]
        let n = ready!(self.io.registration().poll_read_io(cx, || {
            // 安全性：这里把 `ReadBuf` 的未初始化尾部交给 `recv` 写入；在系统调用成功前不会读取。
            let b = unsafe {
                &mut *(buf.unfilled_mut() as *mut [std::mem::MaybeUninit<u8>] as *mut [u8])
            };

            self.io.recv(b)
        }))?;

        // 安全性：`recv` 成功返回的 `n` 表示内核已经初始化了前 `n` 个字节。
        unsafe {
            buf.assume_init(n);
        }
        buf.advance(n);
        Poll::Ready(Ok(()))
    }

    /// 尝试从该 socket 已连接的远端地址接收一个 datagram。
    ///
    /// 成功时返回读取的字节数。调用方必须提供足够容纳消息的有效字节缓冲区 `buf`；如果消息长度
    /// 超过缓冲区容量，超出的字节可能被操作系统丢弃。
    ///
    /// 没有待接收数据时返回 `Err(io::ErrorKind::WouldBlock)`。本函数通常与 `readable()`
    /// 搭配使用。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     // 连接到对端
    ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
    ///     socket.connect("127.0.0.1:8081").await?;
    ///
    ///     loop {
    ///         // 等待 socket 变为可读
    ///         socket.readable().await?;
    ///
    ///         // 缓冲区不会被保存进异步任务状态，只存在于当前栈帧。
    ///         let mut buf = [0; 1024];
    ///
    ///         // 尝试接收数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match socket.try_recv(&mut buf) {
    ///             Ok(n) => {
    ///                 println!("GOT {:?}", &buf[..n]);
    ///                 break;
    ///             }
    ///             Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                 continue;
    ///             }
    ///             Err(e) => {
    ///                 return Err(e);
    ///             }
    ///         }
    ///     }
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn try_recv(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.io
            .registration()
            .try_io(Interest::READABLE, || self.io.recv(buf))
    }

    cfg_io_util! {
        /// 尝试把接收到的 datagram 写入实现 [`BufMut`] 的缓冲区，推进内部游标，并返回读取字节数。
        ///
        /// 调用方必须提供足够容纳消息的缓冲区容量；如果消息长度超过缓冲区容量，超出的字节可能被
        /// 操作系统丢弃。
        ///
        /// 即使 `buf` 的备用容量尚未初始化，也可以使用本方法。
        ///
        /// 没有待接收数据时返回 `Err(io::ErrorKind::WouldBlock)`。本函数通常与 `readable()`
        /// 搭配使用。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::net::UdpSocket;
        /// use std::io;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     // 连接到对端
        ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
        ///     socket.connect("127.0.0.1:8081").await?;
        ///
        ///     loop {
        ///         // 等待 socket 变为可读
        ///         socket.readable().await?;
        ///
        ///         let mut buf = Vec::with_capacity(1024);
        ///
        ///         // 尝试接收数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
        ///         match socket.try_recv_buf(&mut buf) {
        ///             Ok(n) => {
        ///                 println!("GOT {:?}", &buf[..n]);
        ///                 break;
        ///             }
        ///             Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
        ///                 continue;
        ///             }
        ///             Err(e) => {
        ///                 return Err(e);
        ///             }
        ///         }
        ///     }
        ///
        ///     Ok(())
        /// }
        /// ```
        pub fn try_recv_buf<B: BufMut>(&self, buf: &mut B) -> io::Result<usize> {
            self.io.registration().try_io(Interest::READABLE, || {
                let dst = buf.chunk_mut();
                let dst =
                    unsafe { &mut *(dst as *mut _ as *mut [std::mem::MaybeUninit<u8>] as *mut [u8]) };

                let n = (*self.io).recv(dst)?;

                // 安全性：`dst` 指向 `BufMut` 暴露的未初始化备用容量；`recv` 成功返回的
                // `n` 表示内核已经初始化了前 `n` 个字节。
                unsafe {
                    buf.advance_mut(n);
                }

                Ok(n)
            })
        }

        /// 从已连接远端接收一个 datagram，推进缓冲区内部游标，并返回读取字节数。
        ///
        /// 调用方必须提供足够容纳消息的缓冲区容量；如果消息长度超过缓冲区容量，超出的字节可能被
        /// 操作系统丢弃。
        ///
        /// 即使 `buf` 的备用容量尚未初始化，也可以使用本方法。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::net::UdpSocket;
        /// use std::io;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     // 连接到对端
        ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
        ///     socket.connect("127.0.0.1:8081").await?;
        ///
        ///     let mut buf = Vec::with_capacity(512);
        ///     let len = socket.recv_buf(&mut buf).await?;
        ///
        ///     println!("received {} bytes {:?}", len, &buf[..len]);
        ///
        ///     Ok(())
        /// }
        /// ```
        pub async fn recv_buf<B: BufMut>(&self, buf: &mut B) -> io::Result<usize> {
            self.io
                .registration()
                .async_io(Interest::READABLE | Interest::ERROR, || {
                let dst = buf.chunk_mut();
                let dst =
                    unsafe { &mut *(dst as *mut _ as *mut [std::mem::MaybeUninit<u8>] as *mut [u8]) };

                let n = (*self.io).recv(dst)?;

                // 安全性：`dst` 指向 `BufMut` 暴露的未初始化备用容量；`recv` 成功返回的
                // `n` 表示内核已经初始化了前 `n` 个字节。
                unsafe {
                    buf.advance_mut(n);
                }

                Ok(n)
            })
            .await
        }

        /// 尝试从 socket 接收一个 datagram，成功时返回读取字节数和来源地址。
        ///
        /// 调用方必须提供足够容纳消息的缓冲区容量；如果消息长度超过缓冲区容量，超出的字节可能被
        /// 操作系统丢弃。
        ///
        /// 即使 `buf` 的备用容量尚未初始化，也可以使用本方法。
        ///
        /// 没有待接收数据时返回 `Err(io::ErrorKind::WouldBlock)`。本函数通常与 `readable()`
        /// 搭配使用。
        ///
        /// # 注意
        ///
        /// UDP datagram 的来源地址**不能**被隐式信任，因为在 [packet injection attack]
        /// 中伪造来源地址相对容易。UDP 是无状态协议，不验证包来源；攻击者不需要拦截流量也可能
        /// 干扰协议。设计应用层协议时必须显式处理来源认证或完整性校验。
        ///
        /// [packet injection attack]: https://en.wikipedia.org/wiki/Packet_injection
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::net::UdpSocket;
        /// use std::io;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     // 连接到对端
        ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
        ///
        ///     loop {
        ///         // 等待 socket 变为可读
        ///         socket.readable().await?;
        ///
        ///         let mut buf = Vec::with_capacity(1024);
        ///
        ///         // 尝试接收数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
        ///         match socket.try_recv_buf_from(&mut buf) {
        ///             Ok((n, _addr)) => {
        ///                 println!("GOT {:?}", &buf[..n]);
        ///                 break;
        ///             }
        ///             Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
        ///                 continue;
        ///             }
        ///             Err(e) => {
        ///                 return Err(e);
        ///             }
        ///         }
        ///     }
        ///
        ///     Ok(())
        /// }
        /// ```
        pub fn try_recv_buf_from<B: BufMut>(&self, buf: &mut B) -> io::Result<(usize, SocketAddr)> {
            self.io.registration().try_io(Interest::READABLE, || {
                let dst = buf.chunk_mut();
                let dst =
                    unsafe { &mut *(dst as *mut _ as *mut [std::mem::MaybeUninit<u8>] as *mut [u8]) };

                let (n, addr) = (*self.io).recv_from(dst)?;

                // 安全性：`dst` 指向 `BufMut` 暴露的未初始化备用容量；`recv_from` 成功返回的
                // `n` 表示内核已经初始化了前 `n` 个字节。
                unsafe {
                    buf.advance_mut(n);
                }

                Ok((n, addr))
            })
        }

        /// 从 socket 接收一个 datagram，推进缓冲区内部游标，并返回读取字节数和来源地址。
        ///
        /// 调用方必须提供足够容纳消息的缓冲区容量；如果消息长度超过缓冲区容量，超出的字节可能被
        /// 操作系统丢弃。
        ///
        /// 即使 `buf` 的备用容量尚未初始化，也可以使用本方法。
        ///
        /// # 注意
        ///
        /// UDP datagram 的来源地址**不能**被隐式信任，因为在 [packet injection attack]
        /// 中伪造来源地址相对容易。UDP 是无状态协议，不验证包来源；攻击者不需要拦截流量也可能
        /// 干扰协议。设计应用层协议时必须显式处理来源认证或完整性校验。
        ///
        /// [packet injection attack]: https://en.wikipedia.org/wiki/Packet_injection
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::net::UdpSocket;
        /// use std::io;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     // 连接到对端
        ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
        ///     socket.connect("127.0.0.1:8081").await?;
        ///
        ///     let mut buf = Vec::with_capacity(512);
        ///     let (len, addr) = socket.recv_buf_from(&mut buf).await?;
        ///
        ///     println!("received {:?} bytes from {:?}", len, addr);
        ///
        ///     Ok(())
        /// }
        /// ```
        pub async fn recv_buf_from<B: BufMut>(&self, buf: &mut B) -> io::Result<(usize, SocketAddr)> {
            self.io
                .registration()
                .async_io(Interest::READABLE | Interest::ERROR, || {
                let dst = buf.chunk_mut();
                let dst =
                    unsafe { &mut *(dst as *mut _ as *mut [std::mem::MaybeUninit<u8>] as *mut [u8]) };

                let (n, addr) = (*self.io).recv_from(dst)?;

                // 安全性：`dst` 指向 `BufMut` 暴露的未初始化备用容量；`recv_from` 成功返回的
                // `n` 表示内核已经初始化了前 `n` 个字节。
                unsafe {
                    buf.advance_mut(n);
                }

                Ok((n, addr))
            })
            .await
        }
    }

    /// 向给定地址发送数据，成功时返回写入的字节数。
    ///
    /// 地址类型可以是任何实现 [`ToSocketAddrs`] 的类型；具体示例见该 trait 文档。
    ///
    /// `addr` 可能解析出多个地址，但 `send_to` 只会把数据发送给第一个地址。
    ///
    /// 如果本地 socket 的 IP 版本与 [`ToSocketAddrs`] 返回的目标地址不匹配，本方法会返回错误。
    ///
    /// [`ToSocketAddrs`]: crate::net::ToSocketAddrs
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。如果 `send_to` 作为 [`tokio::select!`](crate::select) 的某个分支参与竞争，
    /// 且其它分支先完成，则可以保证消息没有被发送。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
    ///     let len = socket.send_to(b"hello world", "127.0.0.1:8081").await?;
    ///
    ///     println!("Sent {} bytes", len);
    ///
    ///     Ok(())
    /// }
    /// ```
    pub async fn send_to<A: ToSocketAddrs>(&self, buf: &[u8], addr: A) -> io::Result<usize> {
        let mut addrs = to_socket_addrs(addr).await?;

        match addrs.next() {
            Some(target) => self.send_to_addr(buf, target).await,
            None => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "no addresses to send data to",
            )),
        }
    }

    /// 尝试向给定地址发送数据。
    ///
    /// 多次调用发送方向的 `poll_*` 方法时，只有最近一次调用传入的 `Context` 中的 `Waker`
    /// 会被安排唤醒。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * socket 当前不可写时返回 `Poll::Pending`。
    /// * 发送成功时返回 `Poll::Ready(Ok(n))`，其中 `n` 是发送的字节数。
    /// * 遇到错误时返回 `Poll::Ready(Err(e))`。
    ///
    /// # 错误
    ///
    /// 本函数可能遇到除 `WouldBlock` 之外的任何标准 I/O 错误。
    pub fn poll_send_to(
        &self,
        cx: &mut Context<'_>,
        buf: &[u8],
        target: SocketAddr,
    ) -> Poll<io::Result<usize>> {
        self.io
            .registration()
            .poll_write_io(cx, || self.io.send_to(buf, target))
    }

    /// 尝试向给定地址发送数据；如果发送会阻塞，则立即返回。
    ///
    /// 本函数通常与 `writable()` 搭配使用。
    ///
    /// # 返回值
    ///
    /// 成功时返回发送的字节数。
    ///
    /// 调用方需要正确处理远端暂时无法接收时产生的 [`ErrorKind::WouldBlock`]。如果 socket 的 IP
    /// 版本与 `target` 不匹配，也可能返回错误。
    ///
    /// [`ErrorKind::WouldBlock`]: std::io::ErrorKind::WouldBlock
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
    ///
    ///     let dst = "127.0.0.1:8081".parse()?;
    ///
    ///     loop {
    ///         socket.writable().await?;
    ///
    ///         match socket.try_send_to(&b"hello world"[..], dst) {
    ///             Ok(sent) => {
    ///                 println!("sent {} bytes", sent);
    ///                 break;
    ///             }
    ///             Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                 // 可写 readiness 假阳性。
    ///                 continue;
    ///             }
    ///             Err(e) => return Err(e.into()),
    ///         }
    ///     }
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn try_send_to(&self, buf: &[u8], target: SocketAddr) -> io::Result<usize> {
        self.io
            .registration()
            .try_io(Interest::WRITABLE, || self.io.send_to(buf, target))
    }

    async fn send_to_addr(&self, buf: &[u8], target: SocketAddr) -> io::Result<usize> {
        self.io
            .registration()
            .async_io(Interest::WRITABLE, || self.io.send_to(buf, target))
            .await
    }

    /// 从 socket 接收一个 datagram，成功时返回读取字节数和来源地址。
    ///
    /// 调用方必须提供足够容纳消息的有效字节缓冲区 `buf`；如果消息长度超过缓冲区容量，超出的字节
    /// 可能被操作系统丢弃。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。如果 `recv_from` 作为 [`tokio::select!`](crate::select) 的某个分支参与竞争，
    /// 且其它分支先完成，则可以保证该 socket 没有接收消息。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
    ///
    ///     let mut buf = vec![0u8; 32];
    ///     let (len, addr) = socket.recv_from(&mut buf).await?;
    ///
    ///     println!("received {:?} bytes from {:?}", len, addr);
    ///
    ///     Ok(())
    /// }
    /// ```
    ///
    /// # 注意
    ///
    /// UDP datagram 的来源地址**不能**被隐式信任，因为在 [packet injection attack]
    /// 中伪造来源地址相对容易。UDP 是无状态协议，不验证包来源；攻击者不需要拦截流量也可能
    /// 干扰协议。设计应用层协议时必须显式处理来源认证或完整性校验。
    ///
    /// [packet injection attack]: https://en.wikipedia.org/wiki/Packet_injection
    pub async fn recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        self.io
            .registration()
            .async_io(Interest::READABLE | Interest::ERROR, || {
                self.io.recv_from(buf)
            })
            .await
    }

    /// 尝试从 socket 接收一个 datagram。
    ///
    /// 多次调用接收方向的 `poll_*` 方法时，只有最近一次调用传入的 `Context` 中的 `Waker`
    /// 会被安排唤醒。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * socket 当前不可读时返回 `Poll::Pending`。
    /// * socket 可读且已把来自 `addr` 的数据写入 `ReadBuf` 时返回 `Poll::Ready(Ok(addr))`。
    /// * 遇到错误时返回 `Poll::Ready(Err(e))`。
    ///
    /// # 错误
    ///
    /// 本函数可能遇到除 `WouldBlock` 之外的任何标准 I/O 错误。
    ///
    /// # 注意
    ///
    /// UDP datagram 的来源地址**不能**被隐式信任，因为在 [packet injection attack]
    /// 中伪造来源地址相对容易。UDP 是无状态协议，不验证包来源；攻击者不需要拦截流量也可能
    /// 干扰协议。设计应用层协议时必须显式处理来源认证或完整性校验。
    ///
    /// [packet injection attack]: https://en.wikipedia.org/wiki/Packet_injection
    pub fn poll_recv_from(
        &self,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<SocketAddr>> {
        #[allow(clippy::blocks_in_conditions)]
        let (n, addr) = ready!(self.io.registration().poll_read_io(cx, || {
            // 安全性：这里把 `ReadBuf` 的未初始化尾部交给 `recv_from` 写入；在系统调用成功前不会读取。
            let b = unsafe {
                &mut *(buf.unfilled_mut() as *mut [std::mem::MaybeUninit<u8>] as *mut [u8])
            };

            self.io.recv_from(b)
        }))?;

        // 安全性：`recv_from` 成功返回的 `n` 表示内核已经初始化了前 `n` 个字节。
        unsafe {
            buf.assume_init(n);
        }
        buf.advance(n);
        Poll::Ready(Ok(addr))
    }

    /// 尝试从 socket 接收一个 datagram，成功时返回读取字节数和来源地址。
    ///
    /// 调用方必须提供足够容纳消息的有效字节缓冲区 `buf`；如果消息长度超过缓冲区容量，超出的字节
    /// 可能被操作系统丢弃。
    ///
    /// 没有待接收数据时返回 `Err(io::ErrorKind::WouldBlock)`。本函数通常与 `readable()`
    /// 搭配使用。
    ///
    /// # 注意
    ///
    /// UDP datagram 的来源地址**不能**被隐式信任，因为在 [packet injection attack]
    /// 中伪造来源地址相对容易。UDP 是无状态协议，不验证包来源；攻击者不需要拦截流量也可能
    /// 干扰协议。设计应用层协议时必须显式处理来源认证或完整性校验。
    ///
    /// [packet injection attack]: https://en.wikipedia.org/wiki/Packet_injection
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     // 连接到对端
    ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
    ///
    ///     loop {
    ///         // 等待 socket 变为可读
    ///         socket.readable().await?;
    ///
    ///         // 缓冲区不会被保存进异步任务状态，只存在于当前栈帧。
    ///         let mut buf = [0; 1024];
    ///
    ///         // 尝试接收数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match socket.try_recv_from(&mut buf) {
    ///             Ok((n, _addr)) => {
    ///                 println!("GOT {:?}", &buf[..n]);
    ///                 break;
    ///             }
    ///             Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                 continue;
    ///             }
    ///             Err(e) => {
    ///                 return Err(e);
    ///             }
    ///         }
    ///     }
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn try_recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        self.io
            .registration()
            .try_io(Interest::READABLE, || self.io.recv_from(buf))
    }

    /// 使用调用方提供的 I/O 操作尝试读写 socket。
    ///
    /// 如果 socket 已就绪，传入的闭包会被调用。闭包应手动执行相应的系统调用。如果操作因为
    /// socket 实际并未就绪而失败，闭包应返回 `WouldBlock`；Tokio 随后会清除对应 readiness
    /// 标志。闭包的返回值会作为 `try_io` 的返回值。
    ///
    /// 如果 socket 未就绪，闭包不会被调用，并直接返回 `WouldBlock`。
    ///
    /// 闭包只有在已经执行 I/O 操作且该操作因 socket 未就绪失败时，才应返回 `WouldBlock`。
    /// 在其它情况下返回 `WouldBlock` 会错误清除 readiness 标志，导致 socket 行为异常。
    ///
    /// 闭包不应调用 Tokio `UdpSocket` 上定义的 I/O 方法来执行操作，因为这些方法也会操作
    /// readiness 标志，可能与外层 `try_io` 互相干扰。
    ///
    /// 本方法不适合与组合 `Interest` 一起使用。闭包应只执行一种 I/O 操作，因此不应依赖多个
    /// ready 状态；如果传入组合 interest，本方法可能 panic 或永久等待。
    ///
    /// 通常会先通过 [`readable()`]、[`writable()`] 或 [`ready()`] 等待 readiness，再使用本函数。
    ///
    /// [`readable()`]: UdpSocket::readable()
    /// [`writable()`]: UdpSocket::writable()
    /// [`ready()`]: UdpSocket::ready()
    pub fn try_io<R>(
        &self,
        interest: Interest,
        f: impl FnOnce() -> io::Result<R>,
    ) -> io::Result<R> {
        self.io
            .registration()
            .try_io(interest, || self.io.try_io(f))
    }

    /// 使用调用方提供的 I/O 操作异步读写 socket。
    ///
    /// 本方法会等待 socket 就绪；就绪后调用传入闭包。闭包应手动执行相应的系统调用。如果操作因为
    /// socket 实际并未就绪而失败，闭包应返回 `WouldBlock`；Tokio 随后会清除 readiness 标志并
    /// 重新等待。这个过程会重复，直到闭包返回 `Ok` 或 `WouldBlock` 以外的错误。
    ///
    /// 闭包只有在已经执行 I/O 操作且该操作因 socket 未就绪失败时，才应返回 `WouldBlock`。
    /// 在其它情况下返回 `WouldBlock` 会错误清除 readiness 标志，导致 socket 行为异常。
    ///
    /// 闭包不应调用 Tokio `UdpSocket` 上定义的 I/O 方法来执行操作，因为这些方法也会操作
    /// readiness 标志，可能与外层 `async_io` 互相干扰。
    ///
    /// 本方法不适合与组合 `Interest` 一起使用。闭包应只执行一种 I/O 操作，因此不应依赖多个
    /// ready 状态；如果传入组合 interest，本方法可能 panic 或永久等待。
    pub async fn async_io<R>(
        &self,
        interest: Interest,
        mut f: impl FnMut() -> io::Result<R>,
    ) -> io::Result<R> {
        self.io
            .registration()
            .async_io(interest, || self.io.try_io(&mut f))
            .await
    }

    /// 从已连接地址窥视一个 datagram，但不从接收队列移除它。
    ///
    /// 成功时返回读取的字节数。连续调用会看到同一个队首 datagram，直到它被正常接收。
    ///
    /// # 注意
    ///
    /// Windows 上，如果 datagram 大于提供的缓冲区，缓冲区会被填入数据前缀，peek 返回
    /// `WSAEMSGSIZE(10040)`，多余数据会丢失。应使用足够大的缓冲区容纳最大 UDP 包，最大可达
    /// 65536 字节。
    ///
    /// macOS 上，传入零长度缓冲区会返回错误。
    ///
    /// 如果只关心队首数据的发送者，请使用 [`peek_sender`]。
    ///
    /// UDP datagram 的来源地址**不能**被隐式信任，因为在 [packet injection attack] 中伪造来源地址
    /// 相对容易。UDP 是无状态协议，不验证包来源；攻击者不需要拦截流量也可能干扰协议。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
    ///
    ///     let mut buf = vec![0u8; 32];
    ///     let len = socket.peek(&mut buf).await?;
    ///
    ///     println!("peeked {:?} bytes", len);
    ///
    ///     Ok(())
    /// }
    /// ```
    ///
    /// [`peek_sender`]: method@Self::peek_sender
    /// [packet injection attack]: https://en.wikipedia.org/wiki/Packet_injection
    pub async fn peek(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.io
            .registration()
            .async_io(Interest::READABLE | Interest::ERROR, || self.io.peek(buf))
            .await
    }

    /// 从已连接地址窥视数据，但不从输入队列移除。
    ///
    /// # 注意
    ///
    /// 多次调用接收方向的 `poll_*` 方法时，只有最近一次调用传入的 `Context` 中的 `Waker`
    /// 会被安排唤醒。
    ///
    /// Windows 上，如果 datagram 大于提供的缓冲区，缓冲区会被填入数据前缀，peek 返回
    /// `WSAEMSGSIZE(10040)`，多余数据会丢失。应使用足够大的缓冲区容纳最大 UDP 包，最大可达
    /// 65536 字节。
    ///
    /// macOS 上，传入零长度缓冲区会返回错误。
    ///
    /// 如果只关心队首数据的发送者，请使用 [`poll_peek_sender`]。
    ///
    /// UDP datagram 的来源地址**不能**被隐式信任，因为在 [packet injection attack] 中伪造来源地址
    /// 相对容易。UDP 是无状态协议，不验证包来源；攻击者不需要拦截流量也可能干扰协议。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * socket 当前不可读时返回 `Poll::Pending`。
    /// * socket 可读且已把数据写入 `ReadBuf` 时返回 `Poll::Ready(Ok(()))`。
    /// * 遇到错误时返回 `Poll::Ready(Err(e))`。
    ///
    /// # 错误
    ///
    /// 本函数可能遇到除 `WouldBlock` 之外的任何标准 I/O 错误。
    ///
    /// [`poll_peek_sender`]: method@Self::poll_peek_sender
    /// [packet injection attack]: https://en.wikipedia.org/wiki/Packet_injection
    pub fn poll_peek(&self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        #[allow(clippy::blocks_in_conditions)]
        let n = ready!(self.io.registration().poll_read_io(cx, || {
            // 安全性：这里把 `ReadBuf` 的未初始化尾部交给 `peek` 写入；在系统调用成功前不会读取。
            let b = unsafe {
                &mut *(buf.unfilled_mut() as *mut [std::mem::MaybeUninit<u8>] as *mut [u8])
            };

            self.io.peek(b)
        }))?;

        // 安全性：`peek` 成功返回的 `n` 表示内核已经初始化了前 `n` 个字节。
        unsafe {
            buf.assume_init(n);
        }
        buf.advance(n);
        Poll::Ready(Ok(()))
    }

    /// 尝试从已连接地址窥视数据，但不从输入队列移除。
    ///
    /// 成功时返回读取的字节数。
    ///
    /// 没有待接收数据时返回 `Err(io::ErrorKind::WouldBlock)`。本函数通常与 `readable()`
    /// 搭配使用。
    ///
    /// # 注意
    ///
    /// Windows 上，如果 datagram 大于提供的缓冲区，缓冲区会被填入数据前缀，peek 返回
    /// `WSAEMSGSIZE(10040)`，多余数据会丢失。应使用足够大的缓冲区容纳最大 UDP 包，最大可达
    /// 65536 字节。
    ///
    /// macOS 上，传入零长度缓冲区会返回错误。
    ///
    /// 如果只关心队首数据的发送者，请使用 [`try_peek_sender`]。
    ///
    /// UDP datagram 的来源地址**不能**被隐式信任，因为在 [packet injection attack] 中伪造来源地址
    /// 相对容易。UDP 是无状态协议，不验证包来源；攻击者不需要拦截流量也可能干扰协议。
    ///
    /// [`try_peek_sender`]: method@Self::try_peek_sender
    /// [packet injection attack]: https://en.wikipedia.org/wiki/Packet_injection
    pub fn try_peek(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.io
            .registration()
            .try_io(Interest::READABLE, || self.io.peek(buf))
    }

    /// 从 socket 窥视数据，但不从输入队列移除。
    ///
    /// 成功时返回读取字节数和来源地址。
    ///
    /// # 注意
    ///
    /// Windows 上，如果 datagram 大于提供的缓冲区，缓冲区会被填入数据前缀，`peek_from`
    /// 返回 `WSAEMSGSIZE(10040)`，多余数据会丢失。应使用足够大的缓冲区容纳最大 UDP 包，
    /// 最大可达 65536 字节。
    ///
    /// macOS 上，传入零长度缓冲区会返回错误。
    ///
    /// 如果只关心队首数据的发送者，请使用 [`peek_sender`]。
    ///
    /// UDP datagram 的来源地址**不能**被隐式信任，因为在 [packet injection attack] 中伪造来源地址
    /// 相对容易。UDP 是无状态协议，不验证包来源；攻击者不需要拦截流量也可能干扰协议。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let socket = UdpSocket::bind("127.0.0.1:8080").await?;
    ///
    ///     let mut buf = vec![0u8; 32];
    ///     let (len, addr) = socket.peek_from(&mut buf).await?;
    ///
    ///     println!("peeked {:?} bytes from {:?}", len, addr);
    ///
    ///     Ok(())
    /// }
    /// ```
    ///
    /// [`peek_sender`]: method@Self::peek_sender
    /// [packet injection attack]: https://en.wikipedia.org/wiki/Packet_injection
    pub async fn peek_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        self.io
            .registration()
            .async_io(Interest::READABLE | Interest::ERROR, || {
                self.io.peek_from(buf)
            })
            .await
    }

    /// 从 socket 窥视数据，但不从输入队列移除。
    ///
    /// 成功时返回 datagram 的发送地址。
    ///
    /// # 注意
    ///
    /// 多次调用接收方向的 `poll_*` 方法时，只有最近一次调用传入的 `Context` 中的 `Waker`
    /// 会被安排唤醒。
    ///
    /// Windows 上，如果 datagram 大于提供的缓冲区，缓冲区会被填入数据前缀，peek 返回
    /// `WSAEMSGSIZE(10040)`，多余数据会丢失。应使用足够大的缓冲区容纳最大 UDP 包，最大可达
    /// 65536 字节。
    ///
    /// macOS 上，传入零长度缓冲区会返回错误。
    ///
    /// 如果只关心队首数据的发送者，请使用 [`poll_peek_sender`]。
    ///
    /// UDP datagram 的来源地址**不能**被隐式信任，因为在 [packet injection attack] 中伪造来源地址
    /// 相对容易。UDP 是无状态协议，不验证包来源；攻击者不需要拦截流量也可能干扰协议。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * socket 当前不可读时返回 `Poll::Pending`。
    /// * socket 可读且已把来自 `addr` 的数据写入 `ReadBuf` 时返回 `Poll::Ready(Ok(addr))`。
    /// * 遇到错误时返回 `Poll::Ready(Err(e))`。
    ///
    /// # 错误
    ///
    /// 本函数可能遇到除 `WouldBlock` 之外的任何标准 I/O 错误。
    ///
    /// [`poll_peek_sender`]: method@Self::poll_peek_sender
    /// [packet injection attack]: https://en.wikipedia.org/wiki/Packet_injection
    pub fn poll_peek_from(
        &self,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<SocketAddr>> {
        #[allow(clippy::blocks_in_conditions)]
        let (n, addr) = ready!(self.io.registration().poll_read_io(cx, || {
            // 安全性：这里把 `ReadBuf` 的未初始化尾部交给 `peek_from` 写入；在系统调用成功前不会读取。
            let b = unsafe {
                &mut *(buf.unfilled_mut() as *mut [std::mem::MaybeUninit<u8>] as *mut [u8])
            };

            self.io.peek_from(b)
        }))?;

        // 安全性：`peek_from` 成功返回的 `n` 表示内核已经初始化了前 `n` 个字节。
        unsafe {
            buf.assume_init(n);
        }
        buf.advance(n);
        Poll::Ready(Ok(addr))
    }

    /// 尝试从 socket 窥视数据，但不从输入队列移除。
    ///
    /// 成功时返回读取字节数和 datagram 的发送地址。
    ///
    /// 没有待接收数据时返回 `Err(io::ErrorKind::WouldBlock)`。本函数通常与 `readable()`
    /// 搭配使用。
    ///
    /// # 注意
    ///
    /// Windows 上，如果 datagram 大于提供的缓冲区，缓冲区会被填入数据前缀，peek 返回
    /// `WSAEMSGSIZE(10040)`，多余数据会丢失。应使用足够大的缓冲区容纳最大 UDP 包，最大可达
    /// 65536 字节。
    ///
    /// macOS 上，传入零长度缓冲区会返回错误。
    ///
    /// 如果只关心队首数据的发送者，请使用 [`try_peek_sender`]。
    ///
    /// UDP datagram 的来源地址**不能**被隐式信任，因为在 [packet injection attack] 中伪造来源地址
    /// 相对容易。UDP 是无状态协议，不验证包来源；攻击者不需要拦截流量也可能干扰协议。
    ///
    /// [`try_peek_sender`]: method@Self::try_peek_sender
    /// [packet injection attack]: https://en.wikipedia.org/wiki/Packet_injection
    pub fn try_peek_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        self.io
            .registration()
            .try_io(Interest::READABLE, || self.io.peek_from(buf))
    }

    /// 获取输入队列头部 datagram 的发送者；如果队列为空则等待。
    ///
    /// 这等价于用零长度缓冲区调用 [`peek_from`]，但会屏蔽 Windows 上的 `WSAEMSGSIZE`
    /// 和 macOS 上的 "invalid argument" 错误。
    ///
    /// UDP datagram 的来源地址**不能**被隐式信任，因为在 [packet injection attack] 中伪造来源地址
    /// 相对容易。UDP 是无状态协议，不验证包来源；攻击者不需要拦截流量也可能干扰协议。
    ///
    /// [`peek_from`]: method@Self::peek_from
    /// [packet injection attack]: https://en.wikipedia.org/wiki/Packet_injection
    pub async fn peek_sender(&self) -> io::Result<SocketAddr> {
        self.io
            .registration()
            .async_io(Interest::READABLE | Interest::ERROR, || {
                self.peek_sender_inner()
            })
            .await
    }

    /// 获取输入队列头部 datagram 的发送者；如果队列为空则注册唤醒。
    ///
    /// 这等价于用零长度缓冲区调用 [`poll_peek_from`]，但会屏蔽 Windows 上的 `WSAEMSGSIZE`
    /// 和 macOS 上的 "invalid argument" 错误。
    ///
    /// # 注意
    ///
    /// 多次调用接收方向的 `poll_*` 方法时，只有最近一次调用传入的 `Context` 中的 `Waker`
    /// 会被安排唤醒。
    ///
    /// UDP datagram 的来源地址**不能**被隐式信任，因为在 [packet injection attack] 中伪造来源地址
    /// 相对容易。UDP 是无状态协议，不验证包来源；攻击者不需要拦截流量也可能干扰协议。
    ///
    /// [`poll_peek_from`]: method@Self::poll_peek_from
    /// [packet injection attack]: https://en.wikipedia.org/wiki/Packet_injection
    pub fn poll_peek_sender(&self, cx: &mut Context<'_>) -> Poll<io::Result<SocketAddr>> {
        self.io
            .registration()
            .poll_read_io(cx, || self.peek_sender_inner())
    }

    /// 尝试获取输入队列头部 datagram 的发送者。
    ///
    /// 没有待接收数据时返回 `Err(io::ErrorKind::WouldBlock)`。本函数通常与 `readable()`
    /// 搭配使用。
    ///
    /// UDP datagram 的来源地址**不能**被隐式信任，因为在 [packet injection attack] 中伪造来源地址
    /// 相对容易。UDP 是无状态协议，不验证包来源；攻击者不需要拦截流量也可能干扰协议。
    ///
    /// [packet injection attack]: https://en.wikipedia.org/wiki/Packet_injection
    pub fn try_peek_sender(&self) -> io::Result<SocketAddr> {
        self.io
            .registration()
            .try_io(Interest::READABLE, || self.peek_sender_inner())
    }

    #[inline]
    fn peek_sender_inner(&self) -> io::Result<SocketAddr> {
        self.io.try_io(|| {
            self.as_socket()
                .peek_sender()?
                // 某些平台可能不会填充发送者地址，此时这里会得到 `None`。测试中只在 macOS
                // 零长度缓冲区路径遇到过，但 `Socket::peek_sender()` 已覆盖该差异。
                .as_socket()
                .ok_or_else(|| io::Error::new(io::ErrorKind::Other, "sender not available"))
        })
    }

    /// 读取该 socket 的 `SO_BROADCAST` 选项值。
    ///
    /// 关于广播发送语义，参见 [`set_broadcast`]。
    ///
    /// [`set_broadcast`]: method@Self::set_broadcast
    pub fn broadcast(&self) -> io::Result<bool> {
        self.io.broadcast()
    }

    /// 设置该 socket 的 `SO_BROADCAST` 选项。
    ///
    /// 启用后，该 socket 可以向广播地址发送包。是否允许具体广播地址以及权限要求由操作系统决定。
    pub fn set_broadcast(&self, on: bool) -> io::Result<()> {
        self.io.set_broadcast(on)
    }

    /// 读取该 socket 的 `IP_MULTICAST_LOOP` 选项值。
    ///
    /// 关于 IPv4 多播回环语义，参见 [`set_multicast_loop_v4`]。
    ///
    /// [`set_multicast_loop_v4`]: method@Self::set_multicast_loop_v4
    pub fn multicast_loop_v4(&self) -> io::Result<bool> {
        self.io.multicast_loop_v4()
    }

    /// 设置该 socket 的 `IP_MULTICAST_LOOP` 选项。
    ///
    /// 启用后，本 socket 发出的 IPv4 多播包可以回环到本地 socket。
    ///
    /// # 注意
    ///
    /// 该设置通常不会影响 IPv6 socket。
    pub fn set_multicast_loop_v4(&self, on: bool) -> io::Result<()> {
        self.io.set_multicast_loop_v4(on)
    }

    /// 读取该 socket 的 `IP_MULTICAST_TTL` 选项值。
    ///
    /// 关于 IPv4 多播 TTL 语义，参见 [`set_multicast_ttl_v4`]。
    ///
    /// [`set_multicast_ttl_v4`]: method@Self::set_multicast_ttl_v4
    pub fn multicast_ttl_v4(&self) -> io::Result<u32> {
        self.io.multicast_ttl_v4()
    }

    /// 设置该 socket 的 `IP_MULTICAST_TTL` 选项。
    ///
    /// 该值指定本 socket 发出的 IPv4 多播包的 time-to-live。默认值通常为 1，表示除非显式提高
    /// TTL，否则多播包不会离开本地网络。
    ///
    /// # 注意
    ///
    /// 该设置通常不会影响 IPv6 socket。
    pub fn set_multicast_ttl_v4(&self, ttl: u32) -> io::Result<()> {
        self.io.set_multicast_ttl_v4(ttl)
    }

    /// 读取该 socket 的 `IPV6_MULTICAST_LOOP` 选项值。
    ///
    /// 关于 IPv6 多播回环语义，参见 [`set_multicast_loop_v6`]。
    ///
    /// [`set_multicast_loop_v6`]: method@Self::set_multicast_loop_v6
    pub fn multicast_loop_v6(&self) -> io::Result<bool> {
        self.io.multicast_loop_v6()
    }

    /// 设置该 socket 的 `IPV6_MULTICAST_LOOP` 选项。
    ///
    /// 控制该 socket 是否能看到自己发送的 IPv6 多播包。
    ///
    /// # 注意
    ///
    /// 该设置通常不会影响 IPv4 socket。
    pub fn set_multicast_loop_v6(&self, on: bool) -> io::Result<()> {
        self.io.set_multicast_loop_v6(on)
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
        self.as_socket().tclass_v6()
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
        self.as_socket().set_tclass_v6(tclass)
    }

    /// 读取该 socket 的 `IP_TTL` 选项值。
    ///
    /// 关于写入该选项时的 TTL 语义，参见 [`set_ttl`]。
    ///
    /// [`set_ttl`]: method@Self::set_ttl
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// # use std::io;
    ///
    /// # async fn dox() -> io::Result<()> {
    /// let sock = UdpSocket::bind("127.0.0.1:8080").await?;
    ///
    /// println!("{:?}", sock.ttl()?);
    /// # Ok(())
    /// # }
    /// ```
    pub fn ttl(&self) -> io::Result<u32> {
        self.io.ttl()
    }

    /// 设置该 socket 的 `IP_TTL` 选项。
    ///
    /// 该值会设置从该 socket 发出的每个 IP 包使用的 time-to-live 字段。操作系统可能根据权限、
    /// 路由策略或协议族对该值做额外约束。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UdpSocket;
    /// # use std::io;
    ///
    /// # async fn dox() -> io::Result<()> {
    /// let sock = UdpSocket::bind("127.0.0.1:8080").await?;
    /// sock.set_ttl(60)?;
    ///
    /// # Ok(())
    /// # }
    /// ```
    pub fn set_ttl(&self, ttl: u32) -> io::Result<()> {
        self.io.set_ttl(ttl)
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
        self.as_socket().tos_v4()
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
        self.as_socket().set_tos_v4(tos)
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
        self.as_socket().device()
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
        self.as_socket().bind_device(interface)
    }

    /// 执行 `IP_ADD_MEMBERSHIP` 操作。
    ///
    /// 本函数指定该 socket 要加入的 IPv4 多播组。`multiaddr` 必须是有效的多播地址，
    /// `interface` 是系统用于加入该多播组的本地接口地址。如果它等于 `INADDR_ANY`，
    /// 系统会选择合适的接口。
    pub fn join_multicast_v4(&self, multiaddr: Ipv4Addr, interface: Ipv4Addr) -> io::Result<()> {
        self.io.join_multicast_v4(&multiaddr, &interface)
    }

    /// 执行 `IPV6_ADD_MEMBERSHIP` 操作。
    ///
    /// 本函数指定该 socket 要加入的 IPv6 多播组。`multiaddr` 必须是有效的多播地址，
    /// `interface` 是要加入/离开的接口索引；传入 0 表示任意接口。
    pub fn join_multicast_v6(&self, multiaddr: &Ipv6Addr, interface: u32) -> io::Result<()> {
        self.io.join_multicast_v6(multiaddr, interface)
    }

    /// 执行 `IP_DROP_MEMBERSHIP` 操作。
    ///
    /// 关于该选项的更多信息，参见 [`join_multicast_v4`]。
    ///
    /// [`join_multicast_v4`]: method@Self::join_multicast_v4
    pub fn leave_multicast_v4(&self, multiaddr: Ipv4Addr, interface: Ipv4Addr) -> io::Result<()> {
        self.io.leave_multicast_v4(&multiaddr, &interface)
    }

    /// 执行 `IPV6_DROP_MEMBERSHIP` 操作。
    ///
    /// 关于该选项的更多信息，参见 [`join_multicast_v6`]。
    ///
    /// [`join_multicast_v6`]: method@Self::join_multicast_v6
    pub fn leave_multicast_v6(&self, multiaddr: &Ipv6Addr, interface: u32) -> io::Result<()> {
        self.io.leave_multicast_v6(multiaddr, interface)
    }

    /// 返回 `SO_ERROR` 选项的值。
    ///
    /// # 示例
    /// ```
    /// use tokio::net::UdpSocket;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    /// #   if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
    ///     // 创建 socket
    ///     let socket = UdpSocket::bind("0.0.0.0:8080").await?;
    ///
    ///     if let Ok(Some(err)) = socket.take_error() {
    ///         println!("Got error: {:?}", err);
    ///     }
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn take_error(&self) -> io::Result<Option<io::Error>> {
        self.io.take_error()
    }
}

impl TryFrom<std::net::UdpSocket> for UdpSocket {
    type Error = io::Error;

    /// 消耗标准库 UDP socket，返回 Tokio I/O 对象。
    ///
    /// 这等价于 [`UdpSocket::from_std(stream)`](UdpSocket::from_std)。
    fn try_from(stream: std::net::UdpSocket) -> Result<Self, Self::Error> {
        Self::from_std(stream)
    }
}

impl fmt::Debug for UdpSocket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.io.fmt(f)
    }
}

#[cfg(not(windows))]
mod sys {
    use super::UdpSocket;
    use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};

    impl AsRawFd for UdpSocket {
        fn as_raw_fd(&self) -> RawFd {
            self.io.as_raw_fd()
        }
    }

    impl AsFd for UdpSocket {
        fn as_fd(&self) -> BorrowedFd<'_> {
            unsafe { BorrowedFd::borrow_raw(self.as_raw_fd()) }
        }
    }
}

cfg_windows! {
    use crate::os::windows::io::{AsRawSocket, RawSocket};
    use crate::os::windows::io::{AsSocket, BorrowedSocket};

    impl AsRawSocket for UdpSocket {
        fn as_raw_socket(&self) -> RawSocket {
            self.io.as_raw_socket()
        }
    }

    impl AsSocket for UdpSocket {
        fn as_socket(&self) -> BorrowedSocket<'_> {
            unsafe { BorrowedSocket::borrow_raw(self.as_raw_socket()) }
        }
    }
}
