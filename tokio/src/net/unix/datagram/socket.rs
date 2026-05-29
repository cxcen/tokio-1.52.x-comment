use crate::io::{Interest, PollEvented, ReadBuf, Ready};
use crate::net::unix::SocketAddr;
use crate::util::check_socket_for_blocking;

use std::fmt;
use std::io;
use std::net::Shutdown;
use std::os::unix::io::{AsFd, AsRawFd, BorrowedFd, FromRawFd, IntoRawFd, RawFd};
use std::os::unix::net;
use std::path::Path;
use std::task::{ready, Context, Poll};

cfg_io_util! {
    use bytes::BufMut;
}

cfg_net_unix! {
    /// 表示 Unix datagram socket 的 I/O 对象。
    ///
    /// socket 可以是命名的（关联到文件系统路径），也可以是未命名的。
    ///
    /// 本类型不提供 `split` 方法，因为把 socket 包装进 [`Arc`] 即可实现同样功能。注意，共享
    /// `UnixDatagram` 不需要 `Mutex`，`Arc<UnixDatagram>` 就足够了，因为所有方法都接收
    /// `&self` 而不是 `&mut self`。
    ///
    /// **注意：** 命名 socket 在对象被丢弃、程序退出后仍会保留，并且无法重新连接。建议检查并
    /// 删除已经存在的 socket，或者使用可保证尚不存在的临时文件路径。
    ///
    /// [`Arc`]: std::sync::Arc
    ///
    /// # 示例
    /// 使用关联到文件系统路径的命名 socket：
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
    /// use tokio::net::UnixDatagram;
    /// use tempfile::tempdir;
    ///
    /// // 使用临时目录，确保绑定 socket 留下的文件会被清理。
    /// let tmp = tempdir()?;
    ///
    /// // 将每个 socket 绑定到文件系统路径
    /// let tx_path = tmp.path().join("tx");
    /// let tx = UnixDatagram::bind(&tx_path)?;
    /// let rx_path = tmp.path().join("rx");
    /// let rx = UnixDatagram::bind(&rx_path)?;
    ///
    /// let bytes = b"hello world";
    /// tx.send_to(bytes, &rx_path).await?;
    ///
    /// let mut buf = vec![0u8; 24];
    /// let (size, addr) = rx.recv_from(&mut buf).await?;
    ///
    /// let dgram = &buf[..size];
    /// assert_eq!(dgram, bytes);
    /// assert_eq!(addr.as_pathname().unwrap(), &tx_path);
    ///
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// 创建一对未命名 socket：
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 中 `socketpair` 不支持 SOCK_DGRAM。
    /// use tokio::net::UnixDatagram;
    ///
    /// // 创建一对 socket
    /// let (sock1, sock2) = UnixDatagram::pair()?;
    ///
    /// // 由于 socket 成对创建，可以使用配对的 send/recv 函数。
    /// let bytes = b"hello world";
    /// sock1.send(bytes).await?;
    ///
    /// let mut buff = vec![0u8; 24];
    /// let size = sock2.recv(&mut buff).await?;
    ///
    /// let dgram = &buff[..size];
    /// assert_eq!(dgram, bytes);
    ///
    /// # Ok(())
    /// # }
    /// ```
    #[cfg_attr(docsrs, doc(alias = "uds"))]
    pub struct UnixDatagram {
        io: PollEvented<mio::net::UnixDatagram>,
    }
}

impl UnixDatagram {
    pub(crate) fn from_mio(sys: mio::net::UnixDatagram) -> io::Result<UnixDatagram> {
        let datagram = UnixDatagram::new(sys)?;

        if let Some(e) = datagram.io.take_error()? {
            return Err(e);
        }

        Ok(datagram)
    }

    /// 等待任意请求的 readiness 状态。
    ///
    /// 本函数通常与 `try_recv()` 或 `try_send()` 搭配使用。它可以在不拆分 socket 的情况下，
    /// 在同一个任务中并发地对同一个 socket 执行 `recv` / `send`。
    ///
    /// 本函数可能在 socket 尚未就绪时完成。这是假阳性，尝试操作会返回
    /// `io::ErrorKind::WouldBlock`。本函数也可能返回空的 [`Ready`] 集合，因此调用方应始终检查
    /// 返回值；如果请求的状态没有设置，可能需要再次等待。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦 readiness 事件被缓存，在一次读写尝试因
    /// `WouldBlock` 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    ///
    /// # 示例
    ///
    /// 在不拆分 socket 的情况下，在同一个任务中并发接收和发送。
    ///
    /// ```no_run
    /// use tokio::io::Interest;
    /// use tokio::net::UnixDatagram;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let dir = tempfile::tempdir().unwrap();
    ///     let client_path = dir.path().join("client.sock");
    ///     let server_path = dir.path().join("server.sock");
    ///     let socket = UnixDatagram::bind(&client_path)?;
    ///     socket.connect(&server_path)?;
    ///
    ///     loop {
    ///         let ready = socket.ready(Interest::READABLE | Interest::WRITABLE).await?;
    ///
    ///         if ready.is_readable() {
    ///             let mut data = [0; 1024];
    ///             match socket.try_recv(&mut data[..]) {
    ///                 Ok(n) => {
    ///                     println!("received {:?}", &data[..n]);
    ///                 }
                ///                 // readiness 假阳性，继续等待
    ///                 Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {}
    ///                 Err(e) => {
    ///                     return Err(e);
    ///                 }
    ///             }
    ///         }
    ///
    ///         if ready.is_writable() {
            ///             // 写入一些数据
    ///             match socket.try_send(b"hello world") {
    ///                 Ok(n) => {
    ///                     println!("sent {} bytes", n);
    ///                 }
                ///                 // readiness 假阳性，继续等待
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
    /// 本函数等价于 `ready(Interest::WRITABLE)`，通常与 `try_send()` 或 `try_send_to()`
    /// 搭配使用。
    ///
    /// 本函数可能在 socket 尚不可写时完成。这是假阳性，尝试 `try_send()` 会返回
    /// `io::ErrorKind::WouldBlock`。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦可写事件被缓存，在一次写入尝试因 `WouldBlock`
    /// 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UnixDatagram;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let dir = tempfile::tempdir().unwrap();
    ///     let client_path = dir.path().join("client.sock");
    ///     let server_path = dir.path().join("server.sock");
    ///     let socket = UnixDatagram::bind(&client_path)?;
    ///     socket.connect(&server_path)?;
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
    /// 如果 socket 当前尚不能发送，本方法会保存所提供 `Context` 中 `Waker` 的克隆。socket
    /// 变为可发送时，会在该 waker 上调用 `Waker::wake`。
    ///
    /// 多次调用 `poll_send_ready` 或 `poll_send` 时，只有最近一次调用传入的 `Context` 中的
    /// `Waker` 会被安排唤醒。（不过，`poll_recv_ready` 会保留第二个独立 waker。）
    ///
    /// 本函数适用于无法通过 [`writable`] 创建并固定 future 的场景。只要可行，应优先使用
    /// [`writable`]，因为它支持同时从多个任务轮询。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * socket 尚不可写时返回 `Poll::Pending`。
    /// * socket 可写时返回 `Poll::Ready(Ok(()))`。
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

    /// 等待 socket 变为可读。
    ///
    /// 本函数等价于 `ready(Interest::READABLE)`，通常与 `try_recv()` 搭配使用。
    ///
    /// 本函数可能在 socket 尚不可读时完成。这是假阳性，尝试 `try_recv()` 会返回
    /// `io::ErrorKind::WouldBlock`。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦可读事件被缓存，在一次读取尝试因 `WouldBlock`
    /// 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UnixDatagram;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     // 连接到对端
    ///     let dir = tempfile::tempdir().unwrap();
    ///     let client_path = dir.path().join("client.sock");
    ///     let server_path = dir.path().join("server.sock");
    ///     let socket = UnixDatagram::bind(&client_path)?;
    ///     socket.connect(&server_path)?;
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
    /// 如果 socket 当前尚不能接收，本方法会保存所提供 `Context` 中 `Waker` 的克隆。socket
    /// 变为可读时，会在该 waker 上调用 `Waker::wake`。
    ///
    /// 多次调用 `poll_recv_ready`、`poll_recv` 或 `poll_peek` 时，只有最近一次调用传入的
    /// `Context` 中的 `Waker` 会被安排唤醒。（不过，`poll_send_ready` 会保留第二个独立 waker。）
    ///
    /// 本函数适用于无法通过 [`readable`] 创建并固定 future 的场景。只要可行，应优先使用
    /// [`readable`]，因为它支持同时从多个任务轮询。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * socket 尚不可读时返回 `Poll::Pending`。
    /// * socket 可读时返回 `Poll::Ready(Ok(()))`。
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

    /// 创建绑定到指定路径的新 `UnixDatagram`。
    ///
    /// # 示例
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
    /// use tokio::net::UnixDatagram;
    /// use tempfile::tempdir;
    ///
    /// // 使用临时目录，确保绑定 socket 留下的文件会被清理。
    /// let tmp = tempdir()?;
    ///
    /// // 将 socket 绑定到文件系统路径
    /// let socket_path = tmp.path().join("socket");
    /// let socket = UnixDatagram::bind(&socket_path)?;
    ///
    /// # Ok(())
    /// # }
    /// ```
    pub fn bind<P>(path: P) -> io::Result<UnixDatagram>
    where
        P: AsRef<Path>,
    {
        let socket = mio::net::UnixDatagram::bind(path)?;
        UnixDatagram::new(socket)
    }

    /// 创建一对已连接的未命名 socket。
    ///
    /// 本函数会创建一对互相连接的 Unix socket，用于彼此双向通信。
    ///
    /// # 示例
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 中 `socketpair` 不支持 SOCK_DGRAM。
    /// use tokio::net::UnixDatagram;
    ///
    /// // 创建一对 socket
    /// let (sock1, sock2) = UnixDatagram::pair()?;
    ///
    /// // 由于 socket 成对创建，可以使用配对的 send/recv 函数。
    /// let bytes = b"hail eris";
    /// sock1.send(bytes).await?;
    ///
    /// let mut buff = vec![0u8; 24];
    /// let size = sock2.recv(&mut buff).await?;
    ///
    /// let dgram = &buff[..size];
    /// assert_eq!(dgram, bytes);
    ///
    /// # Ok(())
    /// # }
    /// ```
    pub fn pair() -> io::Result<(UnixDatagram, UnixDatagram)> {
        let (a, b) = mio::net::UnixDatagram::pair()?;
        let a = UnixDatagram::new(a)?;
        let b = UnixDatagram::new(b)?;

        Ok((a, b))
    }

    /// 从 [`std::os::unix::net::UnixDatagram`] 创建新的 [`UnixDatagram`]。
    ///
    /// 本函数用于把标准库的 `UnixDatagram` 包装为 Tokio 对应类型。
    ///
    /// # 注意
    ///
    /// 调用方负责确保该 socket 处于非阻塞模式。否则，该 socket 上的所有 I/O 操作都会阻塞线程，
    /// 进而造成非预期行为。可以使用 [`set_nonblocking`] 设置非阻塞模式。
    ///
    /// 传入阻塞模式的 socket 始终是错误用法，这种情况下的行为未来可能改变，例如可能 panic。
    ///
    /// [`set_nonblocking`]: std::os::unix::net::UnixDatagram::set_nonblocking
    ///
    /// # Panic
    ///
    /// 如果未在启用 I/O 的 runtime 中调用本函数，则会 panic。
    ///
    /// 从 Tokio runtime 驱动的 future 中调用本函数时，runtime 通常会被隐式设置；否则可以用
    /// [`Runtime::enter`](crate::runtime::Runtime::enter) 显式设置 runtime。
    /// # 示例
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
    /// use tokio::net::UnixDatagram;
    /// use std::os::unix::net::UnixDatagram as StdUDS;
    /// use tempfile::tempdir;
    ///
    /// // 使用临时目录，确保绑定 socket 留下的文件会被清理。
    /// let tmp = tempdir()?;
    ///
    /// // 将 socket 绑定到文件系统路径
    /// let socket_path = tmp.path().join("socket");
    /// let std_socket = StdUDS::bind(&socket_path)?;
    /// std_socket.set_nonblocking(true)?;
    /// let tokio_socket = UnixDatagram::from_std(std_socket)?;
    ///
    /// # Ok(())
    /// # }
    /// ```
    #[track_caller]
    pub fn from_std(datagram: net::UnixDatagram) -> io::Result<UnixDatagram> {
        check_socket_for_blocking(&datagram)?;

        let socket = mio::net::UnixDatagram::from_std(datagram);
        let io = PollEvented::new(socket)?;
        Ok(UnixDatagram { io })
    }

    /// 将 [`tokio::net::UnixDatagram`] 转换为 [`std::os::unix::net::UnixDatagram`]。
    ///
    /// 返回的 [`std::os::unix::net::UnixDatagram`] 会处于非阻塞模式。必要时可使用
    /// [`set_nonblocking`] 修改阻塞模式。
    ///
    /// # 示例
    ///
    /// ```rust,no_run
    /// # use std::error::Error;
    /// # async fn dox() -> Result<(), Box<dyn Error>> {
    /// let tokio_socket = tokio::net::UnixDatagram::bind("/path/to/the/socket")?;
    /// let std_socket = tokio_socket.into_std()?;
    /// std_socket.set_nonblocking(false)?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`tokio::net::UnixDatagram`]: UnixDatagram
    /// [`std::os::unix::net::UnixDatagram`]: std::os::unix::net::UnixDatagram
    /// [`set_nonblocking`]: fn@std::os::unix::net::UnixDatagram::set_nonblocking
    pub fn into_std(self) -> io::Result<std::os::unix::net::UnixDatagram> {
        self.io
            .into_inner()
            .map(IntoRawFd::into_raw_fd)
            .map(|raw_fd| unsafe { std::os::unix::net::UnixDatagram::from_raw_fd(raw_fd) })
    }

    fn new(socket: mio::net::UnixDatagram) -> io::Result<UnixDatagram> {
        let io = PollEvented::new(socket)?;
        Ok(UnixDatagram { io })
    }

    /// 创建一个未绑定到任何地址的新 `UnixDatagram`。
    ///
    /// # 示例
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
    /// use tokio::net::UnixDatagram;
    /// use tempfile::tempdir;
    ///
    /// // 创建未绑定 socket
    /// let tx = UnixDatagram::unbound()?;
    ///
    /// // 创建另一个已绑定 socket
    /// let tmp = tempdir()?;
    /// let rx_path = tmp.path().join("rx");
    /// let rx = UnixDatagram::bind(&rx_path)?;
    ///
    /// // 发送到已绑定 socket
    /// let bytes = b"hello world";
    /// tx.send_to(bytes, &rx_path).await?;
    ///
    /// let mut buf = vec![0u8; 24];
    /// let (size, addr) = rx.recv_from(&mut buf).await?;
    ///
    /// let dgram = &buf[..size];
    /// assert_eq!(dgram, bytes);
    ///
    /// # Ok(())
    /// # }
    /// ```
    pub fn unbound() -> io::Result<UnixDatagram> {
        let socket = mio::net::UnixDatagram::unbound()?;
        UnixDatagram::new(socket)
    }

    /// 将 socket 连接到指定地址。
    ///
    /// 可以用 `send` 方法向指定地址发送数据。`recv` 和 `recv_from` 只会接收来自该地址的数据。
    ///
    /// # 示例
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
    /// use tokio::net::UnixDatagram;
    /// use tempfile::tempdir;
    ///
    /// // 创建未绑定 socket
    /// let tx = UnixDatagram::unbound()?;
    ///
    /// // 创建另一个已绑定 socket
    /// let tmp = tempdir()?;
    /// let rx_path = tmp.path().join("rx");
    /// let rx = UnixDatagram::bind(&rx_path)?;
    ///
    /// // 连接到已绑定 socket
    /// tx.connect(&rx_path)?;
    ///
    /// // 发送到已绑定 socket
    /// let bytes = b"hello world";
    /// tx.send(bytes).await?;
    ///
    /// let mut buf = vec![0u8; 24];
    /// let (size, addr) = rx.recv_from(&mut buf).await?;
    ///
    /// let dgram = &buf[..size];
    /// assert_eq!(dgram, bytes);
    ///
    /// # Ok(())
    /// # }
    /// ```
    pub fn connect<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        self.io.connect(path)
    }

    /// 通过该 socket 向其对端发送数据。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。如果 `send` 作为 [`tokio::select!`](crate::select) 的某个分支参与竞争，
    /// 且其它分支先完成，则可以保证消息没有被发送。
    ///
    /// # 示例
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 中 `socketpair` 不支持 SOCK_DGRAM。
    /// use tokio::net::UnixDatagram;
    ///
    /// // 创建一对 socket
    /// let (sock1, sock2) = UnixDatagram::pair()?;
    ///
    /// // 由于 socket 成对创建，可以使用配对的 send/recv 函数。
    /// let bytes = b"hello world";
    /// sock1.send(bytes).await?;
    ///
    /// let mut buff = vec![0u8; 24];
    /// let size = sock2.recv(&mut buff).await?;
    ///
    /// let dgram = &buff[..size];
    /// assert_eq!(dgram, bytes);
    ///
    /// # Ok(())
    /// # }
    /// ```
    pub async fn send(&self, buf: &[u8]) -> io::Result<usize> {
        self.io
            .registration()
            .async_io(Interest::WRITABLE, || self.io.send(buf))
            .await
    }

    /// 尝试不等待地向对端发送一个 datagram。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UnixDatagram;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let dir = tempfile::tempdir().unwrap();
    ///     let client_path = dir.path().join("client.sock");
    ///     let server_path = dir.path().join("server.sock");
    ///     let socket = UnixDatagram::bind(&client_path)?;
    ///     socket.connect(&server_path)?;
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

    /// 尝试不等待地向指定路径发送一个 datagram。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UnixDatagram;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let dir = tempfile::tempdir().unwrap();
    ///     let client_path = dir.path().join("client.sock");
    ///     let server_path = dir.path().join("server.sock");
    ///     let socket = UnixDatagram::bind(&client_path)?;
    ///
    ///     loop {
    ///         // 等待 socket 变为可写
    ///         socket.writable().await?;
    ///
    ///         // 尝试发送数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match socket.try_send_to(b"hello world", &server_path) {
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
    pub fn try_send_to<P>(&self, buf: &[u8], target: P) -> io::Result<usize>
    where
        P: AsRef<Path>,
    {
        self.io
            .registration()
            .try_io(Interest::WRITABLE, || self.io.send_to(buf, target))
    }

    /// 从 socket 接收数据。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。如果 `recv` 作为 [`tokio::select!`](crate::select) 的某个分支参与竞争，
    /// 且其它分支先完成，则可以保证该 socket 没有接收消息。
    ///
    /// # 示例
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 中 `socketpair` 不支持 SOCK_DGRAM。
    /// use tokio::net::UnixDatagram;
    ///
    /// // 创建一对 socket
    /// let (sock1, sock2) = UnixDatagram::pair()?;
    ///
    /// // 由于 socket 成对创建，可以使用配对的 send/recv 函数。
    /// let bytes = b"hello world";
    /// sock1.send(bytes).await?;
    ///
    /// let mut buff = vec![0u8; 24];
    /// let size = sock2.recv(&mut buff).await?;
    ///
    /// let dgram = &buff[..size];
    /// assert_eq!(dgram, bytes);
    ///
    /// # Ok(())
    /// # }
    /// ```
    pub async fn recv(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.io
            .registration()
            .async_io(Interest::READABLE, || self.io.recv(buf))
            .await
    }

    /// 尝试不等待地从对端接收一个 datagram。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UnixDatagram;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     // 连接到对端
    ///     let dir = tempfile::tempdir().unwrap();
    ///     let client_path = dir.path().join("client.sock");
    ///     let server_path = dir.path().join("server.sock");
    ///     let socket = UnixDatagram::bind(&client_path)?;
    ///     socket.connect(&server_path)?;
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
        /// 尝试不等待地从 socket 接收数据。
        ///
        /// 即使 `buf` 的备用容量尚未初始化，也可以使用本方法。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::net::UnixDatagram;
        /// use std::io;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     // 连接到对端
        ///     let dir = tempfile::tempdir().unwrap();
        ///     let client_path = dir.path().join("client.sock");
        ///     let server_path = dir.path().join("server.sock");
        ///     let socket = UnixDatagram::bind(&client_path)?;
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
            let (n, addr) = self.io.registration().try_io(Interest::READABLE, || {
                let dst = buf.chunk_mut();
                let dst =
                    unsafe { &mut *(dst as *mut _ as *mut [std::mem::MaybeUninit<u8>] as *mut [u8]) };

                // 安全性：`recv_from` 成功返回的 `n` 表示内核已经初始化了前 `n` 个字节。
                let (n, addr) = (*self.io).recv_from(dst)?;

                unsafe {
                    buf.advance_mut(n);
                }

                Ok((n, addr))
            })?;

            Ok((n, SocketAddr(addr)))
        }

        /// 从 socket 接收数据，推进缓冲区内部游标，并返回读取字节数和来源地址。
        ///
        /// 即使 `buf` 的备用容量尚未初始化，也可以使用本方法。
        ///
        /// # 示例
        /// ```
        /// # use std::error::Error;
        /// # #[tokio::main]
        /// # async fn main() -> Result<(), Box<dyn Error>> {
        /// # if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
        /// use tokio::net::UnixDatagram;
        /// use tempfile::tempdir;
        ///
        /// // 使用临时目录，确保绑定 socket 留下的文件会被清理。
        /// let tmp = tempdir()?;
        ///
        /// // 将每个 socket 绑定到文件系统路径
        /// let tx_path = tmp.path().join("tx");
        /// let tx = UnixDatagram::bind(&tx_path)?;
        /// let rx_path = tmp.path().join("rx");
        /// let rx = UnixDatagram::bind(&rx_path)?;
        ///
        /// let bytes = b"hello world";
        /// tx.send_to(bytes, &rx_path).await?;
        ///
        /// let mut buf = Vec::with_capacity(24);
        /// let (size, addr) = rx.recv_buf_from(&mut buf).await?;
        ///
        /// let dgram = &buf[..size];
        /// assert_eq!(dgram, bytes);
        /// assert_eq!(addr.as_pathname().unwrap(), &tx_path);
        ///
        /// # Ok(())
        /// # }
        /// ```
        pub async fn recv_buf_from<B: BufMut>(&self, buf: &mut B) -> io::Result<(usize, SocketAddr)> {
            self.io.registration().async_io(Interest::READABLE, || {
                let dst = buf.chunk_mut();
                let dst =
                    unsafe { &mut *(dst as *mut _ as *mut [std::mem::MaybeUninit<u8>] as *mut [u8]) };

                // 安全性：`recv_from` 成功返回的 `n` 表示内核已经初始化了前 `n` 个字节。
                let (n, addr) = (*self.io).recv_from(dst)?;

                unsafe {
                    buf.advance_mut(n);
                }
                Ok((n,SocketAddr(addr)))
            }).await
        }

        /// 尝试把数据读入提供的缓冲区，推进内部游标，并返回读取字节数。
        ///
        /// 即使 `buf` 的备用容量尚未初始化，也可以使用本方法。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::net::UnixDatagram;
        /// use std::io;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     // 连接到对端
        ///     let dir = tempfile::tempdir().unwrap();
        ///     let client_path = dir.path().join("client.sock");
        ///     let server_path = dir.path().join("server.sock");
        ///     let socket = UnixDatagram::bind(&client_path)?;
        ///     socket.connect(&server_path)?;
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

                // 安全性：`recv` 成功返回的 `n` 表示内核已经初始化了前 `n` 个字节。
                let n = (*self.io).recv(dst)?;

                unsafe {
                    buf.advance_mut(n);
                }

                Ok(n)
            })
        }

        /// 从该 socket 已连接的地址接收数据，推进缓冲区内部游标，并返回读取字节数。
        ///
        /// 即使 `buf` 的备用容量尚未初始化，也可以使用本方法。
        ///
        /// # 示例
        /// ```
        /// # use std::error::Error;
        /// # #[tokio::main]
        /// # async fn main() -> Result<(), Box<dyn Error>> {
        /// # if cfg!(miri) { return Ok(()); } // Miri 中 `socketpair` 不支持 SOCK_DGRAM。
        /// use tokio::net::UnixDatagram;
        ///
        /// // 创建一对 socket
        /// let (sock1, sock2) = UnixDatagram::pair()?;
        ///
        /// // 由于 socket 成对创建，可以使用配对的 send/recv 函数。
        /// let bytes = b"hello world";
        /// sock1.send(bytes).await?;
        ///
        /// let mut buff = Vec::with_capacity(24);
        /// let size = sock2.recv_buf(&mut buff).await?;
        ///
        /// let dgram = &buff[..size];
        /// assert_eq!(dgram, bytes);
        ///
        /// # Ok(())
        /// # }
        /// ```
        pub async fn recv_buf<B: BufMut>(&self, buf: &mut B) -> io::Result<usize> {
            self.io.registration().async_io(Interest::READABLE, || {
                let dst = buf.chunk_mut();
                let dst =
                    unsafe { &mut *(dst as *mut _ as *mut [std::mem::MaybeUninit<u8>] as *mut [u8]) };

                // 安全性：`recv` 成功返回的 `n` 表示内核已经初始化了前 `n` 个字节。
                let n = (*self.io).recv(dst)?;

                unsafe {
                    buf.advance_mut(n);
                }
                Ok(n)
            }).await
        }
    }

    /// 通过 socket 向指定地址发送数据。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。如果 `send_to` 作为 [`tokio::select!`](crate::select) 的某个分支参与竞争，
    /// 且其它分支先完成，则可以保证消息没有被发送。
    ///
    /// # 示例
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
    /// use tokio::net::UnixDatagram;
    /// use tempfile::tempdir;
    ///
    /// // 使用临时目录，确保绑定 socket 留下的文件会被清理。
    /// let tmp = tempdir()?;
    ///
    /// // 将每个 socket 绑定到文件系统路径
    /// let tx_path = tmp.path().join("tx");
    /// let tx = UnixDatagram::bind(&tx_path)?;
    /// let rx_path = tmp.path().join("rx");
    /// let rx = UnixDatagram::bind(&rx_path)?;
    ///
    /// let bytes = b"hello world";
    /// tx.send_to(bytes, &rx_path).await?;
    ///
    /// let mut buf = vec![0u8; 24];
    /// let (size, addr) = rx.recv_from(&mut buf).await?;
    ///
    /// let dgram = &buf[..size];
    /// assert_eq!(dgram, bytes);
    /// assert_eq!(addr.as_pathname().unwrap(), &tx_path);
    ///
    /// # Ok(())
    /// # }
    /// ```
    pub async fn send_to<P>(&self, buf: &[u8], target: P) -> io::Result<usize>
    where
        P: AsRef<Path>,
    {
        self.io
            .registration()
            .async_io(Interest::WRITABLE, || self.io.send_to(buf, target.as_ref()))
            .await
    }

    /// 从 socket 接收数据。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。如果 `recv_from` 作为 [`tokio::select!`](crate::select) 的某个分支参与竞争，
    /// 且其它分支先完成，则可以保证该 socket 没有接收消息。
    ///
    /// # 示例
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
    /// use tokio::net::UnixDatagram;
    /// use tempfile::tempdir;
    ///
    /// // 使用临时目录，确保绑定 socket 留下的文件会被清理。
    /// let tmp = tempdir()?;
    ///
    /// // 将每个 socket 绑定到文件系统路径
    /// let tx_path = tmp.path().join("tx");
    /// let tx = UnixDatagram::bind(&tx_path)?;
    /// let rx_path = tmp.path().join("rx");
    /// let rx = UnixDatagram::bind(&rx_path)?;
    ///
    /// let bytes = b"hello world";
    /// tx.send_to(bytes, &rx_path).await?;
    ///
    /// let mut buf = vec![0u8; 24];
    /// let (size, addr) = rx.recv_from(&mut buf).await?;
    ///
    /// let dgram = &buf[..size];
    /// assert_eq!(dgram, bytes);
    /// assert_eq!(addr.as_pathname().unwrap(), &tx_path);
    ///
    /// # Ok(())
    /// # }
    /// ```
    pub async fn recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        let (n, addr) = self
            .io
            .registration()
            .async_io(Interest::READABLE, || self.io.recv_from(buf))
            .await?;

        Ok((n, SocketAddr(addr)))
    }

    /// 尝试从指定地址接收一个 datagram。
    ///
    /// 多次调用接收方向的 `poll_*` 方法时，只有最近一次调用传入的 `Context` 中的 `Waker`
    /// 会被安排唤醒。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * socket 尚不可读时返回 `Poll::Pending`。
    /// * socket 可读且已把来自 `addr` 的数据写入 `ReadBuf` 时返回 `Poll::Ready(Ok(addr))`。
    /// * 遇到错误时返回 `Poll::Ready(Err(e))`。
    ///
    /// # 错误
    ///
    /// 本函数可能遇到除 `WouldBlock` 之外的任何标准 I/O 错误。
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
        Poll::Ready(Ok(SocketAddr(addr)))
    }

    /// 尝试向指定地址发送数据。
    ///
    /// 多次调用发送方向的 `poll_*` 方法时，只有最近一次调用传入的 `Context` 中的 `Waker`
    /// 会被安排唤醒。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * socket 尚不可写时返回 `Poll::Pending`。
    /// * 发送成功时返回 `Poll::Ready(Ok(n))`，其中 `n` 是发送的字节数。
    /// * 遇到错误时返回 `Poll::Ready(Err(e))`。
    ///
    /// # 错误
    ///
    /// 本函数可能遇到除 `WouldBlock` 之外的任何标准 I/O 错误。
    pub fn poll_send_to<P>(
        &self,
        cx: &mut Context<'_>,
        buf: &[u8],
        target: P,
    ) -> Poll<io::Result<usize>>
    where
        P: AsRef<Path>,
    {
        self.io
            .registration()
            .poll_write_io(cx, || self.io.send_to(buf, target.as_ref()))
    }

    /// 尝试通过 socket 向之前 `connect` 的远端地址发送数据。
    ///
    /// [`connect`] 方法会把该 socket 连接到远端地址。如果 socket 尚未连接，本方法会失败。
    ///
    /// 多次调用发送方向的 `poll_*` 方法时，只有最近一次调用传入的 `Context` 中的 `Waker`
    /// 会被安排唤醒。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * socket 尚不可写时返回 `Poll::Pending`。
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

    /// 尝试从该 socket 已 `connect` 的远端地址接收一个 datagram。
    ///
    /// [`connect`] 方法会把该 socket 连接到远端地址。如果 socket 尚未连接，本方法会返回错误。
    ///
    /// 多次调用接收方向的 `poll_*` 方法时，只有最近一次调用传入的 `Context` 中的 `Waker`
    /// 会被安排唤醒。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * socket 尚不可读时返回 `Poll::Pending`。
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

    /// 尝试不等待地从 socket 接收数据。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UnixDatagram;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     // 连接到对端
    ///     let dir = tempfile::tempdir().unwrap();
    ///     let client_path = dir.path().join("client.sock");
    ///     let server_path = dir.path().join("server.sock");
    ///     let socket = UnixDatagram::bind(&client_path)?;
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
        let (n, addr) = self
            .io
            .registration()
            .try_io(Interest::READABLE, || self.io.recv_from(buf))?;

        Ok((n, SocketAddr(addr)))
    }

    /// 使用调用方提供的 I/O 操作尝试读写 socket。
    ///
    /// 如果 socket 已就绪，传入的闭包会被调用。闭包应手动执行相应的系统调用。如果操作因为
    /// socket 实际并未就绪而失败，闭包应返回 `WouldBlock`；Tokio 随后会清除 readiness 标志。
    /// 闭包的返回值会作为 `try_io` 的返回值。
    ///
    /// 如果 socket 未就绪，闭包不会被调用，并直接返回 `WouldBlock`。
    ///
    /// 闭包只有在已经执行 I/O 操作且该操作因 socket 未就绪失败时，才应返回 `WouldBlock`。
    /// 在其它情况下返回 `WouldBlock` 会错误清除 readiness 标志，导致 socket 行为异常。
    ///
    /// 闭包不应调用 Tokio `UnixDatagram` 上定义的 I/O 方法来执行操作，因为这些方法也会操作
    /// readiness 标志，可能与外层 `try_io` 互相干扰。
    ///
    /// 本方法不适合与组合 `Interest` 一起使用。闭包应只执行一种 I/O 操作，因此不应依赖多个
    /// ready 状态；如果传入组合 interest，本方法可能 panic 或永久等待。
    ///
    /// 通常会先通过 [`readable()`]、[`writable()`] 或 [`ready()`] 等待 readiness，再使用本函数。
    ///
    /// [`readable()`]: UnixDatagram::readable()
    /// [`writable()`]: UnixDatagram::writable()
    /// [`ready()`]: UnixDatagram::ready()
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
    /// 闭包不应调用 Tokio `UnixDatagram` 上定义的 I/O 方法来执行操作，因为这些方法也会操作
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

    /// 返回该 socket 绑定到的本地地址。
    ///
    /// # 示例
    /// 对于绑定到本地路径的 socket：
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
    /// use tokio::net::UnixDatagram;
    /// use tempfile::tempdir;
    ///
    /// // 使用临时目录，确保绑定 socket 留下的文件会被清理。
    /// let tmp = tempdir()?;
    ///
    /// // 将 socket 绑定到文件系统路径
    /// let socket_path = tmp.path().join("socket");
    /// let socket = UnixDatagram::bind(&socket_path)?;
    ///
    /// assert_eq!(socket.local_addr()?.as_pathname().unwrap(), &socket_path);
    ///
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// 对于未绑定 socket：
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
    /// use tokio::net::UnixDatagram;
    ///
    /// // 创建未绑定 socket
    /// let socket = UnixDatagram::unbound()?;
    ///
    /// assert!(socket.local_addr()?.is_unnamed());
    ///
    /// # Ok(())
    /// # }
    /// ```
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.io.local_addr().map(SocketAddr)
    }

    /// 返回该 socket 对端的地址。
    ///
    /// `connect` 方法会把 socket 连接到对端。
    ///
    /// # 示例
    /// 对于有本地路径的对端：
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
    /// use tokio::net::UnixDatagram;
    /// use tempfile::tempdir;
    ///
    /// // 创建未绑定 socket
    /// let tx = UnixDatagram::unbound()?;
    ///
    /// // 创建另一个已绑定 socket
    /// let tmp = tempdir()?;
    /// let rx_path = tmp.path().join("rx");
    /// let rx = UnixDatagram::bind(&rx_path)?;
    ///
    /// // 连接到已绑定 socket
    /// tx.connect(&rx_path)?;
    ///
    /// assert_eq!(tx.peer_addr()?.as_pathname().unwrap(), &rx_path);
    ///
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// 对于未绑定对端：
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 中 `socketpair` 不支持 SOCK_DGRAM。
    /// use tokio::net::UnixDatagram;
    ///
    /// // 创建一对 socket
    /// let (sock1, sock2) = UnixDatagram::pair()?;
    ///
    /// assert!(sock1.peer_addr()?.is_unnamed());
    ///
    /// # Ok(())
    /// # }
    /// ```
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.io.peer_addr().map(SocketAddr)
    }

    /// 返回 `SO_ERROR` 选项的值。
    ///
    /// # 示例
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
    /// use tokio::net::UnixDatagram;
    ///
    /// // 创建未绑定 socket
    /// let socket = UnixDatagram::unbound()?;
    ///
    /// if let Ok(Some(err)) = socket.take_error() {
    ///     println!("Got error: {:?}", err);
    /// }
    ///
    /// # Ok(())
    /// # }
    /// ```
    pub fn take_error(&self) -> io::Result<Option<io::Error>> {
        self.io.take_error()
    }

    /// 关闭该连接的读取、写入或两个方向。
    ///
    /// 本函数会让指定方向上所有正在等待和未来的 I/O 调用立即以合适的值返回（参见 `Shutdown`
    /// 文档）。
    ///
    /// # 示例
    /// ```
    /// # use std::error::Error;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn Error>> {
    /// # if cfg!(miri) { return Ok(()); } // Miri 中 `socketpair` 不支持 SOCK_DGRAM。
    /// use tokio::net::UnixDatagram;
    /// use std::net::Shutdown;
    ///
    /// // 创建未绑定 socket
    /// let (socket, other) = UnixDatagram::pair()?;
    ///
    /// socket.shutdown(Shutdown::Both)?;
    ///
    /// // 注意：下面注释掉的代码不会按预期工作。
    /// // 由于底层问题，recv 调用会无限期阻塞。
    /// // 参见：https://github.com/tokio-rs/tokio/issues/1679
    /// //let mut buff = vec![0u8; 24];
    /// //let size = socket.recv(&mut buff).await?;
    /// //assert_eq!(size, 0);
    ///
    /// let send_result = socket.send(b"hello world").await;
    /// assert!(send_result.is_err());
    ///
    /// # Ok(())
    /// # }
    /// ```
    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        self.io.shutdown(how)
    }
}

impl TryFrom<std::os::unix::net::UnixDatagram> for UnixDatagram {
    type Error = io::Error;

    /// 消耗标准库 Unix datagram socket，返回 Tokio I/O 对象。
    ///
    /// 这等价于 [`UnixDatagram::from_std(stream)`](UnixDatagram::from_std)。
    fn try_from(stream: std::os::unix::net::UnixDatagram) -> Result<Self, Self::Error> {
        Self::from_std(stream)
    }
}

impl fmt::Debug for UnixDatagram {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        (*self.io).fmt(f)
    }
}

impl AsRawFd for UnixDatagram {
    fn as_raw_fd(&self) -> RawFd {
        self.io.as_raw_fd()
    }
}

impl AsFd for UnixDatagram {
    fn as_fd(&self) -> BorrowedFd<'_> {
        unsafe { BorrowedFd::borrow_raw(self.as_raw_fd()) }
    }
}
