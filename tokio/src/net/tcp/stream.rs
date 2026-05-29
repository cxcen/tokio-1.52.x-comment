cfg_not_wasi! {
    use std::time::Duration;
}

cfg_not_wasip1! {
    use crate::net::{to_socket_addrs, ToSocketAddrs};
    use std::future::poll_fn;
}

use crate::io::{AsyncRead, AsyncWrite, Interest, PollEvented, ReadBuf, Ready};
use crate::net::tcp::split::{split, ReadHalf, WriteHalf};
use crate::net::tcp::split_owned::{split_owned, OwnedReadHalf, OwnedWriteHalf};
use crate::util::check_socket_for_blocking;

use std::fmt;
use std::io;
use std::net::{Shutdown, SocketAddr};
use std::pin::Pin;
use std::task::{ready, Context, Poll};

cfg_io_util! {
    use bytes::BufMut;
}

cfg_net! {
    /// 本地 socket 与远端 socket 之间的 TCP 字节流。
    ///
    /// `TcpStream` 可以通过 [`connect`] 主动连接远端创建，也可以由 [listener] [接受]
    /// 入站连接创建；需要在连接前配置 socket 选项时，也可以通过 [`TcpSocket`] 构建。
    ///
    /// 读写 `TcpStream` 通常使用 [`AsyncReadExt`] 和 [`AsyncWriteExt`] 上的便捷方法。底层
    /// socket 由 Tokio I/O driver 按 readiness 驱动；当非阻塞系统调用返回 `WouldBlock` 时，
    /// 已缓存的 readiness 会被清理并等待下一次内核通知。
    ///
    /// [`connect`]: method@TcpStream::connect
    /// [accepting]: method@crate::net::TcpListener::accept
    /// [listener]: struct@crate::net::TcpListener
    /// [`TcpSocket`]: struct@crate::net::TcpSocket
    /// [`AsyncReadExt`]: trait@crate::io::AsyncReadExt
    /// [`AsyncWriteExt`]: trait@crate::io::AsyncWriteExt
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpStream;
    /// use tokio::io::AsyncWriteExt;
    /// use std::error::Error;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     // 连接到对端
    ///     let mut stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///
    ///     // 写入一些数据。
    ///     stream.write_all(b"hello world!").await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    ///
    /// [`write_all`] 方法由 [`AsyncWriteExt`] trait 提供。
    ///
    /// [`write_all`]: fn@crate::io::AsyncWriteExt::write_all
    /// [`AsyncWriteExt`]: trait@crate::io::AsyncWriteExt
    ///
    /// 如果只想关闭写方向，可以调用 [`shutdown()`]。对端随后会读到长度为 0 的结果，表示本端
    /// 不会再发送更多数据。该操作只关闭一个方向，读方向仍可继续接收对端已经发送的数据。
    ///
    /// [`shutdown()`]: fn@crate::io::AsyncWriteExt::shutdown
    pub struct TcpStream {
        io: PollEvented<mio::net::TcpStream>,
    }
}

impl TcpStream {
    cfg_not_wasip1! {
        /// 打开到远端主机的 TCP 连接。
        ///
        /// `addr` 表示远端地址，任何实现 [`ToSocketAddrs`] 的类型都可以作为输入。如果
        /// `addr` 解析出多个地址，Tokio 会按顺序逐个尝试连接，直到某个地址成功。所有地址都
        /// 连接失败时，返回最后一次连接尝试产生的错误；如果解析没有产生任何地址，则返回
        /// `InvalidInput`。
        ///
        /// 需要在连接前配置 socket 选项、本地绑定地址或平台专属能力时，请改用 [`TcpSocket`]。
        ///
        /// [`ToSocketAddrs`]: trait@crate::net::ToSocketAddrs
        /// [`TcpSocket`]: struct@crate::net::TcpSocket
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::net::TcpStream;
        /// use tokio::io::AsyncWriteExt;
        /// use std::error::Error;
        ///
        /// #[tokio::main]
        /// async fn main() -> Result<(), Box<dyn Error>> {
        ///     // 连接到对端
        ///     let mut stream = TcpStream::connect("127.0.0.1:8080").await?;
        ///
        ///     // 写入一些数据。
        ///     stream.write_all(b"hello world!").await?;
        ///
        ///     Ok(())
        /// }
        /// ```
        ///
        /// [`write_all`] 方法由 [`AsyncWriteExt`] trait 提供。
        ///
        /// [`write_all`]: fn@crate::io::AsyncWriteExt::write_all
        /// [`AsyncWriteExt`]: trait@crate::io::AsyncWriteExt
        pub async fn connect<A: ToSocketAddrs>(addr: A) -> io::Result<TcpStream> {
            let addrs = to_socket_addrs(addr).await?;

            let mut last_err = None;

            for addr in addrs {
                match TcpStream::connect_addr(addr).await {
                    Ok(stream) => return Ok(stream),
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

        /// 与指定的 `addr` 建立连接。
        async fn connect_addr(addr: SocketAddr) -> io::Result<TcpStream> {
            let sys = mio::net::TcpStream::connect(addr)?;
            TcpStream::connect_mio(sys).await
        }

        pub(crate) async fn connect_mio(sys: mio::net::TcpStream) -> io::Result<TcpStream> {
            let stream = TcpStream::new(sys)?;

            // 非阻塞 connect 发起后，可写 readiness 表示连接流程已经有结果。随后读取
            // `SO_ERROR`，区分连接成功和异步失败；两步都成功后才能把 stream 交给调用方。
            poll_fn(|cx| stream.io.registration().poll_write_ready(cx)).await?;

            if let Some(e) = stream.io.take_error()? {
                return Err(e);
            }

            Ok(stream)
        }
    }

    pub(crate) fn new(connected: mio::net::TcpStream) -> io::Result<TcpStream> {
        let io = PollEvented::new(connected)?;
        Ok(TcpStream { io })
    }

    /// 从已有的 [`std::net::TcpStream`] 创建 Tokio `TcpStream`。
    ///
    /// 这个入口适合先用标准库、`socket2` 或平台 API 完成 socket 创建和选项配置，再把已连接的
    /// stream 交给 Tokio 运行时驱动。转换不会重新连接远端，只负责把已有 stream 注册到当前运行时的
    /// I/O driver。
    ///
    /// # 前置条件
    ///
    /// 调用方必须保证传入的 stream 已经处于 nonblocking 模式。否则任意 I/O 操作都可能阻塞运行时
    /// 工作线程，导致同一线程上的其它任务无法推进。可以使用 [`set_nonblocking`] 设置该模式。
    ///
    /// 传入 blocking stream 始终是错误用法；未来版本可能把这种情况改为 panic 或其它更早暴露的
    /// 失败形式。
    ///
    /// [`set_nonblocking`]: std::net::TcpStream::set_nonblocking
    ///
    /// # 示例
    ///
    /// ```rust,no_run
    /// use std::error::Error;
    /// use tokio::net::TcpStream;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let std_stream = std::net::TcpStream::connect("127.0.0.1:34254")?;
    ///     std_stream.set_nonblocking(true)?;
    ///     let stream = TcpStream::from_std(std_stream)?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// # Panic
    ///
    /// 如果当前线程没有进入启用了 I/O 的 Tokio runtime，本函数会 panic。
    ///
    /// 在 Tokio runtime 驱动的 future 中调用时，运行时上下文通常已经隐式设置；在其它线程中调用时，
    /// 需要先使用 [`Runtime::enter`](crate::runtime::Runtime::enter) 显式进入对应 runtime。
    #[track_caller]
    pub fn from_std(stream: std::net::TcpStream) -> io::Result<TcpStream> {
        check_socket_for_blocking(&stream)?;

        let io = mio::net::TcpStream::from_std(stream);
        let io = PollEvented::new(io)?;
        Ok(TcpStream { io })
    }

    /// 将 [`tokio::net::TcpStream`] 转回 [`std::net::TcpStream`]。
    ///
    /// 转换会移出底层系统 socket 并注销 Tokio 的 I/O registration。返回的标准库 stream 仍保持
    /// nonblocking 模式；如果后续要在同步代码中使用，需要按需调用 [`set_nonblocking`] 调整。
    /// 调用本函数后，原 Tokio stream 的异步 readiness 状态和已注册 waker 都不再可用。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::error::Error;
    /// use std::io::Read;
    /// use tokio::net::TcpListener;
    /// # use tokio::net::TcpStream;
    /// # use tokio::io::AsyncWriteExt;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    /// #   if cfg!(miri) { return Ok(()); } // Miri 不支持 `socket`。
    ///     let mut data = [0u8; 12];
    /// #   if false {
    ///     let listener = TcpListener::bind("127.0.0.1:34254").await?;
    /// #   }
    /// #   let listener = TcpListener::bind("127.0.0.1:0").await?;
    /// #   let addr = listener.local_addr().unwrap();
    /// #   let handle = tokio::spawn(async move {
    /// #       let mut stream: TcpStream = TcpStream::connect(addr).await.unwrap();
    /// #       stream.write_all(b"Hello world!").await.unwrap();
    /// #   });
    ///     let (tokio_tcp_stream, _) = listener.accept().await?;
    ///     let mut std_tcp_stream = tokio_tcp_stream.into_std()?;
    /// #   handle.await.expect("The task being joined has panicked");
    ///     std_tcp_stream.set_nonblocking(false)?;
    ///     std_tcp_stream.read_exact(&mut data)?;
    /// #   assert_eq!(b"Hello world!", &data);
    ///     Ok(())
    /// }
    /// ```
    /// [`tokio::net::TcpStream`]: TcpStream
    /// [`std::net::TcpStream`]: std::net::TcpStream
    /// [`set_nonblocking`]: fn@std::net::TcpStream::set_nonblocking
    pub fn into_std(self) -> io::Result<std::net::TcpStream> {
        #[cfg(unix)]
        {
            use std::os::unix::io::{FromRawFd, IntoRawFd};
            self.io
                .into_inner()
                .map(IntoRawFd::into_raw_fd)
                .map(|raw_fd| unsafe { std::net::TcpStream::from_raw_fd(raw_fd) })
        }

        #[cfg(windows)]
        {
            use std::os::windows::io::{FromRawSocket, IntoRawSocket};
            self.io
                .into_inner()
                .map(|io| io.into_raw_socket())
                .map(|raw_socket| unsafe { std::net::TcpStream::from_raw_socket(raw_socket) })
        }

        #[cfg(target_os = "wasi")]
        {
            use std::os::fd::{FromRawFd, IntoRawFd};
            self.io
                .into_inner()
                .map(|io| io.into_raw_fd())
                .map(|raw_fd| unsafe { std::net::TcpStream::from_raw_fd(raw_fd) })
        }
    }

    /// 返回该 stream 当前绑定的本地地址。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpStream;
    ///
    /// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
    /// let stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///
    /// println!("{:?}", stream.local_addr()?);
    /// # Ok(())
    /// # }
    /// ```
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.io.local_addr()
    }

    /// 读取并清除该 stream 的 `SO_ERROR` 选项。
    ///
    /// 这通常用于检查之前异步 connect 或 socket 操作留下的延迟错误。操作系统会在读取后清除
    /// 已记录错误，因此多次调用不一定返回同一个错误。
    pub fn take_error(&self) -> io::Result<Option<io::Error>> {
        self.io.take_error()
    }

    /// 返回该 stream 当前连接的远端地址。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpStream;
    ///
    /// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
    /// let stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///
    /// println!("{:?}", stream.peer_addr()?);
    /// # Ok(())
    /// # }
    /// ```
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.io.peer_addr()
    }

    /// 尝试窥视 socket 中的数据，但不从接收队列移除这些数据。
    ///
    /// 如果当前没有数据可读，本方法会把当前任务注册到读 readiness 上。多次调用 `poll_peek`、
    /// `poll_read` 或 `poll_read_ready` 时，只有最近一次调用传入的 `Context` 中的 `Waker`
    /// 会被保留并在后续读 readiness 到来时唤醒。写方向保留独立的 waker，不受读方向覆盖影响。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * 数据尚不可用时返回 `Poll::Pending`。
    /// * 数据可用时返回 `Poll::Ready(Ok(n))`，其中 `n` 是窥视到的字节数。
    /// * 遇到错误时返回 `Poll::Ready(Err(e))`。
    ///
    /// # 错误
    ///
    /// 本函数可能遇到除 `WouldBlock` 之外的任何标准 I/O 错误。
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
    ///     let mut buf = [0; 10];
    ///     let mut buf = ReadBuf::new(&mut buf);
    ///
    ///     poll_fn(|cx| {
    ///         stream.poll_peek(cx, &mut buf)
    ///     }).await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn poll_peek(
        &self,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<usize>> {
        loop {
            let ev = ready!(self.io.registration().poll_read_ready(cx))?;

            let b = unsafe {
                // 安全性：`ReadBuf::unfilled_mut` 暴露的是未初始化尾部空间。这里把它转成
                // `&mut [u8]` 只交给 `peek` 写入；在 `peek` 成功返回前不会读取其中内容。
                &mut *(buf.unfilled_mut() as *mut [std::mem::MaybeUninit<u8>] as *mut [u8])
            };

            match self.io.peek(b) {
                Ok(ret) => {
                    // 安全性：`peek` 成功返回的 `ret` 表示内核已经写入的字节数，因此可以把这段
                    // 前缀标记为初始化并推进 filled 游标。
                    unsafe { buf.assume_init(ret) };
                    buf.advance(ret);
                    return Poll::Ready(Ok(ret));
                }
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.io.registration().clear_readiness(ev);
                }
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
    }

    /// 等待任意一个请求的 readiness 状态出现。
    ///
    /// 本方法通常与 `try_read()` 或 `try_write()` 搭配使用。它也可用于在同一个任务中同时等待
    /// 同一个 socket 的读写 readiness，而无需先拆分 socket。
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
    /// 在同一个任务中并发等待 stream 的读写 readiness，无需先拆分 stream。
    ///
    /// ```no_run
    /// use tokio::io::Interest;
    /// use tokio::net::TcpStream;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///
    ///     loop {
    ///         let ready = stream.ready(Interest::READABLE | Interest::WRITABLE).await?;
    ///
    ///         if ready.is_readable() {
    ///             let mut data = vec![0; 1024];
    ///             // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///             match stream.try_read(&mut data) {
    ///                 Ok(n) => {
    ///                     println!("read {} bytes", n);
    ///                 }
    ///                 Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                     continue;
    ///                 }
    ///                 Err(e) => {
    ///                     return Err(e.into());
    ///                 }
    ///             }
    ///
    ///         }
    ///
    ///         if ready.is_writable() {
    ///             // 尝试写入数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///             match stream.try_write(b"hello world") {
    ///                 Ok(n) => {
    ///                     println!("write {} bytes", n);
    ///                 }
    ///                 Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                     continue
    ///                 }
    ///                 Err(e) => {
    ///                     return Err(e.into());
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

    /// 等待 socket 变为可读。
    ///
    /// 本方法等价于 `ready(Interest::READABLE)`，通常与 `try_read()` 搭配使用。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦可读事件被缓存，在一次读取尝试因 `WouldBlock`
    /// 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpStream;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     // 连接到对端
    ///     let stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///
    ///     let mut msg = vec![0; 1024];
    ///
    ///     loop {
    ///         // 等待 socket 变为可读
    ///         stream.readable().await?;
    ///
    ///         // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match stream.try_read(&mut msg) {
    ///             Ok(n) => {
    ///                 msg.truncate(n);
    ///                 break;
    ///             }
    ///             Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                 continue;
    ///             }
    ///             Err(e) => {
    ///                 return Err(e.into());
    ///             }
    ///         }
    ///     }
    ///
    ///     println!("GOT = {:?}", msg);
    ///     Ok(())
    /// }
    /// ```
    pub async fn readable(&self) -> io::Result<()> {
        self.ready(Interest::READABLE).await?;
        Ok(())
    }

    /// 轮询读 readiness。
    ///
    /// 如果 TCP stream 当前不可读，本方法会保存传入 `Context` 中的 `Waker`。当 stream
    /// 之后变为可读时，该 waker 会被唤醒。
    ///
    /// 多次调用 `poll_read_ready`、`poll_read` 或 `poll_peek` 时，只有最近一次调用传入的
    /// `Context` 中的 `Waker` 会被保留。写方向保留独立的 waker，不受读方向覆盖影响。
    ///
    /// 本函数用于无法创建并 pin 住 [`readable`] future 的场景。只要可行，应优先使用
    /// [`readable`]，因为它支持多个任务同时等待。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * TCP stream 当前不可读时返回 `Poll::Pending`。
    /// * TCP stream 可读时返回 `Poll::Ready(Ok(()))`。
    /// * 遇到错误时返回 `Poll::Ready(Err(e))`。
    ///
    /// # 错误
    ///
    /// 本函数可能遇到除 `WouldBlock` 之外的任何标准 I/O 错误。
    ///
    /// [`readable`]: method@Self::readable
    pub fn poll_read_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io.registration().poll_read_ready(cx).map_ok(|_| ())
    }

    /// 尝试把 stream 中的数据读入提供的缓冲区，并返回读取的字节数。
    ///
    /// 本方法只读取 socket 中已经到达的数据，不会等待新数据。由于 `try_read()` 是非阻塞调用，
    /// 缓冲区不需要被 future 保存，可以完全位于当前栈帧。
    ///
    /// 本函数通常与 [`readable()`] 或 [`ready()`] 搭配使用。
    ///
    /// [`readable()`]: TcpStream::readable()
    /// [`ready()`]: TcpStream::ready()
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
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpStream;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     // 连接到对端
    ///     let stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///
    ///     loop {
    ///         // 等待 socket 变为可读
    ///         stream.readable().await?;
    ///
    ///         // 在 `await` 之后创建缓冲区，避免它被保存进异步任务状态。
    ///         let mut buf = [0; 4096];
    ///
    ///         // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match stream.try_read(&mut buf) {
    ///             Ok(0) => break,
    ///             Ok(n) => {
    ///                 println!("read {} bytes", n);
    ///             }
    ///             Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                 continue;
    ///             }
    ///             Err(e) => {
    ///                 return Err(e.into());
    ///             }
    ///         }
    ///     }
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn try_read(&self, buf: &mut [u8]) -> io::Result<usize> {
        use std::io::Read;

        self.io
            .registration()
            .try_io(Interest::READABLE, || (&*self.io).read(buf))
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
    /// [`try_read()`]: TcpStream::try_read()
    /// [`readable()`]: TcpStream::readable()
    /// [`ready()`]: TcpStream::ready()
    ///
    /// # 返回值
    ///
    /// 成功读取时返回 `Ok(n)`，其中 `n` 是读取的字节数。`Ok(0)` 表示 stream 的读半部已经关闭，
    /// 不会再产生数据。如果 stream 当前没有可读数据，返回
    /// `Err(io::ErrorKind::WouldBlock)`。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpStream;
    /// use std::error::Error;
    /// use std::io::{self, IoSliceMut};
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     // 连接到对端
    ///     let stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///
    ///     loop {
    ///         // 等待 socket 变为可读
    ///         stream.readable().await?;
    ///
    ///         // 在 `await` 之后创建缓冲区，避免它被保存进异步任务状态。
    ///         let mut buf_a = [0; 512];
    ///         let mut buf_b = [0; 1024];
    ///         let mut bufs = [
    ///             IoSliceMut::new(&mut buf_a),
    ///             IoSliceMut::new(&mut buf_b),
    ///         ];
    ///
    ///         // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match stream.try_read_vectored(&mut bufs) {
    ///             Ok(0) => break,
    ///             Ok(n) => {
    ///                 println!("read {} bytes", n);
    ///             }
    ///             Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                 continue;
    ///             }
    ///             Err(e) => {
    ///                 return Err(e.into());
    ///             }
    ///         }
    ///     }
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn try_read_vectored(&self, bufs: &mut [io::IoSliceMut<'_>]) -> io::Result<usize> {
        use std::io::Read;

        self.io
            .registration()
            .try_io(Interest::READABLE, || (&*self.io).read_vectored(bufs))
    }

    cfg_io_util! {
        /// 尝试把 stream 中的数据读入实现 [`BufMut`] 的缓冲区，推进缓冲区内部游标，并返回读取的字节数。
        ///
        /// 本方法只读取已经到达的数据，不会等待新数据。由于 `try_read_buf()` 是非阻塞调用，缓冲区
        /// 不需要被 future 保存，可以完全位于当前栈帧。
        ///
        /// 通常先等待 [`readable()`] 或 [`ready()`]，再调用本方法消耗 readiness。
        ///
        /// [`readable()`]: TcpStream::readable()
        /// [`ready()`]: TcpStream::ready()
        ///
        /// # 返回值
        ///
        /// 成功读取时返回 `Ok(n)`，其中 `n` 是读取的字节数。`Ok(0)` 表示 stream 的读半部已经关闭，
        /// 不会再产生数据。如果 stream 当前没有可读数据，返回
        /// `Err(io::ErrorKind::WouldBlock)`。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::net::TcpStream;
        /// use std::error::Error;
        /// use std::io;
        ///
        /// #[tokio::main]
        /// async fn main() -> Result<(), Box<dyn Error>> {
        ///     // 连接到对端
        ///     let stream = TcpStream::connect("127.0.0.1:8080").await?;
        ///
        ///     loop {
        ///         // 等待 socket 变为可读
        ///         stream.readable().await?;
        ///
        ///         let mut buf = Vec::with_capacity(4096);
        ///
        ///         // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
        ///         match stream.try_read_buf(&mut buf) {
        ///             Ok(0) => break,
        ///             Ok(n) => {
        ///                 println!("read {} bytes", n);
        ///             }
        ///             Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
        ///                 continue;
        ///             }
        ///             Err(e) => {
        ///                 return Err(e.into());
        ///             }
        ///         }
        ///     }
        ///
        ///     Ok(())
        /// }
        /// ```
        pub fn try_read_buf<B: BufMut>(&self, buf: &mut B) -> io::Result<usize> {
            self.io.registration().try_io(Interest::READABLE, || {
                use std::io::Read;

                let dst = buf.chunk_mut();
                let dst =
                    unsafe { &mut *(dst as *mut _ as *mut [std::mem::MaybeUninit<u8>] as *mut [u8]) };

                // 安全性：`dst` 指向 `BufMut` 暴露的未初始化备用容量；`read` 成功返回的
                // `n` 表示内核已经初始化了前 `n` 个字节。
                let n = (&*self.io).read(dst)?;

                unsafe {
                    buf.advance_mut(n);
                }

                Ok(n)
            })
        }
    }

    /// 等待 socket 变为可写。
    ///
    /// 本方法等价于 `ready(Interest::WRITABLE)`，通常与 `try_write()` 搭配使用。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦可写事件被缓存，在一次写入尝试因 `WouldBlock`
    /// 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpStream;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     // 连接到对端
    ///     let stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///
    ///     loop {
    ///         // 等待 socket 变为可写
    ///         stream.writable().await?;
    ///
    ///         // 尝试写入数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match stream.try_write(b"hello world") {
    ///             Ok(n) => {
    ///                 break;
    ///             }
    ///             Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                 continue;
    ///             }
    ///             Err(e) => {
    ///                 return Err(e.into());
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

    /// 轮询写 readiness。
    ///
    /// 如果 TCP stream 当前不可写，本方法会保存传入 `Context` 中的 `Waker`。当 stream
    /// 之后变为可写时，该 waker 会被唤醒。
    ///
    /// 多次调用 `poll_write_ready` 或 `poll_write` 时，只有最近一次调用传入的 `Context`
    /// 中的 `Waker` 会被保留。读方向保留独立的 waker，不受写方向覆盖影响。
    ///
    /// 本函数用于无法创建并 pin 住 [`writable`] future 的场景。只要可行，应优先使用
    /// [`writable`]，因为它支持多个任务同时等待。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * TCP stream 当前不可写时返回 `Poll::Pending`。
    /// * TCP stream 可写时返回 `Poll::Ready(Ok(()))`。
    /// * 遇到错误时返回 `Poll::Ready(Err(e))`。
    ///
    /// # 错误
    ///
    /// 本函数可能遇到除 `WouldBlock` 之外的任何标准 I/O 错误。
    ///
    /// [`writable`]: method@Self::writable
    pub fn poll_write_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io.registration().poll_write_ready(cx).map_ok(|_| ())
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
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpStream;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     // 连接到对端
    ///     let stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///
    ///     loop {
    ///         // 等待 socket 变为可写
    ///         stream.writable().await?;
    ///
    ///         // 尝试写入数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match stream.try_write(b"hello world") {
    ///             Ok(n) => {
    ///                 break;
    ///             }
    ///             Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                 continue;
    ///             }
    ///             Err(e) => {
    ///                 return Err(e.into());
    ///             }
    ///         }
    ///     }
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn try_write(&self, buf: &[u8]) -> io::Result<usize> {
        use std::io::Write;

        self.io
            .registration()
            .try_io(Interest::WRITABLE, || (&*self.io).write(buf))
    }

    /// 尝试把一组缓冲区写入 stream，并返回写入的总字节数。
    ///
    /// 数据会按顺序从每个缓冲区写出，最后一个被读取的缓冲区可能只消耗一部分。语义等价于把这些
    /// buffer 拼接后调用一次 [`try_write()`]。
    ///
    /// 通常先等待 `writable()`，再调用本方法消耗写 readiness。
    ///
    /// [`try_write()`]: TcpStream::try_write()
    ///
    /// # 返回值
    ///
    /// 成功写入时返回 `Ok(n)`，其中 `n` 是写入的字节数。如果 stream 当前不可写，返回
    /// `Err(io::ErrorKind::WouldBlock)`。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpStream;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     // 连接到对端
    ///     let stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///
    ///     let bufs = [io::IoSlice::new(b"hello "), io::IoSlice::new(b"world")];
    ///
    ///     loop {
    ///         // 等待 socket 变为可写
    ///         stream.writable().await?;
    ///
    ///         // 尝试写入数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match stream.try_write_vectored(&bufs) {
    ///             Ok(n) => {
    ///                 break;
    ///             }
    ///             Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                 continue;
    ///             }
    ///             Err(e) => {
    ///                 return Err(e.into());
    ///             }
    ///         }
    ///     }
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn try_write_vectored(&self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        use std::io::Write;

        self.io
            .registration()
            .try_io(Interest::WRITABLE, || (&*self.io).write_vectored(bufs))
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
    /// 闭包不应调用 Tokio `TcpStream` 上定义的 I/O 方法来执行操作，因为这些方法也会操作
    /// readiness 标志，可能与外层 `try_io` 互相干扰。
    ///
    /// 本方法不适合与组合 `Interest` 一起使用。闭包应只执行一种 I/O 操作，因此不应依赖多个
    /// ready 状态；如果传入组合 interest，本方法可能 panic 或永久等待。
    ///
    /// 通常会先通过 [`readable()`]、[`writable()`] 或 [`ready()`] 等待 readiness，再使用本函数。
    ///
    /// [`readable()`]: TcpStream::readable()
    /// [`writable()`]: TcpStream::writable()
    /// [`ready()`]: TcpStream::ready()
    pub fn try_io<R>(
        &self,
        interest: Interest,
        f: impl FnOnce() -> io::Result<R>,
    ) -> io::Result<R> {
        self.io
            .registration()
            .try_io(interest, || self.io.try_io(f))
    }

    /// 使用调用方提供的 I/O 操作循环读写 socket。
    ///
    /// 本方法先等待 socket readiness，再调用传入闭包。闭包应手动执行相应系统调用；如果操作
    /// 因 socket 实际未就绪而失败，应返回 `WouldBlock`。此时 Tokio 会清除 readiness 并重新等待。
    /// 循环会持续到闭包返回 `Ok` 或非 `WouldBlock` 错误为止。
    ///
    /// 闭包只有在已经执行 I/O 操作且该操作因 socket 未就绪失败时，才应返回 `WouldBlock`。
    /// 在其它情况下返回 `WouldBlock` 会错误清除 readiness 标志，导致 socket 行为异常。
    ///
    /// 闭包不应调用 Tokio `TcpStream` 上定义的 I/O 方法来执行操作，因为这些方法也会操作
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

    /// 从已连接的远端窥视数据，但不从 socket 接收队列中移除。
    ///
    /// 成功时返回实际窥视到的字节数；连续调用会返回同一段数据。这通过向底层 `recv` 系统调用传入
    /// `MSG_PEEK` 标志实现。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的某个分支参与竞争，
    /// 且其它分支先完成，则可以保证没有执行 peek，`buf` 也不会被修改。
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
    ///
    ///     let mut b1 = [0; 10];
    ///     let mut b2 = [0; 10];
    ///
    ///     // 窥视数据
    ///     let n = stream.peek(&mut b1).await?;
    ///
    ///     // 读取同一段数据
    ///     assert_eq!(n, stream.read(&mut b2[..n]).await?);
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
    pub async fn peek(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.io
            .registration()
            .async_io(Interest::READABLE, || self.io.peek(buf))
            .await
    }

    /// 关闭该连接的读方向、写方向或双向。
    ///
    /// 本函数会让指定方向上正在等待和后续发起的 I/O 立即以相应结果返回；具体语义见
    /// [`Shutdown`] 文档。
    ///
    /// 注意：这里会把 `Err(std::io::ErrorKind::NotConnected)` 转成 `Ok(())`。这样可以屏蔽
    /// 平台差异，并避免本函数与操作系统因外部事件（例如 TCP reset）关闭 socket 之间的竞态。
    /// 更多背景见 <https://github.com/tokio-rs/tokio/issues/4665>。
    pub(super) fn shutdown_std(&self, how: Shutdown) -> io::Result<()> {
        match self.io.shutdown(how) {
            Err(err) if err.kind() == std::io::ErrorKind::NotConnected => Ok(()),
            result => result,
        }
    }

    /// 读取该 socket 的 `TCP_NODELAY` 选项值。
    ///
    /// 关于该选项对小包发送时机的影响，参见 [`set_nodelay`]。
    ///
    /// [`set_nodelay`]: TcpStream::set_nodelay
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpStream;
    ///
    /// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
    /// let stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///
    /// println!("{:?}", stream.nodelay()?);
    /// # Ok(())
    /// # }
    /// ```
    pub fn nodelay(&self) -> io::Result<bool> {
        self.io.nodelay()
    }

    /// 设置该 socket 的 `TCP_NODELAY` 选项。
    ///
    /// 启用后会禁用 Nagle 算法，使小块数据也尽快发送；未启用时，内核可能暂存小包以减少频繁发送。
    /// 低延迟交互式协议常启用该选项，吞吐优先或批量传输协议则需要结合自身写入聚合策略权衡。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpStream;
    ///
    /// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
    /// let stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///
    /// stream.set_nodelay(true)?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        self.io.set_nodelay(nodelay)
    }

    /// 读取该 socket 的 `TCP_QUICKACK` 选项值。
    ///
    /// 关于该选项的 ACK 发送语义，参见 [`TcpStream::set_quickack`]。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpStream;
    ///
    /// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
    /// let stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///
    /// stream.quickack()?;
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(any(
        target_os = "linux",
        target_os = "android",
        target_os = "fuchsia",
        target_os = "cygwin",
    ))]
    #[cfg_attr(
        docsrs,
        doc(cfg(any(
            target_os = "linux",
            target_os = "android",
            target_os = "fuchsia",
            target_os = "cygwin"
        )))
    )]
    pub fn quickack(&self) -> io::Result<bool> {
        socket2::SockRef::from(self).tcp_quickack()
    }

    /// 启用或禁用 `TCP_QUICKACK`。
    ///
    /// 该标志会让 Linux 倾向于立即发送 `ACK`，而不是延迟确认。Linux 可能在后续 socket 操作后
    /// 重置该标志，因此调用方不能假设它是永久状态。
    ///
    /// 更多背景见 [`man 7 tcp`](https://man7.org/linux/man-pages/man7/tcp.7.html) 和
    /// [TCP delayed acknowledgment](https://en.wikipedia.org/wiki/TCP_delayed_acknowledgment)。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpStream;
    ///
    /// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
    /// let stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///
    /// stream.set_quickack(true)?;
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(any(
        target_os = "linux",
        target_os = "android",
        target_os = "fuchsia",
        target_os = "cygwin",
    ))]
    #[cfg_attr(
        docsrs,
        doc(cfg(any(
            target_os = "linux",
            target_os = "android",
            target_os = "fuchsia",
            target_os = "cygwin"
        )))
    )]
    pub fn set_quickack(&self, quickack: bool) -> io::Result<()> {
        socket2::SockRef::from(self).set_tcp_quickack(quickack)
    }

    cfg_not_wasi! {
        /// 读取该 socket 的 `SO_LINGER` 设置。
        ///
        /// 返回值为 `None` 表示未启用 linger。关于该选项的阻塞风险和零 linger 的复位语义，参见
        /// [`set_zero_linger`] 与 [`set_linger`]。
        ///
        /// [`set_linger`]: TcpStream::set_linger
        /// [`set_zero_linger`]: TcpStream::set_zero_linger
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::net::TcpStream;
        ///
        /// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
        /// let stream = TcpStream::connect("127.0.0.1:8080").await?;
        ///
        /// println!("{:?}", stream.linger()?);
        /// # Ok(())
        /// # }
        /// ```
        pub fn linger(&self) -> io::Result<Option<Duration>> {
            socket2::SockRef::from(self).linger()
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
        /// 当前线程，进而阻塞同一线程上的其它异步任务。需要可靠完成写入和关闭协商时，应在协议层
        /// 显式调用 `shutdown()`，并按需读取 EOF 或等待对端确认。更多背景可参考：
        /// [The ultimate `SO_LINGER` page, or: why is my tcp not reliable](https://blog.netherlabs.nl/articles/2009/01/18/the-ultimate-so_linger-page-or-why-is-my-tcp-not-reliable)。
        ///
        /// 虽然该方法已弃用，但 Tokio 不会移除它，以保持已有代码的兼容性。
        ///
        /// 将 `SO_LINGER` 设置为零是特殊情况，不会产生等待发送完成的阻塞语义。需要这种强制复位
        /// 行为时，请使用 [`set_zero_linger`](Self::set_zero_linger)。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// # #![allow(deprecated)]
        /// use tokio::net::TcpStream;
        ///
        /// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
        /// let stream = TcpStream::connect("127.0.0.1:8080").await?;
        ///
        /// stream.set_linger(None)?;
        /// # Ok(())
        /// # }
        /// ```
        #[deprecated = "`SO_LINGER` causes the socket to block the thread on drop"]
        pub fn set_linger(&self, dur: Option<Duration>) -> io::Result<()> {
            socket2::SockRef::from(self).set_linger(dur)
        }

        /// 把该 socket 的 `SO_LINGER` 设置为零。
        ///
        /// 这会让连接在 socket 被丢弃或关闭时执行强制中止（abortive close）。与正常的
        /// `FIN` / `ACK` 关闭握手不同，内核会向对端发送 TCP `RST`，并立即丢弃发送缓冲区中
        /// 尚未传输的数据。这样通常可以避免本端进入 `TIME_WAIT` 状态。
        ///
        /// 这是破坏性操作：操作系统中已经排队但尚未发出的数据会丢失，对端通常会看到
        /// "Connection Reset" 一类错误，而不是干净的 EOF。
        ///
        /// 关于 `SO_LINGER` 的更多背景，参见 [`set_linger`](Self::set_linger)。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use std::time::Duration;
        /// use tokio::net::TcpStream;
        ///
        /// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
        /// let stream = TcpStream::connect("127.0.0.1:8080").await?;
        ///
        /// stream.set_zero_linger()?;
        /// assert_eq!(stream.linger()?, Some(Duration::ZERO));
        /// # Ok(())
        /// # }
        /// ```
        pub fn set_zero_linger(&self) -> io::Result<()> {
            socket2::SockRef::from(self).set_linger(Some(Duration::ZERO))
        }
    }

    /// 读取该 socket 的 `IP_TTL` 选项值。
    ///
    /// 关于写入该选项时的 TTL 语义，参见 [`set_ttl`]。
    ///
    /// [`set_ttl`]: TcpStream::set_ttl
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::TcpStream;
    ///
    /// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
    /// let stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///
    /// println!("{:?}", stream.ttl()?);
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
    /// use tokio::net::TcpStream;
    ///
    /// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
    /// let stream = TcpStream::connect("127.0.0.1:8080").await?;
    ///
    /// stream.set_ttl(123)?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn set_ttl(&self, ttl: u32) -> io::Result<()> {
        self.io.set_ttl(ttl)
    }

    // 这些生命周期标记也会出现在生成的文档中，用来明确说明这是借用型 split。
    #[allow(clippy::needless_lifetimes)]
    /// 把 `TcpStream` 拆成可并发读写的借用读半部和写半部。
    ///
    /// 该方法比 [`into_split`] 更高效，因为不需要堆分配；但两个 half 借用于原始 stream，
    /// 不能移动到独立 spawn 的任务中。
    ///
    /// [`into_split`]: TcpStream::into_split()
    pub fn split<'a>(&'a mut self) -> (ReadHalf<'a>, WriteHalf<'a>) {
        split(self)
    }

    /// 把 `TcpStream` 拆成可并发读写的拥有型读半部和写半部。
    ///
    /// 与 [`split`] 不同，拥有型 half 可以移动到不同任务中；代价是需要一次堆分配，并通过
    /// `Arc` 共享底层 stream。
    ///
    /// **注意：** 丢弃写半部会关闭 TCP stream 的写方向，等价于在 `TcpStream` 上调用
    /// [`shutdown()`]。
    ///
    /// [`split`]: TcpStream::split()
    /// [`shutdown()`]: fn@crate::io::AsyncWriteExt::shutdown
    pub fn into_split(self) -> (OwnedReadHalf, OwnedWriteHalf) {
        split_owned(self)
    }

    // == 接收 `&self` 的 poll I/O 内部函数 ==
    //
    // 没有 `TcpStream` 可变访问权时，可以把 `poll_read_ready` / `poll_write_ready`
    // 与 `try_read` / `try_write` 组合使用。

    pub(crate) fn poll_read_priv(
        &self,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        // 安全性：`TcpStream::read` 正确处理读入未初始化内存的场景；`PollEvented`
        // 只会把已成功读取的字节标记为初始化。
        unsafe { self.io.poll_read(cx, buf) }
    }

    pub(super) fn poll_write_priv(
        &self,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.io.poll_write(cx, buf)
    }

    pub(super) fn poll_write_vectored_priv(
        &self,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.io.poll_write_vectored(cx, bufs)
    }
}

impl TryFrom<std::net::TcpStream> for TcpStream {
    type Error = io::Error;

    /// 消耗标准库 stream，返回对应的 Tokio I/O 对象。
    ///
    /// 这等价于调用 [`TcpStream::from_std(stream)`](TcpStream::from_std)。
    fn try_from(stream: std::net::TcpStream) -> Result<Self, Self::Error> {
        Self::from_std(stream)
    }
}

// ===== Read / Write 实现 =====

impl AsyncRead for TcpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.poll_read_priv(cx, buf)
    }
}

impl AsyncWrite for TcpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_write_priv(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.poll_write_vectored_priv(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    #[inline]
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        // TCP 没有用户态刷新缓冲区，flush 对底层 socket 是空操作。
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.shutdown_std(std::net::Shutdown::Write)?;
        Poll::Ready(Ok(()))
    }
}

impl fmt::Debug for TcpStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // 调试输出跳过 `PollEvented` 的注册细节，只展示底层 socket。
        (*self.io).fmt(f)
    }
}

impl AsRef<Self> for TcpStream {
    fn as_ref(&self) -> &Self {
        self
    }
}

#[cfg(unix)]
mod sys {
    use super::TcpStream;
    use std::os::unix::prelude::*;

    impl AsRawFd for TcpStream {
        fn as_raw_fd(&self) -> RawFd {
            self.io.as_raw_fd()
        }
    }

    impl AsFd for TcpStream {
        fn as_fd(&self) -> BorrowedFd<'_> {
            unsafe { BorrowedFd::borrow_raw(self.as_raw_fd()) }
        }
    }
}

cfg_windows! {
    use crate::os::windows::io::{AsRawSocket, RawSocket, AsSocket, BorrowedSocket};

    impl AsRawSocket for TcpStream {
        fn as_raw_socket(&self) -> RawSocket {
            self.io.as_raw_socket()
        }
    }

    impl AsSocket for TcpStream {
        fn as_socket(&self) -> BorrowedSocket<'_> {
            unsafe { BorrowedSocket::borrow_raw(self.as_raw_socket()) }
        }
    }
}

#[cfg(all(tokio_unstable, target_os = "wasi"))]
mod sys {
    use super::TcpStream;
    use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};

    impl AsRawFd for TcpStream {
        fn as_raw_fd(&self) -> RawFd {
            self.io.as_raw_fd()
        }
    }

    impl AsFd for TcpStream {
        fn as_fd(&self) -> BorrowedFd<'_> {
            unsafe { BorrowedFd::borrow_raw(self.as_raw_fd()) }
        }
    }
}
