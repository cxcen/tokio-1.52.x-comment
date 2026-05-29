use crate::io::{Interest, PollEvented};
use crate::net::unix::{SocketAddr, UnixStream};
use crate::util::check_socket_for_blocking;

use std::fmt;
use std::io;
#[cfg(target_os = "android")]
use std::os::android::net::SocketAddrExt;
#[cfg(target_os = "linux")]
use std::os::linux::net::SocketAddrExt;
#[cfg(any(target_os = "linux", target_os = "android"))]
use std::os::unix::ffi::OsStrExt;
use std::os::unix::io::{AsFd, AsRawFd, BorrowedFd, FromRawFd, IntoRawFd, RawFd};
use std::os::unix::net::{self, SocketAddr as StdSocketAddr};
use std::path::Path;
use std::task::{ready, Context, Poll};

cfg_net_unix! {
    /// 可以接受其它 Unix socket 连接的监听 socket。
    ///
    /// `UnixListener` 持有已经绑定并进入监听状态的 Unix domain socket，并通过 Tokio
    /// 的 I/O driver 等待可读 readiness。内核 accept 队列中出现新连接时，
    /// [`accept`](`UnixListener::accept`) 会构造对应的 [`UnixStream`]，并返回对端地址。
    ///
    /// 需要把监听器作为 `Stream` 使用时，可以通过 [`UnixListenerStream`] 适配。适配器不会
    /// 改变底层 socket 的所有权语义：监听器被丢弃后，系统 socket 会关闭，路径名 socket
    /// 文件是否保留由操作系统和调用方负责。
    ///
    /// [`UnixListenerStream`]: https://docs.rs/tokio-stream/0.1/tokio_stream/wrappers/struct.UnixListenerStream.html
    /// [`UnixStream`]: crate::net::UnixStream
    ///
    /// # 错误
    ///
    /// `accept` 可能返回多种 I/O 错误，这些错误不一定都表示监听器已经不可用。例如：
    ///
    /// * 进程暂时耗尽文件描述符。
    /// * 对端在连接仍排队等待 `accept` 时关闭。
    /// * 平台 Unix socket 实现返回瞬时错误。
    ///
    /// 因此把 `UnixListener` 转成 stream 后，调用方通常应显式决定哪些错误需要重试、
    /// 记录或终止服务，而不是把所有错误都当成监听循环的永久失败。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UnixListener;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let listener = UnixListener::bind("/path/to/the/socket").unwrap();
    ///     loop {
    ///         match listener.accept().await {
    ///             Ok((stream, _addr)) => {
    ///                 println!("new client!");
    ///             }
    ///             Err(e) => { /* connection failed */ }
    ///         }
    ///     }
    /// }
    /// ```
    #[cfg_attr(docsrs, doc(alias = "uds"))]
    pub struct UnixListener {
        io: PollEvented<mio::net::UnixListener>,
    }
}

impl UnixListener {
    pub(crate) fn new(listener: mio::net::UnixListener) -> io::Result<UnixListener> {
        let io = PollEvented::new(listener)?;
        Ok(UnixListener { io })
    }

    /// 创建并绑定一个新的 `UnixListener`。
    ///
    /// `path` 会传给操作系统的 Unix socket 地址构造逻辑。Linux 和 Android 上，路径字节以
    /// `NUL` 开头时会被解释为 abstract socket 名称；其它平台只支持路径名 socket。绑定成功后
    /// listener 会注册到当前 Tokio runtime 的 I/O driver。
    ///
    /// # Panic
    ///
    /// 如果当前线程没有进入启用了 I/O 的 Tokio runtime，本函数会 panic。
    ///
    /// 在 Tokio runtime 驱动的 future 中调用时，运行时上下文通常已经隐式设置；在其它线程
    /// 中调用时，需要先使用 [`Runtime::enter`](crate::runtime::Runtime::enter) 显式进入
    /// 对应 runtime。
    #[track_caller]
    pub fn bind<P>(path: P) -> io::Result<UnixListener>
    where
        P: AsRef<Path>,
    {
        // Linux/Android 的 abstract socket 地址不能通过普通路径名表示，这里把以 NUL
        // 开头的路径字节转换成平台扩展地址。
        #[cfg(any(target_os = "linux", target_os = "android"))]
        let addr = {
            let os_str_bytes = path.as_ref().as_os_str().as_bytes();
            if os_str_bytes.starts_with(b"\0") {
                StdSocketAddr::from_abstract_name(&os_str_bytes[1..])?
            } else {
                StdSocketAddr::from_pathname(path)?
            }
        };
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        let addr = StdSocketAddr::from_pathname(path)?;

        let listener = mio::net::UnixListener::bind_addr(&addr)?;
        let io = PollEvented::new(listener)?;
        Ok(UnixListener { io })
    }

    /// 从已有的 [`std::os::unix::net::UnixListener`] 创建 Tokio [`UnixListener`]。
    ///
    /// 这个入口适合先用标准库或平台 API 完成 socket 创建、绑定和选项配置，再把监听器交给
    /// Tokio 运行时驱动。转换不会重新绑定地址，也不会修改 backlog；它只负责把已有 listener
    /// 注册到当前运行时的 I/O driver。
    ///
    /// # 前置条件
    ///
    /// 调用方必须保证传入的 listener 已经处于 nonblocking 模式。否则任意一次 accept 都可能
    /// 阻塞运行时工作线程，导致同一线程上的其它任务无法推进。可以使用 [`set_nonblocking`]
    /// 设置该模式。
    ///
    /// 传入 blocking listener 始终是错误用法；未来版本可能把这种情况改为 panic 或其它更早暴露的
    /// 失败形式。
    ///
    /// [`set_nonblocking`]: std::os::unix::net::UnixListener::set_nonblocking
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::UnixListener;
    /// use std::os::unix::net::UnixListener as StdUnixListener;
    /// # use std::error::Error;
    ///
    /// # async fn dox() -> Result<(), Box<dyn Error>> {
    /// let std_listener = StdUnixListener::bind("/path/to/the/socket")?;
    /// std_listener.set_nonblocking(true)?;
    /// let listener = UnixListener::from_std(std_listener)?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Panic
    ///
    /// 如果当前线程没有进入启用了 I/O 的 Tokio runtime，本函数会 panic。
    ///
    /// 在 Tokio runtime 驱动的 future 中调用时，运行时上下文通常已经隐式设置；在其它线程
    /// 中调用时，需要先使用 [`Runtime::enter`](crate::runtime::Runtime::enter) 显式进入
    /// 对应 runtime。
    #[track_caller]
    pub fn from_std(listener: net::UnixListener) -> io::Result<UnixListener> {
        check_socket_for_blocking(&listener)?;

        let listener = mio::net::UnixListener::from_std(listener);
        let io = PollEvented::new(listener)?;
        Ok(UnixListener { io })
    }

    /// 将 [`tokio::net::UnixListener`] 转回 [`std::os::unix::net::UnixListener`]。
    ///
    /// 转换会移出底层文件描述符并注销 Tokio 的 I/O registration。返回的标准库 listener
    /// 仍保持 nonblocking 模式；如果后续要在同步代码中使用，需要按需调用 [`set_nonblocking`]
    /// 调整。调用本函数后，原 Tokio listener 的异步 readiness 状态和已注册 waker 都不再可用。
    ///
    /// # 示例
    ///
    /// ```rust,no_run
    /// # use std::error::Error;
    /// # async fn dox() -> Result<(), Box<dyn Error>> {
    /// let tokio_listener = tokio::net::UnixListener::bind("/path/to/the/socket")?;
    /// let std_listener = tokio_listener.into_std()?;
    /// std_listener.set_nonblocking(false)?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`tokio::net::UnixListener`]: UnixListener
    /// [`std::os::unix::net::UnixListener`]: std::os::unix::net::UnixListener
    /// [`set_nonblocking`]: fn@std::os::unix::net::UnixListener::set_nonblocking
    pub fn into_std(self) -> io::Result<std::os::unix::net::UnixListener> {
        self.io
            .into_inner()
            .map(IntoRawFd::into_raw_fd)
            .map(|raw_fd| unsafe { net::UnixListener::from_raw_fd(raw_fd) })
    }

    /// 返回该 listener 当前绑定的本地 socket 地址。
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.io.local_addr().map(SocketAddr)
    }

    /// 读取并清除该 listener 的 `SO_ERROR` 选项。
    ///
    /// 操作系统会在读取后清除已记录错误，因此多次调用不一定返回同一个错误。
    pub fn take_error(&self) -> io::Result<Option<io::Error>> {
        self.io.take_error()
    }

    /// 从监听器接受一个新的入站 Unix stream 连接。
    ///
    /// 当内核 accept 队列为空时，future 会等待 listener 的可读 readiness；当连接可被接受时，
    /// 返回对应的 [`UnixStream`] 和对端地址。返回的 stream 已注册到当前运行时的 I/O driver，
    /// 后续读写遵循 Tokio 的 readiness 与 `WouldBlock` 清理规则。
    ///
    /// # 取消安全性
    ///
    /// 该方法是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的某个分支参与竞争，
    /// 且其它分支先完成，则可以保证这个调用没有从 accept 队列中取走连接。已经由内核排队的
    /// 连接仍留给后续 `accept` 调用处理。
    pub async fn accept(&self) -> io::Result<(UnixStream, SocketAddr)> {
        let (mio, addr) = self
            .io
            .registration()
            .async_io(Interest::READABLE, || self.io.accept())
            .await?;

        let addr = SocketAddr(addr);
        let stream = UnixStream::new(mio)?;
        Ok((stream, addr))
    }

    /// 轮询接受一个新的入站连接。
    ///
    /// 这是 [`accept`](Self::accept) 的底层 poll 入口。没有连接可接受时会注册当前
    /// `Context` 中的 `Waker` 并返回 `Poll::Pending`；如果后续多次调用 `poll_accept`，
    /// 只有最近一次调用提供的 `Waker` 会被安排唤醒。
    pub fn poll_accept(&self, cx: &mut Context<'_>) -> Poll<io::Result<(UnixStream, SocketAddr)>> {
        let (sock, addr) = ready!(self.io.registration().poll_read_io(cx, || self.io.accept()))?;
        let addr = SocketAddr(addr);
        let sock = UnixStream::new(sock)?;
        Poll::Ready(Ok((sock, addr)))
    }
}

impl TryFrom<std::os::unix::net::UnixListener> for UnixListener {
    type Error = io::Error;

    /// 消耗标准库 listener，返回对应的 Tokio I/O 对象。
    ///
    /// 这等价于调用 [`UnixListener::from_std(stream)`](UnixListener::from_std)。
    fn try_from(stream: std::os::unix::net::UnixListener) -> io::Result<Self> {
        Self::from_std(stream)
    }
}

impl fmt::Debug for UnixListener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        (*self.io).fmt(f)
    }
}

impl AsRawFd for UnixListener {
    fn as_raw_fd(&self) -> RawFd {
        self.io.as_raw_fd()
    }
}

impl AsFd for UnixListener {
    fn as_fd(&self) -> BorrowedFd<'_> {
        unsafe { BorrowedFd::borrow_raw(self.as_raw_fd()) }
    }
}
