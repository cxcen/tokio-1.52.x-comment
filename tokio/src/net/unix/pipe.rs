//! Unix pipe 类型。

use crate::io::interest::Interest;
use crate::io::{AsyncRead, AsyncWrite, PollEvented, ReadBuf, Ready};

use mio::unix::pipe as mio_pipe;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::io::{AsFd, AsRawFd, BorrowedFd, FromRawFd, IntoRawFd, OwnedFd, RawFd};
use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Poll};

cfg_io_util! {
    use bytes::BufMut;
}

/// 创建新的匿名 Unix pipe。
///
/// 本函数会打开新的 pipe，并将两个 pipe 端点都关联到默认事件循环。
///
/// 如果需要创建用于和子进程通信的 pipe，可以改用 [`Stdio::piped()`]。
///
/// [`Stdio::piped()`]: std::process::Stdio::piped
///
/// # 错误
///
/// 如果创建 pipe 失败，本函数会返回对应的 OS 错误。
///
/// # 示例
///
/// 创建 pipe，并把写入端传给子进程。
///
/// ```no_run
/// use tokio::net::unix::pipe;
/// use tokio::process::Command;
/// # use tokio::io::AsyncReadExt;
/// # use std::error::Error;
///
/// # async fn dox() -> Result<(), Box<dyn Error>> {
/// let (tx, mut rx) = pipe::pipe()?;
/// let mut buffer = String::new();
///
/// let status = Command::new("echo")
///     .arg("Hello, world!")
///     .stdout(tx.into_blocking_fd()?)
///     .status();
/// rx.read_to_string(&mut buffer).await?;
///
/// assert!(status.await?.success());
/// assert_eq!(buffer, "Hello, world!\n");
/// # Ok(())
/// # }
/// ```
///
/// # Panic
///
/// 如果未在启用 I/O 的 runtime 中调用本函数，则会 panic。
///
/// 从 Tokio runtime 驱动的 future 中调用本函数时，runtime 通常会被隐式设置；否则可以用
/// [`Runtime::enter`](crate::runtime::Runtime::enter) 显式设置 runtime。
pub fn pipe() -> io::Result<(Sender, Receiver)> {
    let (tx, rx) = mio_pipe::new()?;
    Ok((Sender::from_mio(tx)?, Receiver::from_mio(rx)?))
}

/// 可用于配置 FIFO 文件打开方式的选项和标志。
///
/// 该构造器允许配置如何从 FIFO 文件创建 pipe 端点。通常使用 `OpenOptions` 时，先调用
/// [`new`]，再链式调用方法设置各个选项，最后调用 [`open_receiver`] 或 [`open_sender`]，
/// 并传入要打开的 FIFO 文件路径。返回的 [`io::Result`] 中包含可继续操作的 pipe 端点。
///
/// [`new`]: OpenOptions::new
/// [`open_receiver`]: OpenOptions::open_receiver
/// [`open_sender`]: OpenOptions::open_sender
///
/// # 示例
///
/// 从 FIFO 文件打开一对 pipe 端点：
///
/// ```no_run
/// use tokio::net::unix::pipe;
/// # use std::error::Error;
///
/// const FIFO_NAME: &str = "path/to/a/fifo";
///
/// # async fn dox() -> Result<(), Box<dyn Error>> {
/// let rx = pipe::OpenOptions::new().open_receiver(FIFO_NAME)?;
/// let tx = pipe::OpenOptions::new().open_sender(FIFO_NAME)?;
/// # Ok(())
/// # }
/// ```
///
/// 确认文件是 FIFO 时，在 Linux 上打开 [`Sender`]：
///
/// ```ignore
/// use tokio::net::unix::pipe;
/// use nix::{unistd::mkfifo, sys::stat::Mode};
/// # use std::error::Error;
///
/// // 程序独占访问该路径。
/// const FIFO_NAME: &str = "path/to/a/new/fifo";
///
/// # async fn dox() -> Result<(), Box<dyn Error>> {
/// mkfifo(FIFO_NAME, Mode::S_IRWXU)?;
/// let tx = pipe::OpenOptions::new()
///     .read_write(true)
///     .unchecked(true)
///     .open_sender(FIFO_NAME)?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct OpenOptions {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    read_write: bool,
    unchecked: bool,
}

impl OpenOptions {
    /// 创建一组空白的新选项，准备继续配置。
    ///
    /// 所有选项初始都设置为 `false`。
    pub fn new() -> OpenOptions {
        OpenOptions {
            #[cfg(any(target_os = "linux", target_os = "android"))]
            read_write: false,
            unchecked: false,
        }
    }

    /// 设置读写访问选项。
    ///
    /// 当该选项为 true 时，表示 FIFO 文件会以读写访问模式打开。该操作未由 POSIX 标准定义，
    /// 只保证在 Linux 上可用。
    ///
    /// # 示例
    ///
    /// 即使没有已打开的读取端，也打开 [`Sender`]：
    ///
    /// ```ignore
    /// use tokio::net::unix::pipe;
    ///
    /// let tx = pipe::OpenOptions::new()
    ///     .read_write(true)
    ///     .open_sender("path/to/a/fifo");
    /// ```
    ///
    /// 打开具备韧性的 [`Receiver`]，也就是即使该 pipe 的所有写入端都关闭 FIFO 文件，读取时也不会因
    /// [`UnexpectedEof`] 失败的读取端。
    ///
    /// [`UnexpectedEof`]: std::io::ErrorKind::UnexpectedEof
    ///
    /// ```ignore
    /// use tokio::net::unix::pipe;
    ///
    /// let tx = pipe::OpenOptions::new()
    ///     .read_write(true)
    ///     .open_receiver("path/to/a/fifo");
    /// ```
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[cfg_attr(docsrs, doc(cfg(any(target_os = "linux", target_os = "android"))))]
    pub fn read_write(&mut self, value: bool) -> &mut Self {
        self.read_write = value;
        self
    }

    /// 设置跳过 FIFO 文件类型检查的选项。
    ///
    /// 默认情况下，[`open_receiver`] 和 [`open_sender`] 函数会检查打开的文件是否为 FIFO 文件。
    /// 如果确定该文件是 FIFO 文件，可以把该选项设置为 `true`。
    ///
    /// [`open_receiver`]: OpenOptions::open_receiver
    /// [`open_sender`]: OpenOptions::open_sender
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::unix::pipe;
    /// use nix::{unistd::mkfifo, sys::stat::Mode};
    /// # use std::error::Error;
    ///
    /// // 程序独占访问该路径。
    /// const FIFO_NAME: &str = "path/to/a/new/fifo";
    ///
    /// # async fn dox() -> Result<(), Box<dyn Error>> {
    /// mkfifo(FIFO_NAME, Mode::S_IRWXU)?;
    /// let rx = pipe::OpenOptions::new()
    ///     .unchecked(true)
    ///     .open_receiver(FIFO_NAME)?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn unchecked(&mut self, value: bool) -> &mut Self {
        self.unchecked = value;
        self
    }

    /// 使用 `self` 指定的选项从 FIFO 文件创建 [`Receiver`]。
    ///
    /// 本函数会打开指定路径处的 FIFO 文件，可能检查它是否为 pipe，并将该 pipe 关联到默认事件循环以便读取。
    ///
    /// # 错误
    ///
    /// 如果文件类型检查失败，本函数会以 `io::ErrorKind::InvalidInput` 失败。本函数也可能因其它
    /// 标准 OS 错误失败。
    ///
    /// # Panic
    ///
    /// 如果未在启用 I/O 的 runtime 中调用本函数，则会 panic。
    ///
    /// 从 Tokio runtime 驱动的 future 中调用本函数时，runtime 通常会被隐式设置；否则可以用
    /// [`Runtime::enter`](crate::runtime::Runtime::enter) 显式设置 runtime。
    pub fn open_receiver<P: AsRef<Path>>(&self, path: P) -> io::Result<Receiver> {
        let file = self.open(path.as_ref(), PipeEnd::Receiver)?;
        Receiver::from_file_unchecked(file)
    }

    /// 使用 `self` 指定的选项从 FIFO 文件创建 [`Sender`]。
    ///
    /// 本函数会打开指定路径处的 FIFO 文件，可能检查它是否为 pipe，并将该 pipe 关联到默认事件循环以便写入。
    ///
    /// # 错误
    ///
    /// 如果文件类型检查失败，本函数会以 `io::ErrorKind::InvalidInput` 失败。如果文件未以读写访问
    /// 模式打开，且当前没有打开的读取端，本函数会以 `ENXIO` 失败。本函数也可能因其它标准 OS 错误失败。
    ///
    /// # Panic
    ///
    /// 如果未在启用 I/O 的 runtime 中调用本函数，则会 panic。
    ///
    /// 从 Tokio runtime 驱动的 future 中调用本函数时，runtime 通常会被隐式设置；否则可以用
    /// [`Runtime::enter`](crate::runtime::Runtime::enter) 显式设置 runtime。
    pub fn open_sender<P: AsRef<Path>>(&self, path: P) -> io::Result<Sender> {
        let file = self.open(path.as_ref(), PipeEnd::Sender)?;
        Sender::from_file_unchecked(file)
    }

    fn open(&self, path: &Path, pipe_end: PipeEnd) -> io::Result<File> {
        let mut options = std::fs::OpenOptions::new();
        options
            .read(pipe_end == PipeEnd::Receiver)
            .write(pipe_end == PipeEnd::Sender)
            .custom_flags(libc::O_NONBLOCK);

        #[cfg(any(target_os = "linux", target_os = "android"))]
        if self.read_write {
            options.read(true).write(true);
        }

        let file = options.open(path)?;

        if !self.unchecked && !is_pipe(file.as_fd())? {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "not a pipe"));
        }

        Ok(file)
    }
}

impl Default for OpenOptions {
    fn default() -> OpenOptions {
        OpenOptions::new()
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum PipeEnd {
    Sender,
    Receiver,
}

/// Unix pipe 的写入端。
///
/// 可以使用 [`OpenOptions::open_sender`] 从 FIFO 文件构造。
///
/// 打开命名 pipe 进行写入涉及几个步骤。调用 [`OpenOptions::open_sender`] 可能失败，不同错误
/// 表示不同情况：
///
/// * [`io::ErrorKind::NotFound`] - 指定路径处没有文件。
/// * [`io::ErrorKind::InvalidInput`] - 文件存在，但不是 FIFO。
/// * [`ENXIO`] - 文件是 FIFO，但没有进程将其打开用于读取。可以等待一会儿再重试。
/// * 其它不特定于打开 FIFO 文件的 OS 错误。
///
/// 从 FIFO 文件打开 `Sender` 通常如下：
///
/// ```no_run
/// use tokio::net::unix::pipe;
/// use tokio::time::{self, Duration};
///
/// const FIFO_NAME: &str = "path/to/a/fifo";
///
/// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
/// // 等待读取者打开文件。
/// let tx = loop {
///     match pipe::OpenOptions::new().open_sender(FIFO_NAME) {
///         Ok(tx) => break tx,
///         Err(e) if e.raw_os_error() == Some(libc::ENXIO) => {},
///         Err(e) => return Err(e.into()),
///     }
///
///     time::sleep(Duration::from_millis(50)).await;
/// };
/// # Ok(())
/// # }
/// ```
///
/// 在 Linux 上，可以不用休眠循环等待就创建 `Sender`。做法是使用 `OpenOptions::read_write`
/// 以读写访问模式打开命名 pipe。这样，`Sender` 可以同时持有写入端和读取端；由于该 pipe
/// 同时也处于读取打开状态，后者允许在没有 [`ENXIO`] 错误的情况下打开 FIFO。
///
/// `Sender` 不能用于从 pipe 读取，因此实践中读访问只在打开 FIFO 时使用。不过，以读写模式使用
/// `Sender` **可能导致数据丢失**，因为所有 pipe 端点关闭后，系统会丢弃已写入的数据。为避免
/// 数据丢失，必须确保在丢弃 `Sender` 之前已经打开读取端。
///
/// 注意，对 FIFO 文件使用读写访问模式并未由 POSIX 标准定义，只保证在 Linux 上可用。
///
/// ```ignore
/// use tokio::io::AsyncWriteExt;
/// use tokio::net::unix::pipe;
///
/// const FIFO_NAME: &str = "path/to/a/fifo";
///
/// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
/// let mut tx = pipe::OpenOptions::new()
///     .read_write(true)
///     .open_sender(FIFO_NAME)?;
///
/// // 在读取者出现之前异步写入 pipe。
/// tx.write_all(b"hello world").await?;
/// # Ok(())
/// # }
/// ```
///
/// [`ENXIO`]: https://docs.rs/libc/latest/libc/constant.ENXIO.html
#[derive(Debug)]
pub struct Sender {
    io: PollEvented<mio_pipe::Sender>,
}

impl Sender {
    fn from_mio(mio_tx: mio_pipe::Sender) -> io::Result<Sender> {
        let io = PollEvented::new_with_interest(mio_tx, Interest::WRITABLE)?;
        Ok(Sender { io })
    }

    /// 从 [`File`] 创建新的 `Sender`。
    ///
    /// 本函数用于从表示特殊 FIFO 文件的 [`File`] 构造 pipe。它会检查文件是否为 pipe、是否拥有写访问权限，
    /// 将其设置为非阻塞模式，并执行转换。
    ///
    /// # 错误
    ///
    /// 如果文件不是 pipe 或没有写访问权限，则以 `io::ErrorKind::InvalidInput` 失败。也可能因任何
    /// 标准 OS 错误失败。
    ///
    /// # Panic
    ///
    /// 如果未在启用 I/O 的 runtime 中调用本函数，则会 panic。
    ///
    /// 从 Tokio runtime 驱动的 future 中调用本函数时，runtime 通常会被隐式设置；否则可以用
    /// [`Runtime::enter`](crate::runtime::Runtime::enter) 显式设置 runtime。
    pub fn from_file(file: File) -> io::Result<Sender> {
        Sender::from_owned_fd(file.into())
    }

    /// 从 [`OwnedFd`] 创建新的 `Sender`。
    ///
    /// 本函数用于从表示匿名 pipe 或特殊 FIFO 文件的 [`OwnedFd`] 构造 pipe。它会检查文件描述符是否为
    /// pipe、是否拥有写访问权限，将其设置为非阻塞模式，并执行转换。
    ///
    /// # 错误
    ///
    /// 如果文件描述符不是 pipe 或没有写访问权限，则以 `io::ErrorKind::InvalidInput` 失败。也可能因
    /// 任何标准 OS 错误失败。
    ///
    /// # Panic
    ///
    /// 如果未在启用 I/O 的 runtime 中调用本函数，则会 panic。
    ///
    /// 从 Tokio runtime 驱动的 future 中调用本函数时，runtime 通常会被隐式设置；否则可以用
    /// [`Runtime::enter`](crate::runtime::Runtime::enter) 显式设置 runtime。
    pub fn from_owned_fd(owned_fd: OwnedFd) -> io::Result<Sender> {
        if !is_pipe(owned_fd.as_fd())? {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "not a pipe"));
        }

        let flags = get_file_flags(owned_fd.as_fd())?;
        if has_write_access(flags) {
            set_nonblocking(owned_fd.as_fd(), flags)?;
            Sender::from_owned_fd_unchecked(owned_fd)
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "not in O_WRONLY or O_RDWR access mode",
            ))
        }
    }

    /// 从 [`File`] 创建新的 `Sender`，不检查 pipe 属性。
    ///
    /// 本函数用于从表示特殊 FIFO 文件的 File 构造 pipe。该转换不对底层文件作任何假设；调用方需要确保
    /// 它以写访问权限打开、表示 pipe，并且已设置为非阻塞模式。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::unix::pipe;
    /// use std::fs::OpenOptions;
    /// use std::os::unix::fs::{FileTypeExt, OpenOptionsExt};
    /// # use std::error::Error;
    ///
    /// const FIFO_NAME: &str = "path/to/a/fifo";
    ///
    /// # async fn dox() -> Result<(), Box<dyn Error>> {
    /// let file = OpenOptions::new()
    ///     .write(true)
    ///     .custom_flags(libc::O_NONBLOCK)
    ///     .open(FIFO_NAME)?;
    /// if file.metadata()?.file_type().is_fifo() {
    ///     let tx = pipe::Sender::from_file_unchecked(file)?;
    ///     /* use the Sender */
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Panic
    ///
    /// 如果未在启用 I/O 的 runtime 中调用本函数，则会 panic。
    ///
    /// 从 Tokio runtime 驱动的 future 中调用本函数时，runtime 通常会被隐式设置；否则可以用
    /// [`Runtime::enter`](crate::runtime::Runtime::enter) 显式设置 runtime。
    pub fn from_file_unchecked(file: File) -> io::Result<Sender> {
        Sender::from_owned_fd_unchecked(file.into())
    }

    /// 从 [`OwnedFd`] 创建新的 `Sender`，不检查 pipe 属性。
    ///
    /// 本函数用于从表示匿名 pipe 或特殊 FIFO 文件的 [`OwnedFd`] 构造 pipe。该转换不对底层 pipe
    /// 作任何假设；调用方需要确保该文件描述符表示 pipe 的写入端，并且 pipe 已设置为非阻塞模式。
    ///
    /// # Panic
    ///
    /// 如果未在启用 I/O 的 runtime 中调用本函数，则会 panic。
    ///
    /// 从 Tokio runtime 驱动的 future 中调用本函数时，runtime 通常会被隐式设置；否则可以用
    /// [`Runtime::enter`](crate::runtime::Runtime::enter) 显式设置 runtime。
    pub fn from_owned_fd_unchecked(owned_fd: OwnedFd) -> io::Result<Sender> {
        // 安全性：OwnedFd 表示有效且已打开的文件描述符。
        let mio_tx = unsafe { mio_pipe::Sender::from_raw_fd(owned_fd.into_raw_fd()) };
        Sender::from_mio(mio_tx)
    }

    /// 等待任意请求的 readiness 状态。
    ///
    /// 本函数可代替 [`writable()`] 使用，以便检查返回 ready 集合中的 [`Ready::WRITABLE`] 和
    /// [`Ready::WRITE_CLOSED`] 事件。
    ///
    /// 本函数可能在 pipe 尚未就绪时完成。这是假阳性，尝试操作会返回
    /// `io::ErrorKind::WouldBlock`。本函数也可能返回空的 [`Ready`] 集合，因此调用方应始终检查
    /// 返回值；如果请求的状态没有设置，可能需要再次等待。
    ///
    /// [`writable()`]: Self::writable
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦可写事件被缓存，在一次写入尝试因 `WouldBlock`
    /// 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    pub async fn ready(&self, interest: Interest) -> io::Result<Ready> {
        let event = self.io.registration().readiness(interest).await?;
        Ok(event.ready)
    }

    /// 等待 pipe 变为可写。
    ///
    /// 本函数等价于 `ready(Interest::WRITABLE)`，通常与 [`try_write()`] 搭配使用。
    ///
    /// [`try_write()`]: Self::try_write
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::unix::pipe;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     // 打开 FIFO 的写入端
    ///     let tx = pipe::OpenOptions::new().open_sender("path/to/a/fifo")?;
    ///
    ///     loop {
    ///         // 等待 pipe 变为可写
    ///         tx.writable().await?;
    ///
    ///         // 尝试写入数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match tx.try_write(b"hello world") {
    ///             Ok(n) => {
    ///                 break;
    ///             }
    ///             Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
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

    /// 轮询写入 readiness。
    ///
    /// 如果 pipe 当前尚不可写，本方法会保存所提供 `Context` 中 `Waker` 的克隆。pipe 变为可写时，
    /// 会在该 waker 上调用 `Waker::wake`。
    ///
    /// 多次调用 `poll_write_ready` 或 `poll_write` 时，只有最近一次调用传入的 `Context` 中的
    /// `Waker` 会被安排唤醒。
    ///
    /// 本函数适用于无法通过 [`writable`] 创建并固定 future 的场景。只要可行，应优先使用
    /// [`writable`]，因为它支持同时从多个任务轮询。
    ///
    /// [`writable`]: Self::writable
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * pipe 尚不可写时返回 `Poll::Pending`。
    /// * pipe 可写时返回 `Poll::Ready(Ok(()))`。
    /// * 遇到错误时返回 `Poll::Ready(Err(e))`。
    ///
    /// # 错误
    ///
    /// 本函数可能遇到除 `WouldBlock` 之外的任何标准 I/O 错误。
    pub fn poll_write_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io.registration().poll_write_ready(cx).map_ok(|_| ())
    }

    /// 尝试向 pipe 写入一个缓冲区，并返回写入字节数。
    ///
    /// 本函数会尝试写入 `buf` 的全部内容，但可能只写入缓冲区的一部分。如果 `buf` 的长度不大于
    /// `PIPE_BUF`（OS 常量，Linux 下为 4096），则写入保证是原子的，也就是要么写入 `buf`
    /// 的全部内容，要么本方法以 `WouldBlock` 失败。如果 `buf` 大于 `PIPE_BUF`，则没有这种保证。
    ///
    /// 本函数通常与 [`writable`] 搭配使用。
    ///
    /// [`writable`]: Self::writable
    ///
    /// # 返回值
    ///
    /// 如果成功写入数据，返回 `Ok(n)`，其中 `n` 是写入的字节数。如果 pipe 尚未准备好写入数据，
    /// 返回 `Err(io::ErrorKind::WouldBlock)`。
    ///
    /// # 注意
    ///
    /// 为避免不必要的系统调用，只有当 OS 已通知 Tokio 该 pipe 变为可写时，本方法才会尝试写入操作。
    /// 因此，如果 Tokio 尚未从 OS 收到该 pipe 已变为可写的通知，`try_write()` 可能以 [`WouldBlock`]
    /// 错误失败。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::unix::pipe;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     // 打开 FIFO 的写入端
    ///     let tx = pipe::OpenOptions::new().open_sender("path/to/a/fifo")?;
    ///
    ///     loop {
    ///         // 等待 pipe 变为可写
    ///         tx.writable().await?;
    ///
    ///         // 尝试写入数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match tx.try_write(b"hello world") {
    ///             Ok(n) => {
    ///                 break;
    ///             }
    ///             Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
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
    ///
    /// [`WouldBlock`]: std::io::ErrorKind::WouldBlock
    pub fn try_write(&self, buf: &[u8]) -> io::Result<usize> {
        self.io
            .registration()
            .try_io(Interest::WRITABLE, || (&*self.io).write(buf))
    }

    /// 尝试向 pipe 写入多个缓冲区，并返回写入字节数。
    ///
    /// 数据会按顺序从每个缓冲区写入，最后读取的缓冲区可能只被部分消耗。本方法的行为等价于把缓冲区拼接后
    /// 单次调用 [`try_write()`]。
    ///
    /// 如果缓冲区总长度不大于 `PIPE_BUF`（OS 常量，Linux 下为 4096），则写入保证是原子的，也就是
    /// 要么写入所有缓冲区的全部内容，要么本方法以 `WouldBlock` 失败。如果缓冲区总长度大于
    /// `PIPE_BUF`，则没有这种保证。
    ///
    /// 本函数通常与 [`writable`] 搭配使用。
    ///
    /// [`try_write()`]: Self::try_write()
    /// [`writable`]: Self::writable
    ///
    /// # 返回值
    ///
    /// 如果成功写入数据，返回 `Ok(n)`，其中 `n` 是写入的字节数。如果 pipe 尚未准备好写入数据，
    /// 返回 `Err(io::ErrorKind::WouldBlock)`。
    ///
    /// # 注意
    ///
    /// 为避免不必要的系统调用，只有当 OS 已通知 Tokio 该 pipe 变为可写时，本方法才会尝试写入操作。
    /// 因此，如果 Tokio 尚未从 OS 收到该 pipe 已变为可写的通知，`try_write_vectored()` 可能以
    /// [`WouldBlock`] 错误失败。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::unix::pipe;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     // 打开 FIFO 的写入端
    ///     let tx = pipe::OpenOptions::new().open_sender("path/to/a/fifo")?;
    ///
    ///     let bufs = [io::IoSlice::new(b"hello "), io::IoSlice::new(b"world")];
    ///
    ///     loop {
    ///         // 等待 pipe 变为可写
    ///         tx.writable().await?;
    ///
    ///         // 尝试写入数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match tx.try_write_vectored(&bufs) {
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
    ///
    /// [`WouldBlock`]: std::io::ErrorKind::WouldBlock
    pub fn try_write_vectored(&self, buf: &[io::IoSlice<'_>]) -> io::Result<usize> {
        self.io
            .registration()
            .try_io(Interest::WRITABLE, || (&*self.io).write_vectored(buf))
    }

    /// 使用调用方提供的 I/O 操作尝试向 pipe 写入。
    ///
    /// 如果 pipe 已就绪，传入的闭包会被调用。闭包应手动执行相应的系统调用。如果操作因为 pipe
    /// 实际并未就绪而失败，闭包应返回 `WouldBlock`；Tokio 随后会清除 readiness 标志。
    /// 闭包的返回值会作为 `try_io` 的返回值。
    ///
    /// 如果 pipe 未就绪，闭包不会被调用，并直接返回 `WouldBlock`。
    ///
    /// 闭包只有在已经执行 I/O 操作且该操作因 pipe 未就绪失败时，才应返回 `WouldBlock`。
    /// 在其它情况下返回 `WouldBlock` 会错误清除 readiness 标志，导致 pipe 行为异常。
    ///
    /// 闭包不应调用 Tokio `pipe::Sender` 上定义的 I/O 方法来执行操作，因为这些方法也会操作
    /// readiness 标志，可能与外层 `try_io` 互相干扰。
    ///
    /// 通常会先通过 [`writable()`] 或 [`ready()`] 等待 readiness，再使用本函数。
    ///
    /// [`writable()`]: Self::writable()
    /// [`ready()`]: Self::ready()
    pub fn try_io<R>(&self, f: impl FnOnce() -> io::Result<R>) -> io::Result<R> {
        self.io
            .registration()
            .try_io(Interest::WRITABLE, || self.io.try_io(f))
    }

    /// 将 pipe 转换为阻塞模式的 [`OwnedFd`]。
    ///
    /// 本函数会将该 pipe 端点从事件循环中注销，把它设置为阻塞模式，并执行转换。
    pub fn into_blocking_fd(self) -> io::Result<OwnedFd> {
        let fd = self.into_nonblocking_fd()?;
        set_blocking(&fd)?;
        Ok(fd)
    }

    /// 将 pipe 转换为非阻塞模式的 [`OwnedFd`]。
    ///
    /// 本函数会将该 pipe 端点从事件循环中注销，并执行转换。返回的文件描述符会处于非阻塞模式。
    pub fn into_nonblocking_fd(self) -> io::Result<OwnedFd> {
        let mio_pipe = self.io.into_inner()?;

        // 安全性：pipe 现在已从事件循环注销，并且我们是该 pipe 端点的唯一所有者。
        let owned_fd = unsafe { OwnedFd::from_raw_fd(mio_pipe.into_raw_fd()) };

        Ok(owned_fd)
    }
}

impl AsyncWrite for Sender {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.io.poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.io.poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl AsRawFd for Sender {
    fn as_raw_fd(&self) -> RawFd {
        self.io.as_raw_fd()
    }
}

impl AsFd for Sender {
    fn as_fd(&self) -> BorrowedFd<'_> {
        unsafe { BorrowedFd::borrow_raw(self.as_raw_fd()) }
    }
}

/// Unix pipe 的读取端。
///
/// 可以使用 [`OpenOptions::open_receiver`] 从 FIFO 文件构造。
///
/// # 示例
///
/// 在循环中从命名 pipe 接收消息：
///
/// ```no_run
/// use tokio::net::unix::pipe;
/// use tokio::io::{self, AsyncReadExt};
///
/// const FIFO_NAME: &str = "path/to/a/fifo";
///
/// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
/// let mut rx = pipe::OpenOptions::new().open_receiver(FIFO_NAME)?;
/// loop {
///     let mut msg = vec![0; 256];
///     match rx.read_exact(&mut msg).await {
///         Ok(_) => {
///             /* handle the message */
///         }
///         Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
///             // 写入端已关闭，应该重新打开 pipe。
///             rx = pipe::OpenOptions::new().open_receiver(FIFO_NAME)?;
///         }
///         Err(e) => return Err(e.into()),
///     }
/// }
/// # }
/// ```
///
/// 在 Linux 上，可以使用读写访问模式的 `Receiver` 实现对命名 pipe 的韧性读取。不同于以只读模式打开的
/// `Receiver`，在读写模式下从 pipe 读取时，即使写入端关闭也不会以 `UnexpectedEof` 失败。
/// 这样，`Receiver` 可以异步等待下一个写入者打开 pipe。
///
/// 不应对读写访问模式的 `Receiver` 使用 [`read_to_end`] 这类等待 EOF 的函数，因为它**可能永久等待**。
/// 这种模式下的 `Receiver` 也持有一个打开的写入端，这会阻止收到 EOF。
///
/// 可以使用 `OpenOptions::read_write` 设置读写访问模式。注意，对 FIFO 文件使用读写访问模式并未由
/// POSIX 标准定义，只保证在 Linux 上可用。
///
/// ```ignore
/// use tokio::net::unix::pipe;
/// use tokio::io::AsyncReadExt;
/// # use std::error::Error;
///
/// const FIFO_NAME: &str = "path/to/a/fifo";
///
/// # async fn dox() -> Result<(), Box<dyn Error>> {
/// let mut rx = pipe::OpenOptions::new()
///     .read_write(true)
///     .open_receiver(FIFO_NAME)?;
/// loop {
///     let mut msg = vec![0; 256];
///     rx.read_exact(&mut msg).await?;
///     /* handle the message */
/// }
/// # }
/// ```
///
/// [`read_to_end`]: crate::io::AsyncReadExt::read_to_end
#[derive(Debug)]
pub struct Receiver {
    io: PollEvented<mio_pipe::Receiver>,
}

impl Receiver {
    fn from_mio(mio_rx: mio_pipe::Receiver) -> io::Result<Receiver> {
        let io = PollEvented::new_with_interest(mio_rx, Interest::READABLE)?;
        Ok(Receiver { io })
    }

    /// 从 [`File`] 创建新的 `Receiver`。
    ///
    /// 本函数用于从表示特殊 FIFO 文件的 [`File`] 构造 pipe。它会检查文件是否为 pipe、是否拥有读访问权限，
    /// 将其设置为非阻塞模式，并执行转换。
    ///
    /// # 错误
    ///
    /// 如果文件不是 pipe 或没有读访问权限，则以 `io::ErrorKind::InvalidInput` 失败。也可能因任何
    /// 标准 OS 错误失败。
    ///
    /// # Panic
    ///
    /// 如果未在启用 I/O 的 runtime 中调用本函数，则会 panic。
    ///
    /// 从 Tokio runtime 驱动的 future 中调用本函数时，runtime 通常会被隐式设置；否则可以用
    /// [`Runtime::enter`](crate::runtime::Runtime::enter) 显式设置 runtime。
    pub fn from_file(file: File) -> io::Result<Receiver> {
        Receiver::from_owned_fd(file.into())
    }

    /// 从 [`OwnedFd`] 创建新的 `Receiver`。
    ///
    /// 本函数用于从表示匿名 pipe 或特殊 FIFO 文件的 [`OwnedFd`] 构造 pipe。它会检查文件描述符是否为
    /// pipe、是否拥有读访问权限，将其设置为非阻塞模式，并执行转换。
    ///
    /// # 错误
    ///
    /// 如果文件描述符不是 pipe 或没有读访问权限，则以 `io::ErrorKind::InvalidInput` 失败。也可能因
    /// 任何标准 OS 错误失败。
    ///
    /// # Panic
    ///
    /// 如果未在启用 I/O 的 runtime 中调用本函数，则会 panic。
    ///
    /// 从 Tokio runtime 驱动的 future 中调用本函数时，runtime 通常会被隐式设置；否则可以用
    /// [`Runtime::enter`](crate::runtime::Runtime::enter) 显式设置 runtime。
    pub fn from_owned_fd(owned_fd: OwnedFd) -> io::Result<Receiver> {
        if !is_pipe(owned_fd.as_fd())? {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "not a pipe"));
        }

        let flags = get_file_flags(owned_fd.as_fd())?;
        if has_read_access(flags) {
            set_nonblocking(owned_fd.as_fd(), flags)?;
            Receiver::from_owned_fd_unchecked(owned_fd)
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "not in O_RDONLY or O_RDWR access mode",
            ))
        }
    }

    /// 从 [`File`] 创建新的 `Receiver`，不检查 pipe 属性。
    ///
    /// 本函数用于从表示特殊 FIFO 文件的 File 构造 pipe。该转换不对底层文件作任何假设；调用方需要确保
    /// 它以读访问权限打开、表示 pipe，并且已设置为非阻塞模式。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::unix::pipe;
    /// use std::fs::OpenOptions;
    /// use std::os::unix::fs::{FileTypeExt, OpenOptionsExt};
    /// # use std::error::Error;
    ///
    /// const FIFO_NAME: &str = "path/to/a/fifo";
    ///
    /// # async fn dox() -> Result<(), Box<dyn Error>> {
    /// let file = OpenOptions::new()
    ///     .read(true)
    ///     .custom_flags(libc::O_NONBLOCK)
    ///     .open(FIFO_NAME)?;
    /// if file.metadata()?.file_type().is_fifo() {
    ///     let rx = pipe::Receiver::from_file_unchecked(file)?;
    ///     /* use the Receiver */
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Panic
    ///
    /// 如果未在启用 I/O 的 runtime 中调用本函数，则会 panic。
    ///
    /// 从 Tokio runtime 驱动的 future 中调用本函数时，runtime 通常会被隐式设置；否则可以用
    /// [`Runtime::enter`](crate::runtime::Runtime::enter) 显式设置 runtime。
    pub fn from_file_unchecked(file: File) -> io::Result<Receiver> {
        Receiver::from_owned_fd_unchecked(file.into())
    }

    /// 从 [`OwnedFd`] 创建新的 `Receiver`，不检查 pipe 属性。
    ///
    /// 本函数用于从表示匿名 pipe 或特殊 FIFO 文件的 [`OwnedFd`] 构造 pipe。该转换不对底层 pipe
    /// 作任何假设；调用方需要确保该文件描述符表示 pipe 的读取端，并且 pipe 已设置为非阻塞模式。
    ///
    /// # Panic
    ///
    /// 如果未在启用 I/O 的 runtime 中调用本函数，则会 panic。
    ///
    /// 从 Tokio runtime 驱动的 future 中调用本函数时，runtime 通常会被隐式设置；否则可以用
    /// [`Runtime::enter`](crate::runtime::Runtime::enter) 显式设置 runtime。
    pub fn from_owned_fd_unchecked(owned_fd: OwnedFd) -> io::Result<Receiver> {
        // 安全性：OwnedFd 表示有效且已打开的文件描述符。
        let mio_rx = unsafe { mio_pipe::Receiver::from_raw_fd(owned_fd.into_raw_fd()) };
        Receiver::from_mio(mio_rx)
    }

    /// 等待任意请求的 readiness 状态。
    ///
    /// 本函数可代替 [`readable()`] 使用，以便检查返回 ready 集合中的 [`Ready::READABLE`] 和
    /// [`Ready::READ_CLOSED`] 事件。
    ///
    /// 本函数可能在 pipe 尚未就绪时完成。这是假阳性，尝试操作会返回
    /// `io::ErrorKind::WouldBlock`。本函数也可能返回空的 [`Ready`] 集合，因此调用方应始终检查
    /// 返回值；如果请求的状态没有设置，可能需要再次等待。
    ///
    /// [`readable()`]: Self::readable
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。一旦可读事件被缓存，在一次读取尝试因 `WouldBlock`
    /// 或 `Poll::Pending` 清除该事件之前，后续调用都会立即返回。
    pub async fn ready(&self, interest: Interest) -> io::Result<Ready> {
        let event = self.io.registration().readiness(interest).await?;
        Ok(event.ready)
    }

    /// 等待 pipe 变为可读。
    ///
    /// 本函数等价于 `ready(Interest::READABLE)`，通常与 [`try_read()`] 搭配使用。
    ///
    /// [`try_read()`]: Self::try_read()
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::unix::pipe;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     // 打开 FIFO 的读取端
    ///     let rx = pipe::OpenOptions::new().open_receiver("path/to/a/fifo")?;
    ///
    ///     let mut msg = vec![0; 1024];
    ///
    ///     loop {
    ///         // 等待 pipe 变为可读
    ///         rx.readable().await?;
    ///
    ///         // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match rx.try_read(&mut msg) {
    ///             Ok(n) => {
    ///                 msg.truncate(n);
    ///                 break;
    ///             }
    ///             Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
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

    /// 轮询读取 readiness。
    ///
    /// 如果 pipe 当前尚不可读，本方法会保存所提供 `Context` 中 `Waker` 的克隆。pipe 变为可读时，
    /// 会在该 waker 上调用 `Waker::wake`。
    ///
    /// 多次调用 `poll_read_ready` 或 `poll_read` 时，只有最近一次调用传入的 `Context` 中的
    /// `Waker` 会被安排唤醒。
    ///
    /// 本函数适用于无法通过 [`readable`] 创建并固定 future 的场景。只要可行，应优先使用
    /// [`readable`]，因为它支持同时从多个任务轮询。
    ///
    /// [`readable`]: Self::readable
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    /// * pipe 尚不可读时返回 `Poll::Pending`。
    /// * pipe 可读时返回 `Poll::Ready(Ok(()))`。
    /// * 遇到错误时返回 `Poll::Ready(Err(e))`。
    ///
    /// # 错误
    ///
    /// 本函数可能遇到除 `WouldBlock` 之外的任何标准 I/O 错误。
    pub fn poll_read_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io.registration().poll_read_ready(cx).map_ok(|_| ())
    }

    /// 尝试把 pipe 中的数据读入提供的缓冲区，并返回读取字节数。
    ///
    /// 读取 pipe 中所有待处理数据，但不等待新数据到达。成功时返回读取的字节数。由于 `try_read()`
    /// 是非阻塞的，缓冲区不必保存进异步任务状态，可以完全位于栈上。
    ///
    /// 本函数通常与 [`readable()`] 搭配使用。
    ///
    /// [`readable()`]: Self::readable()
    ///
    /// # 返回值
    ///
    /// 如果成功读取数据，返回 `Ok(n)`，其中 `n` 是读取的字节数。如果 `n` 为 `0`，可能表示两种情况之一：
    ///
    /// 1. pipe 的写入端已关闭，不会再写入数据。
    /// 2. 指定缓冲区长度为 0 字节。
    ///
    /// 如果 pipe 尚未准备好读取数据，返回 `Err(io::ErrorKind::WouldBlock)`。
    ///
    /// # 注意
    ///
    /// 为避免不必要的系统调用，只有当 OS 已通知 Tokio 该 pipe 变为可读时，本方法才会尝试读取操作。
    /// 因此，如果 Tokio 尚未从 OS 收到该 pipe 已变为可读的通知，`try_read()` 可能以 [`WouldBlock`]
    /// 错误失败。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::unix::pipe;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     // 打开 FIFO 的读取端
    ///     let rx = pipe::OpenOptions::new().open_receiver("path/to/a/fifo")?;
    ///
    ///     let mut msg = vec![0; 1024];
    ///
    ///     loop {
    ///         // Wait for the pipe to be readable
    ///         rx.readable().await?;
    ///
    ///         // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match rx.try_read(&mut msg) {
    ///             Ok(n) => {
    ///                 msg.truncate(n);
    ///                 break;
    ///             }
    ///             Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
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
    ///
    /// [`WouldBlock`]: std::io::ErrorKind::WouldBlock
    pub fn try_read(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.io
            .registration()
            .try_io(Interest::READABLE, || (&*self.io).read(buf))
    }

    /// 尝试把 pipe 中的数据读入提供的多个缓冲区，并返回读取字节数。
    ///
    /// 数据会按顺序拷贝并填充每个缓冲区，最后写入的缓冲区可能只被部分填充。本方法的行为等价于把缓冲区
    /// 拼接后单次调用 [`try_read()`]。
    ///
    /// 读取 pipe 中所有待处理数据，但不等待新数据到达。成功时返回读取的字节数。由于
    /// `try_read_vectored()` 是非阻塞的，缓冲区不必保存进异步任务状态，可以完全位于栈上。
    ///
    /// 本函数通常与 [`readable()`] 搭配使用。
    ///
    /// [`try_read()`]: Self::try_read()
    /// [`readable()`]: Self::readable()
    ///
    /// # 返回值
    ///
    /// 如果成功读取数据，返回 `Ok(n)`，其中 `n` 是读取的字节数。`Ok(0)` 表示 pipe 的写入端已关闭，
    /// 不会再写入数据。如果 pipe 尚未准备好读取数据，返回 `Err(io::ErrorKind::WouldBlock)`。
    ///
    /// # 注意
    ///
    /// 为避免不必要的系统调用，只有当 OS 已通知 Tokio 该 pipe 变为可读时，本方法才会尝试读取操作。
    /// 因此，如果 Tokio 尚未从 OS 收到该 pipe 已变为可读的通知，`try_read_vectored()` 可能以
    /// [`WouldBlock`] 错误失败。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::unix::pipe;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     // 打开 FIFO 的读取端
    ///     let rx = pipe::OpenOptions::new().open_receiver("path/to/a/fifo")?;
    ///
    ///     loop {
    ///         // 等待 pipe 变为可读
    ///         rx.readable().await?;
    ///
    ///         // 在 `await` 之后创建缓冲区，避免它被保存进异步任务状态。
    ///         let mut buf_a = [0; 512];
    ///         let mut buf_b = [0; 1024];
    ///         let mut bufs = [
    ///             io::IoSliceMut::new(&mut buf_a),
    ///             io::IoSliceMut::new(&mut buf_b),
    ///         ];
    ///
    ///         // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match rx.try_read_vectored(&mut bufs) {
    ///             Ok(0) => break,
    ///             Ok(n) => {
    ///                 println!("read {} bytes", n);
    ///             }
    ///             Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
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
    ///
    /// [`WouldBlock`]: std::io::ErrorKind::WouldBlock
    pub fn try_read_vectored(&self, bufs: &mut [io::IoSliceMut<'_>]) -> io::Result<usize> {
        self.io
            .registration()
            .try_io(Interest::READABLE, || (&*self.io).read_vectored(bufs))
    }

    /// 使用调用方提供的 I/O 操作尝试从 pipe 读取。
    ///
    /// 如果 pipe 已就绪，传入的闭包会被调用。闭包应手动执行相应的系统调用。如果操作因为 pipe
    /// 实际并未就绪而失败，闭包应返回 `WouldBlock`；Tokio 随后会清除 readiness 标志。
    /// 闭包的返回值会作为 `try_io` 的返回值。
    ///
    /// 如果 pipe 未就绪，闭包不会被调用，并直接返回 `WouldBlock`。
    ///
    /// 闭包只有在已经执行 I/O 操作且该操作因 pipe 未就绪失败时，才应返回 `WouldBlock`。
    /// 在其它情况下返回 `WouldBlock` 会错误清除 readiness 标志，导致 pipe 行为异常。
    ///
    /// 闭包不应调用 Tokio `pipe::Receiver` 上定义的 I/O 方法来执行操作，因为这些方法也会操作
    /// readiness 标志，可能与外层 `try_io` 互相干扰。
    ///
    /// 通常会先通过 [`readable()`] 或 [`ready()`] 等待 readiness，再使用本函数。
    ///
    /// [`readable()`]: Self::readable()
    /// [`ready()`]: Self::ready()
    pub fn try_io<R>(&self, f: impl FnOnce() -> io::Result<R>) -> io::Result<R> {
        self.io
            .registration()
            .try_io(Interest::READABLE, || self.io.try_io(f))
    }

    cfg_io_util! {
        /// 尝试把 pipe 中的数据读入提供的缓冲区，推进内部游标，并返回读取字节数。
        ///
        /// 读取 pipe 中所有待处理数据，但不等待新数据到达。成功时返回读取的字节数。由于
        /// `try_read_buf()` 是非阻塞的，缓冲区不必保存进异步任务状态，可以完全位于栈上。
        ///
        /// 本函数通常与 [`readable()`] 或 [`ready()`] 搭配使用。
        ///
        /// [`readable()`]: Self::readable
        /// [`ready()`]: Self::ready
        ///
        /// # 返回值
        ///
        /// 如果成功读取数据，返回 `Ok(n)`，其中 `n` 是读取的字节数。`Ok(0)` 表示 pipe 的写入端已关闭，
        /// 不会再写入数据。如果 pipe 尚未准备好读取数据，返回 `Err(io::ErrorKind::WouldBlock)`。
        ///
        /// # 注意
        ///
        /// 为避免不必要的系统调用，只有当 OS 已通知 Tokio 该 pipe 变为可读时，本方法才会尝试读取操作。
        /// 因此，如果 Tokio 尚未从 OS 收到该 pipe 已变为可读的通知，`try_read_buf()` 可能以
        /// [`WouldBlock`] 错误失败。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::net::unix::pipe;
        /// use std::io;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     // 打开 FIFO 的读取端
        ///     let rx = pipe::OpenOptions::new().open_receiver("path/to/a/fifo")?;
        ///
        ///     loop {
        ///         // 等待 pipe 变为可读
        ///         rx.readable().await?;
        ///
        ///         let mut buf = Vec::with_capacity(4096);
        ///
        ///         // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
        ///         match rx.try_read_buf(&mut buf) {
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
        ///
        /// [`WouldBlock`]: std::io::ErrorKind::WouldBlock
        pub fn try_read_buf<B: BufMut>(&self, buf: &mut B) -> io::Result<usize> {
            self.io.registration().try_io(Interest::READABLE, || {
                use std::io::Read;

                let dst = buf.chunk_mut();
                let dst =
                    unsafe { &mut *(dst as *mut _ as *mut [std::mem::MaybeUninit<u8>] as *mut [u8]) };

                // 安全性：`mio_pipe::Receiver` 底层使用 `std::fs::File`，可正确处理读入未初始化内存。
                let n = (&*self.io).read(dst)?;

                unsafe {
                    buf.advance_mut(n);
                }

                Ok(n)
            })
        }
    }

    /// 将 pipe 转换为阻塞模式的 [`OwnedFd`]。
    ///
    /// 本函数会将该 pipe 端点从事件循环中注销，把它设置为阻塞模式，并执行转换。
    pub fn into_blocking_fd(self) -> io::Result<OwnedFd> {
        let fd = self.into_nonblocking_fd()?;
        set_blocking(&fd)?;
        Ok(fd)
    }

    /// 将 pipe 转换为非阻塞模式的 [`OwnedFd`]。
    ///
    /// 本函数会将该 pipe 端点从事件循环中注销，并执行转换。返回的文件描述符会处于非阻塞模式。
    pub fn into_nonblocking_fd(self) -> io::Result<OwnedFd> {
        let mio_pipe = self.io.into_inner()?;

        // 安全性：pipe 现在已从事件循环注销，并且我们是该 pipe 端点的唯一所有者。
        let owned_fd = unsafe { OwnedFd::from_raw_fd(mio_pipe.into_raw_fd()) };

        Ok(owned_fd)
    }
}

impl AsyncRead for Receiver {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        // 安全性：`mio_pipe::Receiver` 底层使用 `std::fs::File`，可正确处理读入未初始化内存。
        unsafe { self.io.poll_read(cx, buf) }
    }
}

impl AsRawFd for Receiver {
    fn as_raw_fd(&self) -> RawFd {
        self.io.as_raw_fd()
    }
}

impl AsFd for Receiver {
    fn as_fd(&self) -> BorrowedFd<'_> {
        unsafe { BorrowedFd::borrow_raw(self.as_raw_fd()) }
    }
}

/// 检查文件描述符是否为 pipe 或 FIFO。
fn is_pipe(fd: BorrowedFd<'_>) -> io::Result<bool> {
    // 安全性：`libc::stat` 是系统调用使用的类 C 结构体，全零字节模式构成有效值。
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };

    // 安全性：用有效且已打开的文件描述符和指向 `stat` 结构体的有效指针调用 `fstat` 是安全的。
    let r = unsafe { libc::fstat(fd.as_raw_fd(), &mut stat) };

    if r == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok((stat.st_mode as libc::mode_t & libc::S_IFMT) == libc::S_IFIFO)
    }
}

/// 通过 fcntl 获取文件描述符的标志。
fn get_file_flags(fd: BorrowedFd<'_>) -> io::Result<libc::c_int> {
    // 安全性：用 `fcntl` 读取有效且已打开文件描述符的标志是安全的。
    let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
    if flags < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(flags)
    }
}

/// 检查是否为 `O_RDONLY` 或 `O_RDWR` 访问模式。
fn has_read_access(flags: libc::c_int) -> bool {
    let mode = flags & libc::O_ACCMODE;
    mode == libc::O_RDONLY || mode == libc::O_RDWR
}

/// 检查是否为 `O_WRONLY` 或 `O_RDWR` 访问模式。
fn has_write_access(flags: libc::c_int) -> bool {
    let mode = flags & libc::O_ACCMODE;
    mode == libc::O_WRONLY || mode == libc::O_RDWR
}

/// 通过 fcntl 为文件描述符设置 `O_NONBLOCK` 标志。
fn set_nonblocking(fd: BorrowedFd<'_>, current_flags: libc::c_int) -> io::Result<()> {
    let flags = current_flags | libc::O_NONBLOCK;

    if flags != current_flags {
        // 安全性：用 `fcntl` 为有效且已打开的文件描述符设置 `O_NONBLOCK` 标志是安全的。
        let ret = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, flags) };
        if ret < 0 {
            return Err(io::Error::last_os_error());
        }
    }

    Ok(())
}

/// 从 fd 的标志中移除 `O_NONBLOCK`。
fn set_blocking<T: AsRawFd>(fd: &T) -> io::Result<()> {
    // 安全性：用 `fcntl` 读取有效且已打开文件描述符的标志是安全的。
    let previous = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
    if previous == -1 {
        return Err(io::Error::last_os_error());
    }

    let new = previous & !libc::O_NONBLOCK;

    // 安全性：用 `fcntl` 取消设置有效且已打开文件描述符的 `O_NONBLOCK` 标志是安全的。
    let r = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, new) };
    if r == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
