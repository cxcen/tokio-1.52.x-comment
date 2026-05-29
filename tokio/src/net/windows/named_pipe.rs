//! Tokio 对 [Windows named pipes] 的支持。
//!
//! [Windows named pipes]: https://docs.microsoft.com/en-us/windows/win32/ipc/named-pipes

use std::ffi::c_void;
use std::ffi::OsStr;
use std::io::{self, Read, Write};
use std::pin::Pin;
use std::ptr;
use std::ptr::null_mut;
use std::task::{Context, Poll};

use crate::io::{AsyncRead, AsyncWrite, Interest, PollEvented, ReadBuf, Ready};
use crate::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, RawHandle};

cfg_io_util! {
    use bytes::BufMut;
}

// Hide imports which are not used when generating documentation.
#[cfg(windows)]
mod doc {
    pub(super) use crate::os::windows::ffi::OsStrExt;
    pub(super) mod windows_sys {
        pub(crate) use windows_sys::{
            Win32::Foundation::*, Win32::Storage::FileSystem::*, Win32::System::Pipes::*,
            Win32::System::SystemServices::*,
        };
    }
    pub(super) use mio::windows as mio_windows;
}

// NB: none of these shows up in public API, so don't document them.
#[cfg(not(windows))]
mod doc {
    pub(super) mod mio_windows {
        pub type NamedPipe = crate::doc::NotDefinedHere;
    }
}

use self::doc::*;

/// [Windows named pipe] 服务端。
///
/// 接受客户端连接需要先用 [`ServerOptions::create`] 创建服务端，再用 [`NamedPipeServer::connect`]
/// 等待客户端连接。
///
/// 为避免客户端连接服务端时偶发地以 [`std::io::ErrorKind::NotFound`] 失败，必须始终确保至少有一个
/// 服务端实例可用。这意味着服务端典型监听循环会稍复杂一些，因为必须确保在客户端可能连接时不会意外丢弃
/// 服务端。
///
/// 正确实现的服务端通常如下：
///
/// ```no_run
/// use std::io;
/// use tokio::net::windows::named_pipe::ServerOptions;
///
/// const PIPE_NAME: &str = r"\\.\pipe\named-pipe-idiomatic-server";
///
/// # #[tokio::main] async fn main() -> std::io::Result<()> {
/// // 第一个服务端需要尽早构造，客户端才能正确连接；否则调用 .wait 会导致客户端出错。
/// //
/// // 这里也使用 `first_pipe_instance`，确保当前没有其它服务端已经运行。
/// let mut server = ServerOptions::new()
///     .first_pipe_instance(true)
///     .create(PIPE_NAME)?;
///
/// // 启动服务端循环。
/// let server = tokio::spawn(async move {
///     loop {
///         // 等待客户端连接。
///         server.connect().await?;
///         let connected_client = server;
///
///         // 在把已有连接交给任务前，先构造下一个可连接的服务端。这样可以确保任务完成关闭当前
///         // 服务端前，新的服务端已经可用；否则客户端可能以 `io::ErrorKind::NotFound` 报错。
///         server = ServerOptions::new().create(PIPE_NAME)?;
///
///         let client = tokio::spawn(async move {
///             /* use the connected client */
/// #           Ok::<_, std::io::Error>(())
///         });
/// #       if true { break } // 类型推断需要
///     }
///
///     Ok::<_, io::Error>(())
/// });
///
/// /* 在这里做其它与服务端无关的事情 */
/// # Ok(()) }
/// ```
///
/// [Windows named pipe]: https://docs.microsoft.com/en-us/windows/win32/ipc/named-pipes
#[derive(Debug)]
pub struct NamedPipeServer {
    io: PollEvented<mio_windows::NamedPipe>,
}

impl NamedPipeServer {
    /// 从指定原始句柄构造新的 named pipe 服务端。
    ///
    /// 本函数会消耗给定句柄的所有权，并把关闭句柄的责任转交给返回对象。
    ///
    /// 本函数也是 unsafe 的，因为当前返回的原语约定自身是所包装文件描述符的唯一所有者。使用本函数
    /// 可能意外违反该约定，从而让依赖该约定的代码出现内存安全问题。
    ///
    /// # 错误
    ///
    /// 如果在 [Tokio Runtime] 之外调用，或在未 [enabled I/O] 的 runtime 中调用，或发生任何 OS 特定
    /// I/O 错误，本函数会返回错误。
    ///
    /// [Tokio Runtime]: crate::runtime::Runtime
    /// [enabled I/O]: crate::runtime::Builder::enable_io
    pub unsafe fn from_raw_handle(handle: RawHandle) -> io::Result<Self> {
        let named_pipe = unsafe { mio_windows::NamedPipe::from_raw_handle(handle) };

        Ok(Self {
            io: PollEvented::new(named_pipe)?,
        })
    }

    /// 获取该服务端关联的 named pipe 信息。
    ///
    /// ```no_run
    /// use tokio::net::windows::named_pipe::{PipeEnd, PipeMode, ServerOptions};
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-server-info";
    ///
    /// # #[tokio::main] async fn main() -> std::io::Result<()> {
    /// let server = ServerOptions::new()
    ///     .pipe_mode(PipeMode::Message)
    ///     .max_instances(5)
    ///     .create(PIPE_NAME)?;
    ///
    /// let server_info = server.info()?;
    ///
    /// assert_eq!(server_info.end, PipeEnd::Server);
    /// assert_eq!(server_info.mode, PipeMode::Message);
    /// assert_eq!(server_info.max_instances, 5);
    /// # Ok(()) }
    /// ```
    pub fn info(&self) -> io::Result<PipeInfo> {
        // 安全性：这里确保了 named pipe 的生命周期。
        unsafe { named_pipe_info(self.io.as_raw_handle()) }
    }

    /// 允许 named pipe 服务端进程等待客户端进程连接到 named pipe 实例。客户端进程通过创建同名
    /// named pipe 来连接。
    ///
    /// 这对应 [`ConnectNamedPipe`] 系统调用。
    ///
    /// # 取消安全性
    ///
    /// 本方法是取消安全的。如果它作为 [`select!`](crate::select) 的某个分支参与竞争，且其它分支
    /// 先完成，则不会丢失连接事件。
    ///
    /// [`ConnectNamedPipe`]: https://docs.microsoft.com/en-us/windows/win32/api/namedpipeapi/nf-namedpipeapi-connectnamedpipe
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::windows::named_pipe::ServerOptions;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\mynamedpipe";
    ///
    /// # #[tokio::main] async fn main() -> std::io::Result<()> {
    /// let pipe = ServerOptions::new().create(PIPE_NAME)?;
    ///
    /// // Wait for a client to connect.
    /// pipe.connect().await?;
    ///
    /// // Use the connected client...
    /// # Ok(()) }
    /// ```
    pub async fn connect(&self) -> io::Result<()> {
        match self.io.connect() {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                self.io
                    .registration()
                    .async_io(Interest::WRITABLE, || self.io.connect())
                    .await
            }
            x => x,
        }
    }

    /// 断开 named pipe 实例的服务端端点与客户端进程的连接。
    ///
    /// ```
    /// use tokio::io::AsyncWriteExt;
    /// use tokio::net::windows::named_pipe::{ClientOptions, ServerOptions};
    /// use windows_sys::Win32::Foundation::ERROR_PIPE_NOT_CONNECTED;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-disconnect";
    ///
    /// # #[tokio::main] async fn main() -> std::io::Result<()> {
    /// let server = ServerOptions::new()
    ///     .create(PIPE_NAME)?;
    ///
    /// let mut client = ClientOptions::new()
    ///     .open(PIPE_NAME)?;
    ///
    /// // Wait for a client to become connected.
    /// server.connect().await?;
    ///
    /// // Forcibly disconnect the client.
    /// server.disconnect()?;
    ///
    /// // Write fails with an OS-specific error after client has been
    /// // disconnected.
    /// let e = client.write(b"ping").await.unwrap_err();
    /// assert_eq!(e.raw_os_error(), Some(ERROR_PIPE_NOT_CONNECTED as i32));
    /// # Ok(()) }
    /// ```
    pub fn disconnect(&self) -> io::Result<()> {
        self.io.disconnect()
    }

    /// 等待任意请求的 readiness 状态。
    ///
    /// 本函数通常与 `try_read()` 或 `try_write()` 搭配使用。它可以在不拆分 pipe 的情况下，
    /// 在同一个任务中并发地对同一个 pipe 执行读写。
    ///
    /// 本函数可能在 pipe 尚未就绪时完成。这是假阳性，尝试操作会返回
    /// `io::ErrorKind::WouldBlock`。本函数也可能返回空的 [`Ready`] 集合，因此调用方应始终检查
    /// 返回值；如果请求的状态没有设置，可能需要再次等待。
    ///
    /// # 示例
    ///
    /// 在不拆分 pipe 的情况下，在同一个任务中并发读写。
    ///
    /// ```no_run
    /// use tokio::io::Interest;
    /// use tokio::net::windows::named_pipe;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-server-ready";
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let server = named_pipe::ServerOptions::new()
    ///         .create(PIPE_NAME)?;
    ///
    ///     loop {
    ///         let ready = server.ready(Interest::READABLE | Interest::WRITABLE).await?;
    ///
    ///         if ready.is_readable() {
    ///             let mut data = vec![0; 1024];
    ///             // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///             match server.try_read(&mut data) {
    ///                 Ok(n) => {
    ///                     println!("read {} bytes", n);
    ///                 }
    ///                 Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                     continue;
    ///                 }
    ///                 Err(e) => {
    ///                     return Err(e.into());
    ///                 }
    ///             }
    ///         }
    ///
    ///         if ready.is_writable() {
    ///             // 尝试写入数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///             match server.try_write(b"hello world") {
    ///                 Ok(n) => {
    ///                     println!("write {} bytes", n);
    ///                 }
    ///                 Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                     continue;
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

    /// 等待 pipe 变为可读。
    ///
    /// 本函数等价于 `ready(Interest::READABLE)`，通常与 `try_read()` 搭配使用。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::windows::named_pipe;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-server-readable";
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let server = named_pipe::ServerOptions::new()
    ///         .create(PIPE_NAME)?;
    ///
    ///     let mut msg = vec![0; 1024];
    ///
    ///     loop {
    ///         // 等待 pipe 变为可读
    ///         server.readable().await?;
    ///
    ///         // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match server.try_read(&mut msg) {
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
    /// `Waker` 会被安排唤醒。（不过，`poll_write_ready` 会保留第二个独立 waker。）
    ///
    /// 本函数适用于无法通过 [`readable`] 创建并固定 future 的场景。只要可行，应优先使用
    /// [`readable`]，因为它支持同时从多个任务轮询。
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
    ///
    /// [`readable`]: method@Self::readable
    pub fn poll_read_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io.registration().poll_read_ready(cx).map_ok(|_| ())
    }

    /// 尝试把 pipe 中的数据读入提供的缓冲区，并返回读取字节数。
    ///
    /// 接收 pipe 中所有待处理数据，但不等待新数据到达。成功时返回读取的字节数。由于 `try_read()`
    /// 是非阻塞的，缓冲区不必保存进异步任务状态，可以完全位于栈上。
    ///
    /// 本函数通常与 [`readable()`] 或 [`ready()`] 搭配使用。
    ///
    /// [`readable()`]: NamedPipeServer::readable()
    /// [`ready()`]: NamedPipeServer::ready()
    ///
    /// # 返回值
    ///
    /// 如果成功读取数据，返回 `Ok(n)`，其中 `n` 是读取的字节数。如果 `n` 为 `0`，可能表示两种情况之一：
    ///
    /// 1. pipe 的读取半部已关闭，不会再产出数据。
    /// 2. 指定缓冲区长度为 0 字节。
    ///
    /// 如果 pipe 尚未准备好读取数据，返回 `Err(io::ErrorKind::WouldBlock)`。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::windows::named_pipe;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-server-try-read";
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let server = named_pipe::ServerOptions::new()
    ///         .create(PIPE_NAME)?;
    ///
    ///     loop {
    ///         // 等待 pipe 变为可读
    ///         server.readable().await?;
    ///
    ///         // 在 `await` 之后创建缓冲区，避免它被保存进异步任务状态。
    ///         let mut buf = [0; 4096];
    ///
    ///         // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match server.try_read(&mut buf) {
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
    pub fn try_read(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.io
            .registration()
            .try_io(Interest::READABLE, || (&*self.io).read(buf))
    }

    /// 尝试把 pipe 中的数据读入提供的多个缓冲区，并返回读取字节数。
    ///
    /// 数据会按顺序拷贝并填充每个缓冲区，最后写入的缓冲区可能只被部分填充。本方法的行为等价于把
    /// 缓冲区拼接后单次调用 [`try_read()`]。
    ///
    /// 接收 pipe 中所有待处理数据，但不等待新数据到达。成功时返回读取的字节数。由于
    /// `try_read_vectored()` 是非阻塞的，缓冲区不必保存进异步任务状态，可以完全位于栈上。
    ///
    /// 本函数通常与 [`readable()`] 或 [`ready()`] 搭配使用。
    ///
    /// [`try_read()`]: NamedPipeServer::try_read()
    /// [`readable()`]: NamedPipeServer::readable()
    /// [`ready()`]: NamedPipeServer::ready()
    ///
    /// # 返回值
    ///
    /// 如果成功读取数据，返回 `Ok(n)`，其中 `n` 是读取的字节数。`Ok(0)` 表示 pipe 的读取半部已关闭，
    /// 不会再产出数据。如果 pipe 尚未准备好读取数据，返回 `Err(io::ErrorKind::WouldBlock)`。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::windows::named_pipe;
    /// use std::error::Error;
    /// use std::io::{self, IoSliceMut};
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-server-try-read-vectored";
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let server = named_pipe::ServerOptions::new()
    ///         .create(PIPE_NAME)?;
    ///
    ///     loop {
    ///         // 等待 pipe 变为可读
    ///         server.readable().await?;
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
    ///         match server.try_read_vectored(&mut bufs) {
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
    pub fn try_read_vectored(&self, bufs: &mut [io::IoSliceMut<'_>]) -> io::Result<usize> {
        self.io
            .registration()
            .try_io(Interest::READABLE, || (&*self.io).read_vectored(bufs))
    }

    cfg_io_util! {
        /// 尝试把数据读入提供的缓冲区，推进内部游标，并返回读取字节数。
        ///
        /// 接收 pipe 中所有待处理数据，但不等待新数据到达。成功时返回读取的字节数。由于
        /// `try_read_buf()` 是非阻塞的，缓冲区不必保存进异步任务状态，可以完全位于栈上。
        ///
        /// 本函数通常与 [`readable()`] 或 [`ready()`] 搭配使用。
        ///
        /// [`readable()`]: NamedPipeServer::readable()
        /// [`ready()`]: NamedPipeServer::ready()
        ///
        /// # 返回值
        ///
        /// 如果成功读取数据，返回 `Ok(n)`，其中 `n` 是读取的字节数。`Ok(0)` 表示 pipe 的读取半部已关闭，
        /// 不会再产出数据。如果 pipe 尚未准备好读取数据，返回 `Err(io::ErrorKind::WouldBlock)`。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::net::windows::named_pipe;
        /// use std::error::Error;
        /// use std::io;
        ///
        /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-client-readable";
        ///
        /// #[tokio::main]
        /// async fn main() -> Result<(), Box<dyn Error>> {
        ///     let server = named_pipe::ServerOptions::new().create(PIPE_NAME)?;
        ///
        ///     loop {
        ///         // 等待 pipe 变为可读
        ///         server.readable().await?;
        ///
        ///         let mut buf = Vec::with_capacity(4096);
        ///
        ///         // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
        ///         match server.try_read_buf(&mut buf) {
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

                // 安全性：`NamedPipeServer::read` 成功返回的 `n` 表示内核已经初始化了前 `n` 个字节。
                let n = (&*self.io).read(dst)?;

                unsafe {
                    buf.advance_mut(n);
                }

                Ok(n)
            })
        }
    }

    /// 等待 pipe 变为可写。
    ///
    /// 本函数等价于 `ready(Interest::WRITABLE)`，通常与 `try_write()` 搭配使用。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::windows::named_pipe;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-server-writable";
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let server = named_pipe::ServerOptions::new()
    ///         .create(PIPE_NAME)?;
    ///
    ///     loop {
    ///         // 等待 pipe 变为可写
    ///         server.writable().await?;
    ///
    ///         // 尝试写入数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match server.try_write(b"hello world") {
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
    /// `Waker` 会被安排唤醒。（不过，`poll_read_ready` 会保留第二个独立 waker。）
    ///
    /// 本函数适用于无法通过 [`writable`] 创建并固定 future 的场景。只要可行，应优先使用
    /// [`writable`]，因为它支持同时从多个任务轮询。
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
    ///
    /// [`writable`]: method@Self::writable
    pub fn poll_write_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io.registration().poll_write_ready(cx).map_ok(|_| ())
    }

    /// 尝试向 pipe 写入一个缓冲区，并返回写入字节数。
    ///
    /// 本函数会尝试写入 `buf` 的全部内容，但可能只写入缓冲区的一部分。
    ///
    /// 本函数通常与 `writable()` 搭配使用。
    ///
    /// # 返回值
    ///
    /// 如果成功写入数据，返回 `Ok(n)`，其中 `n` 是写入的字节数。如果 pipe 尚未准备好写入数据，
    /// 返回 `Err(io::ErrorKind::WouldBlock)`。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::windows::named_pipe;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-server-try-write";
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let server = named_pipe::ServerOptions::new()
    ///         .create(PIPE_NAME)?;
    ///
    ///     loop {
    ///         // 等待 pipe 变为可写
    ///         server.writable().await?;
    ///
    ///         // 尝试写入数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match server.try_write(b"hello world") {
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
    pub fn try_write(&self, buf: &[u8]) -> io::Result<usize> {
        self.io
            .registration()
            .try_io(Interest::WRITABLE, || (&*self.io).write(buf))
    }

    /// 尝试向 pipe 写入多个缓冲区，并返回写入字节数。
    ///
    /// 数据会按顺序从每个缓冲区写入，最后读取的缓冲区可能只被部分消耗。本方法的行为等价于把缓冲区
    /// 拼接后单次调用 [`try_write()`]。
    ///
    /// 本函数通常与 `writable()` 搭配使用。
    ///
    /// [`try_write()`]: NamedPipeServer::try_write()
    ///
    /// # 返回值
    ///
    /// 如果成功写入数据，返回 `Ok(n)`，其中 `n` 是写入的字节数。如果 pipe 尚未准备好写入数据，
    /// 返回 `Err(io::ErrorKind::WouldBlock)`。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::windows::named_pipe;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-server-try-write-vectored";
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let server = named_pipe::ServerOptions::new()
    ///         .create(PIPE_NAME)?;
    ///
    ///     let bufs = [io::IoSlice::new(b"hello "), io::IoSlice::new(b"world")];
    ///
    ///     loop {
    ///         // 等待 pipe 变为可写
    ///         server.writable().await?;
    ///
    ///         // 尝试写入数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match server.try_write_vectored(&bufs) {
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
    pub fn try_write_vectored(&self, buf: &[io::IoSlice<'_>]) -> io::Result<usize> {
        self.io
            .registration()
            .try_io(Interest::WRITABLE, || (&*self.io).write_vectored(buf))
    }

    /// 使用调用方提供的 I/O 操作尝试读写 pipe。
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
    /// 闭包不应调用 Tokio `NamedPipeServer` 上定义的 I/O 方法来执行操作，因为这些方法也会操作
    /// readiness 标志，可能与外层 `try_io` 互相干扰。
    ///
    /// 本方法不适合与组合 `Interest` 一起使用。闭包应只执行一种 I/O 操作，因此不应依赖多个
    /// ready 状态；如果传入组合 interest，本方法可能 panic 或永久等待。
    ///
    /// 通常会先通过 [`readable()`]、[`writable()`] 或 [`ready()`] 等待 readiness，再使用本函数。
    ///
    /// [`readable()`]: NamedPipeServer::readable()
    /// [`writable()`]: NamedPipeServer::writable()
    /// [`ready()`]: NamedPipeServer::ready()
    pub fn try_io<R>(
        &self,
        interest: Interest,
        f: impl FnOnce() -> io::Result<R>,
    ) -> io::Result<R> {
        self.io.registration().try_io(interest, f)
    }

    /// 使用调用方提供的 I/O 操作异步读写 pipe。
    ///
    /// 本方法会等待 pipe 就绪；就绪后调用传入闭包。闭包应手动执行相应的系统调用。如果操作因为
    /// pipe 实际并未就绪而失败，闭包应返回 `WouldBlock`；Tokio 随后会清除 readiness 标志并
    /// 重新等待。这个过程会重复，直到闭包返回 `Ok` 或 `WouldBlock` 以外的错误。
    ///
    /// 闭包只有在已经执行 I/O 操作且该操作因 pipe 未就绪失败时，才应返回 `WouldBlock`。
    /// 在其它情况下返回 `WouldBlock` 会错误清除 readiness 标志，导致 pipe 行为异常。
    ///
    /// 闭包不应调用 Tokio `NamedPipeServer` 上定义的 I/O 方法来执行操作，因为这些方法也会操作
    /// readiness 标志，可能与外层 `async_io` 互相干扰。
    ///
    /// 本方法不适合与组合 `Interest` 一起使用。闭包应只执行一种 I/O 操作，因此不应依赖多个
    /// ready 状态；如果传入组合 interest，本方法可能 panic 或永久等待。
    pub async fn async_io<R>(
        &self,
        interest: Interest,
        f: impl FnMut() -> io::Result<R>,
    ) -> io::Result<R> {
        self.io.registration().async_io(interest, f).await
    }
}

impl AsyncRead for NamedPipeServer {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        unsafe { self.io.poll_read(cx, buf) }
    }
}

impl AsyncWrite for NamedPipeServer {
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

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}

impl AsRawHandle for NamedPipeServer {
    fn as_raw_handle(&self) -> RawHandle {
        self.io.as_raw_handle()
    }
}

impl AsHandle for NamedPipeServer {
    fn as_handle(&self) -> BorrowedHandle<'_> {
        unsafe { BorrowedHandle::borrow_raw(self.as_raw_handle()) }
    }
}

/// [Windows named pipe] 客户端。
///
/// 使用 [`ClientOptions::open`] 构造。
///
/// 正确连接客户端涉及几个步骤。通过 [`ClientOptions::open`] 连接时，错误可能表示两种情况之一：
///
/// * [`std::io::ErrorKind::NotFound`] - 没有可用服务端。
/// * [`ERROR_PIPE_BUSY`] - 有可用服务端，但它正忙。等待一会儿再重试。
///
/// 正确实现的客户端通常如下：
///
/// ```no_run
/// use std::time::Duration;
/// use tokio::net::windows::named_pipe::ClientOptions;
/// use tokio::time;
/// use windows_sys::Win32::Foundation::ERROR_PIPE_BUSY;
///
/// const PIPE_NAME: &str = r"\\.\pipe\named-pipe-idiomatic-client";
///
/// # #[tokio::main] async fn main() -> std::io::Result<()> {
/// let client = loop {
///     match ClientOptions::new().open(PIPE_NAME) {
///         Ok(client) => break client,
///         Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => (),
///         Err(e) => return Err(e),
///     }
///
///     time::sleep(Duration::from_millis(50)).await;
/// };
///
/// /* 使用已连接的客户端 */
/// # Ok(()) }
/// ```
///
/// [`ERROR_PIPE_BUSY`]: https://docs.rs/windows-sys/latest/windows_sys/Win32/Foundation/constant.ERROR_PIPE_BUSY.html
/// [Windows named pipe]: https://docs.microsoft.com/en-us/windows/win32/ipc/named-pipes
#[derive(Debug)]
pub struct NamedPipeClient {
    io: PollEvented<mio_windows::NamedPipe>,
}

impl NamedPipeClient {
    /// 从指定原始句柄构造新的 named pipe 客户端。
    ///
    /// 本函数会消耗给定句柄的所有权，并把关闭句柄的责任转交给返回对象。
    ///
    /// 本函数也是 unsafe 的，因为当前返回的原语约定自身是所包装文件描述符的唯一所有者。使用本函数
    /// 可能意外违反该约定，从而让依赖该约定的代码出现内存安全问题。
    ///
    /// # 错误
    ///
    /// 如果在 [Tokio Runtime] 之外调用，或在未 [enabled I/O] 的 runtime 中调用，或发生任何 OS 特定
    /// I/O 错误，本函数会返回错误。
    ///
    /// [Tokio Runtime]: crate::runtime::Runtime
    /// [enabled I/O]: crate::runtime::Builder::enable_io
    pub unsafe fn from_raw_handle(handle: RawHandle) -> io::Result<Self> {
        let named_pipe = unsafe { mio_windows::NamedPipe::from_raw_handle(handle) };

        Ok(Self {
            io: PollEvented::new(named_pipe)?,
        })
    }

    /// 获取该客户端关联的 named pipe 信息。
    ///
    /// ```no_run
    /// use tokio::net::windows::named_pipe::{ClientOptions, PipeEnd, PipeMode};
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-client-info";
    ///
    /// # #[tokio::main] async fn main() -> std::io::Result<()> {
    /// let client = ClientOptions::new()
    ///     .open(PIPE_NAME)?;
    ///
    /// let client_info = client.info()?;
    ///
    /// assert_eq!(client_info.end, PipeEnd::Client);
    /// assert_eq!(client_info.mode, PipeMode::Message);
    /// assert_eq!(client_info.max_instances, 5);
    /// # Ok(()) }
    /// ```
    pub fn info(&self) -> io::Result<PipeInfo> {
        // 安全性：这里确保了 named pipe 的生命周期。
        unsafe { named_pipe_info(self.io.as_raw_handle()) }
    }

    /// 等待任意请求的 readiness 状态。
    ///
    /// 本函数通常与 `try_read()` 或 `try_write()` 搭配使用。它可以在不拆分 pipe 的情况下，
    /// 在同一个任务中并发地对同一个 pipe 执行读写。
    ///
    /// 本函数可能在 pipe 尚未就绪时完成。这是假阳性，尝试操作会返回
    /// `io::ErrorKind::WouldBlock`。本函数也可能返回空的 [`Ready`] 集合，因此调用方应始终检查
    /// 返回值；如果请求的状态没有设置，可能需要再次等待。
    ///
    /// # 示例
    ///
    /// 在不拆分 pipe 的情况下，在同一个任务中并发读写。
    ///
    /// ```no_run
    /// use tokio::io::Interest;
    /// use tokio::net::windows::named_pipe;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-client-ready";
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let client = named_pipe::ClientOptions::new().open(PIPE_NAME)?;
    ///
    ///     loop {
    ///         let ready = client.ready(Interest::READABLE | Interest::WRITABLE).await?;
    ///
    ///         if ready.is_readable() {
    ///             let mut data = vec![0; 1024];
    ///             // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///             match client.try_read(&mut data) {
    ///                 Ok(n) => {
    ///                     println!("read {} bytes", n);
    ///                 }
    ///                 Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                     continue;
    ///                 }
    ///                 Err(e) => {
    ///                     return Err(e.into());
    ///                 }
    ///             }
    ///         }
    ///
    ///         if ready.is_writable() {
    ///             // 尝试写入数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///             match client.try_write(b"hello world") {
    ///                 Ok(n) => {
    ///                     println!("write {} bytes", n);
    ///                 }
    ///                 Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                     continue;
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

    /// 等待 pipe 变为可读。
    ///
    /// 本函数等价于 `ready(Interest::READABLE)`，通常与 `try_read()` 搭配使用。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::windows::named_pipe;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-client-readable";
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let client = named_pipe::ClientOptions::new().open(PIPE_NAME)?;
    ///
    ///     let mut msg = vec![0; 1024];
    ///
    ///     loop {
    ///         // 等待 pipe 变为可读
    ///         client.readable().await?;
    ///
    ///         // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match client.try_read(&mut msg) {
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
    /// `Waker` 会被安排唤醒。（不过，`poll_write_ready` 会保留第二个独立 waker。）
    ///
    /// 本函数适用于无法通过 [`readable`] 创建并固定 future 的场景。只要可行，应优先使用
    /// [`readable`]，因为它支持同时从多个任务轮询。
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
    ///
    /// [`readable`]: method@Self::readable
    pub fn poll_read_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io.registration().poll_read_ready(cx).map_ok(|_| ())
    }

    /// 尝试把 pipe 中的数据读入提供的缓冲区，并返回读取字节数。
    ///
    /// 接收 pipe 中所有待处理数据，但不等待新数据到达。成功时返回读取的字节数。由于 `try_read()`
    /// 是非阻塞的，缓冲区不必保存进异步任务状态，可以完全位于栈上。
    ///
    /// 本函数通常与 [`readable()`] 或 [`ready()`] 搭配使用。
    ///
    /// [`readable()`]: NamedPipeClient::readable()
    /// [`ready()`]: NamedPipeClient::ready()
    ///
    /// # 返回值
    ///
    /// 如果成功读取数据，返回 `Ok(n)`，其中 `n` 是读取的字节数。如果 `n` 为 `0`，可能表示两种情况之一：
    ///
    /// 1. pipe 的读取半部已关闭，不会再产出数据。
    /// 2. 指定缓冲区长度为 0 字节。
    ///
    /// 如果 pipe 尚未准备好读取数据，返回 `Err(io::ErrorKind::WouldBlock)`。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::windows::named_pipe;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-client-try-read";
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let client = named_pipe::ClientOptions::new().open(PIPE_NAME)?;
    ///
    ///     loop {
    ///         // 等待 pipe 变为可读
    ///         client.readable().await?;
    ///
    ///         // 在 `await` 之后创建缓冲区，避免它被保存进异步任务状态。
    ///         let mut buf = [0; 4096];
    ///
    ///         // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match client.try_read(&mut buf) {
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
    pub fn try_read(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.io
            .registration()
            .try_io(Interest::READABLE, || (&*self.io).read(buf))
    }

    /// 尝试把 pipe 中的数据读入提供的多个缓冲区，并返回读取字节数。
    ///
    /// 数据会按顺序拷贝并填充每个缓冲区，最后写入的缓冲区可能只被部分填充。本方法的行为等价于把
    /// 缓冲区拼接后单次调用 [`try_read()`]。
    ///
    /// 接收 pipe 中所有待处理数据，但不等待新数据到达。成功时返回读取的字节数。由于
    /// `try_read_vectored()` 是非阻塞的，缓冲区不必保存进异步任务状态，可以完全位于栈上。
    ///
    /// 本函数通常与 [`readable()`] 或 [`ready()`] 搭配使用。
    ///
    /// [`try_read()`]: NamedPipeClient::try_read()
    /// [`readable()`]: NamedPipeClient::readable()
    /// [`ready()`]: NamedPipeClient::ready()
    ///
    /// # 返回值
    ///
    /// 如果成功读取数据，返回 `Ok(n)`，其中 `n` 是读取的字节数。`Ok(0)` 表示 pipe 的读取半部已关闭，
    /// 不会再产出数据。如果 pipe 尚未准备好读取数据，返回 `Err(io::ErrorKind::WouldBlock)`。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::windows::named_pipe;
    /// use std::error::Error;
    /// use std::io::{self, IoSliceMut};
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-client-try-read-vectored";
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let client = named_pipe::ClientOptions::new().open(PIPE_NAME)?;
    ///
    ///     loop {
    ///         // 等待 pipe 变为可读
    ///         client.readable().await?;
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
    ///         match client.try_read_vectored(&mut bufs) {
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
    pub fn try_read_vectored(&self, bufs: &mut [io::IoSliceMut<'_>]) -> io::Result<usize> {
        self.io
            .registration()
            .try_io(Interest::READABLE, || (&*self.io).read_vectored(bufs))
    }

    cfg_io_util! {
        /// 尝试把数据读入提供的缓冲区，推进内部游标，并返回读取字节数。
        ///
        /// 接收 pipe 中所有待处理数据，但不等待新数据到达。成功时返回读取的字节数。由于
        /// `try_read_buf()` 是非阻塞的，缓冲区不必保存进异步任务状态，可以完全位于栈上。
        ///
        /// 本函数通常与 [`readable()`] 或 [`ready()`] 搭配使用。
        ///
        /// [`readable()`]: NamedPipeClient::readable()
        /// [`ready()`]: NamedPipeClient::ready()
        ///
        /// # 返回值
        ///
        /// 如果成功读取数据，返回 `Ok(n)`，其中 `n` 是读取的字节数。`Ok(0)` 表示 pipe 的读取半部已关闭，
        /// 不会再产出数据。如果 pipe 尚未准备好读取数据，返回 `Err(io::ErrorKind::WouldBlock)`。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::net::windows::named_pipe;
        /// use std::error::Error;
        /// use std::io;
        ///
        /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-client-readable";
        ///
        /// #[tokio::main]
        /// async fn main() -> Result<(), Box<dyn Error>> {
        ///     let client = named_pipe::ClientOptions::new().open(PIPE_NAME)?;
        ///
        ///     loop {
        ///         // 等待 pipe 变为可读
        ///         client.readable().await?;
        ///
        ///         let mut buf = Vec::with_capacity(4096);
        ///
        ///         // 尝试读取数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
        ///         match client.try_read_buf(&mut buf) {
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

                // 安全性：`NamedPipeClient::read` 成功返回的 `n` 表示内核已经初始化了前 `n` 个字节。
                let n = (&*self.io).read(dst)?;

                unsafe {
                    buf.advance_mut(n);
                }

                Ok(n)
            })
        }
    }

    /// 等待 pipe 变为可写。
    ///
    /// 本函数等价于 `ready(Interest::WRITABLE)`，通常与 `try_write()` 搭配使用。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::windows::named_pipe;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-client-writable";
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let client = named_pipe::ClientOptions::new().open(PIPE_NAME)?;
    ///
    ///     loop {
    ///         // 等待 pipe 变为可写
    ///         client.writable().await?;
    ///
    ///         // 尝试写入数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match client.try_write(b"hello world") {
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
    /// `Waker` 会被安排唤醒。（不过，`poll_read_ready` 会保留第二个独立 waker。）
    ///
    /// 本函数适用于无法通过 [`writable`] 创建并固定 future 的场景。只要可行，应优先使用
    /// [`writable`]，因为它支持同时从多个任务轮询。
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
    ///
    /// [`writable`]: method@Self::writable
    pub fn poll_write_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io.registration().poll_write_ready(cx).map_ok(|_| ())
    }

    /// 尝试向 pipe 写入一个缓冲区，并返回写入字节数。
    ///
    /// 本函数会尝试写入 `buf` 的全部内容，但可能只写入缓冲区的一部分。
    ///
    /// 本函数通常与 `writable()` 搭配使用。
    ///
    /// # 返回值
    ///
    /// 如果成功写入数据，返回 `Ok(n)`，其中 `n` 是写入的字节数。如果 pipe 尚未准备好写入数据，
    /// 返回 `Err(io::ErrorKind::WouldBlock)`。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::windows::named_pipe;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-client-try-write";
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let client = named_pipe::ClientOptions::new().open(PIPE_NAME)?;
    ///
    ///     loop {
    ///         // 等待 pipe 变为可写
    ///         client.writable().await?;
    ///
    ///         // 尝试写入数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match client.try_write(b"hello world") {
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
    pub fn try_write(&self, buf: &[u8]) -> io::Result<usize> {
        self.io
            .registration()
            .try_io(Interest::WRITABLE, || (&*self.io).write(buf))
    }

    /// 尝试向 pipe 写入多个缓冲区，并返回写入字节数。
    ///
    /// 数据会按顺序从每个缓冲区写入，最后读取的缓冲区可能只被部分消耗。本方法的行为等价于把缓冲区
    /// 拼接后单次调用 [`try_write()`]。
    ///
    /// 本函数通常与 `writable()` 搭配使用。
    ///
    /// [`try_write()`]: NamedPipeClient::try_write()
    ///
    /// # 返回值
    ///
    /// 如果成功写入数据，返回 `Ok(n)`，其中 `n` 是写入的字节数。如果 pipe 尚未准备好写入数据，
    /// 返回 `Err(io::ErrorKind::WouldBlock)`。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::net::windows::named_pipe;
    /// use std::error::Error;
    /// use std::io;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-client-try-write-vectored";
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let client = named_pipe::ClientOptions::new().open(PIPE_NAME)?;
    ///
    ///     let bufs = [io::IoSlice::new(b"hello "), io::IoSlice::new(b"world")];
    ///
    ///     loop {
    ///         // 等待 pipe 变为可写
    ///         client.writable().await?;
    ///
    ///         // 尝试写入数据；即使收到 readiness，假阳性仍可能导致 `WouldBlock`。
    ///         match client.try_write_vectored(&bufs) {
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
    pub fn try_write_vectored(&self, buf: &[io::IoSlice<'_>]) -> io::Result<usize> {
        self.io
            .registration()
            .try_io(Interest::WRITABLE, || (&*self.io).write_vectored(buf))
    }

    /// 使用调用方提供的 I/O 操作尝试读写 pipe。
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
    /// 闭包不应调用 Tokio `NamedPipeClient` 上定义的 I/O 方法来执行操作，因为这些方法也会操作
    /// readiness 标志，可能与外层 `try_io` 互相干扰。
    ///
    /// 本方法不适合与组合 `Interest` 一起使用。闭包应只执行一种 I/O 操作，因此不应依赖多个
    /// ready 状态；如果传入组合 interest，本方法可能 panic 或永久等待。
    ///
    /// 通常会先通过 [`readable()`]、[`writable()`] 或 [`ready()`] 等待 readiness，再使用本函数。
    ///
    /// [`readable()`]: NamedPipeClient::readable()
    /// [`writable()`]: NamedPipeClient::writable()
    /// [`ready()`]: NamedPipeClient::ready()
    pub fn try_io<R>(
        &self,
        interest: Interest,
        f: impl FnOnce() -> io::Result<R>,
    ) -> io::Result<R> {
        self.io.registration().try_io(interest, f)
    }

    /// 使用调用方提供的 I/O 操作异步读写 pipe。
    ///
    /// 本方法会等待 pipe 就绪；就绪后调用传入闭包。闭包应手动执行相应的系统调用。如果操作因为
    /// pipe 实际并未就绪而失败，闭包应返回 `WouldBlock`；Tokio 随后会清除 readiness 标志并
    /// 重新等待。这个过程会重复，直到闭包返回 `Ok` 或 `WouldBlock` 以外的错误。
    ///
    /// 闭包只有在已经执行 I/O 操作且该操作因 pipe 未就绪失败时，才应返回 `WouldBlock`。
    /// 在其它情况下返回 `WouldBlock` 会错误清除 readiness 标志，导致 pipe 行为异常。
    ///
    /// 闭包不应调用 Tokio `NamedPipeClient` 上定义的 I/O 方法来执行操作，因为这些方法也会操作
    /// readiness 标志，可能与外层 `async_io` 互相干扰。
    ///
    /// 本方法不适合与组合 `Interest` 一起使用。闭包应只执行一种 I/O 操作，因此不应依赖多个
    /// ready 状态；如果传入组合 interest，本方法可能 panic 或永久等待。
    pub async fn async_io<R>(
        &self,
        interest: Interest,
        f: impl FnMut() -> io::Result<R>,
    ) -> io::Result<R> {
        self.io.registration().async_io(interest, f).await
    }
}

impl AsyncRead for NamedPipeClient {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        unsafe { self.io.poll_read(cx, buf) }
    }
}

impl AsyncWrite for NamedPipeClient {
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

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}

impl AsRawHandle for NamedPipeClient {
    fn as_raw_handle(&self) -> RawHandle {
        self.io.as_raw_handle()
    }
}

impl AsHandle for NamedPipeClient {
    fn as_handle(&self) -> BorrowedHandle<'_> {
        unsafe { BorrowedHandle::borrow_raw(self.as_raw_handle()) }
    }
}

/// 用于通过 named pipe 专用选项构造 named pipe 的构造器。服务端如果要修改 pipe 相关选项，
/// 需要使用该构造器。
///
/// See [`ServerOptions::create`].
#[derive(Debug, Clone)]
pub struct ServerOptions {
    // dwOpenMode
    access_inbound: bool,
    access_outbound: bool,
    first_pipe_instance: bool,
    write_dac: bool,
    write_owner: bool,
    access_system_security: bool,
    // dwPipeMode
    pipe_mode: PipeMode,
    reject_remote_clients: bool,
    // other options
    max_instances: u32,
    out_buffer_size: u32,
    in_buffer_size: u32,
    default_timeout: u32,
}

impl ServerOptions {
    /// 使用默认设置创建新的 named pipe 构造器。
    ///
    /// ```
    /// use tokio::net::windows::named_pipe::ServerOptions;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-new";
    ///
    /// # #[tokio::main] async fn main() -> std::io::Result<()> {
    /// let server = ServerOptions::new().create(PIPE_NAME)?;
    /// # Ok(()) }
    /// ```
    pub fn new() -> ServerOptions {
        ServerOptions {
            access_inbound: true,
            access_outbound: true,
            first_pipe_instance: false,
            write_dac: false,
            write_owner: false,
            access_system_security: false,
            pipe_mode: PipeMode::Byte,
            reject_remote_clients: true,
            max_instances: windows_sys::PIPE_UNLIMITED_INSTANCES,
            out_buffer_size: 65536,
            in_buffer_size: 65536,
            default_timeout: 0,
        }
    }

    /// pipe 模式。
    ///
    /// 默认 pipe 模式为 [`PipeMode::Byte`]。每种模式的含义见 [`PipeMode`] 文档。
    ///
    /// 这对应在 [`dwPipeMode`] 中指定 `PIPE_TYPE_` 和 `PIPE_READMODE_`。
    ///
    /// [`dwPipeMode`]: https://docs.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-createnamedpipea
    pub fn pipe_mode(&mut self, pipe_mode: PipeMode) -> &mut Self {
        self.pipe_mode = pipe_mode;
        self
    }

    /// pipe 中的数据流只从客户端流向服务端。
    ///
    /// 这对应设置 [`PIPE_ACCESS_INBOUND`]。
    ///
    /// [`PIPE_ACCESS_INBOUND`]: https://docs.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-createnamedpipea#pipe_access_inbound
    ///
    /// # 错误
    ///
    /// 服务端通过拒绝入站访问来阻止连接，客户端尝试创建连接时会以
    /// [`std::io::ErrorKind::PermissionDenied`] 报错。
    ///
    /// ```
    /// use std::io;
    /// use tokio::net::windows::named_pipe::{ClientOptions, ServerOptions};
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-access-inbound-err1";
    ///
    /// # #[tokio::main] async fn main() -> io::Result<()> {
    /// let _server = ServerOptions::new()
    ///     .access_inbound(false)
    ///     .create(PIPE_NAME)?;
    ///
    /// let e = ClientOptions::new()
    ///     .open(PIPE_NAME)
    ///     .unwrap_err();
    ///
    /// assert_eq!(e.kind(), io::ErrorKind::PermissionDenied);
    /// # Ok(()) }
    /// ```
    ///
    /// 禁用写入后，客户端仍可连接，但尝试写入时会以 [`std::io::ErrorKind::PermissionDenied`] 报错。
    ///
    /// ```
    /// use std::io;
    /// use tokio::io::AsyncWriteExt;
    /// use tokio::net::windows::named_pipe::{ClientOptions, ServerOptions};
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-access-inbound-err2";
    ///
    /// # #[tokio::main] async fn main() -> io::Result<()> {
    /// let server = ServerOptions::new()
    ///     .access_inbound(false)
    ///     .create(PIPE_NAME)?;
    ///
    /// let mut client = ClientOptions::new()
    ///     .write(false)
    ///     .open(PIPE_NAME)?;
    ///
    /// server.connect().await?;
    ///
    /// let e = client.write(b"ping").await.unwrap_err();
    /// assert_eq!(e.kind(), io::ErrorKind::PermissionDenied);
    /// # Ok(()) }
    /// ```
    ///
    /// # 示例
    ///
    /// 只支持服务端到客户端通信的单向 named pipe。
    ///
    /// ```
    /// use std::io;
    /// use tokio::io::{AsyncReadExt, AsyncWriteExt};
    /// use tokio::net::windows::named_pipe::{ClientOptions, ServerOptions};
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-access-inbound";
    ///
    /// # #[tokio::main] async fn main() -> io::Result<()> {
    /// let mut server = ServerOptions::new()
    ///     .access_inbound(false)
    ///     .create(PIPE_NAME)?;
    ///
    /// let mut client = ClientOptions::new()
    ///     .write(false)
    ///     .open(PIPE_NAME)?;
    ///
    /// server.connect().await?;
    ///
    /// let write = server.write_all(b"ping");
    ///
    /// let mut buf = [0u8; 4];
    /// let read = client.read_exact(&mut buf);
    ///
    /// let ((), read) = tokio::try_join!(write, read)?;
    ///
    /// assert_eq!(read, 4);
    /// assert_eq!(&buf[..], b"ping");
    /// # Ok(()) }
    /// ```
    pub fn access_inbound(&mut self, allowed: bool) -> &mut Self {
        self.access_inbound = allowed;
        self
    }

    /// pipe 中的数据流只从服务端流向客户端。
    ///
    /// 这对应设置 [`PIPE_ACCESS_OUTBOUND`]。
    ///
    /// [`PIPE_ACCESS_OUTBOUND`]: https://docs.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-createnamedpipea#pipe_access_outbound
    ///
    /// # 错误
    ///
    /// 服务端通过拒绝出站访问来阻止连接，客户端尝试创建连接时会以
    /// [`std::io::ErrorKind::PermissionDenied`] 报错。
    ///
    /// ```
    /// use std::io;
    /// use tokio::net::windows::named_pipe::{ClientOptions, ServerOptions};
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-access-outbound-err1";
    ///
    /// # #[tokio::main] async fn main() -> io::Result<()> {
    /// let server = ServerOptions::new()
    ///     .access_outbound(false)
    ///     .create(PIPE_NAME)?;
    ///
    /// let e = ClientOptions::new()
    ///     .open(PIPE_NAME)
    ///     .unwrap_err();
    ///
    /// assert_eq!(e.kind(), io::ErrorKind::PermissionDenied);
    /// # Ok(()) }
    /// ```
    ///
    /// 禁用读取后，客户端仍可连接，但尝试读取时会以 [`std::io::ErrorKind::PermissionDenied`] 报错。
    ///
    /// ```
    /// use std::io;
    /// use tokio::io::AsyncReadExt;
    /// use tokio::net::windows::named_pipe::{ClientOptions, ServerOptions};
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-access-outbound-err2";
    ///
    /// # #[tokio::main] async fn main() -> io::Result<()> {
    /// let server = ServerOptions::new()
    ///     .access_outbound(false)
    ///     .create(PIPE_NAME)?;
    ///
    /// let mut client = ClientOptions::new()
    ///     .read(false)
    ///     .open(PIPE_NAME)?;
    ///
    /// server.connect().await?;
    ///
    /// let mut buf = [0u8; 4];
    /// let e = client.read(&mut buf).await.unwrap_err();
    /// assert_eq!(e.kind(), io::ErrorKind::PermissionDenied);
    /// # Ok(()) }
    /// ```
    ///
    /// # 示例
    ///
    /// 只支持客户端到服务端通信的单向 named pipe。
    ///
    /// ```
    /// use tokio::io::{AsyncReadExt, AsyncWriteExt};
    /// use tokio::net::windows::named_pipe::{ClientOptions, ServerOptions};
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-access-outbound";
    ///
    /// # #[tokio::main] async fn main() -> std::io::Result<()> {
    /// let mut server = ServerOptions::new()
    ///     .access_outbound(false)
    ///     .create(PIPE_NAME)?;
    ///
    /// let mut client = ClientOptions::new()
    ///     .read(false)
    ///     .open(PIPE_NAME)?;
    ///
    /// server.connect().await?;
    ///
    /// let write = client.write_all(b"ping");
    ///
    /// let mut buf = [0u8; 4];
    /// let read = server.read_exact(&mut buf);
    ///
    /// let ((), read) = tokio::try_join!(write, read)?;
    ///
    /// println!("done reading and writing");
    ///
    /// assert_eq!(read, 4);
    /// assert_eq!(&buf[..], b"ping");
    /// # Ok(()) }
    /// ```
    pub fn access_outbound(&mut self, allowed: bool) -> &mut Self {
        self.access_outbound = allowed;
        self
    }

    /// 如果设置该标志后尝试创建同一 pipe 的多个实例，第一个服务端实例会创建成功，但后续实例都会以
    /// [`std::io::ErrorKind::PermissionDenied`] 失败。
    ///
    /// 该选项用于希望确保自身是指定 named pipe 上唯一监听客户端的进程的服务端。实现方式是在进程中创建
    /// 第一个服务端实例时启用该选项。
    ///
    /// 这对应设置 [`FILE_FLAG_FIRST_PIPE_INSTANCE`]。
    ///
    /// # 错误
    ///
    /// 如果设置该选项，且指定 named pipe 已存在多个服务端实例，则调用 [`create`] 会以
    /// [`std::io::ErrorKind::PermissionDenied`] 失败。
    ///
    /// ```
    /// use std::io;
    /// use tokio::net::windows::named_pipe::ServerOptions;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-first-instance-error";
    ///
    /// # #[tokio::main] async fn main() -> io::Result<()> {
    /// let server1 = ServerOptions::new()
    ///     .first_pipe_instance(true)
    ///     .create(PIPE_NAME)?;
    ///
    /// // 第二个服务端会出错，因为它不是第一个实例。
    /// let e = ServerOptions::new()
    ///     .first_pipe_instance(true)
    ///     .create(PIPE_NAME)
    ///     .unwrap_err();
    ///
    /// assert_eq!(e.kind(), io::ErrorKind::PermissionDenied);
    /// # Ok(()) }
    /// ```
    ///
    /// # 示例
    ///
    /// ```
    /// use std::io;
    /// use tokio::net::windows::named_pipe::ServerOptions;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-first-instance";
    ///
    /// # #[tokio::main] async fn main() -> io::Result<()> {
    /// let mut builder = ServerOptions::new();
    /// builder.first_pipe_instance(true);
    ///
    /// let server = builder.create(PIPE_NAME)?;
    /// let e = builder.create(PIPE_NAME).unwrap_err();
    /// assert_eq!(e.kind(), io::ErrorKind::PermissionDenied);
    /// drop(server);
    ///
    /// // 可以成功：因为已经关闭了另一个实例。
    /// let _server2 = builder.create(PIPE_NAME)?;
    /// # Ok(()) }
    /// ```
    ///
    /// [`create`]: ServerOptions::create
    /// [`FILE_FLAG_FIRST_PIPE_INSTANCE`]: https://docs.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-createnamedpipea#pipe_first_pipe_instance
    pub fn first_pipe_instance(&mut self, first: bool) -> &mut Self {
        self.first_pipe_instance = first;
        self
    }

    /// Requests permission to modify the pipe's discretionary access control list.
    ///
    /// 这对应在 dwOpenMode 中设置 [`WRITE_DAC`]。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::{io, os::windows::prelude::AsRawHandle, ptr};
    ///
    /// use tokio::net::windows::named_pipe::ServerOptions;
    /// use windows_sys::{
    ///     Win32::Foundation::ERROR_SUCCESS,
    ///     Win32::Security::DACL_SECURITY_INFORMATION,
    ///     Win32::Security::Authorization::{SetSecurityInfo, SE_KERNEL_OBJECT},
    /// };
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\write_dac_pipe";
    ///
    /// # #[tokio::main] async fn main() -> io::Result<()> {
    /// let mut pipe_template = ServerOptions::new();
    /// pipe_template.write_dac(true);
    /// let pipe = pipe_template.create(PIPE_NAME)?;
    ///
    /// unsafe {
    ///     assert_eq!(
    ///         ERROR_SUCCESS,
    ///         SetSecurityInfo(
    ///             pipe.as_raw_handle() as _,
    ///             SE_KERNEL_OBJECT,
    ///             DACL_SECURITY_INFORMATION,
    ///             ptr::null_mut(),
    ///             ptr::null_mut(),
    ///             ptr::null_mut(),
    ///             ptr::null_mut(),
    ///         )
    ///     );
    /// }
    ///
    /// # Ok(()) }
    /// ```
    ///
    /// ```
    /// use std::{io, os::windows::prelude::AsRawHandle, ptr};
    ///
    /// use tokio::net::windows::named_pipe::ServerOptions;
    /// use windows_sys::{
    ///     Win32::Foundation::ERROR_ACCESS_DENIED,
    ///     Win32::Security::DACL_SECURITY_INFORMATION,
    ///     Win32::Security::Authorization::{SetSecurityInfo, SE_KERNEL_OBJECT},
    /// };
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\write_dac_pipe_fail";
    ///
    /// # #[tokio::main] async fn main() -> io::Result<()> {
    /// let mut pipe_template = ServerOptions::new();
    /// pipe_template.write_dac(false);
    /// let pipe = pipe_template.create(PIPE_NAME)?;
    ///
    /// unsafe {
    ///     assert_eq!(
    ///         ERROR_ACCESS_DENIED,
    ///         SetSecurityInfo(
    ///             pipe.as_raw_handle() as _,
    ///             SE_KERNEL_OBJECT,
    ///             DACL_SECURITY_INFORMATION,
    ///             ptr::null_mut(),
    ///             ptr::null_mut(),
    ///             ptr::null_mut(),
    ///             ptr::null_mut(),
    ///         )
    ///     );
    /// }
    ///
    /// # Ok(()) }
    /// ```
    ///
    /// [`WRITE_DAC`]: https://docs.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-createnamedpipea
    pub fn write_dac(&mut self, requested: bool) -> &mut Self {
        self.write_dac = requested;
        self
    }

    /// Requests permission to modify the pipe's owner.
    ///
    /// 这对应在 dwOpenMode 中设置 [`WRITE_OWNER`]。
    ///
    /// [`WRITE_OWNER`]: https://docs.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-createnamedpipea
    pub fn write_owner(&mut self, requested: bool) -> &mut Self {
        self.write_owner = requested;
        self
    }

    /// Requests permission to modify the pipe's system access control list.
    ///
    /// 这对应在 dwOpenMode 中设置 [`ACCESS_SYSTEM_SECURITY`]。
    ///
    /// [`ACCESS_SYSTEM_SECURITY`]: https://docs.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-createnamedpipea
    pub fn access_system_security(&mut self, requested: bool) -> &mut Self {
        self.access_system_security = requested;
        self
    }

    /// 指示该服务端是否可以接受远程客户端。默认禁用远程客户端。
    ///
    /// 这对应设置 [`PIPE_REJECT_REMOTE_CLIENTS`]。
    ///
    /// [`PIPE_REJECT_REMOTE_CLIENTS`]: https://docs.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-createnamedpipea#pipe_reject_remote_clients
    pub fn reject_remote_clients(&mut self, reject: bool) -> &mut Self {
        self.reject_remote_clients = reject;
        self
    }

    /// 该 pipe 可创建的最大实例数。pipe 的第一个实例可以指定该值；pipe 的其它实例必须指定相同数值。
    /// 可接受范围是 1 到 254。默认值为不限制。
    ///
    /// 这对应指定 [`nMaxInstances`]。
    ///
    /// [`nMaxInstances`]: https://docs.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-createnamedpipea
    ///
    /// # 错误
    ///
    /// 所有服务端都必须使用相同的 `max_instances` 数值。任何尝试使用不匹配数值构建的额外服务端都可能报错。
    ///
    /// ```
    /// use std::io;
    /// use tokio::net::windows::named_pipe::{ServerOptions, ClientOptions};
    /// use windows_sys::Win32::Foundation::ERROR_PIPE_BUSY;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-max-instances";
    ///
    /// # #[tokio::main] async fn main() -> io::Result<()> {
    /// let mut server = ServerOptions::new();
    /// server.max_instances(2);
    ///
    /// let s1 = server.create(PIPE_NAME)?;
    /// let c1 = ClientOptions::new().open(PIPE_NAME);
    ///
    /// let s2 = server.create(PIPE_NAME)?;
    /// let c2 = ClientOptions::new().open(PIPE_NAME);
    ///
    /// // 服务端过多！
    /// let e = server.create(PIPE_NAME).unwrap_err();
    /// assert_eq!(e.raw_os_error(), Some(ERROR_PIPE_BUSY as i32));
    ///
    /// // 即使指定更高数值，服务端仍然过多！
    /// let e = server.max_instances(100).create(PIPE_NAME).unwrap_err();
    /// assert_eq!(e.raw_os_error(), Some(ERROR_PIPE_BUSY as i32));
    /// # Ok(()) }
    /// ```
    ///
    /// # Panic
    ///
    /// 如果指定超过 254 个实例，本函数会 panic。如果不希望设置实例限制，请保持未指定。
    ///
    /// ```should_panic
    /// use tokio::net::windows::named_pipe::ServerOptions;
    ///
    /// # #[tokio::main] async fn main() -> std::io::Result<()> {
    /// let builder = ServerOptions::new().max_instances(255);
    /// # Ok(()) }
    /// ```
    #[track_caller]
    pub fn max_instances(&mut self, instances: usize) -> &mut Self {
        assert!(instances < 255, "cannot specify more than 254 instances");
        self.max_instances = instances as u32;
        self
    }

    /// 为输出缓冲区预留的字节数。
    ///
    /// 这对应指定 [`nOutBufferSize`]。
    ///
    /// [`nOutBufferSize`]: https://docs.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-createnamedpipea
    pub fn out_buffer_size(&mut self, buffer: u32) -> &mut Self {
        self.out_buffer_size = buffer;
        self
    }

    /// 为输入缓冲区预留的字节数。
    ///
    /// 这对应指定 [`nInBufferSize`]。
    ///
    /// [`nInBufferSize`]: https://docs.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-createnamedpipea
    pub fn in_buffer_size(&mut self, buffer: u32) -> &mut Self {
        self.in_buffer_size = buffer;
        self
    }

    /// 创建由 `addr` 标识的 named pipe，供服务端使用。
    ///
    /// 这里使用 [`CreateNamedPipe`] 函数。
    ///
    /// [`CreateNamedPipe`]: https://docs.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-createnamedpipea
    ///
    /// # 错误
    ///
    /// 如果在 [Tokio Runtime] 之外调用，或在未 [enabled I/O] 的 runtime 中调用，或发生任何 OS 特定
    /// I/O 错误，本函数会返回错误。
    ///
    /// [Tokio Runtime]: crate::runtime::Runtime
    /// [enabled I/O]: crate::runtime::Builder::enable_io
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::net::windows::named_pipe::ServerOptions;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-create";
    ///
    /// # #[tokio::main] async fn main() -> std::io::Result<()> {
    /// let server = ServerOptions::new().create(PIPE_NAME)?;
    /// # Ok(()) }
    /// ```
    pub fn create(&self, addr: impl AsRef<OsStr>) -> io::Result<NamedPipeServer> {
        // 安全性：这里使用空指针调用 create_with_security_attributes_raw，从而禁用安全属性。
        unsafe { self.create_with_security_attributes_raw(addr, ptr::null_mut()) }
    }

    /// 创建由 `addr` 标识的 named pipe，供服务端使用。
    ///
    /// 本方法与 [`create`] 相同，但支持提供指向 [`SECURITY_ATTRIBUTES`] 结构体的原始指针；
    /// 该指针会作为 `lpSecurityAttributes` 参数传给 [`CreateFile`]。
    ///
    /// # 错误
    ///
    /// 如果在 [Tokio Runtime] 之外调用，或在未 [enabled I/O] 的 runtime 中调用，或发生任何 OS 特定
    /// I/O 错误，本函数会返回错误。
    ///
    /// [Tokio Runtime]: crate::runtime::Runtime
    /// [enabled I/O]: crate::runtime::Builder::enable_io
    ///
    /// # 安全性
    ///
    /// `attrs` 参数必须为空，或指向 [`SECURITY_ATTRIBUTES`] 结构体的有效实例。如果参数为空，
    /// 行为等同于调用 [`create`] 方法。
    ///
    /// [`create`]: ServerOptions::create
    /// [`CreateFile`]: https://docs.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfilew
    /// [`SECURITY_ATTRIBUTES`]: https://docs.rs/windows-sys/latest/windows_sys/Win32/Security/struct.SECURITY_ATTRIBUTES.html
    pub unsafe fn create_with_security_attributes_raw(
        &self,
        addr: impl AsRef<OsStr>,
        attrs: *mut c_void,
    ) -> io::Result<NamedPipeServer> {
        let addr = encode_addr(addr);

        let pipe_mode = {
            let mut mode = if matches!(self.pipe_mode, PipeMode::Message) {
                windows_sys::PIPE_TYPE_MESSAGE | windows_sys::PIPE_READMODE_MESSAGE
            } else {
                windows_sys::PIPE_TYPE_BYTE | windows_sys::PIPE_READMODE_BYTE
            };
            if self.reject_remote_clients {
                mode |= windows_sys::PIPE_REJECT_REMOTE_CLIENTS;
            } else {
                mode |= windows_sys::PIPE_ACCEPT_REMOTE_CLIENTS;
            }
            mode
        };
        let open_mode = {
            let mut mode = windows_sys::FILE_FLAG_OVERLAPPED;
            if self.access_inbound {
                mode |= windows_sys::PIPE_ACCESS_INBOUND;
            }
            if self.access_outbound {
                mode |= windows_sys::PIPE_ACCESS_OUTBOUND;
            }
            if self.first_pipe_instance {
                mode |= windows_sys::FILE_FLAG_FIRST_PIPE_INSTANCE;
            }
            if self.write_dac {
                mode |= windows_sys::WRITE_DAC;
            }
            if self.write_owner {
                mode |= windows_sys::WRITE_OWNER;
            }
            if self.access_system_security {
                mode |= windows_sys::ACCESS_SYSTEM_SECURITY;
            }
            mode
        };

        let h = unsafe {
            windows_sys::CreateNamedPipeW(
                addr.as_ptr(),
                open_mode,
                pipe_mode,
                self.max_instances,
                self.out_buffer_size,
                self.in_buffer_size,
                self.default_timeout,
                attrs as *mut _,
            )
        };

        if h == windows_sys::INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }

        unsafe { NamedPipeServer::from_raw_handle(h as _) }
    }
}

/// 适合从客户端侧构造和操作 named pipe 的构造器。
///
/// See [`ClientOptions::open`].
#[derive(Debug, Clone)]
pub struct ClientOptions {
    generic_read: bool,
    generic_write: bool,
    security_qos_flags: u32,
    pipe_mode: PipeMode,
}

impl ClientOptions {
    /// 使用默认设置创建新的 named pipe 构造器。
    ///
    /// ```
    /// use tokio::net::windows::named_pipe::{ServerOptions, ClientOptions};
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\tokio-named-pipe-client-new";
    ///
    /// # #[tokio::main] async fn main() -> std::io::Result<()> {
    /// // 必须先创建服务端，客户端创建才会成功。
    /// let server = ServerOptions::new().create(PIPE_NAME)?;
    /// let client = ClientOptions::new().open(PIPE_NAME)?;
    /// # Ok(()) }
    /// ```
    pub fn new() -> Self {
        Self {
            generic_read: true,
            generic_write: true,
            security_qos_flags: windows_sys::SECURITY_IDENTIFICATION
                | windows_sys::SECURITY_SQOS_PRESENT,
            pipe_mode: PipeMode::Byte,
        }
    }

    /// 客户端是否支持读取数据。默认启用。
    ///
    /// 这对应在调用 [`CreateFile`] 时设置 [`GENERIC_READ`]。
    ///
    /// [`GENERIC_READ`]: https://docs.microsoft.com/en-us/windows/win32/secauthz/generic-access-rights
    /// [`CreateFile`]: https://docs.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfilew
    pub fn read(&mut self, allowed: bool) -> &mut Self {
        self.generic_read = allowed;
        self
    }

    /// 创建的 pipe 是否支持写入数据。默认启用。
    ///
    /// 这对应在调用 [`CreateFile`] 时设置 [`GENERIC_WRITE`]。
    ///
    /// [`GENERIC_WRITE`]: https://docs.microsoft.com/en-us/windows/win32/secauthz/generic-access-rights
    /// [`CreateFile`]: https://docs.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfilew
    pub fn write(&mut self, allowed: bool) -> &mut Self {
        self.generic_write = allowed;
        self
    }

    /// 设置 qos 标志；这些标志会在调用 [`CreateFile`] 时与其它标志和属性组合。
    ///
    /// 默认情况下，`security_qos_flags` 设置为 [`SECURITY_IDENTIFICATION`]；调用本函数会用指定参数
    /// 完全覆盖该值。
    ///
    /// 如果未设置 `security_qos_flags`，而特权 Rust 进程又允许打开用户指定路径，恶意程序可能诱导它
    /// 打开 named pipe，从而获得该特权进程的提升权限。因此，打开任意路径时通常也应设置
    /// `security_qos_flags`。不过这些位可能与其它标志冲突，尤其是 `FILE_FLAG_OPEN_NO_RECALL`。
    ///
    /// 可能取值的信息见 Windows Dev Center 站点上的 [Impersonation Levels]。使用本方法时会自动设置
    /// `SECURITY_SQOS_PRESENT` 标志。
    ///
    /// [`CreateFile`]: https://docs.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfilea
    /// [`SECURITY_IDENTIFICATION`]: https://docs.rs/windows-sys/latest/windows_sys/Win32/Storage/FileSystem/constant.SECURITY_IDENTIFICATION.html
    /// [Impersonation Levels]: https://docs.microsoft.com/en-us/windows/win32/api/winnt/ne-winnt-security_impersonation_level
    pub fn security_qos_flags(&mut self, flags: u32) -> &mut Self {
        // 参见：https://github.com/rust-lang/rust/pull/58216
        self.security_qos_flags = flags | windows_sys::SECURITY_SQOS_PRESENT;
        self
    }

    /// pipe 模式。
    ///
    /// 默认 pipe 模式为 [`PipeMode::Byte`]。每种模式的含义见 [`PipeMode`] 文档。
    pub fn pipe_mode(&mut self, pipe_mode: PipeMode) -> &mut Self {
        self.pipe_mode = pipe_mode;
        self
    }

    /// 打开由 `addr` 标识的 named pipe。
    ///
    /// 这里使用 [`CreateFile`] 打开客户端，并将 `dwCreationDisposition` 选项设置为 `OPEN_EXISTING`。
    ///
    /// [`CreateFile`]: https://docs.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfilea
    ///
    /// # 错误
    ///
    /// 如果在 [Tokio Runtime] 之外调用，或在未 [enabled I/O] 的 runtime 中调用，或发生任何 OS 特定
    /// I/O 错误，本函数会返回错误。
    ///
    /// 在客户端侧创建 named pipe 时，需要考虑几个错误：
    ///
    /// * [`std::io::ErrorKind::NotFound`] - 表示 named pipe 不存在，通常是服务端尚未启动。
    /// * [`ERROR_PIPE_BUSY`] - 表示 named pipe 存在，但服务端当前未等待连接。如何检查该错误见示例。
    ///
    /// [`ERROR_PIPE_BUSY`]: https://docs.rs/windows-sys/latest/windows_sys/Win32/Foundation/constant.ERROR_PIPE_BUSY.html
    /// [enabled I/O]: crate::runtime::Builder::enable_io
    /// [Tokio Runtime]: crate::runtime::Runtime
    ///
    /// 等待 pipe 可用的连接循环如下：
    ///
    /// ```no_run
    /// use std::time::Duration;
    /// use tokio::net::windows::named_pipe::ClientOptions;
    /// use tokio::time;
    /// use windows_sys::Win32::Foundation::ERROR_PIPE_BUSY;
    ///
    /// const PIPE_NAME: &str = r"\\.\pipe\mynamedpipe";
    ///
    /// # #[tokio::main] async fn main() -> std::io::Result<()> {
    /// let client = loop {
    ///     match ClientOptions::new().open(PIPE_NAME) {
    ///         Ok(client) => break client,
    ///         Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => (),
    ///         Err(e) => return Err(e),
    ///     }
    ///
    ///     time::sleep(Duration::from_millis(50)).await;
    /// };
    ///
    /// // 使用已连接的客户端。
    /// # Ok(()) }
    /// ```
    pub fn open(&self, addr: impl AsRef<OsStr>) -> io::Result<NamedPipeClient> {
        // 安全性：这里使用空指针调用 open_with_security_attributes_raw，从而禁用安全属性。
        unsafe { self.open_with_security_attributes_raw(addr, ptr::null_mut()) }
    }

    /// 打开由 `addr` 标识的 named pipe。
    ///
    /// 本方法与 [`open`] 相同，但支持提供指向 [`SECURITY_ATTRIBUTES`] 结构体的原始指针；
    /// 该指针会作为 `lpSecurityAttributes` 参数传给 [`CreateFile`]。
    ///
    /// # 安全性
    ///
    /// `attrs` 参数必须为空，或指向 [`SECURITY_ATTRIBUTES`] 结构体的有效实例。如果参数为空，
    /// 行为等同于调用 [`open`] 方法。
    ///
    /// [`open`]: ClientOptions::open
    /// [`CreateFile`]: https://docs.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfilew
    /// [`SECURITY_ATTRIBUTES`]: https://docs.rs/windows-sys/latest/windows_sys/Win32/Security/struct.SECURITY_ATTRIBUTES.html
    pub unsafe fn open_with_security_attributes_raw(
        &self,
        addr: impl AsRef<OsStr>,
        attrs: *mut c_void,
    ) -> io::Result<NamedPipeClient> {
        let addr = encode_addr(addr);

        let desired_access = {
            let mut access = 0;
            if self.generic_read {
                access |= windows_sys::GENERIC_READ;
            }
            if self.generic_write {
                access |= windows_sys::GENERIC_WRITE;
            }
            access
        };

        // 注意：这里可以使用平台专用的 `OpenOptions`，但既然已经能访问 windows_sys，显式使用
        // `CreateFile` 也没有坏处，因为它允许把已经构造好的宽字符 `addr` 传给 CreateFileW。
        let h = unsafe {
            windows_sys::CreateFileW(
                addr.as_ptr(),
                desired_access,
                0,
                attrs as *mut _,
                windows_sys::OPEN_EXISTING,
                self.get_flags(),
                null_mut(),
            )
        };

        if h == windows_sys::INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }

        if matches!(self.pipe_mode, PipeMode::Message) {
            let mode = windows_sys::PIPE_READMODE_MESSAGE;
            let result = unsafe {
                windows_sys::SetNamedPipeHandleState(h, &mode, ptr::null_mut(), ptr::null_mut())
            };

            if result == 0 {
                return Err(io::Error::last_os_error());
            }
        }

        unsafe { NamedPipeClient::from_raw_handle(h as _) }
    }

    fn get_flags(&self) -> u32 {
        self.security_qos_flags | windows_sys::FILE_FLAG_OVERLAPPED
    }
}

/// named pipe 的 pipe 模式。
///
/// Set through [`ServerOptions::pipe_mode`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PipeMode {
    /// 数据会作为字节流写入 pipe。pipe 不区分不同写入操作期间写入的字节。
    ///
    /// Corresponds to [`PIPE_TYPE_BYTE`].
    ///
    /// [`PIPE_TYPE_BYTE`]: https://docs.rs/windows-sys/latest/windows_sys/Win32/System/Pipes/constant.PIPE_TYPE_BYTE.html
    Byte,
    /// 数据会作为消息流写入 pipe。pipe 将每次写入操作期间写入的字节视为一个消息单元。在 named pipe
    /// 上读取时，如果消息没有被完整读取，会返回 [`ERROR_MORE_DATA`]。
    ///
    /// Corresponds to [`PIPE_TYPE_MESSAGE`].
    ///
    /// [`ERROR_MORE_DATA`]: https://docs.rs/windows-sys/latest/windows_sys/Win32/Foundation/constant.ERROR_MORE_DATA.html
    /// [`PIPE_TYPE_MESSAGE`]: https://docs.rs/windows-sys/latest/windows_sys/Win32/System/Pipes/constant.PIPE_TYPE_MESSAGE.html
    Message,
}

/// 指示 named pipe 的端点。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PipeEnd {
    /// 该 named pipe 指向 named pipe 实例的客户端端点。
    ///
    /// Corresponds to [`PIPE_CLIENT_END`].
    ///
    /// [`PIPE_CLIENT_END`]: https://docs.rs/windows-sys/latest/windows_sys/Win32/System/Pipes/constant.PIPE_CLIENT_END.html
    Client,
    /// 该 named pipe 指向 named pipe 实例的服务端端点。
    ///
    /// Corresponds to [`PIPE_SERVER_END`].
    ///
    /// [`PIPE_SERVER_END`]: https://docs.rs/windows-sys/latest/windows_sys/Win32/System/Pipes/constant.PIPE_SERVER_END.html
    Server,
}

/// named pipe 的信息。
///
/// 通过 [`NamedPipeServer::info`] 或 [`NamedPipeClient::info`] 构造。
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct PipeInfo {
    /// 指示 named pipe 的模式。
    pub mode: PipeMode,
    /// 指示 named pipe 的端点。
    pub end: PipeEnd,
    /// 该 pipe 可创建的最大实例数。
    pub max_instances: u32,
    /// 为输出缓冲区预留的字节数。
    pub out_buffer_size: u32,
    /// 为输入缓冲区预留的字节数。
    pub in_buffer_size: u32,
}

/// 将地址编码为以 null 结尾的宽字符串。
fn encode_addr(addr: impl AsRef<OsStr>) -> Box<[u16]> {
    let len = addr.as_ref().encode_wide().count();
    let mut vec = Vec::with_capacity(len + 1);
    vec.extend(addr.as_ref().encode_wide());
    vec.push(0);
    vec.into_boxed_slice()
}

/// 从原始 named pipe 读取信息的内部函数。
unsafe fn named_pipe_info(handle: RawHandle) -> io::Result<PipeInfo> {
    let mut flags = 0;
    let mut out_buffer_size = 0;
    let mut in_buffer_size = 0;
    let mut max_instances = 0;

    let result = unsafe {
        windows_sys::GetNamedPipeInfo(
            handle as _,
            &mut flags,
            &mut out_buffer_size,
            &mut in_buffer_size,
            &mut max_instances,
        )
    };

    if result == 0 {
        return Err(io::Error::last_os_error());
    }

    let mut end = PipeEnd::Client;
    let mut mode = PipeMode::Byte;

    if flags & windows_sys::PIPE_SERVER_END != 0 {
        end = PipeEnd::Server;
    }

    if flags & windows_sys::PIPE_TYPE_MESSAGE != 0 {
        mode = PipeMode::Message;
    }

    Ok(PipeInfo {
        end,
        mode,
        out_buffer_size,
        in_buffer_size,
        max_instances,
    })
}
