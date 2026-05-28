use crate::io::{Interest, Ready};
use crate::runtime::io::{ReadyEvent, Registration};
use crate::runtime::scheduler;

use mio::unix::SourceFd;
use std::error::Error;
use std::fmt;
use std::io;
use std::os::unix::io::{AsRawFd, RawFd};
use std::task::{ready, Context, Poll};

/// 将由 Unix 文件描述符支撑的 I/O 对象接入 Tokio 反应器，使运行时可以等待
/// “可读”“可写”等就绪状态。
///
/// 文件描述符必须满足两个前提：
///
/// - 它能被操作系统的轮询设施使用，例如 `poll`、`epoll` 或 `kqueue`。
///   典型对象包括网络套接字、管道以及其他可轮询的 Unix 句柄。
/// - 它已经被设置为非阻塞模式。`AsyncFd` 只负责等待就绪通知，不会把阻塞
///   系统调用自动变成可取消的异步操作。
///
/// 创建 [`AsyncFd`] 会把当前的文件描述符注册到当前 Tokio 运行时的 I/O
/// 驱动中。注册成功后，调用者可以直接等待描述符进入可读或可写状态；注册关系
/// 会持续到 [`AsyncFd`] 被丢弃，或者通过 [`AsyncFd::into_inner`] 取回内部对象。
///
/// [`AsyncFd`] 拥有一个由调用者提供的内部对象，并把这个对象视为实际 I/O
/// 资源的所有者。通常内部对象应在 `Drop` 时关闭文件描述符，这样
/// [`AsyncFd`] 可以先从运行时注销，再让内部对象关闭底层资源，避免 I/O 驱动
/// 继续持有已经关闭或被复用的描述符。若需要从 Tokio I/O 驱动中取回控制权，
/// 可以调用 [`AsyncFd::into_inner`]；只想表达“拥有并在丢弃时关闭文件描述符”时，
/// [`OwnedFd`] 通常是最直接的内部类型。
///
/// 内部对象必须实现 [`AsRawFd`]，并且在 [`AsyncFd`] 持有期间
/// [`AsRawFd::as_raw_fd`] 必须始终返回同一个文件描述符。运行时会在创建时缓存
/// 这个描述符并据此管理注册关系；如果内部对象后续换成了另一个文件描述符，I/O 驱动
/// 看到的注册目标和实际操作目标就会分离，可能导致当前对象收不到通知，也可能
/// 影响同一驱动中其他套接字或管道的通知。
///
/// 等待就绪状态通常通过 [`readable`] 和 [`writable`] 完成。它们在 Tokio 观察到
/// 对应状态后返回守卫；多个任务可以同时等待同一个 `AsyncFd`，也可以分别等待
/// 不同方向。返回守卫后，调用者仍然要实际执行一次底层 I/O 操作，因为
/// 就绪通知只表示“值得尝试”，不保证系统调用一定成功。
///
/// 某些平台依赖边沿触发通知：操作系统只在描述符从未就绪变为就绪时通知 Tokio。
/// 因此推荐的顺序是先尝试读写，只有底层操作返回
/// [`std::io::ErrorKind::WouldBlock`] 时才等待新的就绪事件。Tokio 内部也会记录
/// 已收到的就绪位；只要这个位还没有被清除，后续 [`readable`] 或 [`writable`]
/// 会立即完成。正因为如此，只有在代码真正观察到 `WouldBlock` 或等价的
/// “当前不再就绪”结果时，才能通过 [`AsyncFdReadyGuard`] 清除对应就绪位。
/// 过早清除会丢掉仍可使用的通知；忘记清除则可能让后续任务在没有真实进展的
/// 情况下反复被唤醒。
///
/// ## 与基于 `poll` 的接口配合
///
/// 某些调用点需要实现类似 [`TcpStream::poll_read_ready`] 的接口，而不是创建并
/// 固定一个 `Future`。为此提供了 [`AsyncFd::poll_read_ready`] 和
/// [`AsyncFd::poll_write_ready`]。这组方法把等待状态保存在 I/O 注册项中，因此
/// 每个方向同一时间只保留最近一次调用提供的 `Waker`；需要多个任务并发等待同一
/// 方向时，应优先使用 [`readable`] 或 [`writable`]。
///
/// # 示例
///
/// 下面的示例展示如何用 `AsyncFd` 包装 [`std::net::TcpStream`]。示例同时给出
/// `async fn` 风格和 [`AsyncRead`] / [`AsyncWrite`] 特征风格的实现，重点是：
/// 每次收到就绪通知后都立即尝试底层非阻塞读写，并只在底层操作返回
/// `WouldBlock` 时清除守卫中记录的就绪状态。
///
/// ```no_run
/// use std::io::{self, Read, Write};
/// use std::net::TcpStream;
/// use std::pin::Pin;
/// use std::task::{ready, Context, Poll};
/// use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
/// use tokio::io::unix::AsyncFd;
///
/// pub struct AsyncTcpStream {
///     inner: AsyncFd<TcpStream>,
/// }
///
/// impl AsyncTcpStream {
///     pub fn new(tcp: TcpStream) -> io::Result<Self> {
///         tcp.set_nonblocking(true)?;
///         Ok(Self {
///             inner: AsyncFd::new(tcp)?,
///         })
///     }
///
///     pub async fn read(&self, out: &mut [u8]) -> io::Result<usize> {
///         loop {
///             let mut guard = self.inner.readable().await?;
///
///             match guard.try_io(|inner| inner.get_ref().read(out)) {
///                 Ok(result) => return result,
///                 Err(_would_block) => continue,
///             }
///         }
///     }
///
///     pub async fn write(&self, buf: &[u8]) -> io::Result<usize> {
///         loop {
///             let mut guard = self.inner.writable().await?;
///
///             match guard.try_io(|inner| inner.get_ref().write(buf)) {
///                 Ok(result) => return result,
///                 Err(_would_block) => continue,
///             }
///         }
///     }
/// }
///
/// impl AsyncRead for AsyncTcpStream {
///     fn poll_read(
///         self: Pin<&mut Self>,
///         cx: &mut Context<'_>,
///         buf: &mut ReadBuf<'_>
///     ) -> Poll<io::Result<()>> {
///         loop {
///             let mut guard = ready!(self.inner.poll_read_ready(cx))?;
///
///             let unfilled = buf.initialize_unfilled();
///             match guard.try_io(|inner| inner.get_ref().read(unfilled)) {
///                 Ok(Ok(len)) => {
///                     buf.advance(len);
///                     return Poll::Ready(Ok(()));
///                 },
///                 Ok(Err(err)) => return Poll::Ready(Err(err)),
///                 Err(_would_block) => continue,
///             }
///         }
///     }
/// }
///
/// impl AsyncWrite for AsyncTcpStream {
///     fn poll_write(
///         self: Pin<&mut Self>,
///         cx: &mut Context<'_>,
///         buf: &[u8]
///     ) -> Poll<io::Result<usize>> {
///         loop {
///             let mut guard = ready!(self.inner.poll_write_ready(cx))?;
///
///             match guard.try_io(|inner| inner.get_ref().write(buf)) {
///                 Ok(result) => return Poll::Ready(result),
///                 Err(_would_block) => continue,
///             }
///         }
///     }
///
///     fn poll_flush(
///         self: Pin<&mut Self>,
///         cx: &mut Context<'_>,
///     ) -> Poll<io::Result<()>> {
///         // TCP 流没有用户态缓冲需要刷新，这里直接完成。
///         Poll::Ready(Ok(()))
///     }
///
///     fn poll_shutdown(
///         self: Pin<&mut Self>,
///         cx: &mut Context<'_>,
///     ) -> Poll<io::Result<()>> {
///         self.inner.get_ref().shutdown(std::net::Shutdown::Write)?;
///         Poll::Ready(Ok(()))
///     }
/// }
/// ```
///
/// [`readable`]: method@Self::readable
/// [`writable`]: method@Self::writable
/// [`AsyncFdReadyGuard`]: struct@self::AsyncFdReadyGuard
/// [`TcpStream::poll_read_ready`]: struct@crate::net::TcpStream
/// [`AsyncRead`]: trait@crate::io::AsyncRead
/// [`AsyncWrite`]: trait@crate::io::AsyncWrite
/// [`OwnedFd`]: struct@std::os::fd::OwnedFd
pub struct AsyncFd<T: AsRawFd> {
    registration: Registration,
    // 内部对象在正常方法调用期间始终存在；`Option` 只用于在 `drop`
    // 和 `into_inner` 中安全转移所有权。其他路径中的 `unwrap` 依赖这个不变式。
    inner: Option<T>,
}

/// 表示某个文件描述符上已经被 Tokio 观察到、但尚未由调用者确认处理的 I/O
/// 就绪事件。
///
/// 该守卫是 `must_use` 类型：调用者必须显式选择清除就绪位、保留就绪位，
/// 或执行一次 `try_io`。这种设计把“底层系统调用是否真的阻塞”与 Tokio 内部的
/// 就绪缓存绑定在一起，避免运行时过早丢失边沿触发通知。
///
/// 该类型只暴露底层 I/O 对象的共享访问。
#[must_use = "You must explicitly choose whether to clear the readiness state by calling a method on ReadyGuard"]
pub struct AsyncFdReadyGuard<'a, T: AsRawFd> {
    async_fd: &'a AsyncFd<T>,
    event: Option<ReadyEvent>,
}

/// 表示某个文件描述符上已经被 Tokio 观察到、但尚未由调用者确认处理的 I/O
/// 就绪事件，并允许在处理期间可变访问内部对象。
///
/// 与 [`AsyncFdReadyGuard`] 一样，该守卫必须被显式处理。区别在于它由
/// `&mut AsyncFd` 创建，因此适合底层类型的读写方法需要可变引用，或者一次
/// 就绪处理需要同步更新内部状态的场景。
#[must_use = "You must explicitly choose whether to clear the readiness state by calling a method on ReadyGuard"]
pub struct AsyncFdReadyMutGuard<'a, T: AsRawFd> {
    async_fd: &'a mut AsyncFd<T>,
    event: Option<ReadyEvent>,
}

impl<T: AsRawFd> AsyncFd<T> {
    /// 创建一个拥有内部对象的 [`AsyncFd`]。
    ///
    /// 创建时会立即读取并缓存 [`AsRawFd`] 返回的文件描述符，然后把它注册到当前
    /// 运行时的 I/O 驱动中。该方法默认同时关注 [`Interest::READABLE`] 和
    /// [`Interest::WRITABLE`]；如果只需要某个方向，或需要更明确地表达关注集合，
    /// 请使用 [`AsyncFd::with_interest`]。
    ///
    /// 该方法必须在 Tokio 运行时上下文中调用，因为注册需要访问当前调度器的
    /// I/O 驱动句柄。
    ///
    /// # 可能 panic 的情况
    ///
    /// 如果当前线程没有可用的反应器，或者没有启用 `rt` 功能，该函数会 `panic`。
    #[inline]
    #[track_caller]
    pub fn new(inner: T) -> io::Result<Self>
    where
        T: AsRawFd,
    {
        Self::with_interest(inner, Interest::READABLE | Interest::WRITABLE)
    }

    /// 创建一个拥有内部对象、并只注册指定 [`Interest`] 的 [`AsyncFd`]。
    ///
    /// 该方法适用于调用者已经知道只需要可读、只需要可写，或需要平台特定就绪位
    /// 的场景。创建时同样会缓存 [`AsRawFd`] 返回的文件描述符；内部对象之后不得
    /// 再让 `as_raw_fd` 指向其他文件描述符。
    ///
    /// # 可能 panic 的情况
    ///
    /// 如果当前线程没有可用的反应器，或者没有启用 `rt` 功能，该函数会 `panic`。
    #[inline]
    #[track_caller]
    pub fn with_interest(inner: T, interest: Interest) -> io::Result<Self>
    where
        T: AsRawFd,
    {
        Self::new_with_handle_and_interest(inner, scheduler::Handle::current(), interest)
    }

    #[track_caller]
    pub(crate) fn new_with_handle_and_interest(
        inner: T,
        handle: scheduler::Handle,
        interest: Interest,
    ) -> io::Result<Self> {
        Self::try_new_with_handle_and_interest(inner, handle, interest).map_err(Into::into)
    }

    /// 尝试创建一个拥有内部对象的 [`AsyncFd`]。
    ///
    /// 该方法与 [`AsyncFd::new`] 注册相同的默认关注集合：
    /// [`Interest::READABLE`] 和 [`Interest::WRITABLE`]。区别在于注册失败时不会丢弃
    /// 调用者传入的对象，而是把对象和具体错误一起放入 [`AsyncFdTryNewError`]，
    /// 方便调用者关闭、重试或改用其他路径。
    ///
    /// 该方法必须在 Tokio 运行时上下文中调用。
    ///
    /// 需要更精确控制关注集合时，请使用 [`AsyncFd::try_with_interest`]。
    ///
    /// # 可能 panic 的情况
    ///
    /// 如果当前线程没有可用的反应器，或者没有启用 `rt` 功能，该函数会 `panic`。
    #[inline]
    #[track_caller]
    pub fn try_new(inner: T) -> Result<Self, AsyncFdTryNewError<T>>
    where
        T: AsRawFd,
    {
        Self::try_with_interest(inner, Interest::READABLE | Interest::WRITABLE)
    }

    /// 尝试创建一个拥有内部对象、并只注册指定 [`Interest`] 的 [`AsyncFd`]。
    ///
    /// 注册失败时返回的 [`AsyncFdTryNewError`] 会保留原始对象和失败原因，因此该
    /// 接口适合需要严格管理文件描述符所有权的封装类型：即使运行时无法注册，调用者仍可
    /// 决定如何关闭或转移底层资源。
    ///
    /// # 可能 panic 的情况
    ///
    /// 如果当前线程没有可用的反应器，或者没有启用 `rt` 功能，该函数会 `panic`。
    #[inline]
    #[track_caller]
    pub fn try_with_interest(inner: T, interest: Interest) -> Result<Self, AsyncFdTryNewError<T>>
    where
        T: AsRawFd,
    {
        Self::try_new_with_handle_and_interest(inner, scheduler::Handle::current(), interest)
    }

    #[track_caller]
    pub(crate) fn try_new_with_handle_and_interest(
        inner: T,
        handle: scheduler::Handle,
        interest: Interest,
    ) -> Result<Self, AsyncFdTryNewError<T>> {
        let fd = inner.as_raw_fd();

        match Registration::new_with_interest_and_handle(&mut SourceFd(&fd), interest, handle) {
            Ok(registration) => Ok(AsyncFd {
                registration,
                inner: Some(inner),
            }),
            Err(cause) => Err(AsyncFdTryNewError { inner, cause }),
        }
    }

    /// 返回该 [`AsyncFd`] 持有的内部对象共享引用。
    ///
    /// 通过该引用执行底层 I/O 时，调用者仍需遵守 `AsyncFd` 的就绪协议：
    /// 如果系统调用返回 `WouldBlock`，应通过对应守卫清除已经消费失败的就绪位。
    #[inline]
    pub fn get_ref(&self) -> &T {
        self.inner.as_ref().unwrap()
    }

    /// 返回该 [`AsyncFd`] 持有的内部对象可变引用。
    ///
    /// 该方法不会重新注册文件描述符，也不会重新读取 [`AsRawFd`]。因此可变访问不得改变
    /// 内部对象返回的文件描述符，否则运行时注册关系会指向错误资源。
    #[inline]
    pub fn get_mut(&mut self) -> &mut T {
        self.inner.as_mut().unwrap()
    }

    fn take_inner(&mut self) -> Option<T> {
        let inner = self.inner.take()?;
        let fd = inner.as_raw_fd();

        let _ = self.registration.deregister(&mut SourceFd(&fd));

        Some(inner)
    }

    /// 注销文件描述符，并把内部对象的所有权还给调用者。
    ///
    /// 调用后 Tokio 不再跟踪该文件描述符的就绪状态；后续关闭、重新设置阻塞模式或交给
    /// 其他轮询器都由返回对象的所有者负责。
    pub fn into_inner(mut self) -> T {
        self.take_inner().unwrap()
    }

    /// 轮询读方向的就绪状态。
    ///
    /// 如果文件描述符当前不可读，该方法会保存传入 [`Context`] 中 [`Waker`] 的克隆；
    /// 当 I/O 驱动随后观察到读就绪时，会调用 [`Waker::wake`] 唤醒任务。
    ///
    /// 多次调用 [`poll_read_ready`] 或 [`poll_read_ready_mut`] 时，读方向只保留最近
    /// 一次调用传入的 `Waker`。写方向使用独立槽位，因此 [`poll_write_ready`] 的
    /// 等待者不会被读方向覆盖。
    ///
    /// 该方法适合实现手写 `poll_*` 接口，或无法通过 [`readable`] 创建并固定 `Future`
    /// 的封装层。只要调用场景允许，应优先使用 [`readable`]，因为它支持多个任务
    /// 同时等待同一方向。
    ///
    /// 该方法接收 `&self`，因此可以和该结构体的其他共享方法并发调用。返回的
    /// [`AsyncFdReadyGuard`] 只提供内部 I/O 资源的共享访问；如果底层操作需要可变
    /// 访问，请使用 [`poll_read_ready_mut`]。
    ///
    /// [`poll_read_ready`]: method@Self::poll_read_ready
    /// [`poll_read_ready_mut`]: method@Self::poll_read_ready_mut
    /// [`poll_write_ready`]: method@Self::poll_write_ready
    /// [`readable`]: method@Self::readable
    /// [`Context`]: struct@std::task::Context
    /// [`Waker`]: struct@std::task::Waker
    /// [`Waker::wake`]: method@std::task::Waker::wake
    pub fn poll_read_ready<'a>(
        &'a self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<AsyncFdReadyGuard<'a, T>>> {
        let event = ready!(self.registration.poll_read_ready(cx))?;

        Poll::Ready(Ok(AsyncFdReadyGuard {
            async_fd: self,
            event: Some(event),
        }))
    }

    /// 轮询读方向的就绪状态，并在守卫中提供可变访问。
    ///
    /// 如果文件描述符当前不可读，该方法会保存传入 [`Context`] 中 [`Waker`] 的克隆；
    /// 当 I/O 驱动随后观察到读就绪时，会调用 [`Waker::wake`] 唤醒任务。
    ///
    /// 多次调用 [`poll_read_ready`] 或 [`poll_read_ready_mut`] 时，读方向只保留最近
    /// 一次调用传入的 `Waker`。写方向使用独立槽位，因此 [`poll_write_ready`] 的
    /// 等待者不会被读方向覆盖。
    ///
    /// 该方法适合实现需要 `&mut self` 的手写 `poll_*` 接口。只要调用场景允许，
    /// 应优先使用 [`readable`]，因为它支持多个任务同时等待同一方向。
    ///
    /// 该方法接收 `&mut self`，返回的 [`AsyncFdReadyMutGuard`] 可以在处理就绪事件
    /// 时可变访问内部 I/O 资源。
    ///
    /// [`poll_read_ready`]: method@Self::poll_read_ready
    /// [`poll_read_ready_mut`]: method@Self::poll_read_ready_mut
    /// [`poll_write_ready`]: method@Self::poll_write_ready
    /// [`readable`]: method@Self::readable
    /// [`Context`]: struct@std::task::Context
    /// [`Waker`]: struct@std::task::Waker
    /// [`Waker::wake`]: method@std::task::Waker::wake
    pub fn poll_read_ready_mut<'a>(
        &'a mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<AsyncFdReadyMutGuard<'a, T>>> {
        let event = ready!(self.registration.poll_read_ready(cx))?;

        Poll::Ready(Ok(AsyncFdReadyMutGuard {
            async_fd: self,
            event: Some(event),
        }))
    }

    /// 轮询写方向的就绪状态。
    ///
    /// 如果文件描述符当前不可写，该方法会保存传入 [`Context`] 中 [`Waker`] 的克隆；
    /// 当 I/O 驱动随后观察到写就绪时，会调用 [`Waker::wake`] 唤醒任务。
    ///
    /// 多次调用 [`poll_write_ready`] 或 [`poll_write_ready_mut`] 时，写方向只保留最近
    /// 一次调用传入的 `Waker`。读方向使用独立槽位，因此 [`poll_read_ready`] 的
    /// 等待者不会被写方向覆盖。
    ///
    /// 该方法适合实现手写 `poll_*` 接口，或无法通过 [`writable`] 创建并固定 `Future`
    /// 的封装层。只要调用场景允许，应优先使用 [`writable`]，因为它支持多个任务
    /// 同时等待同一方向。
    ///
    /// 该方法接收 `&self`，因此可以和该结构体的其他共享方法并发调用。返回的
    /// [`AsyncFdReadyGuard`] 只提供内部 I/O 资源的共享访问；如果底层操作需要可变
    /// 访问，请使用 [`poll_write_ready_mut`]。
    ///
    /// [`poll_read_ready`]: method@Self::poll_read_ready
    /// [`poll_write_ready`]: method@Self::poll_write_ready
    /// [`poll_write_ready_mut`]: method@Self::poll_write_ready_mut
    /// [`writable`]: method@Self::writable
    /// [`Context`]: struct@std::task::Context
    /// [`Waker`]: struct@std::task::Waker
    /// [`Waker::wake`]: method@std::task::Waker::wake
    pub fn poll_write_ready<'a>(
        &'a self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<AsyncFdReadyGuard<'a, T>>> {
        let event = ready!(self.registration.poll_write_ready(cx))?;

        Poll::Ready(Ok(AsyncFdReadyGuard {
            async_fd: self,
            event: Some(event),
        }))
    }

    /// 轮询写方向的就绪状态，并在守卫中提供可变访问。
    ///
    /// 如果文件描述符当前不可写，该方法会保存传入 [`Context`] 中 [`Waker`] 的克隆；
    /// 当 I/O 驱动随后观察到写就绪时，会调用 [`Waker::wake`] 唤醒任务。
    ///
    /// 多次调用 [`poll_write_ready`] 或 [`poll_write_ready_mut`] 时，写方向只保留最近
    /// 一次调用传入的 `Waker`。读方向使用独立槽位，因此 [`poll_read_ready`] 的
    /// 等待者不会被写方向覆盖。
    ///
    /// 该方法适合实现需要 `&mut self` 的手写 `poll_*` 接口。只要调用场景允许，
    /// 应优先使用 [`writable`]，因为它支持多个任务同时等待同一方向。
    ///
    /// 该方法接收 `&mut self`，返回的 [`AsyncFdReadyMutGuard`] 可以在处理就绪事件
    /// 时可变访问内部 I/O 资源。
    ///
    /// [`poll_read_ready`]: method@Self::poll_read_ready
    /// [`poll_write_ready`]: method@Self::poll_write_ready
    /// [`poll_write_ready_mut`]: method@Self::poll_write_ready_mut
    /// [`writable`]: method@Self::writable
    /// [`Context`]: struct@std::task::Context
    /// [`Waker`]: struct@std::task::Waker
    /// [`Waker::wake`]: method@std::task::Waker::wake
    pub fn poll_write_ready_mut<'a>(
        &'a mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<AsyncFdReadyMutGuard<'a, T>>> {
        let event = ready!(self.registration.poll_write_ready(cx))?;

        Poll::Ready(Ok(AsyncFdReadyMutGuard {
            async_fd: self,
            event: Some(event),
        }))
    }

    /// 等待请求集合中的任意就绪状态，并返回必须显式处理的
    /// [`AsyncFdReadyGuard`]。
    ///
    /// 该函数可能在文件描述符并未真正就绪时完成。这种假阳性会在后续底层操作中
    /// 表现为 `io::ErrorKind::WouldBlock`。返回的 [`Ready`] 集合也可能为空，
    /// 因此调用者必须检查守卫中的状态；如果请求的位没有出现，应继续等待。
    ///
    /// 当底层 I/O 操作返回 `io::ErrorKind::WouldBlock` 时，必须清除已经被证明不可用
    /// 的就绪位。使用组合关注集合时尤其要精确：例如等待
    /// `Interest::READABLE | Interest::WRITABLE` 后，如果读操作阻塞，只能通过
    /// [`AsyncFdReadyGuard::clear_ready_matching`] 清除读就绪：
    /// `guard.clear_ready_matching(Ready::READABLE)`。此时写方向可能仍可继续推进，
    /// 一并调用 [`AsyncFdReadyGuard::clear_ready`] 会错误地清掉写就绪。
    ///
    /// 该方法接收 `&self`，因此可以和其他共享方法并发调用。返回的守卫只提供
    /// 内部 I/O 资源的共享访问。
    ///
    /// # 示例
    ///
    /// 在同一个任务中不拆分 [`std::net::TcpStream`]，同时处理读方向和写方向。
    ///
    /// ```no_run
    /// use std::error::Error;
    /// use std::io;
    /// use std::io::{Read, Write};
    /// use std::net::TcpStream;
    /// use tokio::io::unix::AsyncFd;
    /// use tokio::io::{Interest, Ready};
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let stream = TcpStream::connect("127.0.0.1:8080")?;
    ///     stream.set_nonblocking(true)?;
    ///     let stream = AsyncFd::new(stream)?;
    ///
    ///     loop {
    ///         let mut guard = stream
    ///             .ready(Interest::READABLE | Interest::WRITABLE)
    ///             .await?;
    ///
    ///         if guard.ready().is_readable() {
    ///             let mut data = vec![0; 1024];
    ///             // 收到读就绪后仍要真正尝试读；假阳性会在这里表现为 `WouldBlock`。
    ///             match stream.get_ref().read(&mut data) {
    ///                 Ok(n) => {
    ///                     println!("read {} bytes", n);
    ///                 }
    ///                 Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                     // 读方向已经被证明暂时不可用，但写方向可能仍可推进。
    ///                     // 因此只清除读就绪。
    ///                     guard.clear_ready_matching(Ready::READABLE);
    ///                     continue;
    ///                 }
    ///                 Err(e) => {
    ///                     return Err(e.into());
    ///                 }
    ///             }
    ///         }
    ///
    ///         if guard.ready().is_writable() {
    ///             // 收到写就绪后仍要真正尝试写；假阳性会在这里表现为 `WouldBlock`。
    ///             match stream.get_ref().write(b"hello world") {
    ///                 Ok(n) => {
    ///                     println!("write {} bytes", n);
    ///                 }
    ///                 Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                     // 写方向已经被证明暂时不可用，但读方向可能仍可推进。
    ///                     // 因此只清除写就绪。
    ///                     guard.clear_ready_matching(Ready::WRITABLE);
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
    pub async fn ready(&self, interest: Interest) -> io::Result<AsyncFdReadyGuard<'_, T>> {
        let event = self.registration.readiness(interest).await?;

        Ok(AsyncFdReadyGuard {
            async_fd: self,
            event: Some(event),
        })
    }

    /// 等待请求集合中的任意就绪状态，并返回允许可变访问的
    /// [`AsyncFdReadyMutGuard`]。
    ///
    /// 该函数可能在文件描述符并未真正就绪时完成。这种假阳性会在后续底层操作中
    /// 表现为 `io::ErrorKind::WouldBlock`。返回的 [`Ready`] 集合也可能为空，
    /// 因此调用者必须检查守卫中的状态；如果请求的位没有出现，应继续等待。
    ///
    /// 当底层 I/O 操作返回 `io::ErrorKind::WouldBlock` 时，必须清除已经被证明不可用
    /// 的就绪位。使用组合关注集合时应只清除实际阻塞的方向：例如等待
    /// `Interest::READABLE | Interest::WRITABLE` 后，如果读操作阻塞，只能调用
    /// `guard.clear_ready_matching(Ready::READABLE)`；写方向仍可能成功，不应被一起
    /// 清除。需要一次性清空所有已记录就绪位时才使用
    /// [`AsyncFdReadyMutGuard::clear_ready`]。
    ///
    /// 该方法接收 `&mut self`，返回的守卫可以在处理就绪事件时可变访问内部 I/O
    /// 资源。
    ///
    /// # 示例
    ///
    /// 在同一个任务中不拆分 [`std::net::TcpStream`]，同时处理读方向和写方向。
    ///
    /// ```no_run
    /// use std::error::Error;
    /// use std::io;
    /// use std::io::{Read, Write};
    /// use std::net::TcpStream;
    /// use tokio::io::unix::AsyncFd;
    /// use tokio::io::{Interest, Ready};
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let stream = TcpStream::connect("127.0.0.1:8080")?;
    ///     stream.set_nonblocking(true)?;
    ///     let mut stream = AsyncFd::new(stream)?;
    ///
    ///     loop {
    ///         let mut guard = stream
    ///             .ready_mut(Interest::READABLE | Interest::WRITABLE)
    ///             .await?;
    ///
    ///         if guard.ready().is_readable() {
    ///             let mut data = vec![0; 1024];
    ///             // 收到读就绪后仍要真正尝试读；假阳性会在这里表现为 `WouldBlock`。
    ///             match guard.get_inner_mut().read(&mut data) {
    ///                 Ok(n) => {
    ///                     println!("read {} bytes", n);
    ///                 }
    ///                 Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                     // 读方向已经被证明暂时不可用，但写方向可能仍可推进。
    ///                     // 因此只清除读就绪。
    ///                     guard.clear_ready_matching(Ready::READABLE);
    ///                     continue;
    ///                 }
    ///                 Err(e) => {
    ///                     return Err(e.into());
    ///                 }
    ///             }
    ///         }
    ///
    ///         if guard.ready().is_writable() {
    ///             // 收到写就绪后仍要真正尝试写；假阳性会在这里表现为 `WouldBlock`。
    ///             match guard.get_inner_mut().write(b"hello world") {
    ///                 Ok(n) => {
    ///                     println!("write {} bytes", n);
    ///                 }
    ///                 Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                     // 写方向已经被证明暂时不可用，但读方向可能仍可推进。
    ///                     // 因此只清除写就绪。
    ///                     guard.clear_ready_matching(Ready::WRITABLE);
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
    pub async fn ready_mut(
        &mut self,
        interest: Interest,
    ) -> io::Result<AsyncFdReadyMutGuard<'_, T>> {
        let event = self.registration.readiness(interest).await?;

        Ok(AsyncFdReadyMutGuard {
            async_fd: self,
            event: Some(event),
        })
    }

    /// 等待文件描述符进入读就绪，并返回必须显式处理的 [`AsyncFdReadyGuard`]。
    ///
    /// 该方法接收 `&self`，因此可以和该结构体的其他共享方法并发调用。返回的守卫
    /// 只提供内部 I/O 资源的共享访问。
    ///
    /// # 取消安全性
    ///
    /// 该方法是取消安全的。就绪事件一旦被记录，即使等待该方法的 `Future` 被取消，
    /// 事件也会保留在注册项中；后续再次等待会立即返回，直到某次读写尝试以
    /// `WouldBlock` 或 `Poll::Pending` 证明该就绪位已被消费失败。
    #[allow(clippy::needless_lifetimes)] // 显式生命周期能让 rustdoc 更准确展示返回 guard 的借用关系。
    pub async fn readable<'a>(&'a self) -> io::Result<AsyncFdReadyGuard<'a, T>> {
        self.ready(Interest::READABLE).await
    }

    /// 等待文件描述符进入读就绪，并返回允许可变访问的
    /// [`AsyncFdReadyMutGuard`]。
    ///
    /// 该方法接收 `&mut self`，适合底层读操作需要可变引用或需要同步维护内部状态的
    /// 封装类型。
    ///
    /// # 取消安全性
    ///
    /// 该方法是取消安全的。就绪事件一旦被记录，即使等待该方法的 `Future` 被取消，
    /// 事件也会保留在注册项中；后续再次等待会立即返回，直到某次读写尝试以
    /// `WouldBlock` 或 `Poll::Pending` 证明该就绪位已被消费失败。
    #[allow(clippy::needless_lifetimes)] // 显式生命周期能让 rustdoc 更准确展示返回 guard 的借用关系。
    pub async fn readable_mut<'a>(&'a mut self) -> io::Result<AsyncFdReadyMutGuard<'a, T>> {
        self.ready_mut(Interest::READABLE).await
    }

    /// 等待文件描述符进入写就绪，并返回必须显式处理的 [`AsyncFdReadyGuard`]。
    ///
    /// 该方法接收 `&self`，因此可以和该结构体的其他共享方法并发调用。返回的守卫
    /// 只提供内部 I/O 资源的共享访问。
    ///
    /// # 取消安全性
    ///
    /// 该方法是取消安全的。就绪事件一旦被记录，即使等待该方法的 `Future` 被取消，
    /// 事件也会保留在注册项中；后续再次等待会立即返回，直到某次读写尝试以
    /// `WouldBlock` 或 `Poll::Pending` 证明该就绪位已被消费失败。
    #[allow(clippy::needless_lifetimes)] // 显式生命周期能让 rustdoc 更准确展示返回 guard 的借用关系。
    pub async fn writable<'a>(&'a self) -> io::Result<AsyncFdReadyGuard<'a, T>> {
        self.ready(Interest::WRITABLE).await
    }

    /// 等待文件描述符进入写就绪，并返回允许可变访问的
    /// [`AsyncFdReadyMutGuard`]。
    ///
    /// 该方法接收 `&mut self`，适合底层写操作需要可变引用或需要同步维护内部状态的
    /// 封装类型。
    ///
    /// # 取消安全性
    ///
    /// 该方法是取消安全的。就绪事件一旦被记录，即使等待该方法的 `Future` 被取消，
    /// 事件也会保留在注册项中；后续再次等待会立即返回，直到某次读写尝试以
    /// `WouldBlock` 或 `Poll::Pending` 证明该就绪位已被消费失败。
    #[allow(clippy::needless_lifetimes)] // 显式生命周期能让 rustdoc 更准确展示返回 guard 的借用关系。
    pub async fn writable_mut<'a>(&'a mut self) -> io::Result<AsyncFdReadyMutGuard<'a, T>> {
        self.ready_mut(Interest::WRITABLE).await
    }

    /// 使用调用者提供的 I/O 操作读写文件描述符。
    ///
    /// `async_io` 会先等待文件描述符满足指定 [`Interest`]，然后执行闭包中的底层
    /// I/O 操作。由于就绪通知可能是假阳性，或者在多个任务竞争时被其他任务先
    /// 消费，闭包返回 [`WouldBlock`] 时该方法会清除相应就绪位并重新等待。逻辑
    /// 等价于下面的循环：
    ///
    /// ```no_run
    /// # use std::io::{self, Result};
    /// # struct Dox<T> { inner: T }
    /// # impl<T> Dox<T> {
    /// #     async fn writable(&self) -> Result<&Self> {
    /// #         Ok(self)
    /// #     }
    /// #     fn try_io<R>(&self, _: impl FnMut(&T) -> Result<R>) -> Result<Result<R>> {
    /// #         panic!()
    /// #     }
    /// async fn async_io<R>(&self, mut f: impl FnMut(&T) -> io::Result<R>) -> io::Result<R> {
    ///     loop {
    ///         // 如果等待的是读方向，这里对应调用 `readable`。
    ///         let guard = self.writable().await?;
    ///
    ///         match guard.try_io(&mut f) {
    ///             Ok(result) => return result,
    ///             Err(_would_block) => continue,
    ///         }
    ///     }
    /// }
    /// # }
    /// ```
    ///
    /// 闭包只有在已经对这个文件描述符执行过底层 I/O 操作，并且该操作因为描述符
    /// 暂不可用而失败时，才应该返回 [`WouldBlock`]。在其他情况下返回
    /// [`WouldBlock`] 会错误清除 Tokio 记录的就绪位，可能导致后续任务错过本来
    /// 仍然有效的通知。
    ///
    /// 闭包中应直接调用底层对象的非阻塞系统调用或等价方法，不应再调用 Tokio
    /// [`AsyncFd`] 自身提供的等待或 `try_io` 方法。嵌套操作会让同一就绪位被多层
    /// 逻辑同时消费，破坏运行时就绪状态与真实文件描述符状态之间的对应关系。
    ///
    /// 该方法不适合组合关注集合。闭包应该只执行一种方向的 I/O 操作，因此也只应
    /// 依赖一个就绪状态。传入组合关注集合可能使运行时无法判断应清除哪个方向，
    /// 进而导致 `panic` 或永久等待。
    ///
    /// # 示例
    ///
    /// 下面的示例向内部 [`std::net::UdpSocket`] 发送字节。`async_io` 会等待写就绪，
    /// 并在发送操作实际返回 `WouldBlock` 时自动重新等待；它与 [`try_io`] 示例中的
    /// 手写循环等价。
    ///
    /// ```no_run
    /// use tokio::io::{Interest, unix::AsyncFd};
    ///
    /// use std::io;
    /// use std::net::UdpSocket;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let socket = UdpSocket::bind("0.0.0.0:8080")?;
    ///     socket.set_nonblocking(true)?;
    ///     let async_fd = AsyncFd::new(socket)?;
    ///
    ///     let written = async_fd
    ///         .async_io(Interest::WRITABLE, |inner| inner.send(&[1, 2]))
    ///         .await?;
    ///
    ///     println!("wrote {written} bytes");
    ///
    ///     Ok(())
    /// }
    /// ```
    ///
    /// [`try_io`]: AsyncFdReadyGuard::try_io
    /// [`WouldBlock`]: std::io::ErrorKind::WouldBlock
    pub async fn async_io<R>(
        &self,
        interest: Interest,
        mut f: impl FnMut(&T) -> io::Result<R>,
    ) -> io::Result<R> {
        self.registration
            .async_io(interest, || f(self.get_ref()))
            .await
    }

    /// 使用调用者提供的 I/O 操作读写文件描述符，并允许闭包可变访问内部对象。
    ///
    /// 行为与 [`async_io`] 相同；区别是闭包接收 `&mut T`，适合底层类型需要在每次
    /// 系统调用后同步更新缓冲区、游标或其他内部状态的封装。
    ///
    /// [`async_io`]: AsyncFd::async_io
    pub async fn async_io_mut<R>(
        &mut self,
        interest: Interest,
        mut f: impl FnMut(&mut T) -> io::Result<R>,
    ) -> io::Result<R> {
        self.registration
            .async_io(interest, || f(self.inner.as_mut().unwrap()))
            .await
    }

    /// 在当前已记录就绪的前提下，尝试执行调用者提供的 I/O 操作。
    ///
    /// 如果指定方向当前有就绪位，闭包会被调用。闭包应直接执行底层非阻塞 I/O；
    /// 如果操作发现描述符实际上还不可用，应返回 `WouldBlock`，此时 `try_io` 会
    /// 清除该方向的就绪位。闭包的其他返回值会原样作为该方法的结果。
    ///
    /// 如果指定方向没有已记录的就绪位，闭包不会被调用，并直接返回
    /// `WouldBlock` 错误。
    ///
    /// 闭包只有在已经对该文件描述符执行过底层 I/O，且系统调用因为暂不可用失败时，
    /// 才应该返回 `WouldBlock`。把业务层面的重试、协议状态不足或其他错误伪装成
    /// `WouldBlock`，会错误清除 Tokio 侧就绪位并造成后续等待行为异常。
    ///
    /// 闭包中不应再调用 Tokio `AsyncFd` 类型自身的方法执行 I/O；应只触碰内部对象
    /// 或直接系统调用。这样才能保证只有这一层逻辑负责消费和清理就绪状态。
    ///
    /// 该方法不适合组合关注集合。闭包应只执行一种方向的 I/O 操作，也只依赖一个
    /// 就绪状态；组合关注集合会让“哪个方向需要清除”变得不明确，可能导致 `panic`
    /// 或永久等待。
    pub fn try_io<R>(
        &self,
        interest: Interest,
        f: impl FnOnce(&T) -> io::Result<R>,
    ) -> io::Result<R> {
        self.registration
            .try_io(interest, || f(self.inner.as_ref().unwrap()))
    }

    /// 在当前已记录就绪的前提下，尝试执行调用者提供的可变 I/O 操作。
    ///
    /// 行为与 [`try_io`] 相同；区别是闭包接收 `&mut T`，可在一次非阻塞系统调用
    /// 前后同步更新内部对象状态。
    ///
    /// [`try_io`]: AsyncFd::try_io
    pub fn try_io_mut<R>(
        &mut self,
        interest: Interest,
        f: impl FnOnce(&mut T) -> io::Result<R>,
    ) -> io::Result<R> {
        self.registration
            .try_io(interest, || f(self.inner.as_mut().unwrap()))
    }
}

impl<T: AsRawFd> AsRawFd for AsyncFd<T> {
    fn as_raw_fd(&self) -> RawFd {
        self.inner.as_ref().unwrap().as_raw_fd()
    }
}

impl<T: AsRawFd> std::os::unix::io::AsFd for AsyncFd<T> {
    fn as_fd(&self) -> std::os::unix::io::BorrowedFd<'_> {
        unsafe { std::os::unix::io::BorrowedFd::borrow_raw(self.as_raw_fd()) }
    }
}

impl<T: std::fmt::Debug + AsRawFd> std::fmt::Debug for AsyncFd<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AsyncFd")
            .field("inner", &self.inner)
            .finish()
    }
}

impl<T: AsRawFd> Drop for AsyncFd<T> {
    fn drop(&mut self) {
        let _ = self.take_inner();
    }
}

impl<'a, Inner: AsRawFd> AsyncFdReadyGuard<'a, Inner> {
    /// 告诉 Tokio：该文件描述符已经不再满足当前守卫记录的就绪状态。
    ///
    /// 调用后，守卫中保存的所有就绪位都会被清除，Tokio 会重新等待操作系统下一次
    /// 边沿触发通知。该方法通常配合 [`AsyncFd::readable`] 和
    /// [`AsyncFd::writable`] 返回的守卫使用。
    ///
    /// 只有代码已经实际观察到文件描述符不再就绪时才能调用它。例如读操作成功并不意味着
    /// 读就绪已经耗尽；只有读操作返回 `WouldBlock` 或等价的“当前无法继续”结果时，
    /// 才应清除读就绪。
    ///
    /// 该方法只清除创建当前守卫之前已经记录到守卫内的就绪事件。如果 I/O
    /// 资源在守卫创建之后、调用 `clear_ready` 之前再次变为就绪，新的事件不会被
    /// 这次清理误删。
    pub fn clear_ready(&mut self) {
        if let Some(event) = self.event.take() {
            self.async_fd.registration.clear_readiness(event);
        }
    }

    /// 告诉 Tokio：该文件描述符已经不再满足指定的就绪状态。
    ///
    /// 该方法会只清除与 `ready` 参数匹配的内部就绪位，并保留守卫中其他仍可能
    /// 有效的就绪位。使用 [`AsyncFd::ready`] 等待
    /// `Interest::READABLE | Interest::WRITABLE` 这类组合关注集合时，它比
    /// [`clear_ready`](Self::clear_ready) 更精确。
    ///
    /// 只有代码实际观察到指定方向不再就绪时才能调用它。不要因为一次读成功就清除
    /// `Ready::READABLE`；只有读返回 `WouldBlock` 时才说明读就绪被耗尽。组合
    /// 组合关注集合下应只清除已经阻塞的方向，例如读阻塞时只清除 `Ready::READABLE`，
    /// 保留可能仍可用的 `Ready::WRITABLE`。
    ///
    /// 该方法只清除创建当前守卫之前已经记录到守卫内的匹配事件。如果 I/O
    /// 资源在守卫创建之后、调用 `clear_ready_matching` 之前再次变为就绪，新的
    /// 事件不会被这次清理误删。
    ///
    /// # 示例
    ///
    /// 在同一个任务中不拆分 [`std::net::TcpStream`]，同时处理读方向和写方向。
    ///
    /// ```no_run
    /// use std::error::Error;
    /// use std::io;
    /// use std::io::{Read, Write};
    /// use std::net::TcpStream;
    /// use tokio::io::unix::AsyncFd;
    /// use tokio::io::{Interest, Ready};
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let stream = TcpStream::connect("127.0.0.1:8080")?;
    ///     stream.set_nonblocking(true)?;
    ///     let stream = AsyncFd::new(stream)?;
    ///
    ///     loop {
    ///         let mut guard = stream
    ///             .ready(Interest::READABLE | Interest::WRITABLE)
    ///             .await?;
    ///
    ///         if guard.ready().is_readable() {
    ///             let mut data = vec![0; 1024];
    ///             // 收到读就绪后仍要真正尝试读；假阳性会在这里表现为 `WouldBlock`。
    ///             match stream.get_ref().read(&mut data) {
    ///                 Ok(n) => {
    ///                     println!("read {} bytes", n);
    ///                 }
    ///                 Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                     // 读方向已经被证明暂时不可用，但写方向可能仍可推进。
    ///                     // 因此只清除读就绪。
    ///                     guard.clear_ready_matching(Ready::READABLE);
    ///                     continue;
    ///                 }
    ///                 Err(e) => {
    ///                     return Err(e.into());
    ///                 }
    ///             }
    ///         }
    ///
    ///         if guard.ready().is_writable() {
    ///             // 收到写就绪后仍要真正尝试写；假阳性会在这里表现为 `WouldBlock`。
    ///             match stream.get_ref().write(b"hello world") {
    ///                 Ok(n) => {
    ///                     println!("write {} bytes", n);
    ///                 }
    ///                 Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                     // 写方向已经被证明暂时不可用，但读方向可能仍可推进。
    ///                     // 因此只清除写就绪。
    ///                     guard.clear_ready_matching(Ready::WRITABLE);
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
    pub fn clear_ready_matching(&mut self, ready: Ready) {
        if let Some(mut event) = self.event.take() {
            self.async_fd
                .registration
                .clear_readiness(event.with_ready(ready));

            // 刚清除的就绪位已经失效；保留事件中尚未被证明失效的其他方向。
            event.ready = event.ready - ready;

            if !event.ready.is_empty() {
                self.event = Some(event);
            }
        }
    }

    /// 在调用者明确希望保留当前就绪位时调用。
    ///
    /// 该方法本身不做任何状态修改，但它让 `#[must_use]` 的语义变得明确：
    /// 调用者已经检查过守卫，并决定当前就绪通知仍应留给后续操作或其他任务使用。
    pub fn retain_ready(&mut self) {
        // 保留就绪位，不修改运行时中的就绪缓存。
    }

    /// 返回该守卫当前关联的 [`Ready`] 值。
    ///
    /// 如果已经对该守卫调用过 [`AsyncFdReadyGuard::clear_ready`]，则返回空就绪
    /// 集合。调用 [`AsyncFdReadyGuard::clear_ready_matching`] 后，只会移除被指定
    /// 清除的位，其他位仍可从这里观察到。
    ///
    /// [`Ready`]: crate::io::Ready
    pub fn ready(&self) -> Ready {
        match &self.event {
            Some(event) => event.ready,
            None => Ready::EMPTY,
        }
    }

    /// 执行调用者提供的 I/O 操作，并根据 `WouldBlock` 结果维护就绪状态。
    ///
    /// 如果 `f` 返回 [`WouldBlock`]，该守卫关联的就绪状态会被清除，方法返回
    /// `Err(TryIoError)`。这表示刚才观察到的通知已经不足以推进操作，调用者通常
    /// 需要再次等待 [`AsyncFd`]。
    ///
    /// 该方法的核心价值是把底层文件描述符的真实状态与 Tokio 侧就绪缓存保持同步：只有
    /// 闭包实际执行底层 I/O 并得到 [`WouldBlock`] 时，才清理 Tokio 侧状态。
    /// 调用者必须保证 `f` 中操作的是产生当前 [`AsyncFdReadyGuard`] 的同一个
    /// 文件描述符，并且只有在该文件描述符不再满足本次等待的就绪条件时才返回
    /// [`WouldBlock`]。
    ///
    /// # 示例
    ///
    /// 下面的示例向内部 [`std::net::UdpSocket`] 发送字节。示例显式展示了等待写就绪、
    /// 执行发送、在发送返回 `WouldBlock` 时重新等待的完整循环。相同逻辑也可以用
    /// [`AsyncFd::async_io`] 写得更短。
    ///
    /// ```no_run
    /// use tokio::io::unix::AsyncFd;
    ///
    /// use std::io;
    /// use std::net::UdpSocket;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let socket = UdpSocket::bind("0.0.0.0:8080")?;
    ///     socket.set_nonblocking(true)?;
    ///     let async_fd = AsyncFd::new(socket)?;
    ///
    ///     let written = loop {
    ///         let mut guard = async_fd.writable().await?;
    ///         match guard.try_io(|inner| inner.get_ref().send(&[1, 2])) {
    ///             Ok(result) => {
    ///                 break result?;
    ///             }
    ///             Err(_would_block) => {
    ///                 // `try_io` 已经清除了文件描述符对应的就绪位。
    ///                 continue;
    ///             }
    ///         }
    ///     };
    ///
    ///     println!("wrote {written} bytes");
    ///
    ///     Ok(())
    /// }
    /// ```
    ///
    /// [`WouldBlock`]: std::io::ErrorKind::WouldBlock
    // 兼容 0.x 时代的旧名称，便于 rustdoc 搜索旧接口。
    #[cfg_attr(docsrs, doc(alias = "with_io"))]
    pub fn try_io<R>(
        &mut self,
        f: impl FnOnce(&'a AsyncFd<Inner>) -> io::Result<R>,
    ) -> Result<io::Result<R>, TryIoError> {
        let result = f(self.async_fd);

        match result {
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                self.clear_ready();
                Err(TryIoError(()))
            }
            result => Ok(result),
        }
    }

    /// 返回内部 [`AsyncFd`] 的共享引用。
    pub fn get_ref(&self) -> &'a AsyncFd<Inner> {
        self.async_fd
    }

    /// 返回内部 [`AsyncFd`] 持有的底层对象共享引用。
    pub fn get_inner(&self) -> &'a Inner {
        self.get_ref().get_ref()
    }
}

impl<'a, Inner: AsRawFd> AsyncFdReadyMutGuard<'a, Inner> {
    /// 告诉 Tokio：该文件描述符已经不再满足当前守卫记录的就绪状态。
    ///
    /// 调用后，守卫中保存的所有就绪位都会被清除，Tokio 会重新等待操作系统下一次
    /// 边沿触发通知。该方法通常配合 [`AsyncFd::readable_mut`] 和
    /// [`AsyncFd::writable_mut`] 返回的守卫使用。
    ///
    /// 只有代码已经实际观察到文件描述符不再就绪时才能调用它。例如写操作成功并不意味着
    /// 写就绪已经耗尽；只有写操作返回 `WouldBlock` 或等价的“当前无法继续”结果时，
    /// 才应清除写就绪。
    ///
    /// 该方法只清除创建当前守卫之前已经记录到守卫内的就绪事件。如果 I/O
    /// 资源在守卫创建之后、调用 `clear_ready` 之前再次变为就绪，新的事件不会被
    /// 这次清理误删。
    pub fn clear_ready(&mut self) {
        if let Some(event) = self.event.take() {
            self.async_fd.registration.clear_readiness(event);
        }
    }

    /// 告诉 Tokio：该文件描述符已经不再满足指定的就绪状态。
    ///
    /// 该方法会只清除与 `ready` 参数匹配的内部就绪位，并保留守卫中其他仍可能
    /// 有效的就绪位。使用 [`AsyncFd::ready_mut`] 等待
    /// `Interest::READABLE | Interest::WRITABLE` 这类组合关注集合时，它比
    /// [`clear_ready`](Self::clear_ready) 更精确。
    ///
    /// 只有代码实际观察到指定方向不再就绪时才能调用它。不要因为一次写成功就清除
    /// `Ready::WRITABLE`；只有写返回 `WouldBlock` 时才说明写就绪被耗尽。组合
    /// 组合关注集合下应只清除已经阻塞的方向，例如读阻塞时只清除 `Ready::READABLE`，
    /// 保留可能仍可用的 `Ready::WRITABLE`。
    ///
    /// 该方法只清除创建当前守卫之前已经记录到守卫内的匹配事件。如果 I/O
    /// 资源在守卫创建之后、调用 `clear_ready_matching` 之前再次变为就绪，新的
    /// 事件不会被这次清理误删。
    ///
    /// # 示例
    ///
    /// 在同一个任务中不拆分 [`std::net::TcpStream`]，同时处理读方向和写方向。
    ///
    /// ```no_run
    /// use std::error::Error;
    /// use std::io;
    /// use std::io::{Read, Write};
    /// use std::net::TcpStream;
    /// use tokio::io::unix::AsyncFd;
    /// use tokio::io::{Interest, Ready};
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn Error>> {
    ///     let stream = TcpStream::connect("127.0.0.1:8080")?;
    ///     stream.set_nonblocking(true)?;
    ///     let mut stream = AsyncFd::new(stream)?;
    ///
    ///     loop {
    ///         let mut guard = stream
    ///             .ready_mut(Interest::READABLE | Interest::WRITABLE)
    ///             .await?;
    ///
    ///         if guard.ready().is_readable() {
    ///             let mut data = vec![0; 1024];
    ///             // 收到读就绪后仍要真正尝试读；假阳性会在这里表现为 `WouldBlock`。
    ///             match guard.get_inner_mut().read(&mut data) {
    ///                 Ok(n) => {
    ///                     println!("read {} bytes", n);
    ///                 }
    ///                 Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                     // 读方向已经被证明暂时不可用，但写方向可能仍可推进。
    ///                     // 因此只清除读就绪。
    ///                     guard.clear_ready_matching(Ready::READABLE);
    ///                     continue;
    ///                 }
    ///                 Err(e) => {
    ///                     return Err(e.into());
    ///                 }
    ///             }
    ///         }
    ///
    ///         if guard.ready().is_writable() {
    ///             // 收到写就绪后仍要真正尝试写；假阳性会在这里表现为 `WouldBlock`。
    ///             match guard.get_inner_mut().write(b"hello world") {
    ///                 Ok(n) => {
    ///                     println!("write {} bytes", n);
    ///                 }
    ///                 Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
    ///                     // 写方向已经被证明暂时不可用，但读方向可能仍可推进。
    ///                     // 因此只清除写就绪。
    ///                     guard.clear_ready_matching(Ready::WRITABLE);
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
    pub fn clear_ready_matching(&mut self, ready: Ready) {
        if let Some(mut event) = self.event.take() {
            self.async_fd
                .registration
                .clear_readiness(event.with_ready(ready));

            // 刚清除的就绪位已经失效；保留事件中尚未被证明失效的其他方向。
            event.ready = event.ready - ready;

            if !event.ready.is_empty() {
                self.event = Some(event);
            }
        }
    }

    /// 在调用者明确希望保留当前就绪位时调用。
    ///
    /// 该方法本身不做任何状态修改，但它让 `#[must_use]` 的语义变得明确：
    /// 调用者已经检查过守卫，并决定当前就绪通知仍应留给后续操作使用。
    pub fn retain_ready(&mut self) {
        // 保留就绪位，不修改运行时中的就绪缓存。
    }

    /// 返回该守卫当前关联的 [`Ready`] 值。
    ///
    /// 如果已经对该守卫调用过 [`AsyncFdReadyMutGuard::clear_ready`]，则返回空就绪
    /// 集合。调用 [`AsyncFdReadyMutGuard::clear_ready_matching`] 后，只会移除被指定
    /// 清除的位，其他位仍可从这里观察到。
    ///
    /// [`Ready`]: super::Ready
    pub fn ready(&self) -> Ready {
        match &self.event {
            Some(event) => event.ready,
            None => Ready::EMPTY,
        }
    }

    /// 执行调用者提供的 I/O 操作，并根据 `WouldBlock` 结果维护就绪状态。
    ///
    /// 如果 `f` 返回 [`WouldBlock`]，该守卫关联的就绪状态会被清除，方法返回
    /// `Err(TryIoError)`。这表示刚才观察到的通知已经不足以推进操作，调用者通常
    /// 需要再次等待 [`AsyncFd`]。
    ///
    /// 该方法的核心价值是把底层文件描述符的真实状态与 Tokio 侧就绪缓存保持同步：只有
    /// 闭包实际执行底层 I/O 并得到 [`WouldBlock`] 时，才清理 Tokio 侧状态。
    /// 调用者必须保证 `f` 中操作的是产生当前 [`AsyncFdReadyMutGuard`] 的同一个
    /// 文件描述符，并且只有在该文件描述符不再满足本次等待的就绪条件时才返回
    /// [`WouldBlock`]。
    ///
    /// [`WouldBlock`]: std::io::ErrorKind::WouldBlock
    pub fn try_io<R>(
        &mut self,
        f: impl FnOnce(&mut AsyncFd<Inner>) -> io::Result<R>,
    ) -> Result<io::Result<R>, TryIoError> {
        let result = f(self.async_fd);

        match result {
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                self.clear_ready();
                Err(TryIoError(()))
            }
            result => Ok(result),
        }
    }

    /// 返回内部 [`AsyncFd`] 的共享引用。
    pub fn get_ref(&self) -> &AsyncFd<Inner> {
        self.async_fd
    }

    /// 返回内部 [`AsyncFd`] 的可变引用。
    pub fn get_mut(&mut self) -> &mut AsyncFd<Inner> {
        self.async_fd
    }

    /// 返回内部 [`AsyncFd`] 持有的底层对象共享引用。
    pub fn get_inner(&self) -> &Inner {
        self.get_ref().get_ref()
    }

    /// 返回内部 [`AsyncFd`] 持有的底层对象可变引用。
    pub fn get_inner_mut(&mut self) -> &mut Inner {
        self.get_mut().get_mut()
    }
}

impl<'a, T: std::fmt::Debug + AsRawFd> std::fmt::Debug for AsyncFdReadyGuard<'a, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadyGuard")
            .field("async_fd", &self.async_fd)
            .finish()
    }
}

impl<'a, T: std::fmt::Debug + AsRawFd> std::fmt::Debug for AsyncFdReadyMutGuard<'a, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MutReadyGuard")
            .field("async_fd", &self.async_fd)
            .finish()
    }
}

/// [`try_io`] 在底层 I/O 操作返回 `WouldBlock` 时使用的错误类型。
///
/// 该错误表示闭包已经尝试执行一次真实 I/O，并观察到底层资源当前不可用。
/// 返回该错误的同时，对应守卫会清除已经被证明失效的就绪位，调用者应重新等待
/// 文件描述符进入就绪状态。
///
/// [`WouldBlock`]: std::io::ErrorKind::WouldBlock
/// [`try_io`]: method@AsyncFdReadyGuard::try_io
#[derive(Debug)]
pub struct TryIoError(());

/// [`try_new`] 或 [`try_with_interest`] 注册失败时返回的错误。
///
/// 错误中同时保留原始内部对象和具体 I/O 错误，保证注册失败不会悄悄丢失文件描述符
/// 所有权。调用者可以通过 [`AsyncFdTryNewError::into_parts`] 取回两者。
///
/// [`try_new`]: AsyncFd::try_new
/// [`try_with_interest`]: AsyncFd::try_with_interest
pub struct AsyncFdTryNewError<T> {
    inner: T,
    cause: io::Error,
}

impl<T> AsyncFdTryNewError<T> {
    /// 返回传给 [`try_new`] 或 [`try_with_interest`] 的原始对象，以及导致注册失败的
    /// I/O 错误。
    ///
    /// 该方法用于错误恢复路径：调用者可以继续持有并关闭原始对象，也可以根据错误
    /// 类型选择稍后重试注册。
    ///
    /// [`try_new`]: AsyncFd::try_new
    /// [`try_with_interest`]: AsyncFd::try_with_interest
    pub fn into_parts(self) -> (T, io::Error) {
        (self.inner, self.cause)
    }
}

impl<T> fmt::Display for AsyncFdTryNewError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.cause, f)
    }
}

impl<T> fmt::Debug for AsyncFdTryNewError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.cause, f)
    }
}

impl<T> Error for AsyncFdTryNewError<T> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.cause)
    }
}

impl<T> From<AsyncFdTryNewError<T>> for io::Error {
    fn from(value: AsyncFdTryNewError<T>) -> Self {
        value.cause
    }
}
