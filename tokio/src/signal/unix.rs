//! Unix 平台专用的信号处理类型。
//!
//! 该模块只在 Unix 平台定义，提供用于接收 OS 信号通知的核心 `Signal` 类型，并把进程级信号处理器、
//! 运行时 signal driver 以及 watch channel 监听器串联起来。

#![cfg(unix)]
#![cfg_attr(docsrs, doc(cfg(all(unix, feature = "signal"))))]

use crate::runtime::scheduler;
use crate::runtime::signal::Handle;
use crate::signal::registry::{globals, EventId, EventInfo, Globals, Storage};
use crate::signal::RxFuture;
use crate::sync::watch;

use mio::net::UnixStream;
use std::io::{self, Error, ErrorKind, Write};
use std::sync::OnceLock;
use std::task::{Context, Poll};

#[cfg(not(any(target_os = "linux", target_os = "illumos")))]
pub(crate) struct OsStorage([SignalInfo; 33]);

#[cfg(any(target_os = "linux", target_os = "illumos"))]
pub(crate) struct OsStorage(Box<[SignalInfo]>);

impl OsStorage {
    fn get(&self, id: EventId) -> Option<&SignalInfo> {
        self.0.get(id - 1)
    }
}

impl Default for OsStorage {
    fn default() -> Self {
        // 每个 Unix 平台都至少提供编号 1 到 33 的可靠信号槽。
        #[cfg(not(any(target_os = "linux", target_os = "illumos")))]
        let inner = std::array::from_fn(|_| SignalInfo::default());

        // Linux 和 illumos 还提供额外的实时信号。Solaris 可能也满足该条件，但启用前需要单独验证。
        #[cfg(any(target_os = "linux", target_os = "illumos"))]
        let inner = std::iter::repeat_with(SignalInfo::default)
            .take(libc::SIGRTMAX() as usize)
            .collect();

        Self(inner)
    }
}

impl Storage for OsStorage {
    fn event_info(&self, id: EventId) -> Option<&EventInfo> {
        self.get(id).map(|si| &si.event_info)
    }

    fn for_each<'a, F>(&'a self, f: F)
    where
        F: FnMut(&'a EventInfo),
    {
        self.0.iter().map(|si| &si.event_info).for_each(f);
    }
}

#[derive(Debug)]
pub(crate) struct OsExtraData {
    sender: UnixStream,
    pub(crate) receiver: UnixStream,
}

impl Default for OsExtraData {
    fn default() -> Self {
        let (receiver, sender) = UnixStream::pair().expect("failed to create UnixStream");

        Self { sender, receiver }
    }
}

/// 表示要监听的具体 OS 信号类型。
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub struct SignalKind(libc::c_int);

impl SignalKind {
    /// 允许监听任意有效的 OS 信号编号。
    ///
    /// 这可用于监听平台特有、但 Tokio 没有提供专门构造函数的信号。
    /// ```rust,no_run
    /// # use tokio::signal::unix::SignalKind;
    /// # let signum = -1;
    /// // let signum = libc::OS_SPECIFIC_SIGNAL;
    /// let kind = SignalKind::from_raw(signum);
    /// ```
    // 公开 API 使用 `std::os::raw::c_int`，避免暴露 `libc` 中理论上非稳定的类型别名。
    // 当前 `libc::c_int` 与 `std::os::raw::c_int` 是同一类型，未来通常也不太可能变化；但从语义上说，
    // `libc` 仍可能在 minor 版本中调整别名定义。更多背景见
    // <https://github.com/tokio-rs/tokio/issues/3767>。
    pub const fn from_raw(signum: std::os::raw::c_int) -> Self {
        Self(signum as libc::c_int)
    }

    /// 返回该信号的原始数字编号。
    ///
    /// ```rust
    /// # use tokio::signal::unix::SignalKind;
    /// let kind = SignalKind::interrupt();
    /// assert_eq!(kind.as_raw_value(), libc::SIGINT);
    /// ```
    pub const fn as_raw_value(&self) -> std::os::raw::c_int {
        self.0
    }

    /// 表示 `SIGALRM` 信号。
    ///
    /// Unix 系统会在实时计时器到期时发送该信号。默认行为通常是终止进程。
    pub const fn alarm() -> Self {
        Self(libc::SIGALRM)
    }

    /// 表示 `SIGCHLD` 信号。
    ///
    /// Unix 系统会在子进程状态变化时发送该信号。默认行为通常是忽略它；Tokio 的 process 模块会复用
    /// 该信号来驱动子进程 reap。
    pub const fn child() -> Self {
        Self(libc::SIGCHLD)
    }

    /// 表示 `SIGHUP` 信号。
    ///
    /// Unix 系统会在终端断开连接时发送该信号。默认行为通常是终止进程。
    pub const fn hangup() -> Self {
        Self(libc::SIGHUP)
    }

    /// 表示 `SIGINFO` 信号。
    ///
    /// 支持该信号的 Unix 系统会用它请求进程输出状态信息。默认行为通常是忽略它。
    #[cfg(any(
        target_os = "dragonfly",
        target_os = "freebsd",
        target_os = "macos",
        target_os = "netbsd",
        target_os = "openbsd",
        target_os = "illumos"
    ))]
    pub const fn info() -> Self {
        Self(libc::SIGINFO)
    }

    /// 表示 `SIGINT` 信号。
    ///
    /// Unix 系统会用该信号中断程序，例如终端中的 `CTRL+C`。默认行为通常是终止进程。
    pub const fn interrupt() -> Self {
        Self(libc::SIGINT)
    }

    #[cfg(target_os = "haiku")]
    /// 表示 `SIGPOLL` 信号。
    ///
    /// POSIX 系统会在某些文件描述符上可执行 I/O 操作时发送该信号。默认行为通常是忽略它。
    pub const fn io() -> Self {
        Self(libc::SIGPOLL)
    }
    #[cfg(not(target_os = "haiku"))]
    /// 表示 `SIGIO` 信号。
    ///
    /// Unix 系统会在某些文件描述符上可执行 I/O 操作时发送该信号。默认行为通常是忽略它。
    pub const fn io() -> Self {
        Self(libc::SIGIO)
    }

    /// 表示 `SIGPIPE` 信号。
    ///
    /// Unix 系统会在进程尝试写入没有读端的管道时发送该信号。默认行为通常是终止进程。
    pub const fn pipe() -> Self {
        Self(libc::SIGPIPE)
    }

    /// 表示 `SIGQUIT` 信号。
    ///
    /// Unix 系统会用该信号请求进程退出，并通常在退出时生成 core dump。默认行为是终止进程。
    pub const fn quit() -> Self {
        Self(libc::SIGQUIT)
    }

    /// 表示 `SIGTERM` 信号。
    ///
    /// Unix 系统会用该信号请求进程优雅关闭。默认行为通常是终止进程。
    pub const fn terminate() -> Self {
        Self(libc::SIGTERM)
    }

    /// 表示 `SIGUSR1` 信号。
    ///
    /// 这是 Unix 的用户自定义信号。默认行为通常是终止进程。
    pub const fn user_defined1() -> Self {
        Self(libc::SIGUSR1)
    }

    /// 表示 `SIGUSR2` 信号。
    ///
    /// 这是 Unix 的用户自定义信号。默认行为通常是终止进程。
    pub const fn user_defined2() -> Self {
        Self(libc::SIGUSR2)
    }

    /// 表示 `SIGWINCH` 信号。
    ///
    /// Unix 系统会在终端窗口大小变化时发送该信号。默认行为通常是忽略它。
    pub const fn window_change() -> Self {
        Self(libc::SIGWINCH)
    }
}

impl From<std::os::raw::c_int> for SignalKind {
    fn from(signum: std::os::raw::c_int) -> Self {
        Self::from_raw(signum as libc::c_int)
    }
}

impl From<SignalKind> for std::os::raw::c_int {
    fn from(kind: SignalKind) -> Self {
        kind.as_raw_value()
    }
}

#[derive(Default)]
pub(crate) struct SignalInfo {
    event_info: EventInfo,
    init: OnceLock<Result<(), Option<i32>>>,
}

/// 本模块为所有已注册信号共用的全局信号处理器。
///
/// 该处理器只执行 async-signal-safe 的最小工作：
///
/// 1. 标记某个具体信号已经到达。
/// 2. 向管道写入一个字节以唤醒运行时 signal driver。
///
/// 真正的 watch channel 广播会在 driver 被唤醒后执行，避免在 Unix 信号处理器中做非安全操作。
fn action(globals: &'static Globals, signal: libc::c_int) {
    globals.record_event(signal as EventId);

    // 写入唤醒字节；如果失败，合理情况下通常是管道已满，而管道已满本身也意味着 driver 会被唤醒。
    let mut sender = &globals.sender;
    drop(sender.write(&[1]));
}

/// 允许本模块接收指定 `signal` 的通知。
///
/// 第一次启用某个信号时会向 `signal_hook_registry` 注册全局处理器；之后同类信号会复用同一个
/// `SignalInfo::init` 结果。注册失败会被缓存并在后续调用中继续返回，避免不同监听器看到不一致状态。
fn signal_enable(signal: SignalKind, handle: &Handle) -> io::Result<()> {
    let signal = signal.0;
    if signal <= 0 || signal_hook_registry::FORBIDDEN.contains(&signal) {
        return Err(Error::new(
            ErrorKind::Other,
            format!("Refusing to register signal {signal}"),
        ));
    }

    // 必须存在正在运行的 signal driver，否则即使 OS handler 捕获到信号，也没有任务负责 drain 管道并广播。
    handle.check_inner()?;

    let globals = globals();
    let siginfo = match globals.storage().get(signal as EventId) {
        Some(slot) => slot,
        None => return Err(io::Error::new(io::ErrorKind::Other, "signal too large")),
    };

    siginfo
        .init
        .get_or_init(|| {
            // 安全性：`action` 只执行 async-signal-safe 的原子标记和管道写入，闭包捕获的是
            // `'static` 全局状态引用以及信号编号，不捕获栈引用。
            unsafe { signal_hook_registry::register(signal, move || action(globals, signal)) }
                .map(|_| ())
                .map_err(|e| e.raw_os_error())
        })
        .map_err(|e| {
            e.map_or_else(
                || Error::new(ErrorKind::Other, "registering signal handler failed"),
                Error::from_raw_os_error,
            )
        })
}

/// 用于接收某一种 OS 信号的监听器。
///
/// 可以通过 [`SignalStream`] 把该监听器转换为 `Stream`。
///
/// [`SignalStream`]: https://docs.rs/tokio-stream/latest/tokio_stream/wrappers/struct.SignalStream.html
///
/// Unix 信号处理涉及进程全局 handler、内核合并和默认动作替换，`Signal` 也继承了这些限制。使用时应
/// 特别注意以下语义：
///
/// * Unix 信号本身就可能被合并，`Signal` 流同样会合并通知。即使本进程的信号处理器运行了多次，
///   `Signal` 也可能只返回一次通知。具体来说，下一次 `poll` 之前到达的所有通知都会合并为一个
///   `poll` 返回项；一旦 `poll` 已经观察到该项，之后再到达的信号会保证产生新的项。
///
///   换句话说，从监听器中取出的每个元素都代表 *至少一个* 信号，但可能对应多次真实投递。
///
/// * 信号处理整体并不适合作为高吞吐消息通道。Tokio 尽量降低开销，但应用不应设计为同时打开海量信号
///   channel。
///
/// 如果这些限制影响了应用场景，可以在仓库中提交 issue 讨论改进方案。
///
/// # 注意事项
///
/// 第一次为某个信号类型注册 `Signal` 时，会安装一个 OS 信号处理器，并在整个进程生命周期内替换该信号的
/// 默认平台行为。
///
/// 例如，Unix 系统默认会在收到 `SIGINT` 时终止进程。但创建监听该信号的 `Signal` 后，后续到达的
/// `SIGINT` 会被转换成流事件，进程继续执行。**即使该 `Signal` 实例被丢弃，后续 `SIGINT` 仍会被
/// Tokio 捕获，默认平台行为不会被恢复**。
///
/// 因此，应用在监听特定信号后，需要自行确保之后的关闭、忽略或转发行为符合预期。
///
/// # 示例
///
/// 等待 `SIGHUP`。
///
/// ```rust,no_run
/// use tokio::signal::unix::{signal, SignalKind};
///
/// #[tokio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     // 无限接收 hangup 信号的流。
///     let mut sig = signal(SignalKind::hangup())?;
///
///     // 每次收到 HUP 信号时打印。
///     loop {
///         sig.recv().await;
///         println!("got signal HUP");
///     }
/// }
/// ```
#[must_use = "streams do nothing unless polled"]
#[derive(Debug)]
pub struct Signal {
    inner: RxFuture,
}

/// 创建一个监听器，在当前进程收到指定 `kind` 信号时接收通知。
///
/// 该函数会创建绑定到当前运行时 signal driver 的监听器。`Signal` 是无限流：每当对应信号到达时，
/// 监听器会收到通知。完整限制见 `Signal` 文档；这里再次强调：
///
/// * Tokio 可能在内核已有合并之外继续合并信号通知。
/// * 一旦进程注册了信号处理器，底层 libc handler 不会再由 Tokio 注销。
///
/// 同一个信号编号可以创建多个 `Signal` 监听器。信号到达时，与该编号关联的所有 channel 都会收到通知。
///
/// # 错误
///
/// * 底层 C 函数因某种原因失败。
/// * 该具体信号此前初始化失败，且失败结果已被缓存。
/// * 该信号属于
///   [`signal_hook::FORBIDDEN`](fn@signal_hook_registry::register#panics)
///
/// # Panic
///
/// 如果当前没有已进入的 runtime driver，或未启用 `rt` feature，则该函数会 panic。
#[track_caller]
pub fn signal(kind: SignalKind) -> io::Result<Signal> {
    let handle = scheduler::Handle::current();
    let rx = signal_with_handle(kind, handle.driver().signal())?;

    Ok(Signal {
        inner: RxFuture::new(rx),
    })
}

pub(crate) fn signal_with_handle(
    kind: SignalKind,
    handle: &Handle,
) -> io::Result<watch::Receiver<()>> {
    // 只有在监听器即将注册时才启用 OS 信号投递，避免捕获到无人消费的信号。
    signal_enable(kind, handle)?;

    Ok(globals().register_listener(kind.0 as EventId))
}

impl Signal {
    /// 接收下一次信号通知事件。
    ///
    /// 虽然返回类型是 `Option<()>`，但实际不会返回 `None`。该返回类型已经成为公开 API 的一部分，
    /// 移除会造成破坏性变更。
    ///
    /// # 取消安全性
    ///
    /// 该方法是取消安全的。如果把它用作 [`tokio::select!`](crate::select) 中的事件分支，而其他分支
    /// 先完成，可以保证不会丢失已经到达的信号通知。
    ///
    /// # 示例
    ///
    /// 等待 `SIGHUP`。
    ///
    /// ```rust,no_run
    /// use tokio::signal::unix::{signal, SignalKind};
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn std::error::Error>> {
    ///     // 无限接收 hangup 信号的流。
    ///     let mut stream = signal(SignalKind::hangup())?;
    ///
    ///     // 每次收到 HUP 信号时打印。
    ///     loop {
    ///         stream.recv().await;
    ///         println!("got signal HUP");
    ///     }
    /// }
    /// ```
    pub async fn recv(&mut self) -> Option<()> {
        self.inner.recv().await;
        Some(())
    }

    /// 在 `async` 上下文之外以手动 poll 的方式接收下一次信号通知事件。
    ///
    /// 虽然返回类型是 `Option<()>`，但实际不会返回 `None`。该返回类型已经成为公开 API 的一部分，
    /// 移除会造成破坏性变更。
    ///
    /// # 示例
    ///
    /// 从手写 `Future` 中 poll：
    ///
    /// ```rust,no_run
    /// use std::pin::Pin;
    /// use std::future::Future;
    /// use std::task::{Context, Poll};
    /// use tokio::signal::unix::Signal;
    ///
    /// struct MyFuture {
    ///     signal: Signal,
    /// }
    ///
    /// impl Future for MyFuture {
    ///     type Output = Option<()>;
    ///
    ///     fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    ///         println!("polling MyFuture");
    ///         self.signal.poll_recv(cx)
    ///     }
    /// }
    /// ```
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<()>> {
        self.inner.poll_recv(cx).map(Some)
    }
}

// 内部抽象流接口，用于 process 模块在不依赖公开 stream wrapper 的情况下等待 `SIGCHLD`。
#[cfg(feature = "process")]
pub(crate) trait InternalStream {
    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<()>>;
}

#[cfg(feature = "process")]
impl InternalStream for Signal {
    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<()>> {
        self.poll_recv(cx)
    }
}

pub(crate) fn ctrl_c() -> io::Result<Signal> {
    signal(SignalKind::interrupt())
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn signal_enable_error_on_invalid_input() {
        let inputs = [-1, 0];

        for input in inputs {
            assert_eq!(
                signal_enable(SignalKind::from_raw(input), &Handle::default())
                    .unwrap_err()
                    .kind(),
                ErrorKind::Other,
            );
        }
    }

    #[test]
    fn signal_enable_error_on_forbidden_input() {
        let inputs = signal_hook_registry::FORBIDDEN;

        for &input in inputs {
            assert_eq!(
                signal_enable(SignalKind::from_raw(input), &Handle::default())
                    .unwrap_err()
                    .kind(),
                ErrorKind::Other,
            );
        }
    }

    #[test]
    fn from_c_int() {
        assert_eq!(SignalKind::from(2), SignalKind::interrupt());
    }

    #[test]
    fn into_c_int() {
        let value: std::os::raw::c_int = SignalKind::interrupt().into();
        assert_eq!(value, libc::SIGINT as _);
    }
}
