//! 在 Tokio 中等待 POSIX AIO 完成通知。

use crate::io::interest::Interest;
use crate::runtime::io::{ReadyEvent, Registration};
use crate::runtime::scheduler;
use mio::event::Source;
use mio::Registry;
use mio::Token;
use std::fmt;
use std::io;
use std::ops::{Deref, DerefMut};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::io::{AsRawFd, RawFd};
use std::task::{ready, Context, Poll};

/// 类似 [`mio::event::Source`]，但只用于 POSIX AIO。
///
/// 创建 [`Aio`] 时，调用方需要提供实现该特征的 AIO 控制块包装类型。实现者至少
/// 需要实现 [`AioSource::register`] 和 [`AioSource::register_borrowed`] 之一；
/// 新代码应优先实现借用文件描述符的 [`AioSource::register_borrowed`]，避免把 kqueue 文件描述符
/// 当作裸整数延长使用。
pub trait AioSource {
    /// 将该 AIO 事件源注册到 Tokio 反应器。
    ///
    /// # 安全性
    ///
    /// 该方法不破坏 Rust 内存安全，但不具备 I/O 资源安全性。如果 `kq` 指向的
    /// kqueue 文件描述符被关闭并被系统复用，事件源后续可能把完成通知投递到错误的
    /// 文件描述符上。新实现应改用 [`AioSource::register_borrowed`]，让借用生命周期
    /// 表达 kqueue 文件描述符的有效范围。
    #[deprecated(since = "1.52.0", note = "use register_borrowed instead")]
    fn register(&mut self, _kq: RawFd, _token: usize) {
        // 默认实现使只实现 `register_borrowed` 的新类型无需再实现已弃用的裸文件描述符注册入口。
        unimplemented!("Use AioSource::register_borrowed instead")
    }

    /// 将该 AIO 事件源注册到 Tokio 反应器，并借用 kqueue 文件描述符。
    fn register_borrowed(&mut self, kq: BorrowedFd<'_>, token: usize) {
        // 默认实现保留 1.52.0 之前只实现裸文件描述符 `register` 的类型的兼容性。
        #[allow(deprecated)]
        self.register(kq.as_raw_fd(), token)
    }

    /// 从 Tokio 反应器注销该 AIO 事件源。
    fn deregister(&mut self);
}

/// 包装用户提供的 [`AioSource`]，使其满足 Tokio I/O 驱动需要的
/// [`mio::event::Source`] 接口。
struct MioSource<T>(T);

impl<T: AioSource> Source for MioSource<T> {
    fn register(
        &mut self,
        registry: &Registry,
        token: Token,
        interests: mio::Interest,
    ) -> io::Result<()> {
        assert!(interests.is_aio() || interests.is_lio());
        self.0
            .register_borrowed(registry.as_fd(), usize::from(token));
        Ok(())
    }

    fn deregister(&mut self, _registry: &Registry) -> io::Result<()> {
        self.0.deregister();
        Ok(())
    }

    fn reregister(
        &mut self,
        registry: &Registry,
        token: Token,
        interests: mio::Interest,
    ) -> io::Result<()> {
        assert!(interests.is_aio() || interests.is_lio());
        self.0
            .register_borrowed(registry.as_fd(), usize::from(token));
        Ok(())
    }
}

/// 将 POSIX AIO 控制块关联到驱动它的反应器。
///
/// `Aio` 包装的类型必须实现 [`AioSource`]，这样反应器才能把 kqueue 令牌交给
/// 底层 AIO 控制块，并在完成通知到达时唤醒等待任务。
///
/// 包装的事件源可以通过 `Deref` 和 `DerefMut` 访问；调用方仍负责按照 POSIX AIO
/// API 的要求提交、检查和复用底层控制块。
///
/// ## 清除就绪状态
///
/// 如果 [`Aio::poll_ready`] 返回就绪，但调用方检查底层控制块后发现源尚未完全完成，
/// 可以调用 [`Aio::clear_ready`] 让 Tokio 重新等待下一次通知。该场景常见于
/// [`lio_listio`]：列表中的一部分操作完成时就可能产生 kevent，而调用方可能需要等
/// 所有元素都完成后才继续。
///
/// ## 平台
///
/// 只有 FreeBSD 提供基于 kqueue 通知的 POSIX AIO，因此 `Aio` 只在该操作系统上可用。
///
/// [`lio_listio`]: https://pubs.opengroup.org/onlinepubs/9699919799/functions/lio_listio.html
// 说明：POSIX AIO 与普通 kqueue 事件源不同；它不是通过 `kevent(2)` 注册事件，
// 而是在 `aiocb` 通过 `aio_read`、`aio_write` 等接口提交给内核时携带 kqueue
// 文件描述符。因此这里不能用 `AsyncFd` 包装 POSIX AIO。
//
// `Aio` 不需要实现 `Drop`。与其他 kqueue 事件源不同，直接丢弃底层 AIO 对象
// 就等价于停止后续通知。
pub struct Aio<E> {
    io: MioSource<E>,
    registration: Registration,
}

// ===== impl Aio =====

impl<E: AioSource> Aio<E> {
    /// 创建一个用于 POSIX AIO 函数的 `Aio`。
    ///
    /// 返回值会关联到默认反应器。该函数通常从 Tokio 运行时驱动的 `Future` 中调用，
    /// 此时运行时上下文已经隐式设置；脱离该上下文时，需要先通过
    /// [`Runtime::enter`](crate::runtime::Runtime::enter) 显式进入运行时。
    pub fn new_for_aio(io: E) -> io::Result<Self> {
        Self::new_with_interest(io, Interest::AIO)
    }

    /// 创建一个用于 [`lio_listio`] 的 `Aio`。
    ///
    /// 返回值会关联到默认反应器。该函数通常从 Tokio 运行时驱动的 `Future` 中调用，
    /// 此时运行时上下文已经隐式设置；脱离该上下文时，需要先通过
    /// [`Runtime::enter`](crate::runtime::Runtime::enter) 显式进入运行时。
    ///
    /// [`lio_listio`]: https://pubs.opengroup.org/onlinepubs/9699919799/functions/lio_listio.html
    pub fn new_for_lio(io: E) -> io::Result<Self> {
        Self::new_with_interest(io, Interest::LIO)
    }

    fn new_with_interest(io: E, interest: Interest) -> io::Result<Self> {
        let mut io = MioSource(io);
        let handle = scheduler::Handle::current();
        let registration = Registration::new_with_interest_and_handle(&mut io, interest, handle)?;
        Ok(Self { io, registration })
    }

    /// 告诉 Tokio：该 AIO 源当前不再就绪。
    ///
    /// 调用后，内部就绪位会被清除，Tokio 会等待操作系统下一次边沿触发通知。只有在
    /// 代码实际观察到源尚未完成或需要重新提交时才能调用它；否则如果操作系统不会再
    /// 发送后续通知，该源可能永久停留在等待状态。
    ///
    /// 普通 AIO 的 `aiocb` 通常只提交一次，因此很少需要清除就绪。它主要用于
    /// [`lio_listio`]：当列表中只有部分元素完成时，调用方若准备复用同一个结构并
    /// 再次轮询，应先调用 `clear_ready`，避免旧通知让下一轮等待立即返回。
    ///
    /// [`lio_listio`]: https://pubs.opengroup.org/onlinepubs/9699919799/functions/lio_listio.html
    pub fn clear_ready(&self, ev: AioEvent) {
        self.registration.clear_readiness(ev.0)
    }

    /// 销毁 [`Aio`] 并返回内部事件源。
    pub fn into_inner(self) -> E {
        self.io.0
    }

    /// 轮询 AIO 或 LIO 完成通知。
    ///
    /// 返回值含义如下：
    ///
    /// - `Poll::Pending`：底层操作尚未完成。这可能是因为操作系统仍在处理，也可能是
    ///   控制块还没有提交到操作系统。
    /// - `Poll::Ready(Ok(_))`：底层操作已经产生完成通知。
    /// - `Poll::Ready(Err(_))`：反应器已经关闭。这不表示底层 AIO 操作本身失败；
    ///   调用方仍需通过 POSIX AIO 的完成查询接口获取真实操作结果。
    ///
    /// 当返回 `Poll::Pending` 时，传入 [`Context`] 中的 `Waker` 会被注册到该源上，
    /// 底层操作完成后收到唤醒。多次调用 `poll_ready` 时，只保留最近一次调用提供的
    /// `Waker`。
    pub fn poll_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<AioEvent>> {
        let ev = ready!(self.registration.poll_read_ready(cx))?;
        Poll::Ready(Ok(AioEvent(ev)))
    }
}

impl<E: AioSource> Deref for Aio<E> {
    type Target = E;

    fn deref(&self) -> &E {
        &self.io.0
    }
}

impl<E: AioSource> DerefMut for Aio<E> {
    fn deref_mut(&mut self) -> &mut E {
        &mut self.io.0
    }
}

impl<E: AioSource + fmt::Debug> fmt::Debug for Aio<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Aio").field("io", &self.io.0).finish()
    }
}

/// [`Aio::poll_ready`] 返回的不透明事件数据。
///
/// 调用方发现该完成通知还不能推进状态机时，可以把它传回 [`Aio::clear_ready`]，
/// 精确清除对应的就绪位。
#[derive(Debug)]
pub struct AioEvent(ReadyEvent);
