use crate::io::interest::Interest;
use crate::runtime::io::Registration;
use crate::runtime::scheduler;

use mio::event::Source;
use std::fmt;
use std::io;
use std::ops::Deref;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::task::ready;

cfg_io_driver! {
    /// 把实现 [`std::io::Read`] 或 [`std::io::Write`] 的 I/O 资源关联到驱动它的反应器。
    ///
    /// `PollEvented` 内部使用 [`Registration`]，把同时实现 [`mio::event::Source`]
    /// 与同步读/写特征的类型注册到反应器。注册后，运行时 I/O 驱动会负责接收操作系统
    /// 就绪事件，并用它唤醒等待该资源的任务。
    ///
    /// 一旦 [`mio::event::Source`] 被 `PollEvented` 包装，它就能按 `Future` 的执行模型使用。
    /// `PollEvented` 会结合底层 I/O 资源和反应器提供的就绪事件，实现
    /// [`AsyncRead`] 与 [`AsyncWrite`]。
    ///
    /// **注意：** 当底层 I/O 类型是 `Sync` 时，`PollEvented` 也是 `Sync`。
    /// 但调用方仍必须保证同一个实例最多被两个任务并发使用：一个读任务和一个写任务。
    /// 违反该要求不会造成 Rust 内存安全问题，但可能丢失通知，让任务永久挂起。
    ///
    /// ## 就绪事件
    ///
    /// 除了提供 [`AsyncRead`] 和 [`AsyncWrite`] 实现，该类型还允许访问底层就绪
    /// 事件流。它与 [`Registration`] 功能相近，但语义略有不同。
    ///
    /// 访问就绪事件的函数有两个：[`poll_read_ready`] 与 [`poll_write_ready`]。
    /// 它们返回 `PollEvented` 当前缓存的就绪状态。如果 [`poll_read_ready`]
    /// 指示可读，那么立刻再次调用 [`poll_read_ready`] 也会继续指示可读。
    ///
    /// 当调用方尝试实际 I/O 操作并因资源未就绪而失败时，必须调用 [`clear_readiness`]。
    /// 这会清除缓存的就绪状态，直到反应器收到新的就绪事件。
    ///
    /// 该机制允许调用方构建更高层方法。例如，[`TcpListener`] 通过
    /// [`poll_read_ready`] 和 [`clear_readiness`] 实现 `poll_accept`。
    ///
    /// ## 平台特定事件
    ///
    /// `PollEvented` 还允许接收平台特定的 `mio::Ready` 事件。
    /// 这些事件会并入读 readiness 事件流；写 readiness 事件流只包含可写事件。
    ///
    /// [`AsyncRead`]: crate::io::AsyncRead
    /// [`AsyncWrite`]: crate::io::AsyncWrite
    /// [`TcpListener`]: crate::net::TcpListener
    /// [`clear_readiness`]: Registration::clear_readiness
    /// [`poll_read_ready`]: Registration::poll_read_ready
    /// [`poll_write_ready`]: Registration::poll_write_ready
    pub(crate) struct PollEvented<E: Source> {
        io: Option<E>,
        registration: Registration,
    }
}

// ===== impl PollEvented =====

impl<E: Source> PollEvented<E> {
    /// 创建一个关联到默认反应器的 `PollEvented`。
    ///
    /// 返回的 `PollEvented` 同时关注可读和可写事件。需要控制关注集合时，
    /// 请使用 [`Self::new_with_interest`]。
    ///
    /// # 触发 `panic` 的情况
    ///
    /// 如果当前线程没有设置线程局部运行时，则此函数会 `panic`。
    ///
    /// 当此函数从 Tokio 运行时驱动的 `Future` 中调用时，运行时通常已经隐式设置；
    /// 否则可通过 [`Runtime::enter`](crate::runtime::Runtime::enter) 显式进入运行时。
    #[track_caller]
    #[cfg_attr(feature = "signal", allow(unused))]
    pub(crate) fn new(io: E) -> io::Result<Self> {
        PollEvented::new_with_interest(io, Interest::READABLE | Interest::WRITABLE)
    }

    /// 创建一个关联到默认反应器、并使用指定 [`Interest`] 的 `PollEvented`。
    ///
    /// 当需要控制就绪状态时，应优先使用 `new_with_interest` 而不是 `new`。
    /// 例如，某个文件描述符只允许读取时，就不应注册写兴趣。
    /// 该函数不会自动加入 `hup` 或 `error`，如果调用方关注这些状态，需要在传入的
    /// 关注集合中显式包含它们。
    ///
    /// # 触发 `panic` 的情况
    ///
    /// 如果当前线程没有设置线程局部运行时，则此函数会 `panic`。
    ///
    /// 当此函数从 Tokio 运行时驱动的 `Future` 中调用时，运行时通常已经隐式设置；
    /// 否则可通过 [`Runtime::enter`](crate::runtime::Runtime::enter) 显式进入运行时。
    #[track_caller]
    #[cfg_attr(feature = "signal", allow(unused))]
    pub(crate) fn new_with_interest(io: E, interest: Interest) -> io::Result<Self> {
        Self::new_with_interest_and_handle(io, interest, scheduler::Handle::current())
    }

    #[track_caller]
    pub(crate) fn new_with_interest_and_handle(
        mut io: E,
        interest: Interest,
        handle: scheduler::Handle,
    ) -> io::Result<Self> {
        let registration = Registration::new_with_interest_and_handle(&mut io, interest, handle)?;
        Ok(Self {
            io: Some(io),
            registration,
        })
    }

    /// 返回底层注册项的共享引用。
    #[cfg(any(feature = "net", all(feature = "process", target_os = "linux")))]
    pub(crate) fn registration(&self) -> &Registration {
        &self.registration
    }

    /// 从注册项中注销内部 I/O 对象，并把该对象返回给调用方。
    #[cfg(any(feature = "net", feature = "process"))]
    pub(crate) fn into_inner(mut self) -> io::Result<E> {
        let mut inner = self.io.take().unwrap(); // `io` 只会在 drop/into_inner 路径被取走，这里应始终存在。
        self.registration.deregister(&mut inner)?;
        Ok(inner)
    }

    /// 使用新的运行时和关注集合重新注册。
    #[cfg(all(feature = "process", target_os = "linux"))]
    pub(crate) fn reregister(&mut self, interest: Interest) -> io::Result<()> {
        let io = self.io.as_mut().unwrap(); // `io` 只会在 drop/into_inner 路径被取走，这里应始终存在。
        let _ = self.registration.deregister(io);
        self.registration =
            Registration::new_with_interest_and_handle(io, interest, scheduler::Handle::current())?;

        Ok(())
    }
}

feature! {
    #![any(feature = "net", all(unix, feature = "process"))]

    use crate::io::ReadBuf;
    use std::task::{Context, Poll};

    impl<E: Source> PollEvented<E> {
        // 安全性：调用方必须保证 `E` 可以安全地向未初始化内存写入读取结果，
        // 不会读取缓冲区中的旧字节，并会准确报告初始化长度。
        pub(crate) unsafe fn poll_read<'a>(
            &'a self,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>>
        where
            &'a E: io::Read + 'a,
        {
            use std::io::Read;

            loop {
                let evt = ready!(self.registration.poll_read_ready(cx))?;

                let b = unsafe { &mut *(buf.unfilled_mut() as *mut [std::mem::MaybeUninit<u8>] as *mut [u8]) };

                // 仅在下面 cfg 优化启用时使用。
                #[allow(unused_variables)]
                let len = b.len();

                match self.io.as_ref().unwrap().read(b) {
                    Ok(n) => {
                        // 当 Mio 使用 epoll 或 kqueue selector 时，读到一个未填满的缓冲区
                        // 足以说明套接字缓冲区已经被排空。
                        //
                        // 该优化不适用于 Windows 或 `poll` 这类电平触发选择器。
                        //
                        // 详情见：
                        // https://github.com/tokio-rs/tokio/issues/5866
                        #[cfg(all(
                            // 与 poll_write 中的 cfg 保持同步。
                            not(mio_unsupported_force_poll_poll),
                            any(
                                // epoll
                                target_os = "android",
                                target_os = "illumos",
                                target_os = "linux",
                                target_os = "redox",
                                // kqueue
                                target_os = "dragonfly",
                                target_os = "freebsd",
                                target_os = "ios",
                                target_os = "macos",
                                target_os = "netbsd",
                                target_os = "openbsd",
                                target_os = "tvos",
                                target_os = "visionos",
                                target_os = "watchos",
                            )
                        ))]
                        if 0 < n && n < len {
                            self.registration.clear_readiness(evt);
                        }

                        // 安全性：底层 `Read` 调用成功返回 `n`，表示缓冲区前 `n` 字节已经初始化。
                        unsafe { buf.assume_init(n) };
                        buf.advance(n);
                        return Poll::Ready(Ok(()));
                    },
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        self.registration.clear_readiness(evt);
                    }
                    Err(e) => return Poll::Ready(Err(e)),
                }
            }
        }

        pub(crate) fn poll_write<'a>(&'a self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>>
        where
            &'a E: io::Write + 'a,
        {
            use std::io::Write;

            loop {
                let evt = ready!(self.registration.poll_write_ready(cx))?;

                match self.io.as_ref().unwrap().write(buf) {
                    Ok(n) => {
                        // 在 Unix 的 epoll/kqueue 路径上，如果只写出部分缓冲区，通常足以说明
                        // 套接字缓冲区已满。不幸的是，该假设不适用于电平触发选择器
                        // （例如 Windows，或 Unix 上使用 `poll` 时）：
                        // https://github.com/tokio-rs/tokio/issues/5866
                        #[cfg(all(
                            // 与 poll_read 中的 cfg 保持同步。
                            not(mio_unsupported_force_poll_poll),
                            any(
                                // epoll
                                target_os = "android",
                                target_os = "illumos",
                                target_os = "linux",
                                target_os = "redox",
                                // kqueue
                                target_os = "dragonfly",
                                target_os = "freebsd",
                                target_os = "ios",
                                target_os = "macos",
                                target_os = "netbsd",
                                target_os = "openbsd",
                                target_os = "tvos",
                                target_os = "visionos",
                                target_os = "watchos",
                            )
                        ))]
                        if 0 < n && n < buf.len() {
                            self.registration.clear_readiness(evt);
                        }

                        return Poll::Ready(Ok(n));
                    },
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        self.registration.clear_readiness(evt);
                    }
                    Err(e) => return Poll::Ready(Err(e)),
                }
            }
        }

        #[cfg(any(feature = "net", feature = "process"))]
        pub(crate) fn poll_write_vectored<'a>(
            &'a self,
            cx: &mut Context<'_>,
            bufs: &[io::IoSlice<'_>],
        ) -> Poll<io::Result<usize>>
        where
            &'a E: io::Write + 'a,
        {
            use std::io::Write;
            self.registration.poll_write_io(cx, || self.io.as_ref().unwrap().write_vectored(bufs))
        }
    }
}

impl<E: Source> UnwindSafe for PollEvented<E> {}

impl<E: Source> RefUnwindSafe for PollEvented<E> {}

impl<E: Source> Deref for PollEvented<E> {
    type Target = E;

    fn deref(&self) -> &E {
        self.io.as_ref().unwrap()
    }
}

impl<E: Source + fmt::Debug> fmt::Debug for PollEvented<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PollEvented").field("io", &self.io).finish()
    }
}

impl<E: Source> Drop for PollEvented<E> {
    fn drop(&mut self) {
        if let Some(mut io) = self.io.take() {
            // drop 路径无法返回注销错误；资源即将释放，忽略失败。
            let _ = self.registration.deregister(&mut io);
        }
    }
}
