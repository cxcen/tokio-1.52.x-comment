// Signal handling
cfg_signal_internal_and_unix! {
    mod signal;
}
cfg_io_uring! {
    mod uring;
    use uring::UringContext;
    use crate::sync::OnceCell;
}

use crate::io::interest::Interest;
use crate::io::ready::Ready;
use crate::loom::sync::Mutex;
use crate::runtime::driver;
use crate::runtime::io::registration_set;
use crate::runtime::io::{IoDriverMetrics, RegistrationSet, ScheduledIo};

use mio::event::Source;
use std::fmt;
use std::io;
use std::sync::Arc;
use std::time::Duration;

/// I/O 驱动器（基于 Mio）
///
/// 封装了 mio::Poll，是 Tokio 异步 I/O 的核心引擎。
///
/// # 工作原理
///
/// 1. worker 线程调用 park/park_timeout 进入 I/O 等待
/// 2. Driver 调用 mio::Poll::poll，阻塞直到有 I/O 事件或超时
/// 3. 收到事件后，通过 Handle 找到对应的 ScheduledIo
/// 4. 更新 ScheduledIo 的就绪状态，唤醒等待的任务 Waker
/// 5. 任务被重新调度，下次 poll 时读取就绪状态并执行 I/O 操作
///
/// # 驱动器竞争
///
/// 多个 worker 共享同一个 Driver（通过 TryLock）。
/// 同一时刻只有一个 worker 持有 Driver 并处理 I/O 事件。
/// 其他 worker 通过 condvar 等待，被持有 Driver 的 worker 唤醒。
pub(crate) struct Driver {
    /// 是否收到了信号令牌事件（用于 Unix 信号处理）
    signal_ready: bool,

    /// 跨 poll 调用复用的事件缓冲区（避免重复分配）
    events: mio::Events,

    /// 系统事件队列（epoll/kqueue/IOCP 的封装）
    poll: mio::Poll,
}

/// I/O 驱动器句柄（Handle）
///
/// 持有 mio::Registry，负责注册/注销 I/O 资源。
/// 通过 Arc<Handle> 在所有 worker 之间共享。
///
/// # 与 Driver 的关系
///
/// Driver 负责 poll 事件（需要独占访问），
/// Handle 负责注册资源和分发事件（可以并发访问）。
/// 两者通过 Arc 共享，Driver 通过 Handle 访问 ScheduledIo。
pub(crate) struct Handle {
    /// mio 注册表，用于向内核注册/注销 I/O 资源（fd）
    registry: mio::Registry,

    /// 所有已注册 I/O 资源的追踪集合（slab 分配器）
    registrations: RegistrationSet,

    /// 需要互斥保护的注册集合状态（关闭标志、待删除列表等）
    synced: Mutex<registration_set::Synced>,

    /// 用于从外部唤醒正在 poll 的 Driver（通过向 epoll 写入一个字节）。
    /// Wasi 不支持线程，因此不需要此字段。
    #[cfg(not(target_os = "wasi"))]
    waker: mio::Waker,

    pub(crate) metrics: IoDriverMetrics,

    #[cfg(all(
        tokio_unstable,
        feature = "io-uring",
        feature = "rt",
        feature = "fs",
        target_os = "linux",
    ))]
    pub(crate) uring_context: Mutex<UringContext>,

    #[cfg(all(
        tokio_unstable,
        feature = "io-uring",
        feature = "rt",
        feature = "fs",
        target_os = "linux",
    ))]
    pub(crate) uring_probe: OnceCell<Option<io_uring::Probe>>,
}

/// I/O 就绪事件（从 ScheduledIo 传递给等待任务）
///
/// tick：本次事件的驱动器 tick 编号（用于防止虚假就绪）
/// ready：就绪的 I/O 方向（readable/writable/closed 等位标志）
/// is_shutdown：驱动器是否已关闭（关闭时唤醒所有等待任务）
#[derive(Debug)]
pub(crate) struct ReadyEvent {
    /// 事件对应的驱动器 tick（与 ScheduledIo::readiness 高位的 tick 对应）
    pub(super) tick: u8,
    /// 就绪的 I/O 事件类型（readable/writable/error/hup 等）
    pub(crate) ready: Ready,
    /// 驱动器是否已关闭（关闭时所有等待任务都应被唤醒并返回错误）
    pub(super) is_shutdown: bool,
}

cfg_net_unix!(
    impl ReadyEvent {
        pub(crate) fn with_ready(&self, ready: Ready) -> Self {
            Self {
                ready,
                tick: self.tick,
                is_shutdown: self.is_shutdown,
            }
        }
    }
);

/// I/O 方向（读或写）
#[derive(Debug, Eq, PartialEq, Clone, Copy)]
pub(super) enum Direction {
    Read,
    Write,
}

/// 就绪状态更新模式
///
/// Set：设置就绪位（驱动器收到新事件时使用）
/// Clear(tick)：清除就绪位（任务消费事件后使用，tick 用于防止清除新事件）
pub(super) enum Tick {
    /// 设置就绪位（新事件到来）
    Set,
    /// 清除就绪位（任务已消费事件，tick 是消费时的 tick 值）
    Clear(u8),
}

/// 唤醒令牌：用于从外部唤醒正在 poll 的 Driver（通过 mio::Waker 写入）
const TOKEN_WAKEUP: mio::Token = mio::Token(0);
/// 信号令牌：用于 Unix 信号处理
const TOKEN_SIGNAL: mio::Token = mio::Token(1);

fn _assert_kinds() {
    fn _assert<T: Send + Sync>() {}

    _assert::<Handle>();
}

// ===== impl Driver =====

impl Driver {
    /// 创建新的 I/O 驱动器和对应的 Handle。
    ///
    /// 步骤：
    ///   1. 创建 mio::Poll（底层 epoll/kqueue/IOCP）
    ///   2. 创建 mio::Waker（用于从外部唤醒 poll）
    ///   3. 克隆 registry（Handle 用于注册 I/O 资源）
    ///   4. 创建 RegistrationSet（资源 slab）
    pub(crate) fn new(nevents: usize) -> io::Result<(Driver, Handle)> {
        let poll = mio::Poll::new()?;
        #[cfg(not(target_os = "wasi"))]
        let waker = mio::Waker::new(poll.registry(), TOKEN_WAKEUP)?;
        let registry = poll.registry().try_clone()?;

        let driver = Driver {
            signal_ready: false,
            events: mio::Events::with_capacity(nevents),
            poll,
        };

        let (registrations, synced) = RegistrationSet::new();

        let handle = Handle {
            registry,
            registrations,
            synced: Mutex::new(synced),
            #[cfg(not(target_os = "wasi"))]
            waker,
            metrics: IoDriverMetrics::default(),
            #[cfg(all(
                tokio_unstable,
                feature = "io-uring",
                feature = "rt",
                feature = "fs",
                target_os = "linux",
            ))]
            uring_context: Mutex::new(UringContext::new()),
            #[cfg(all(
                tokio_unstable,
                feature = "io-uring",
                feature = "rt",
                feature = "fs",
                target_os = "linux",
            ))]
            uring_probe: OnceCell::new(),
        };

        Ok((driver, handle))
    }

    /// 无限期阻塞等待 I/O 事件（委托给 turn，超时为 None）
    pub(crate) fn park(&mut self, rt_handle: &driver::Handle) {
        let handle = rt_handle.io();
        self.turn(handle, None);
    }

    /// 带超时的阻塞等待 I/O 事件（委托给 turn）
    pub(crate) fn park_timeout(&mut self, rt_handle: &driver::Handle, duration: Duration) {
        let handle = rt_handle.io();
        self.turn(handle, Some(duration));
    }

    /// 关闭 I/O 驱动器：关闭所有已注册的 I/O 资源，唤醒等待的任务。
    ///
    /// 注意：shutdown 必须在不持有 synced 锁的情况下调用（io.shutdown() 内部会获取锁）。
    pub(crate) fn shutdown(&mut self, rt_handle: &driver::Handle) {
        let handle = rt_handle.io();
        let ios = handle.registrations.shutdown(&mut handle.synced.lock());

        // `shutdown()` must be called without holding the lock.
        for io in ios {
            io.shutdown();
        }
    }

    /// I/O 事件循环的核心：阻塞等待内核事件，然后分发给等待的任务。
    ///
    /// 步骤：
    ///   1. 释放待删除的注册（release_pending_registrations）
    ///   2. 调用 mio::Poll::poll 阻塞等待事件（max_wait=None 表示无限等待）
    ///   3. 遍历所有收到的事件：
    ///      - TOKEN_WAKEUP：外部唤醒信号，无需处理（仅用于解除阻塞）
    ///      - TOKEN_SIGNAL：Unix 信号事件，设置 signal_ready 标志
    ///      - 其他：I/O 资源就绪事件，通过 token 找到对应的 ScheduledIo，
    ///              调用 set_readiness 更新就绪状态并唤醒等待任务
    fn turn(&mut self, handle: &Handle, max_wait: Option<Duration>) {
        debug_assert!(!handle.registrations.is_shutdown(&handle.synced.lock()));

        handle.release_pending_registrations();

        let events = &mut self.events;

        // Block waiting for an event to happen, peeling out how many events
        // happened.
        match self.poll.poll(events, max_wait) {
            Ok(()) => {}
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => {}
            #[cfg(target_os = "wasi")]
            Err(e) if e.kind() == io::ErrorKind::InvalidInput => {
                // In case of wasm32_wasi this error happens, when trying to poll without subscriptions
                // just return from the park, as there would be nothing, which wakes us up.
            }
            Err(e) => panic!("unexpected error when polling the I/O driver: {e:?}"),
        }

        // Process all the events that came in, dispatching appropriately
        let mut ready_count = 0;
        for event in events.iter() {
            let token = event.token();

            if token == TOKEN_WAKEUP {
                // Nothing to do, the event is used to unblock the I/O driver
            } else if token == TOKEN_SIGNAL {
                self.signal_ready = true;
            } else {
                let ready = Ready::from_mio(event);
                let ptr = super::EXPOSE_IO.from_exposed_addr(token.0);

                // Safety: we ensure that the pointers used as tokens are not freed
                // until they are both deregistered from mio **and** we know the I/O
                // driver is not concurrently polling. The I/O driver holds ownership of
                // an `Arc<ScheduledIo>` so we can safely cast this to a ref.
                let io: &ScheduledIo = unsafe { &*ptr };

                io.set_readiness(Tick::Set, |curr| curr | ready);
                io.wake(ready);

                ready_count += 1;
            }
        }

        #[cfg(all(
            tokio_unstable,
            feature = "io-uring",
            feature = "rt",
            feature = "fs",
            target_os = "linux",
        ))]
        {
            let mut guard = handle.get_uring().lock();
            let ctx = &mut *guard;
            ctx.dispatch_completions();
        }

        handle.metrics.incr_ready_count_by(ready_count);
    }
}

impl fmt::Debug for Driver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Driver")
    }
}

impl Handle {
    /// Forces a reactor blocked in a call to `turn` to wakeup, or otherwise
    /// makes the next call to `turn` return immediately.
    ///
    /// This method is intended to be used in situations where a notification
    /// needs to otherwise be sent to the main reactor. If the reactor is
    /// currently blocked inside of `turn` then it will wake up and soon return
    /// after this method has been called. If the reactor is not currently
    /// blocked in `turn`, then the next call to `turn` will not block and
    /// return immediately.
    pub(crate) fn unpark(&self) {
        #[cfg(not(target_os = "wasi"))]
        self.waker.wake().expect("failed to wake I/O driver");
    }

    /// Registers an I/O resource with the reactor for a given `mio::Ready` state.
    ///
    /// The registration token is returned.
    pub(super) fn add_source(
        &self,
        source: &mut impl mio::event::Source,
        interest: Interest,
    ) -> io::Result<Arc<ScheduledIo>> {
        let scheduled_io = self.registrations.allocate(&mut self.synced.lock())?;
        let token = scheduled_io.token();

        // we should remove the `scheduled_io` from the `registrations` set if registering
        // the `source` with the OS fails. Otherwise it will leak the `scheduled_io`.
        if let Err(e) = self.registry.register(source, token, interest.to_mio()) {
            // safety: `scheduled_io` is part of the `registrations` set.
            unsafe {
                self.registrations
                    .remove(&mut self.synced.lock(), &scheduled_io)
            };

            return Err(e);
        }

        // TODO: move this logic to `RegistrationSet` and use a `CountedLinkedList`
        self.metrics.incr_fd_count();

        Ok(scheduled_io)
    }

    /// Deregisters an I/O resource from the reactor.
    pub(super) fn deregister_source(
        &self,
        registration: &Arc<ScheduledIo>,
        source: &mut impl Source,
    ) -> io::Result<()> {
        // Deregister the source with the OS poller **first**
        // Cleanup ALWAYS happens
        let os_result = self.registry.deregister(source);

        if self
            .registrations
            .deregister(&mut self.synced.lock(), registration)
        {
            self.unpark();
        }

        self.metrics.dec_fd_count();

        os_result // Return error after cleanup
    }

    fn release_pending_registrations(&self) {
        if self.registrations.needs_release() {
            self.registrations.release(&mut self.synced.lock());
        }
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Handle")
    }
}

impl Direction {
    pub(super) fn mask(self) -> Ready {
        match self {
            Direction::Read => Ready::READABLE | Ready::READ_CLOSED,
            Direction::Write => Ready::WRITABLE | Ready::WRITE_CLOSED,
        }
    }
}
