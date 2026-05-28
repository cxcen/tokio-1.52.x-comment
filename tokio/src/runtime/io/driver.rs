// Signal handling：Unix 平台额外注册一个保留 token，把 signal driver 的唤醒
// 合并进普通 I/O poll 循环。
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

    /// 所有已注册 I/O 资源的追踪集合。
    ///
    /// 该集合负责延迟释放 `ScheduledIo`，确保 mio 事件中携带的指针 token 不会
    /// 在驱动器仍可能读取它时被释放。
    registrations: RegistrationSet,

    /// 需要互斥保护的注册集合状态（关闭标志、活跃链表、待释放列表）。
    synced: Mutex<registration_set::Synced>,

    /// 用于从外部唤醒正在 poll 的 Driver（通过向 epoll 写入一个字节）。
    /// Wasi 不支持线程，因此不需要此字段。
    #[cfg(not(target_os = "wasi"))]
    waker: mio::Waker,

    /// I/O driver 指标，记录注册 fd 数量和本轮 ready 事件数量。
    pub(crate) metrics: IoDriverMetrics,

    #[cfg(all(
        tokio_unstable,
        feature = "io-uring",
        feature = "rt",
        feature = "fs",
        target_os = "linux",
    ))]
    /// io-uring 后端的共享上下文。
    ///
    /// 只在 Linux + unstable + fs + io-uring 下启用；mio driver 仍负责等待 uring fd
    /// 的可读事件，然后在 `turn` 末尾分发 completion queue。
    pub(crate) uring_context: Mutex<UringContext>,

    #[cfg(all(
        tokio_unstable,
        feature = "io-uring",
        feature = "rt",
        feature = "fs",
        target_os = "linux",
    ))]
    /// io-uring probe 的懒初始化结果。
    ///
    /// `None` 表示已经探测过但当前系统不可用，调用方应回退到 blocking 路径。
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

        // `shutdown()` 内部会获取 `ScheduledIo::waiters` 锁；先释放 RegistrationSet 锁，
        // 避免 shutdown 唤醒路径与注册集合锁形成不必要的锁嵌套。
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

        // 阻塞等待内核事件。`max_wait == None` 表示可无限等待；
        // time driver 调用 `park_timeout` 时会传入上层计算出的最长睡眠时间。
        match self.poll.poll(events, max_wait) {
            Ok(()) => {}
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => {}
            #[cfg(target_os = "wasi")]
            Err(e) if e.kind() == io::ErrorKind::InvalidInput => {
                // wasm32-wasi 在没有 subscriptions 时 poll 会返回 InvalidInput。
                // 此时没有任何对象能唤醒当前 park，直接返回给调度器重新决策。
            }
            Err(e) => panic!("unexpected error when polling the I/O driver: {e:?}"),
        }

        // 分发本轮收到的所有事件，并统计真实 I/O ready 事件数量。
        let mut ready_count = 0;
        for event in events.iter() {
            let token = event.token();

            if token == TOKEN_WAKEUP {
                // 仅用于解除 mio::Poll::poll 阻塞，不对应任何 ScheduledIo。
            } else if token == TOKEN_SIGNAL {
                self.signal_ready = true;
            } else {
                let ready = Ready::from_mio(event);
                let ptr = super::EXPOSE_IO.from_exposed_addr(token.0);

                // Safety: 指针 token 对应的 `ScheduledIo` 至少仍被 RegistrationSet 的
                // 活跃链表或 pending_release 列表持有。注销时会先从 mio deregister，
                // 再延迟到后续 turn 起点释放，确保当前 poll 批次不会读到已释放内存。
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
            // io-uring 的 fd 被注册为 TOKEN_WAKEUP；mio 只负责把线程唤醒，
            // 真正的 CQE 分发在这里统一完成。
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
    /// 唤醒正在 `turn` 中阻塞的 reactor，或让下一次 `turn` 立即返回。
    ///
    /// 用于注册释放、外部 driver 通知等需要打断 mio::Poll::poll 的路径。
    pub(crate) fn unpark(&self) {
        #[cfg(not(target_os = "wasi"))]
        self.waker.wake().expect("failed to wake I/O driver");
    }

    /// 将 I/O 资源注册到 reactor，并返回对应的 `ScheduledIo`。
    ///
    /// 顺序很关键：先在 RegistrationSet 中分配 `ScheduledIo`，再用它的指针 token
    /// 注册到底层 mio。若 mio 注册失败，必须把刚分配的节点从集合中移除，避免泄漏。
    pub(super) fn add_source(
        &self,
        source: &mut impl mio::event::Source,
        interest: Interest,
    ) -> io::Result<Arc<ScheduledIo>> {
        let scheduled_io = self.registrations.allocate(&mut self.synced.lock())?;
        let token = scheduled_io.token();

        // 如果 OS 注册失败，必须回滚 RegistrationSet 中的节点。
        if let Err(e) = self.registry.register(source, token, interest.to_mio()) {
            // Safety: `scheduled_io` 是刚由 `allocate` 插入的节点，仍属于 registrations。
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

    /// 从 reactor 注销 I/O 资源。
    ///
    /// 先从 OS poller 注销，再把 `ScheduledIo` 放入延迟释放列表；即使 OS 注销返回错误，
    /// 本地清理也必须继续执行，避免 waiters 和注册集合泄漏。
    pub(super) fn deregister_source(
        &self,
        registration: &Arc<ScheduledIo>,
        source: &mut impl Source,
    ) -> io::Result<()> {
        // 先解除 OS 监听；后续本地清理无论结果如何都要执行。
        let os_result = self.registry.deregister(source);

        if self
            .registrations
            .deregister(&mut self.synced.lock(), registration)
        {
            self.unpark();
        }

        self.metrics.dec_fd_count();

        os_result // 清理完成后再把 OS 注销结果返回给调用方。
    }

    fn release_pending_registrations(&self) {
        if self.registrations.needs_release() {
            // 仅在原子计数显示有待释放节点时才加锁，降低普通 park 轮次的开销。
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
