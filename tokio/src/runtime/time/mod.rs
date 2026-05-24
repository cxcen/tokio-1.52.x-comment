// 当前 Rust 会对“`unsafe fn` 内再写 `unsafe {}`”给出提示；未来方向会反过来，
// 更强调每个不安全操作点都显式包裹 `unsafe {}`。这里先关闭该告警，并继续保持
// 对不安全边界的显式标注。
#![allow(unused_unsafe)]
#![cfg_attr(not(feature = "rt"), allow(dead_code))]

//! 时间驱动。
//!
//! 这个模块负责在 runtime 内部推进 Tokio 的定时能力，驱动以下上层抽象：
//!
//! - [`Sleep`](crate::time::Sleep)
//! - [`Interval`](crate::time::Interval)
//! - [`Timeout`](crate::time::Timeout)
//!
//! 整体分工可以概括为：
//!
//! - [`Driver`]：真正执行 `park` / `park_timeout`，决定线程要睡多久，并在醒来后批量处理已到期定时器。
//! - [`Handle`]：暴露给 runtime 其他部分使用的轻量句柄，负责注册、重注册、取消和触发定时器。
//! - `wheel`：分层时间轮，按 tick 组织大量定时器，避免为每个定时器维护独立的系统定时器。
//! - [`entry`](self::entry)：单个定时器条目的状态机，负责衔接 future 一侧与 driver 一侧。

mod entry;
pub(crate) use entry::TimerEntry;
use entry::{EntryList, TimerHandle, TimerShared, MAX_SAFE_MILLIS_DURATION};

mod handle;
pub(crate) use self::handle::Handle;

mod source;
pub(crate) use source::TimeSource;

mod wheel;

#[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
use super::time_alt;

use crate::loom::sync::atomic::{AtomicBool, Ordering};
use crate::loom::sync::Mutex;
use crate::runtime::driver::{self, IoHandle, IoStack};
use crate::time::error::Error;
use crate::time::{Clock, Duration};
use crate::util::WakeList;

use std::fmt;
use std::{num::NonZeroU64, ptr::NonNull};

/// 驱动 [`Sleep`][sleep]、[`Interval`][interval] 与 [`Timeout`][timeout] 的时间子系统。
///
/// 一个 [`Driver`] 实例会维护 runtime 中所有定时器的共享状态，并在截止时间到达后
/// 把对应任务重新唤醒。因此它不是“一个 future 一个定时器线程”，而是“一个 runtime
/// 驱动大量定时器条目”的集中式实现。
///
/// 需要注意的几个运行前提：
///
/// - `Driver` 本身不会主动推进时间逻辑，必须由外层调度循环持续调用 `park` 或
///   `park_timeout`。
/// - 每次 `park` 返回后，driver 才会扫描时间轮、取出到期条目并触发它们。
/// - 时间分辨率按毫秒处理；落在毫秒之间的持续时间会向上取整到下一毫秒 tick。
///
/// 当 driver 被关闭或析构时，尚未完成的定时器会收到错误结果。此后再去轮询这些
/// 已处于错误终态的 `Sleep`，会触发 panic；这可以帮助尽早暴露“runtime 已关停但
/// 仍在继续使用旧定时器”的错误用法。
///
/// # 实现思路
///
/// 当前实现基于 [Varghese 与 Lauck 的时间轮论文][paper]。
///
/// 核心思想是“分层哈希时间轮”：
///
/// - 时间轮由多个槽位组成，每个槽位负责一个时间片内的定时器。
/// - 当前时间推进时，driver 只需要处理“当前槽”里的条目，而不是扫描全部定时器。
/// - 当某一层轮子转完一圈后，会把更远未来的条目逐层下放到更细粒度的轮子。
///
/// Tokio 这里维护了 6 层时间轮，每层 64 个槽位。层级越高，单个槽位代表的时间跨度越大：
///
/// - Level 0：64 个槽位，每个槽位 1ms。
/// - Level 1：64 个槽位，每个槽位 64ms。
/// - Level 2：64 个槽位，每个槽位约 4s。
/// - Level 3：64 个槽位，每个槽位约 4min。
/// - Level 4：64 个槽位，每个槽位约 4h。
/// - Level 5：64 个槽位，每个槽位约 12d。
///
/// 真正触发唤醒只会发生在第 0 层：当条目最终下沉到最细粒度轮子且时间已到，driver
/// 才会把它标记为完成并唤醒等待中的 task。更高层的处理只是“重新分发到更低层”。
///
/// 这种结构让 Tokio 在存在大量超时任务时，仍能把“每次时钟推进需要处理的工作量”
/// 控制在与当前槽位相关，而不是与定时器总数线性相关。
///
/// [paper]: http://www.cs.columbia.edu/~nahum/w6998/papers/ton97-timing-wheels.pdf
/// [sleep]: crate::time::Sleep
/// [timeout]: crate::time::Timeout
/// [interval]: crate::time::Interval
#[derive(Debug)]
pub(crate) struct Driver {
    /// 真正执行线程休眠/唤醒的底层 park 实现。
    ///
    /// 时间驱动本身只负责算出“最晚要睡多久”，具体如何把线程阻塞在 I/O driver
    /// 或条件变量上，由更底层的 `IoStack` 决定。
    park: IoStack,
}

enum Inner {
    Traditional {
        // 这里把 `is_shutdown` 单独拆出来，是为了让热路径可以无锁判断 runtime
        // 是否已关闭，而无需先拿时间轮的大锁。
        state: Mutex<InnerState>,

        /// 标记时间驱动是否已进入 shutdown。
        is_shutdown: AtomicBool,

        // 测试时钟暂停时，如果这里为 `true`，说明这次唤醒不是因为“时间自然流逝”，
        // 而是被显式打断；因此 `park_timeout` 返回后不能自动推进模拟时钟。
        //
        // 这个标志只在 `test-util` 且单线程 runtime 下有意义，所以即便看起来存在
        // 竞争，也不会破坏正常运行时语义。
        #[cfg(feature = "test-util")]
        did_wake: AtomicBool,
    },

    #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
    Alternative {
        /// 标记时间驱动是否已进入 shutdown。
        is_shutdown: AtomicBool,

        // 与传统实现一致：测试时钟暂停时，用来区分“真实超时返回”和“外部显式唤醒”，
        // 防止 `park_timeout` 返回后错误推进模拟时钟。
        #[cfg(feature = "test-util")]
        did_wake: AtomicBool,
    },
}

/// 受互斥锁保护的共享时间状态。
///
/// 这部分数据会在 driver 的“推进时间”阶段被频繁修改，因此集中放在锁内，避免暴露出
/// 更细碎但更难维护的一组原子状态。
struct InnerState {
    /// 在“不额外 unpark 线程”的前提下，driver 承诺最早会在这个 tick 醒来。
    ///
    /// 它本质上是当前已知的最近到期时间缓存，用来帮助决定是否需要在插入一个更早
    /// 的定时器时主动打断休眠中的线程。
    next_wake: Option<NonZeroU64>,

    /// 分层时间轮，保存全部已注册但尚未完成的定时器条目。
    wheel: wheel::Wheel,
}

// ===== impl Driver =====

impl Driver {
    /// 创建传统时间驱动及其句柄。
    ///
    /// `park` 负责把当前线程真正阻塞起来，`clock` 则负责提供“当前时间”以及把
    /// `Instant/Duration` 映射为内部 tick 的能力。
    ///
    /// 返回值分成两部分：
    ///
    /// - [`Driver`]：由 runtime 主循环持有并不断调用 `park`。
    /// - [`Handle`]：分发给 `Sleep`/`Interval` 等调用路径，用于注册和操作定时器。
    pub(crate) fn new(park: IoStack, clock: &Clock) -> (Driver, Handle) {
        let time_source = TimeSource::new(clock);

        let handle = Handle {
            time_source,
            inner: Inner::Traditional {
                state: Mutex::new(InnerState {
                    next_wake: None,
                    wheel: wheel::Wheel::new(),
                }),
                is_shutdown: AtomicBool::new(false),

                #[cfg(feature = "test-util")]
                did_wake: AtomicBool::new(false),
            },
        };

        let driver = Driver { park };

        (driver, handle)
    }

    #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
    pub(crate) fn new_alt(clock: &Clock) -> Handle {
        let time_source = TimeSource::new(clock);

        Handle {
            time_source,
            inner: Inner::Alternative {
                is_shutdown: AtomicBool::new(false),
                #[cfg(feature = "test-util")]
                did_wake: AtomicBool::new(false),
            },
        }
    }

    pub(crate) fn park(&mut self, handle: &driver::Handle) {
        self.park_internal(handle, None);
    }

    pub(crate) fn park_timeout(&mut self, handle: &driver::Handle, duration: Duration) {
        self.park_internal(handle, Some(duration));
    }

    pub(crate) fn shutdown(&mut self, rt_handle: &driver::Handle) {
        let handle = rt_handle.time();

        if handle.is_shutdown() {
            return;
        }

        match &handle.inner {
            Inner::Traditional { is_shutdown, .. } => {
                is_shutdown.store(true, Ordering::SeqCst);
            }
            #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
            Inner::Alternative { is_shutdown, .. } => {
                is_shutdown.store(true, Ordering::SeqCst);
            }
        }

        // 把时间直接推进到“最大 tick”，强制清空所有尚未完成的定时器。
        // 这样 runtime 关闭时，所有等待中的 `Sleep` 都会尽快结束，而不会悬挂。

        handle.process_at_time(u64::MAX);

        self.park.shutdown(rt_handle);
    }

    fn park_internal(&mut self, rt_handle: &driver::Handle, limit: Option<Duration>) {
        let handle = rt_handle.time();
        let mut lock = handle.inner.lock();

        assert!(!handle.is_shutdown());

        // 读取时间轮里最近一次过期时间，并缓存到 `next_wake`。后续如果有更早的
        // 定时器插入，就可以依据这个值判断是否需要主动 `unpark`。
        let next_wake = lock.wheel.next_expiration_time();
        lock.next_wake =
            next_wake.map(|t| NonZeroU64::new(t).unwrap_or_else(|| NonZeroU64::new(1).unwrap()));

        drop(lock);

        match next_wake {
            Some(when) => {
                let now = handle.time_source.now(rt_handle.clock());
                // 这里按毫秒粒度向上取整，避免把极短的微秒级睡眠交给 OS 后被当成
                // “0 时长休眠”直接跳过。
                let mut duration = handle
                    .time_source
                    .tick_to_duration(when.saturating_sub(now));

                if duration > Duration::from_millis(0) {
                    if let Some(limit) = limit {
                        duration = std::cmp::min(limit, duration);
                    }

                    self.park_thread_timeout(rt_handle, duration);
                } else {
                    self.park.park_timeout(rt_handle, Duration::from_secs(0));
                }
            }
            None => {
                if let Some(duration) = limit {
                    self.park_thread_timeout(rt_handle, duration);
                } else {
                    self.park.park(rt_handle);
                }
            }
        }

        // 线程从 park 返回后，统一处理本次已经到期的定时器。
        handle.process(rt_handle.clock());
    }

    cfg_test_util! {
        fn park_thread_timeout(&mut self, rt_handle: &driver::Handle, duration: Duration) {
            let handle = rt_handle.time();
            let clock = rt_handle.clock();

            if clock.can_auto_advance() {
                self.park.park_timeout(rt_handle, Duration::from_secs(0));

                // 如果 driver 是被外部唤醒的，说明这次返回并不代表“模拟时间已经走完
                // `duration`”，通常是 `Runtime::block_on` 内部的 `yield_now` 等
                // 路径打断了当前休眠，因此这里不能推进测试时钟。
                if !handle.did_wake() {
                    // 测试环境下手动推进模拟时钟。
                    if let Err(msg) = clock.advance(duration) {
                        panic!("{}", msg);
                    }
                }
            } else {
                self.park.park_timeout(rt_handle, duration);
            }
        }
    }

    cfg_not_test_util! {
        fn park_thread_timeout(&mut self, rt_handle: &driver::Handle, duration: Duration) {
            self.park.park_timeout(rt_handle, duration);
        }
    }
}

impl Handle {
    pub(self) fn process(&self, clock: &Clock) {
        let now = self.time_source().now(clock);

        self.process_at_time(now);
    }

    pub(self) fn process_at_time(&self, mut now: u64) {
        // 收集需要在释放 driver 锁之后再唤醒的 waker，避免“持锁唤醒 -> 被唤醒任务
        // 立即重入时间驱动 -> 死锁/长时间占锁”。
        let mut waker_list = WakeList::new();

        let mut lock = self.inner.lock();

        if now < lock.wheel.elapsed() {
            // 理论上 `Instant` 应该单调递增，但某些虚拟化环境里底层时钟源可能出现
            // 倒退。这里选择钳制到时间轮已知的 `elapsed()`，保证时间轮内部状态仍然
            // 单调推进，避免把条目重新放回过去。
            now = lock.wheel.elapsed();
        }

        while let Some(entry) = lock.wheel.poll(now) {
            debug_assert!(unsafe { entry.is_pending() });

            // SAFETY:
            // - 当前持有 driver 锁；
            // - 该条目已经从时间轮链表里摘下；
            // 因此可以安全地把状态推进到终态并取出 waker。
            if let Some(waker) = unsafe { entry.fire(Ok(())) } {
                waker_list.push(waker);

                if !waker_list.can_push() {
                    // 避免在持锁状态下批量唤醒任务，否则被唤醒任务若立刻操作 timer，
                    // 可能形成锁竞争甚至死锁。
                    drop(lock);

                    waker_list.wake_all();

                    lock = self.inner.lock();
                }
            }
        }

        lock.next_wake = lock
            .wheel
            .poll_at()
            .map(|t| NonZeroU64::new(t).unwrap_or_else(|| NonZeroU64::new(1).unwrap()));

        drop(lock);

        waker_list.wake_all();
    }

    #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
    pub(crate) fn process_at_time_alt(
        &self,
        wheel: &mut time_alt::Wheel,
        mut now: u64,
        wake_queue: &mut time_alt::WakeQueue,
    ) {
        if now < wheel.elapsed() {
            // 与传统时间轮相同，替代实现里也需要防守底层时钟回退。
            now = wheel.elapsed();
        }

        wheel.take_expired(now, wake_queue);
    }

    #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
    pub(crate) fn shutdown_alt(&self, wheel: &mut time_alt::Wheel) {
        // 直接把替代时间轮推进到最大 tick，确保关闭阶段把剩余定时器全部冲刷出来。
        let max_tick = u64::MAX;
        let mut wake_queue = time_alt::WakeQueue::new();
        self.process_at_time_alt(wheel, max_tick, &mut wake_queue);
        wake_queue.wake_all();
    }

    /// 从 driver 中移除一个定时器条目。
    ///
    /// 这个操作会把条目推进到取消/完成态，但不会主动唤醒 waker。即使快速检查显示它
    /// 似乎未注册，这里仍然会获取 driver 锁做最终确认，因为 drop 场景必须保证不留
    /// 下任何悬空注册关系。
    ///
    /// SAFETY:
    ///
    /// - 该条目不能同时注册在别的 driver 上；
    /// - 不能与注册路径并发执行。
    pub(self) unsafe fn clear_entry(&self, entry: NonNull<TimerShared>) {
        unsafe {
            let mut lock = self.inner.lock();

            // `might_be_registered` 是保守判断。只要它说“可能已注册”，就必须尝试
            // 从时间轮中摘掉；否则 drop 后 driver 仍可能持有悬空指针。
            if entry.as_ref().might_be_registered() {
                lock.wheel.remove(entry);
            }

            entry.as_ref().handle().fire(Ok(()));
        }
    }

    /// 先移除旧注册，再按新 tick 重新注册。
    ///
    /// 这是 `reset` 的慢路径：当无锁延期失败、或 deadline 被提前时，必须显式重排
    /// 时间轮位置。
    ///
    /// SAFETY:
    ///
    /// - 条目要么当前未注册，要么注册在当前 driver 上；
    /// - 不能有其他线程并发修改这个定时器；
    /// - 调用者应持有 `TimerEntry` 的独占访问权。
    pub(self) unsafe fn reregister(
        &self,
        unpark: &IoHandle,
        new_tick: u64,
        entry: NonNull<TimerShared>,
    ) {
        let waker = unsafe {
            let mut lock = self.inner.lock();

            // 可能与“刚好触发完成”或“刚好被取消”竞争，因此即便要重注册，也必须先确认
            // 旧注册关系是否仍然存在。
            if unsafe { entry.as_ref().might_be_registered() } {
                lock.wheel.remove(entry);
            }

            // 走到这里，旧注册关系已经被清理，当前线程重新拿回这个 entry 的完整控制权，
            // 可以重新铸造一个供时间轮持有的 `TimerHandle`。
            let entry = entry.as_ref().handle();

            if self.is_shutdown() {
                unsafe { entry.fire(Err(crate::time::error::Error::shutdown())) }
            } else {
                entry.set_expiration(new_tick);

                // 这里不需要考虑与另一个 reset 线程竞争，因为 `reregister` 的前提
                // 就是调用方持有 `TimerEntry` 的独占访问权。
                match unsafe { lock.wheel.insert(entry) } {
                    Ok(when) => {
                        // 如果新定时器比当前已知最近唤醒点更早，需要打断 park 中的
                        // worker，让它重新计算休眠时长。
                        if lock
                            .next_wake
                            .map(|next_wake| when < next_wake.get())
                            .unwrap_or(true)
                        {
                            unpark.unpark();
                        }

                        None
                    }
                    Err((entry, crate::time::error::InsertError::Elapsed)) => unsafe {
                        entry.fire(Ok(()))
                    },
                }
            }

            // 唤醒前必须先释放锁，避免被唤醒任务立刻重入时间驱动造成死锁。
        };

        // 若在重注册过程中发现“其实已经到期”，driver 会同步完成这个 timer。
        // 此时必须手动唤醒旧 waker，否则可能出现“任务已经 poll 过一次并返回 Pending，
        // 之后 reset 立即完成，但没人再把它唤醒”的遗漏。
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    cfg_test_util! {
        pub(super) fn did_wake(&self) -> bool {
            match &self.inner {
                Inner::Traditional { did_wake, .. } => did_wake.swap(false, Ordering::SeqCst),
                #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
                Inner::Alternative { did_wake, .. } => did_wake.swap(false, Ordering::SeqCst),
            }
        }
    }
}

// ===== impl Inner =====

impl Inner {
    /// 获取传统时间驱动的内部锁。
    pub(super) fn lock(&self) -> crate::loom::sync::MutexGuard<'_, InnerState> {
        match self {
            Inner::Traditional { state, .. } => state.lock(),
            #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
            Inner::Alternative { .. } => unreachable!("unreachable in alternative timer"),
        }
    }

    // 检查驱动是否已关闭。
    pub(super) fn is_shutdown(&self) -> bool {
        match self {
            Inner::Traditional { is_shutdown, .. } => is_shutdown.load(Ordering::SeqCst),
            #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
            Inner::Alternative { is_shutdown, .. } => is_shutdown.load(Ordering::SeqCst),
        }
    }
}

impl fmt::Debug for Inner {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Inner").finish()
    }
}

#[cfg(test)]
mod tests;
