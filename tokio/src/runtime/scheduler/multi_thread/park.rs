// 多线程调度器的 Parker/Unparker（资源驱动器感知的线程休眠/唤醒）
//
// 与 park.rs 中的 ParkThread 不同，此 Parker 集成了资源驱动器（I/O、时间）：
//   - 若能获取驱动器锁，则通过驱动器 park（同时处理 I/O/时间事件）
//   - 若无法获取驱动器锁，则通过 condvar park（等待被唤醒）
//
// # 状态机
//
//   EMPTY ──park()──→ PARKED_DRIVER（持有驱动器）或 PARKED_CONDVAR（等待 condvar）
//   PARKED_* ──unpark()──→ NOTIFIED → EMPTY
//   EMPTY ──unpark()──→ NOTIFIED（快速路径，下次 park 立即返回）
//
// # 驱动器竞争
//
// 多个 worker 共享同一个驱动器（通过 TryLock）。
// 同一时刻只有一个 worker 可以持有驱动器并处理 I/O/时间事件。
// 其他 worker 通过 condvar 等待，被持有驱动器的 worker 唤醒。
//
// # HadDriver
//
// park 返回 HadDriver::Yes 表示此次 park 持有了驱动器，
// 用于 eager driver handoff 优化：持有驱动器的 worker 在 poll 第一个任务后
// 主动通知其他 worker 来接管驱动器，减少 I/O 延迟。

//! 运行时 Parker（资源驱动器感知的线程休眠/唤醒）
//!
//! 多种资源驱动器 park 句柄的组合。

use crate::loom::sync::atomic::AtomicUsize;
use crate::loom::sync::{Arc, Condvar, Mutex};
use crate::runtime::driver::{self, Driver};
use crate::util::TryLock;

use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

#[cfg(loom)]
use crate::runtime::park::CURRENT_THREAD_PARK_COUNT;

/// Worker 线程的 Parker（资源驱动器感知）
pub(crate) struct Parker {
    inner: Arc<Inner>,
}

/// Worker 线程的 Unparker（可克隆，可跨线程传递）
pub(crate) struct Unparker {
    inner: Arc<Inner>,
}

/// 表示 worker 线程上次 park 时是否持有了 I/O 驱动器
#[derive(Copy, Clone, Eq, PartialEq)]
pub(crate) enum HadDriver {
    /// 上次 park 时持有了驱动器（处理了 I/O/时间事件）
    Yes,
    /// 上次 park 时未持有驱动器（通过 condvar 等待）
    No,
}

/// Parker 的内部共享状态
struct Inner {
    /// 状态原子变量：EMPTY / PARKED_CONDVAR / PARKED_DRIVER / NOTIFIED
    ///
    /// 用于快速路径检查（避免不必要的锁竞争）
    state: AtomicUsize,

    /// 互斥锁（配合 condvar 使用，防止 park/unpark 之间的竞争窗口）
    mutex: Mutex<()>,

    /// 条件变量（当无法获取驱动器时，通过此 condvar 等待）
    condvar: Condvar,

    /// 所有 Parker 共享的驱动器（通过 TryLock 实现竞争访问）
    shared: Arc<Shared>,
}

/// 线程状态：空闲
const EMPTY: usize = 0;
/// 线程状态：通过 condvar 休眠（未持有驱动器）
const PARKED_CONDVAR: usize = 1;
/// 线程状态：通过驱动器休眠（持有驱动器，正在处理 I/O/时间事件）
const PARKED_DRIVER: usize = 2;
/// 线程状态：已通知（有待处理的唤醒信号）
const NOTIFIED: usize = 3;

/// 多个 Parker 共享的驱动器
struct Shared {
    /// I/O/时间驱动器（同一时刻只有一个 worker 可以持有）
    driver: TryLock<Driver>,
}

impl Parker {
    /// 创建新的 Parker，持有驱动器的所有权
    pub(crate) fn new(driver: Driver) -> Parker {
        Parker {
            inner: Arc::new(Inner {
                state: AtomicUsize::new(EMPTY),
                mutex: Mutex::new(()),
                condvar: Condvar::new(),
                shared: Arc::new(Shared {
                    driver: TryLock::new(driver),
                }),
            }),
        }
    }

    /// 创建对应的 Unparker（克隆 Arc）
    pub(crate) fn unpark(&self) -> Unparker {
        Unparker {
            inner: self.inner.clone(),
        }
    }

    /// 无限期休眠，直到被唤醒或有 I/O/时间事件。
    ///
    /// 优先尝试获取驱动器锁（通过驱动器 park，同时处理 I/O/时间事件）；
    /// 若无法获取，则通过 condvar 等待。
    /// 返回 HadDriver 表示此次 park 是否持有了驱动器。
    pub(crate) fn park(&mut self, handle: &driver::Handle) -> HadDriver {
        self.inner.park(handle)
    }

    /// 带超时的休眠（最多等待 duration）。
    ///
    /// 优先尝试获取驱动器锁（通过驱动器 park_timeout）；
    /// 若无法获取且 duration > 0，则通过 condvar 等待；
    /// 若 duration == 0，立即返回（零超时，用于维护 tick）。
    pub(crate) fn park_timeout(
        &mut self,
        handle: &driver::Handle,
        duration: Duration,
    ) -> HadDriver {
        if let Some(mut driver) = self.inner.shared.driver.try_lock() {
            // 成功获取驱动器，通过驱动器 park（处理 I/O/时间事件）
            self.inner.park_driver(&mut driver, handle, Some(duration))
        } else if !duration.is_zero() {
            // 无法获取驱动器，通过 condvar 等待
            self.inner.park_condvar(Some(duration));
            HadDriver::No
        } else {
            // 零超时且无法获取驱动器，立即返回
            // loom 测试需要增加 park 计数
            #[cfg(loom)]
            CURRENT_THREAD_PARK_COUNT.with(|count| count.fetch_add(1, SeqCst));
            HadDriver::No
        }
    }

    /// 关闭 Parker（运行时关闭时调用）
    pub(crate) fn shutdown(&mut self, handle: &driver::Handle) {
        self.inner.shutdown(handle);
    }
}

/// clone Parker：创建新的 Parker，共享同一个驱动器（Shared）
impl Clone for Parker {
    fn clone(&self) -> Parker {
        Parker {
            inner: Arc::new(Inner {
                state: AtomicUsize::new(EMPTY),
                mutex: Mutex::new(()),
                condvar: Condvar::new(),
                shared: self.inner.shared.clone(), // 共享驱动器
            }),
        }
    }
}

impl Unparker {
    /// 唤醒对应的 Parker（通过驱动器或 condvar）
    pub(crate) fn unpark(&self, driver: &driver::Handle) {
        self.inner.unpark(driver);
    }
}

impl Inner {
    /// 无限期休眠的内部实现。
    ///
    /// 优先尝试获取驱动器锁：
    ///   - 成功：通过驱动器 park（处理 I/O/时间事件，返回 HadDriver::Yes）
    ///   - 失败：通过 condvar 等待（返回 HadDriver::No）
    fn park(&self, handle: &driver::Handle) -> HadDriver {
        // 快速路径：若已有通知，消费后直接返回
        if self
            .state
            .compare_exchange(NOTIFIED, EMPTY, SeqCst, SeqCst)
            .is_ok()
        {
            return HadDriver::No;
        }

        if let Some(mut driver) = self.shared.driver.try_lock() {
            // 成功获取驱动器，通过驱动器 park
            self.park_driver(&mut driver, handle, None)
        } else {
            // 无法获取驱动器，通过 condvar 等待
            self.park_condvar(None);
            HadDriver::No
        }
    }

    /// 通过 condvar 休眠（无法获取驱动器时使用）。
    ///
    /// 状态转换：EMPTY → PARKED_CONDVAR → EMPTY（被唤醒后）
    /// 与 park.rs 中的 Inner::park 类似，但状态值不同（PARKED_CONDVAR 而非 PARKED）。
    fn park_condvar(&self, duration: Option<Duration>) {
        // 获取 mutex 锁（防止 park/unpark 之间的竞争窗口）
        let mut m = self.mutex.lock();

        match self
            .state
            .compare_exchange(EMPTY, PARKED_CONDVAR, SeqCst, SeqCst)
        {
            Ok(_) => {}
            Err(NOTIFIED) => {
                // 在获取锁后发现了通知，消费后返回
                let old = self.state.swap(EMPTY, SeqCst);
                debug_assert_eq!(old, NOTIFIED, "park state changed unexpectedly");
                return;
            }
            Err(actual) => panic!("inconsistent park state; actual = {actual}"),
        }

        loop {
            m = match duration {
                None => self.condvar.wait(m).unwrap(),
                Some(timeout) => {
                    let (m, _) = self.condvar.wait_timeout(m, timeout).unwrap();
                    m
                }
            };

            if self
                .state
                .compare_exchange(NOTIFIED, EMPTY, SeqCst, SeqCst)
                .is_ok()
            {
                return; // 收到真实通知
            }

            if duration.is_some() {
                // 超时，重置状态并返回
                let _ = self.state.compare_exchange(PARKED_CONDVAR, EMPTY, SeqCst, SeqCst);
                return;
            }
            // 虚假唤醒，继续等待
        }
    }

    /// 通过驱动器休眠（持有驱动器时使用）。
    ///
    /// 状态转换：EMPTY → PARKED_DRIVER → EMPTY（驱动器返回后）
    /// 驱动器 park 期间会处理 I/O/时间事件，并唤醒相关任务。
    fn park_driver(
        &self,
        driver: &mut Driver,
        handle: &driver::Handle,
        duration: Option<Duration>,
    ) -> HadDriver {
        // 快速路径：若已有通知，消费后直接返回（不进入驱动器）
        match self
            .state
            .compare_exchange(EMPTY, PARKED_DRIVER, SeqCst, SeqCst)
        {
            Ok(_) => {}
            Err(NOTIFIED) => {
                let old = self.state.swap(EMPTY, SeqCst);
                debug_assert_eq!(old, NOTIFIED, "park state changed unexpectedly");
                return HadDriver::No;
            }
            Err(actual) => panic!("inconsistent park state; actual = {actual}"),
        }

        // 通过驱动器 park（处理 I/O/时间事件）
        // 驱动器会在有事件时返回，或在超时后返回
        match duration {
            None => driver.park(handle),
            Some(duration) => driver.park_timeout(handle, duration),
        }

        // 驱动器返回后，重置状态
        match self.state.swap(EMPTY, SeqCst) {
            NOTIFIED => {} // 被 unpark 唤醒
            PARKED_DRIVER => {} // 驱动器自然返回（有 I/O 事件或超时）
            actual => panic!("inconsistent park state; actual = {actual}"),
        }

        HadDriver::Yes
    }

    /// 唤醒休眠的 worker 线程。
    ///
    /// 根据当前状态选择唤醒方式：
    ///   - PARKED_DRIVER：通过驱动器 unpark（唤醒正在等待 I/O 的线程）
    ///   - PARKED_CONDVAR：通过 condvar notify_one（唤醒等待 condvar 的线程）
    ///   - EMPTY：记录通知（下次 park 时快速返回）
    ///   - NOTIFIED：已有通知，无需重复
    fn unpark(&self, driver: &driver::Handle) {
        match self.state.swap(NOTIFIED, SeqCst) {
            EMPTY => return,          // 线程未休眠，通知已记录
            NOTIFIED => return,       // 已有通知
            PARKED_CONDVAR => {}      // 通过 condvar 唤醒
            PARKED_DRIVER => {
                // 通过驱动器唤醒（线程正在等待 I/O 事件）
                driver.unpark();
                return;
            }
            actual => panic!("inconsistent state in unpark; actual = {actual}"),
        }

        // 通过 condvar 唤醒（与 park_condvar 中的 mutex 配合防止竞争）
        drop(self.mutex.lock());
        self.condvar.notify_one();
    }

    /// 关闭 Parker（唤醒所有等待的线程）
    fn shutdown(&self, handle: &driver::Handle) {
        if let Some(mut driver) = self.shared.driver.try_lock() {
            driver.shutdown(handle);
        }

        self.condvar.notify_all();
    }
}
