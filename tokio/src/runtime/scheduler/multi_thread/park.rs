//! 运行时 Parker（资源驱动器感知的线程休眠/唤醒）
//!
//! 这个 `Parker` 和顶层 `runtime/park.rs` 里的线程休眠原语相似，
//! 但它额外集成了多线程运行时的 driver 协作逻辑：
//!
//! - 若当前 worker 能抢到 driver，就通过 driver 进入 park
//!   - 这意味着它在等待期间还能处理 I/O / timer 事件
//! - 若抢不到 driver，则退回到 `condvar` 休眠
//!   - 纯粹等待其他线程通知
//!
//! 因此它不是单纯的“睡眠工具”，而是多线程运行时里
//! “worker 休眠 + driver 持有权竞争 + 外部事件处理”的交汇点。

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
    /// 每个 `Parker` 实例私有的状态机，但共享底层 driver 池。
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

    /// 与 condvar 配套使用的互斥锁。
    ///
    /// 它不负责保护 driver，而是保护：
    ///
    /// - `PARKED_CONDVAR` 这条休眠路径
    /// - park / unpark 在 condvar 分支上的竞态窗口
    mutex: Mutex<()>,

    /// 条件变量（当无法获取驱动器时，通过此 condvar 等待）
    condvar: Condvar,

    /// 所有 Parker 共享的底层 driver。
    ///
    /// 注意不是每个 worker 一个 driver，而是：
    ///
    /// - 每个 worker 各自有 `Parker`
    /// - 多个 `Parker` 共享同一个 `Driver`
    /// - 同一时刻只允许一个 worker 持有 driver 并负责 poll 外部事件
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
    /// 创建新的 `Parker`。
    ///
    /// 初始构造时会把 `Driver` 的所有权放进共享 `TryLock<Driver>` 中；
    /// 后续 clone 出来的 Parker 不会复制 driver，只会共享访问它。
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

    /// 创建对应的 `Unparker`。
    pub(crate) fn unpark(&self) -> Unparker {
        Unparker {
            inner: self.inner.clone(),
        }
    }

    /// 无限期休眠，直到被唤醒或有 I/O/时间事件。
    ///
    /// 主流程：
    ///
    /// 1. 先尝试竞争 driver
    /// 2. 若抢到 driver，则通过 driver park，并顺手处理 I/O/timer
    /// 3. 若没抢到，则退回 condvar 等待
    ///
    /// 返回值 `HadDriver` 用来告诉上层：
    ///
    /// - 这次 park 是否曾持有 driver
    /// - 后续是否需要考虑 eager driver handoff
    pub(crate) fn park(&mut self, handle: &driver::Handle) -> HadDriver {
        self.inner.park(handle)
    }

    /// 带超时的休眠（最多等待 `duration`）。
    ///
    /// 逻辑与 `park()` 相同，但会把超时参数传给 driver/condvar 分支。
    ///
    /// 特殊点在于 `duration == 0`：
    ///
    /// - 若能抢到 driver，则执行一次零超时 driver park
    /// - 若抢不到 driver，则直接返回，不进入真正休眠
    ///
    /// 这种“零超时 park”常用于维护 tick：让线程有机会回到 driver，
    /// 但又不希望真的睡下去。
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

/// clone `Parker`：创建新的状态机实例，但共享同一个底层 driver。
impl Clone for Parker {
    fn clone(&self) -> Parker {
        Parker {
            inner: Arc::new(Inner {
                state: AtomicUsize::new(EMPTY),
                mutex: Mutex::new(()),
                condvar: Condvar::new(),
                // 多个 Parker 共享同一个 driver 竞争池。
                shared: self.inner.shared.clone(),
            }),
        }
    }
}

impl Unparker {
    /// 唤醒对应的 `Parker`。
    ///
    /// 实际走哪条唤醒路径，取决于对端当前是在：
    ///
    /// - `PARKED_DRIVER`
    /// - `PARKED_CONDVAR`
    /// - 还是根本还没睡下去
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
        // 快速路径：
        // 若已经处于 `NOTIFIED`，说明此前有人先一步唤醒了当前 Parker，
        // 这里直接消费通知并返回，避免再进入 driver/condvar。
        if self
            .state
            .compare_exchange(NOTIFIED, EMPTY, SeqCst, SeqCst)
            .is_ok()
        {
            return HadDriver::No;
        }

        if let Some(mut driver) = self.shared.driver.try_lock() {
            // 抢到 driver，当前 worker 将临时承担：
            // - 休眠等待
            // - 外部事件 poll
            // - I/O / timer 唤醒责任
            self.park_driver(&mut driver, handle, None)
        } else {
            // 没抢到 driver，只能作为普通休眠线程等待别人通知。
            self.park_condvar(None);
            HadDriver::No
        }
    }

    /// 通过 condvar 休眠。
    ///
    /// 适用条件：
    ///
    /// - 当前 worker 没抢到 driver
    /// - 只能作为“普通等待者”睡眠
    ///
    /// 状态转换大致为：
    ///
    /// - `EMPTY -> PARKED_CONDVAR`
    /// - 被 `unpark()` 或超时后再回到 `EMPTY`
    fn park_condvar(&self, duration: Option<Duration>) {
        // 必须先拿 mutex，再把状态设成 `PARKED_CONDVAR`，
        // 否则 condvar 分支会出现经典“信号先发出、等待后开始”的丢唤醒竞态。
        let mut m = self.mutex.lock();

        match self
            .state
            .compare_exchange(EMPTY, PARKED_CONDVAR, SeqCst, SeqCst)
        {
            Ok(_) => {}
            Err(NOTIFIED) => {
                // 拿锁后才发现已经有人通知过了，直接消费通知返回。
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
                // 超时后尽量把状态从 `PARKED_CONDVAR` 改回 `EMPTY`。
                let _ = self.state.compare_exchange(PARKED_CONDVAR, EMPTY, SeqCst, SeqCst);
                return;
            }
            // 虚假唤醒，继续等待
        }
    }

    /// 通过 driver 休眠。
    ///
    /// 适用条件：
    ///
    /// - 当前 worker 成功抢到了 driver
    ///
    /// 这条路径与 condvar 最大的不同是：
    ///
    /// - 线程不是单纯“睡着”
    /// - 而是在等待期间还承担外部事件处理责任
    ///
    /// 状态大致为：
    ///
    /// - `EMPTY -> PARKED_DRIVER`
    /// - driver 返回后再回到 `EMPTY`
    fn park_driver(
        &self,
        driver: &mut Driver,
        handle: &driver::Handle,
        duration: Option<Duration>,
    ) -> HadDriver {
        // 先尝试把自己标记成 `PARKED_DRIVER`。
        // 若此时已经有待处理通知，则没必要真的进入 driver park。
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

        // 真正进入 driver park。
        // 返回原因可能是：
        // - 收到了 I/O / timer 事件
        // - 到达超时
        // - 被 `driver.unpark()` 主动唤醒
        match duration {
            None => driver.park(handle),
            Some(duration) => driver.park_timeout(handle, duration),
        }

        // driver 返回后统一把状态清回 `EMPTY`。
        match self.state.swap(EMPTY, SeqCst) {
            NOTIFIED => {} // 被 unpark 唤醒
            PARKED_DRIVER => {} // 驱动器自然返回（有 I/O 事件或超时）
            actual => panic!("inconsistent park state; actual = {actual}"),
        }

        HadDriver::Yes
    }

    /// 唤醒休眠的 worker 线程。
    ///
    /// 它的核心职责不是“强制立刻唤醒线程”，而是确保唤醒信号不会丢失：
    ///
    /// - 若线程已经在 `PARKED_DRIVER`，就通过 driver 路径唤醒
    /// - 若线程已经在 `PARKED_CONDVAR`，就通过 condvar 路径唤醒
    /// - 若线程还没真正睡下去，则把状态记成 `NOTIFIED`
    ///   - 等它下一次 `park()` 时会走快速返回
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

        // condvar 分支需要与 park_condvar 的 mutex 配套，
        // 以避免“通知发出时，对方还没真正进入 wait”的竞态窗口。
        drop(self.mutex.lock());
        self.condvar.notify_one();
    }

    /// 关闭 `Parker`。
    ///
    /// shutdown 阶段需要确保：
    ///
    /// - 若当前某个 worker 正持有 driver，则把 driver 也拉进 shutdown
    /// - 所有在 condvar 上等待的线程都被广播唤醒
    fn shutdown(&self, handle: &driver::Handle) {
        if let Some(mut driver) = self.shared.driver.try_lock() {
            driver.shutdown(handle);
        }

        self.condvar.notify_all();
    }
}
