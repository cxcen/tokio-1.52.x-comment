// 线程休眠/唤醒机制（Park/Unpark）
//
// 本模块提供两种线程休眠原语：
//
//   1. ParkThread / UnparkThread：
//      - 基于 Mutex + Condvar 实现的线程休眠/唤醒
//      - 状态机：EMPTY → PARKED（休眠中）/ NOTIFIED（已通知）
//      - 支持无限等待（park）和超时等待（park_timeout）
//      - 用于多线程调度器的 worker 线程休眠
//
//   2. CachedParkThread：
//      - 使用线程局部变量缓存 ParkThread（避免重复创建）
//      - 提供 block_on 方法（在非 async 上下文中驱动 Future）
//      - 可将 UnparkThread 转换为标准库 Waker（用于 block_on 的唤醒）
//
// # 状态机
//
//   EMPTY ──park()──→ PARKED ──unpark()──→ EMPTY（通过 condvar 唤醒）
//     ↑                                      │
//     └──────────────────────────────────────┘
//
//   EMPTY ──unpark()──→ NOTIFIED ──park()──→ EMPTY（快速路径，不休眠）
//
// # 关键设计：unpark 使用 swap 而非 CAS
//
// unpark 必须使用 swap(NOTIFIED) 而非 compare_exchange，
// 原因：即使状态已经是 NOTIFIED，也需要执行 Release 写操作，
// 确保 park 线程能通过 Acquire 读操作观察到 unpark 前的所有写入。

#![cfg_attr(not(feature = "full"), allow(dead_code))]

use crate::loom::sync::atomic::AtomicUsize;
use crate::loom::sync::{Arc, Condvar, Mutex};

use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

/// 线程休眠句柄（每个线程一个）
#[derive(Debug)]
pub(crate) struct ParkThread {
    inner: Arc<Inner>,
}

/// 线程唤醒句柄（可克隆，可跨线程传递）
#[derive(Clone, Debug)]
pub(crate) struct UnparkThread {
    inner: Arc<Inner>,
}

/// 休眠/唤醒的共享内部状态
#[derive(Debug)]
struct Inner {
    /// 当前状态：EMPTY / PARKED / NOTIFIED
    state: AtomicUsize,
    /// 互斥锁（配合 condvar 使用，防止 park/unpark 之间的竞争窗口）
    mutex: Mutex<()>,
    /// 条件变量（用于阻塞和唤醒线程）
    condvar: Condvar,
}

/// 线程状态：空闲（无待处理通知，无休眠）
const EMPTY: usize = 0;
/// 线程状态：已休眠（正在等待通知）
const PARKED: usize = 1;
/// 线程状态：已通知（有待处理的唤醒信号）
const NOTIFIED: usize = 2;

// 线程局部变量：每个线程的 ParkThread 实例（避免重复创建）。
tokio_thread_local! {
    static CURRENT_PARKER: ParkThread = ParkThread::new();
}

// loom 测试用：追踪每个线程的 park 次数
#[cfg(loom)]
tokio_thread_local! {
    pub(crate) static CURRENT_THREAD_PARK_COUNT: AtomicUsize = AtomicUsize::new(0);
}

// ==== impl ParkThread ====

impl ParkThread {
    pub(crate) fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                state: AtomicUsize::new(EMPTY),
                mutex: Mutex::new(()),
                condvar: Condvar::new(),
            }),
        }
    }

    /// 创建对应的 UnparkThread（克隆 Arc，不增加额外开销）
    pub(crate) fn unpark(&self) -> UnparkThread {
        let inner = self.inner.clone();
        UnparkThread { inner }
    }

    /// 休眠当前线程直到被唤醒
    pub(crate) fn park(&mut self) {
        #[cfg(loom)]
        CURRENT_THREAD_PARK_COUNT.with(|count| count.fetch_add(1, SeqCst));
        self.inner.park();
    }

    /// 休眠当前线程，最多等待 duration
    pub(crate) fn park_timeout(&mut self, duration: Duration) {
        #[cfg(loom)]
        CURRENT_THREAD_PARK_COUNT.with(|count| count.fetch_add(1, SeqCst));
        self.inner.park_timeout(duration);
    }

    /// 关闭：唤醒所有等待的线程（运行时关闭时调用）
    pub(crate) fn shutdown(&mut self) {
        self.inner.shutdown();
    }
}

// ==== impl Inner ====

impl Inner {
    /// 休眠当前线程直到被 unpark 唤醒。
    ///
    /// 状态转换：
    ///   - 快速路径：若状态为 NOTIFIED，消费通知直接返回（不休眠）
    ///   - 慢路径：
    ///     1. 获取 mutex 锁
    ///     2. CAS 将状态从 EMPTY 改为 PARKED
    ///     3. 在 condvar 上等待（释放锁并休眠）
    ///     4. 被唤醒后检查状态是否为 NOTIFIED
    ///     5. 若是则消费通知返回，否则继续等待（虚假唤醒）
    ///
    /// 关键：在 CAS 之前获取 mutex 锁，防止以下竞争：
    ///   - park 线程：检查 NOTIFIED → 未发现 → 准备休眠
    ///   - unpark 线程：设置 NOTIFIED → 发现 PARKED → 发送 condvar 信号
    ///   - 若 park 线程在 unpark 发送信号后才开始等待，信号会丢失
    ///   - 持有 mutex 锁可以防止这种情况：unpark 在发送信号前会等待锁
    fn park(&self) {
        // 快速路径：若已有通知，消费后直接返回
        if self
            .state
            .compare_exchange(NOTIFIED, EMPTY, SeqCst, SeqCst)
            .is_ok()
        {
            return;
        }

        // 慢路径：需要真正休眠
        let mut m = self.mutex.lock();

        match self.state.compare_exchange(EMPTY, PARKED, SeqCst, SeqCst) {
            Ok(_) => {} // 成功设置 PARKED，继续等待
            Err(NOTIFIED) => {
                // 在获取锁之后发现了通知。
                // 必须再次读取（swap 而非直接返回），因为 unpark 可能在我们
                // 第一次读取 NOTIFIED 之后又调用了一次，需要通过 Acquire 操作
                // 与那次 unpark 的 Release 写入同步。
                let old = self.state.swap(EMPTY, SeqCst);
                debug_assert_eq!(old, NOTIFIED, "park state changed unexpectedly");
                return;
            }
            Err(actual) => panic!("inconsistent park state; actual = {actual}"),
        }

        // 在 condvar 上等待（可能虚假唤醒，需要循环检查）
        loop {
            m = self.condvar.wait(m).unwrap();

            if self
                .state
                .compare_exchange(NOTIFIED, EMPTY, SeqCst, SeqCst)
                .is_ok()
            {
                return; // 收到真实通知，返回
            }
            // 虚假唤醒，继续等待
        }
    }

    /// 休眠当前线程，最多等待 dur。
    ///
    /// 与 park 类似，但使用 condvar.wait_timeout 而非 condvar.wait。
    /// 超时或收到通知后都会返回（无论哪个先发生）。
    fn park_timeout(&self, dur: Duration) {
        // 快速路径：若已有通知，消费后直接返回
        if self
            .state
            .compare_exchange(NOTIFIED, EMPTY, SeqCst, SeqCst)
            .is_ok()
        {
            return;
        }

        // 零超时：不休眠，直接返回（用于驱动 I/O/定时器的维护 tick）
        if dur == Duration::from_millis(0) {
            return;
        }

        let m = self.mutex.lock();

        match self.state.compare_exchange(EMPTY, PARKED, SeqCst, SeqCst) {
            Ok(_) => {}
            Err(NOTIFIED) => {
                // 同 park 的处理，需要 Acquire 同步
                let old = self.state.swap(EMPTY, SeqCst);
                debug_assert_eq!(old, NOTIFIED, "park state changed unexpectedly");
                return;
            }
            Err(actual) => panic!("inconsistent park_timeout state; actual = {actual}"),
        }

        // 带超时的等待（wasm 无原子操作时使用 thread::sleep）
        #[cfg(not(all(target_family = "wasm", not(target_feature = "atomics"))))]
        let (_m, _result) = self.condvar.wait_timeout(m, dur).unwrap();

        #[cfg(all(target_family = "wasm", not(target_feature = "atomics")))]
        {
            let _m = m;
            std::thread::sleep(dur);
        }

        // 无论是超时还是收到通知，都将状态重置为 EMPTY
        match self.state.swap(EMPTY, SeqCst) {
            NOTIFIED => {} // 收到通知
            PARKED => {}   // 超时，无通知
            n => panic!("inconsistent park_timeout state: {n}"),
        }
    }

    /// 唤醒休眠的线程。
    ///
    /// 关键设计：使用 swap(NOTIFIED) 而非 compare_exchange。
    ///
    /// 原因：即使状态已经是 NOTIFIED，也必须执行 Release 写操作，
    /// 确保 park 线程通过 Acquire 读操作能观察到 unpark 前的所有写入
    /// （建立 happens-before 关系）。
    ///
    /// 若使用 CAS 且发现已是 NOTIFIED 就直接返回，则缺少 Release 写操作，
    /// park 线程可能看不到 unpark 前的写入。
    fn unpark(&self) {
        match self.state.swap(NOTIFIED, SeqCst) {
            EMPTY => return,    // 线程未休眠，通知已记录，下次 park 会快速返回
            NOTIFIED => return, // 已有待处理通知，无需重复唤醒
            PARKED => {}        // 线程正在休眠，需要发送 condvar 信号
            _ => panic!("inconsistent state in unpark"),
        }

        // 线程正在休眠，需要发送 condvar 信号。
        //
        // 关键：在 park 线程设置 PARKED 和实际调用 condvar.wait 之间存在窗口期。
        // 若在此窗口期发送信号，信号会丢失（线程还没开始等待）。
        // 解决方案：获取 mutex 锁后再发送信号。
        // park 线程在调用 condvar.wait 前持有 mutex 锁，
        // 因此我们获取锁成功意味着 park 线程已经开始等待（或还未获取锁）。
        //
        // 在 notify_one 之前释放锁，避免 park 线程被唤醒后立即等待我们释放锁。
        drop(self.mutex.lock());

        self.condvar.notify_one();
    }

    /// 关闭：唤醒所有等待的线程（运行时关闭时调用）
    fn shutdown(&self) {
        self.condvar.notify_all();
    }
}

impl Default for ParkThread {
    fn default() -> Self {
        Self::new()
    }
}

// ===== impl UnparkThread =====

impl UnparkThread {
    pub(crate) fn unpark(&self) {
        self.inner.unpark();
    }
}

use crate::loom::thread::AccessError;
use std::future::Future;
use std::marker::PhantomData;
use std::rc::Rc;
use std::task::{RawWaker, RawWakerVTable, Waker};

/// 基于线程局部 ParkThread 的阻塞执行器。
///
/// 用于在非 async 上下文中驱动 Future（如 Runtime::block_on）。
/// 通过 PhantomData<Rc<()>> 标记为 !Send（不能跨线程移动）。
#[derive(Debug)]
pub(crate) struct CachedParkThread {
    /// 标记为 !Send（线程局部变量不能跨线程使用）
    _anchor: PhantomData<Rc<()>>,
}

impl CachedParkThread {
    /// 创建 CachedParkThread（必须在要 park 的线程上创建）
    pub(crate) fn new() -> CachedParkThread {
        CachedParkThread {
            _anchor: PhantomData,
        }
    }

    /// 获取当前线程的 Waker（将 UnparkThread 转换为标准库 Waker）
    pub(crate) fn waker(&self) -> Result<Waker, AccessError> {
        self.unpark().map(UnparkThread::into_waker)
    }

    /// 获取当前线程的 UnparkThread 句柄
    fn unpark(&self) -> Result<UnparkThread, AccessError> {
        self.with_current(ParkThread::unpark)
    }

    /// 休眠当前线程（通过线程局部 ParkThread）
    pub(crate) fn park(&mut self) {
        self.with_current(|park_thread| park_thread.inner.park())
            .unwrap();
    }

    /// 带超时的休眠
    pub(crate) fn park_timeout(&mut self, duration: Duration) {
        self.with_current(|park_thread| park_thread.inner.park_timeout(duration))
            .unwrap();
    }

    /// 访问当前线程的 ParkThread（通过线程局部变量）
    fn with_current<F, R>(&self, f: F) -> Result<R, AccessError>
    where
        F: FnOnce(&ParkThread) -> R,
    {
        CURRENT_PARKER.try_with(|inner| f(inner))
    }

    /// 在当前线程上阻塞执行 Future（block_on 的核心实现）。
    ///
    /// 使用当前线程的 Waker（基于 UnparkThread），在循环中：
    ///   1. poll Future
    ///   2. 若返回 Pending，休眠当前线程
    ///   3. 被 Waker 唤醒后重新 poll
    pub(crate) fn block_on<F: Future>(&mut self, f: F) -> Result<F::Output, AccessError> {
        use std::task::Context;
        use std::task::Poll::Ready;

        let waker = self.waker()?;
        let mut cx = Context::from_waker(&waker);

        pin!(f);

        loop {
            // 在 coop budget 内 poll Future
            if let Ready(v) = crate::task::coop::budget(|| f.as_mut().poll(&mut cx)) {
                return Ok(v);
            }

            // Future 返回 Pending，休眠等待 Waker 唤醒
            self.park();
        }
    }
}

/// 将 UnparkThread 转换为标准库 Waker。
///
/// 使用 Arc<Inner> 的裸指针作为 Waker 的 data，
/// 通过自定义 vtable 实现 clone/wake/drop 操作。
impl UnparkThread {
    pub(crate) fn into_waker(self) -> Waker {
        unsafe {
            let raw = unparker_to_raw_waker(self.inner);
            Waker::from_raw(raw)
        }
    }
}

impl Inner {
    #[allow(clippy::wrong_self_convention)]
    fn into_raw(this: Arc<Inner>) -> *const () {
        Arc::into_raw(this) as *const ()
    }

    /// # Safety
    ///
    /// 指针必须由 [`Self::into_raw`] 创建。
    unsafe fn from_raw(ptr: *const ()) -> Arc<Inner> {
        unsafe { Arc::from_raw(ptr as *const Inner) }
    }
}

/// 将 Arc<Inner> 包装为 RawWaker（使用自定义 vtable）
unsafe fn unparker_to_raw_waker(unparker: Arc<Inner>) -> RawWaker {
    RawWaker::new(
        Inner::into_raw(unparker),
        &RawWakerVTable::new(clone, wake, wake_by_ref, drop_waker),
    )
}

/// Waker vtable：clone（增加 Arc 引用计数）
///
/// # Safety
///
/// 指针必须由 [`Inner::into_raw`] 创建。
unsafe fn clone(raw: *const ()) -> RawWaker {
    unsafe {
        Arc::increment_strong_count(raw as *const Inner);
    }
    unsafe { unparker_to_raw_waker(Inner::from_raw(raw)) }
}

/// Waker vtable：drop（减少 Arc 引用计数）
///
/// # Safety
///
/// 指针必须由 [`Inner::into_raw`] 创建。
unsafe fn drop_waker(raw: *const ()) {
    drop(unsafe { Inner::from_raw(raw) });
}

/// Waker vtable：wake（消费型唤醒，转移 Arc 所有权）
///
/// # Safety
///
/// 指针必须由 [`Inner::into_raw`] 创建。
unsafe fn wake(raw: *const ()) {
    let unparker = unsafe { Inner::from_raw(raw) };
    unparker.unpark();
}

/// Waker vtable：wake_by_ref（借用型唤醒，不消费 Arc）
///
/// # Safety
///
/// 指针必须由 [`Inner::into_raw`] 创建。
unsafe fn wake_by_ref(raw: *const ()) {
    let raw = raw as *const Inner;
    unsafe {
        (*raw).unpark();
    }
}

#[cfg(loom)]
pub(crate) fn current_thread_park_count() -> usize {
    CURRENT_THREAD_PARK_COUNT.with(|count| count.load(SeqCst))
}
