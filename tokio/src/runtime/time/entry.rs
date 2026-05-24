//! 定时器条目的状态结构。
//!
//! 这个模块是 Tokio intrusive timer 实现的核心。它同时面向两侧：
//!
//! - future/调用者一侧：通过 [`TimerEntry`] 持有并操作一个定时器。
//! - driver 一侧：通过原始句柄把定时器挂入时间轮、摘下、触发完成。
//!
//! 正因为同一块内存会被这两侧共同操作，这里包含大量并发约束、原子状态机和少量
//! `unsafe` 代码。
//!
//! # 基本约束
//!
//! 最核心的共享对象是 [`TimerShared`]。它理论上只能在两种上下文中被访问：
//!
//! 1. 持有 [`TimerEntry`] 的可变引用。
//! 2. 持有时间驱动的锁。
//!
//! 这条约束非常重要，因为它决定了可见性模型：
//!
//! - 只要拿着 driver 锁，driver 侧就能安全地读写内部链表和状态。
//! - 只要拿着 `&mut TimerEntry`，调用者侧就拥有对该条目的独占逻辑控制权。
//! - 同时满足两者时，调用者就可以安全地把“所有权”在前端和 driver 之间转移。
//!
//! 换句话说，这里的“所有权”不是靠 Rust 类型系统完整编码出来的，而是靠
//! `&mut TimerEntry`、driver 锁、原子状态三者共同维持。
//!
//! # 单一状态字段
//!
//! 每个定时器都带有一个 `state` 字段。它既可以存“真正的过期 tick”，也可以存若干
//! 特殊值，表示：
//!
//! - 已进入待触发队列；
//! - 已经完成/注销。
//!
//! 把这些状态都压缩进同一个原子字段，有两个直接好处：
//!
//! - `reset` 与 `fire` 可以通过 CAS 在同一个位置同步，避免多字段协议失配。
//! - 调用者可以在“仅修改过期时间”的轻量路径上尝试无锁延后定时器。
//!
//! # registered_when 与 true_when
//!
//! 这个实现里要区分两个“到期时间”：
//!
//! - `true_when`：当前逻辑上真正生效的截止时间，保存在 `state` 中。
//! - `registered_when`：这个条目最近一次被挂进时间轮时使用的时间。
//!
//! 之所以要分离，是为了优化“不断把超时向后延”的场景。调用者可以先仅更新
//! `true_when`，暂时不立刻重排时间轮；等 driver 之后真正扫描到这个条目时，再根据
//! 最新 `true_when` 懒惰地修正位置。
//!
//! `registered_when` 仍然必不可少，因为取消或摘链时，driver 需要知道这个条目目前
//! 处在时间轮的哪一层、哪个槽位上。
//!
//! # reset 与触发竞争
//!
//! `reset` 与过期触发天然存在竞争：调用者可能刚把 deadline 向后延，driver 就恰好
//! 扫描到了旧位置。这里的关键保护点是 [`mark_pending`][mark_pending]：
//!
//! - driver 在真正把条目标成“待触发”之前，会对 `state` 做 CAS。
//! - 如果调用者已经把 `true_when` 改成了更晚的时间，CAS 会失败。
//! - driver 随后会看到新的截止时间，并把条目重新安排到合适位置，而不是错误地提前触发。
//!
//! 也就是说，Tokio 允许“旧槽位里仍残留旧注册”，但不允许“旧注册把新 deadline 误触发”。
//!
//! [mark_pending]: TimerHandle::mark_pending

use crate::loom::cell::UnsafeCell;
use crate::loom::sync::atomic::AtomicU64;
use crate::loom::sync::atomic::Ordering;

use crate::runtime::scheduler;
use crate::sync::AtomicWaker;
use crate::time::Instant;
use crate::util::linked_list;

use pin_project_lite::pin_project;
use std::task::{Context, Poll, Waker};
use std::{marker::PhantomPinned, pin::Pin, ptr::NonNull};

type TimerResult = Result<(), crate::time::error::Error>;

pub(in crate::runtime::time) const STATE_DEREGISTERED: u64 = u64::MAX;
const STATE_PENDING_FIRE: u64 = STATE_DEREGISTERED - 1;
const STATE_MIN_VALUE: u64 = STATE_PENDING_FIRE;
/// 可安全作为普通 tick 使用的最大整数值。
///
/// 再往上的值会被保留给状态哨兵，例如“待触发”“已注销”等特殊状态。
pub(super) const MAX_SAFE_MILLIS_DURATION: u64 = STATE_MIN_VALUE - 1;

/// 定时器最核心的共享状态单元。
///
/// 它同时承载三类信息：
///
/// - 定时器当前真正的过期时间；
/// - 若已完成，poll 应返回的结果；
/// - 当前注册的 waker。
///
/// 对它的访问必须满足前面提到的两类上下文之一：
///
/// - 持有 `&mut TimerEntry`
/// - 持有 driver 锁
///
/// 从语义上看，`StateCell` 就是定时器“前端逻辑所有权”和“driver 调度所有权”的交界处。
pub(super) struct StateCell {
    /// 存放当前状态：
    ///
    /// - 普通值：真正的过期 tick
    /// - `STATE_PENDING_FIRE`：已从时间轮摘下，等待真正触发
    /// - `STATE_DEREGISTERED`：已完成或已注销
    state: AtomicU64,
    /// 当 `state` 已进入终态时，这里保存 `poll` 应返回的结果。
    ///
    /// 若定时器尚未完成，这里的内容对无锁读者没有定义，不能脱离协议随意读取。
    result: UnsafeCell<TimerResult>,
    /// 最近一次 `poll` 注册的 waker。
    waker: AtomicWaker,
}

impl Default for StateCell {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for StateCell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "StateCell({:?})", self.read_state())
    }
}

impl StateCell {
    fn new() -> Self {
        Self {
            state: AtomicU64::new(STATE_DEREGISTERED),
            result: UnsafeCell::new(Ok(())),
            waker: AtomicWaker::new(),
        }
    }

    fn is_pending(&self) -> bool {
        self.state.load(Ordering::Relaxed) == STATE_PENDING_FIRE
    }

    /// 读取当前真正的过期时间；如果已经注销则返回 `None`。
    fn when(&self) -> Option<u64> {
        let cur_state = self.state.load(Ordering::Relaxed);

        if cur_state == STATE_DEREGISTERED {
            None
        } else {
            Some(cur_state)
        }
    }

    /// 轮询定时器状态。
    ///
    /// 流程分成两步：
    ///
    /// 1. 先注册当前 waker。
    /// 2. 再读取状态，判断是否已经完成。
    ///
    /// 先注册再读取可以保证：要么 `fire` 看见最新 waker，要么当前线程看见已完成状态，
    /// 要么两者都发生，但不会遗漏唤醒。
    fn poll(&self, waker: &Waker) -> Poll<TimerResult> {
        self.waker.register_by_ref(waker);

        self.read_state()
    }

    fn read_state(&self) -> Poll<TimerResult> {
        let cur_state = self.state.load(Ordering::Acquire);

        if cur_state == STATE_DEREGISTERED {
            // SAFETY:
            // driver 在触发时会先写 `result`，再以 Release 顺序写入终态；
            // 这里用 Acquire 读取终态后，可以安全看见对应结果。
            Poll::Ready(unsafe { self.result.with(|p| *p) })
        } else {
            Poll::Pending
        }
    }

    /// 尝试把条目标记为“待触发”。
    ///
    /// 只有当当前真正的过期时间不晚于 `not_after` 时，这个状态切换才允许成功。
    /// 如果发现条目已经被延后到更晚时间，就返回当前时间，让上层重新安排行为。
    ///
    /// SAFETY: Must hold the driver lock.
    unsafe fn mark_pending(&self, not_after: u64) -> Result<(), u64> {
        // 先做一次轻量读取。由于触发只能在持有 driver 锁时发生，而这里同样要求持锁，
        // 因此不会错过“已经终态”的转换。
        let mut cur_state = self.state.load(Ordering::Relaxed);

        loop {
            assert!(
                cur_state < STATE_MIN_VALUE,
                "mark_pending called when the timer entry is in an invalid state"
            );

            if cur_state > not_after {
                break Err(cur_state);
            }

            match self.state.compare_exchange_weak(
                cur_state,
                STATE_PENDING_FIRE,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break Ok(()),
                Err(actual_state) => cur_state = actual_state,
            }
        }
    }

    /// 触发定时器并写入完成结果。
    ///
    /// 返回值含义：
    ///
    /// - `Some(waker)`：状态成功进入终态，且需要在释放 driver 锁后唤醒该 waker。
    /// - `None`：要么没有 waker，要么条目先前已经进入终态。
    ///
    /// SAFETY: The driver lock must be held.
    unsafe fn fire(&self, result: TimerResult) -> Option<Waker> {
        // 同样先做一次快速检查；在持锁前提下，这里不会与另一个真正的 `fire` 并发。
        let cur_state = self.state.load(Ordering::Relaxed);
        if cur_state == STATE_DEREGISTERED {
            return None;
        }

        // SAFETY:
        // 当前持有 driver 锁，且条目尚未终态，所以这里对 `result` 的写入只会由
        // driver 独占执行。随后会以 Release 顺序写 `state`，保证结果先于终态可见。
        unsafe { self.result.with_mut(|p| *p = result) };

        self.state.store(STATE_DEREGISTERED, Ordering::Release);

        self.waker.take_waker()
    }

    /// 把状态设置为“已注册且截止时间为 `timestamp`”。
    ///
    /// 它本身不操作时间轮，只负责更新状态字段，因此通常用于“已经决定好要注册/
    /// 重注册，只差把共享状态切换过去”的时刻。
    fn set_expiration(&self, timestamp: u64) {
        debug_assert!(timestamp < STATE_MIN_VALUE);

        // 当前持有 driver 锁，释放锁时会形成同步边界，因此这里用 Relaxed 足够。
        self.state.store(timestamp, Ordering::Relaxed);
    }

    /// 尝试把定时器延后到新的过期时间。
    ///
    /// 这里只支持“向后延”，不支持“提前”：
    ///
    /// - 若新时间早于旧时间，返回 `Err`；
    /// - 若条目已待触发或已终态，也返回 `Err`；
    /// - CAS 失败时也可能保守返回 `Err`，交给上层走更重的摘链+重注册路径。
    ///
    /// 这样设计的目的是让最常见的“超时被不断续期”场景尽量走无锁快路径。
    fn extend_expiration(&self, new_timestamp: u64) -> Result<(), ()> {
        let mut prior = self.state.load(Ordering::Relaxed);
        loop {
            if new_timestamp < prior || prior >= STATE_MIN_VALUE {
                return Err(());
            }

            match self.state.compare_exchange_weak(
                prior,
                new_timestamp,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(true_prior) => prior = true_prior,
            }
        }
    }

    /// 保守判断这个条目是否“可能仍注册在 driver 中”。
    ///
    /// 返回 `false` 时可以确定未注册；返回 `true` 时只表示“仍可能注册”，调用方若要
    /// 做释放或摘链，仍需要进入 driver 锁下做最终确认。
    pub(super) fn might_be_registered(&self) -> bool {
        self.state.load(Ordering::Relaxed) != STATE_DEREGISTERED
    }
}

pin_project! {
    // 单个定时器在调用者侧持有的入口对象。
    //
    // 由于内部会把 `TimerShared` 挂进 intrusive 链表，内存地址必须稳定，因此在
    // 第一次真正注册并参与轮询之前必须先 pin。
    #[derive(Debug)]
    pub(crate) struct TimerEntry {
        // 指向 runtime 调度句柄。定时器 drop 时需要回到对应 driver 把自己摘掉，
        // 因此这里必须持有对 runtime 的引用。
        driver: scheduler::Handle,
        // 与 driver 共享的核心状态。它会被时间轮以 intrusive 方式持有，因此即便
        // `TimerEntry` 本身拿着可变引用，也可能仍有来自 driver 的原始指针指向它。
        #[pin]
        inner: Option<TimerShared>,
        // 逻辑 deadline。之所以先单独存这里，是因为对象在被 pin 之前不能安全地
        // 注册进时间轮，所以第一次 poll 时才会真正落到 driver 里。
        deadline: Instant,
        // 记录这个 `TimerEntry` 是否已经尝试注册到时间轮。
        registered: bool,
    }

    impl PinnedDrop for TimerEntry {
        fn drop(this: Pin<&mut Self>) {
            this.cancel();
        }
    }
}

unsafe impl Send for TimerEntry {}
unsafe impl Sync for TimerEntry {}

/// driver 一侧持有的定时器原始句柄。
///
/// 它本质上只是指向 [`TimerShared`] 的非空裸指针，类型层面并不真正保证唯一性，
/// “通常只有一个活跃句柄”这件事是靠状态机和调用协议维持的。
///
/// 之所以仍然单独包一层类型，是为了把所有“只有 driver 持锁时才能做的事情”集中到
/// 这里，减少裸指针操作在代码中的扩散范围。
#[derive(Debug)]
pub(crate) struct TimerHandle {
    inner: NonNull<TimerShared>,
}

pub(super) type EntryList = crate::util::linked_list::LinkedList<TimerShared, TimerShared>;

/// 定时器的共享内部状态。
///
/// 它物理上存放在 [`TimerEntry`] 内部，但逻辑上同时被调用者侧和 driver 侧访问，因此
/// 是整个 timer 实现里最需要小心维护生命周期和并发协议的部分。
pub(crate) struct TimerShared {
    /// intrusive 双向链表指针。
    ///
    /// 当条目被挂入时间轮某一层某一槽位时，driver 就靠它把条目串进对应链表。
    pointers: linked_list::Pointers<TimerShared>,

    /// 条目最近一次被注册进时间轮时使用的 tick。
    ///
    /// 如果等于 [`STATE_DEREGISTERED`]，表示当前不在任何时间轮链表中。
    ///
    /// 它与 `state` 中的“真正过期时间”不同，这里记录的是“当前链表定位所依据的旧值”。
    registered_when: AtomicU64,

    /// 真正的定时器状态机。
    ///
    /// 它决定条目当前是否仍由 driver 管理，以及完成后 `poll` 应看到什么结果。
    state: StateCell,

    _p: PhantomPinned,
}

unsafe impl Send for TimerShared {}
unsafe impl Sync for TimerShared {}

impl std::fmt::Debug for TimerShared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TimerShared")
            .field(
                "registered_when",
                &self.registered_when.load(Ordering::Relaxed),
            )
            .field("state", &self.state)
            .finish()
    }
}

generate_addr_of_methods! {
    impl<> TimerShared {
        unsafe fn addr_of_pointers(self: NonNull<Self>) -> NonNull<linked_list::Pointers<TimerShared>> {
            &self.pointers
        }
    }
}

impl TimerShared {
    pub(super) fn new() -> Self {
        Self {
            registered_when: AtomicU64::new(0),
            pointers: linked_list::Pointers::new(),
            state: StateCell::default(),
            _p: PhantomPinned,
        }
    }

    /// 读取缓存的注册时间。
    ///
    /// 这个值表示“当前时间轮是按哪个 tick 把它挂进去的”，不一定等于真正 deadline。
    pub(super) fn registered_when(&self) -> u64 {
        // 这里只会在持有 driver 锁时访问，因此 Relaxed 足够。
        self.registered_when.load(Ordering::Relaxed)
    }

    /// 读取真正 deadline，并把它同步回 `registered_when`。
    ///
    /// 这通常发生在条目已脱离链表、driver 准备依据最新 deadline 重新安排行为时。
    pub(super) unsafe fn sync_when(&self) -> u64 {
        let true_when = self.true_when();

        self.registered_when.store(true_when, Ordering::Relaxed);

        true_when
    }

    /// 直接写入缓存的注册时间。
    ///
    /// 调用方通常已经知道条目当前不在任何时间轮链表中，只需要修正 driver 侧缓存。
    unsafe fn set_registered_when(&self, when: u64) {
        self.registered_when.store(when, Ordering::Relaxed);
    }

    /// 返回真正生效的 deadline tick。
    pub(super) fn true_when(&self) -> u64 {
        self.state.when().expect("Timer already fired")
    }

    /// 强制覆盖真正 deadline，即便它比当前值更早也照样生效。
    ///
    /// 这是重注册等慢路径用的底层接口，不做“只能延后”的语义限制。
    pub(super) unsafe fn set_expiration(&self, t: u64) {
        self.state.set_expiration(t);
        self.registered_when.store(t, Ordering::Relaxed);
    }

    /// 仅在新 tick 晚于旧 tick 时尝试延后真正 deadline。
    pub(super) fn extend_expiration(&self, t: u64) -> Result<(), ()> {
        self.state.extend_expiration(t)
    }

    /// 为当前条目创建一个供 driver 侧使用的原始句柄。
    pub(super) fn handle(&self) -> TimerHandle {
        TimerHandle {
            inner: NonNull::from(self),
        }
    }

    /// 保守判断这个条目是否可能仍被 driver 持有。
    pub(super) fn might_be_registered(&self) -> bool {
        self.state.might_be_registered()
    }
}

unsafe impl linked_list::Link for TimerShared {
    type Handle = TimerHandle;

    type Target = TimerShared;

    fn as_raw(handle: &Self::Handle) -> NonNull<Self::Target> {
        handle.inner
    }

    unsafe fn from_raw(ptr: NonNull<Self::Target>) -> Self::Handle {
        TimerHandle { inner: ptr }
    }

    unsafe fn pointers(
        target: NonNull<Self::Target>,
    ) -> NonNull<linked_list::Pointers<Self::Target>> {
        unsafe { TimerShared::addr_of_pointers(target) }
    }
}

// ===== impl Entry =====

impl TimerEntry {
    #[track_caller]
    pub(crate) fn new(handle: scheduler::Handle, deadline: Instant) -> Self {
        // 若当前 runtime 没有启用时间驱动，这里直接 panic，避免创建一个永远不会
        // 被推进的定时器对象。
        let _ = handle.driver().time();

        Self {
            driver: handle,
            inner: None,
            deadline,
            registered: false,
        }
    }

    fn inner(&self) -> Option<&TimerShared> {
        self.inner.as_ref()
    }

    fn init_inner(self: Pin<&mut Self>) {
        match self.inner {
            Some(_) => {}
            None => self.project().inner.set(Some(TimerShared::new())),
        }
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }

    pub(crate) fn is_elapsed(&self) -> bool {
        let Some(inner) = self.inner() else {
            return false;
        };

        // 当前是否已经不在时间轮里。
        let deregistered = !inner.might_be_registered();

        // 只有“至少注册过一次，且现在已不在轮中”才说明它真的已经过期完成。
        //
        // 若从未注册过，即便状态上看似未注册，也只是还没进入 driver。
        deregistered && self.registered
    }

    /// 取消并注销定时器。
    ///
    /// 这是不可逆操作；一旦执行，当前 `TimerEntry` 就不会再参与时间轮调度。
    pub(crate) fn cancel(self: Pin<&mut Self>) {
        // 尚未初始化 inner，说明它还从未真正注册过，无需进入 driver 清理。
        let Some(inner) = self.inner() else {
            return;
        };

        // 这里必须与 driver 建立一次双向的 acquire/release 同步。
        //
        // 原因在于：这块内存马上就要释放，之后甚至可能被复用成完全不同的对象。
        // 如果不先与 driver 持锁同步，就可能出现：
        //
        // - driver 仍在用旧视角读写这块内存；
        // - 当前线程已经把这块内存视为别的对象在使用。
        //
        // 通过进入 `clear_entry` 持有 driver 锁，可以同时完成两件事：
        //
        // - 保证 drop 发生在 driver 先前所有操作之后；
        // - 保证 driver 未来的操作不会再访问这个已释放的定时器。
        unsafe { self.driver().clear_entry(NonNull::from(inner)) };
    }

    pub(crate) fn reset(mut self: Pin<&mut Self>, new_time: Instant, reregister: bool) {
        let this = self.as_mut().project();
        *this.deadline = new_time;
        *this.registered = reregister;

        let tick = self.driver().time_source().deadline_to_tick(new_time);
        let inner = match self.inner() {
            Some(inner) => inner,
            None => {
                self.as_mut().init_inner();
                self.inner()
                    .expect("inner should already be initialized by `this.init_inner()`")
            }
        };

        // 快路径：仅当 deadline 被向后延，且条目仍处于可延展状态时，直接 CAS 更新
        // 真正过期时间即可，不必立刻摘链重排时间轮。
        if inner.extend_expiration(tick).is_ok() {
            return;
        }

        if reregister {
            // 慢路径：需要显式从旧位置摘下，再按新 tick 重新插入时间轮。
            unsafe {
                self.driver()
                    .reregister(&self.driver.driver().io, tick, inner.into());
            }
        }
    }

    pub(crate) fn poll_elapsed(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), super::Error>> {
        assert!(
            !self.driver().is_shutdown(),
            "{}",
            crate::util::error::RUNTIME_SHUTTING_DOWN_ERROR
        );

        if !self.registered {
            // 第一次 poll 时才真正注册进 driver；这是因为在 pin 之前对象地址不稳定，
            // 不能安全地参与 intrusive 链表。
            let deadline = self.deadline;
            self.as_mut().reset(deadline, true);
        }

        let inner = self
            .inner()
            .expect("inner should already be initialized by `self.reset()`");
        inner.state.poll(cx.waker())
    }

    pub(crate) fn driver(&self) -> &super::Handle {
        self.driver.driver().time()
    }

    #[cfg(all(tokio_unstable, feature = "tracing"))]
    pub(crate) fn clock(&self) -> &super::Clock {
        self.driver.driver().clock()
    }
}

impl TimerHandle {
    pub(super) unsafe fn registered_when(&self) -> u64 {
        unsafe { self.inner.as_ref().registered_when() }
    }

    pub(super) unsafe fn sync_when(&self) -> u64 {
        unsafe { self.inner.as_ref().sync_when() }
    }

    pub(super) unsafe fn is_pending(&self) -> bool {
        unsafe { self.inner.as_ref().state.is_pending() }
    }

    /// 强制同时更新真正过期时间与已注册时间。
    ///
    /// 这个操作通常发生在条目已经脱离任何时间轮链表、准备以新 tick 重新插入之前。
    pub(super) unsafe fn set_expiration(&self, tick: u64) {
        unsafe {
            self.inner.as_ref().set_expiration(tick);
        }
    }

    /// 尝试把条目标记为“待触发”。
    ///
    /// 若发现真正截止时间已经晚于 `not_after`，说明旧槽位扫描到了一个已经被延后的
    /// 条目；此时不会触发，而是把新的截止时间返回给上层，让它重新登记。
    ///
    /// 无论成功还是失败，这里都会同步修正 `registered_when`，让时间轮侧缓存与当前
    /// 驱动认知保持一致。
    ///
    /// SAFETY: The caller must ensure that the handle remains valid, the driver
    /// lock is held, and that the timer is not in any wheel linked lists.
    /// After returning Ok, the entry must be added to the pending list.
    pub(super) unsafe fn mark_pending(&self, not_after: u64) -> Result<(), u64> {
        match unsafe { self.inner.as_ref().state.mark_pending(not_after) } {
            Ok(()) => {
                // mark this as being on the pending queue in registered_when
                unsafe {
                    self.inner.as_ref().set_registered_when(STATE_DEREGISTERED);
                }
                Ok(())
            }
            Err(tick) => {
                unsafe {
                    self.inner.as_ref().set_registered_when(tick);
                }
                Err(tick)
            }
        }
    }

    /// 尝试把条目推进到终态。
    ///
    /// 这里消费 `self`，是因为一旦进入终态，外层 future 很可能立刻 drop 这个 entry，
    /// 继续持有并访问旧句柄会变得不安全。
    ///
    /// 返回最近一次注册的 waker；调用方应在释放 driver 锁之后再去唤醒它。
    ///
    /// SAFETY: The driver lock must be held while invoking this function, and
    /// the entry must not be in any wheel linked lists.
    pub(super) unsafe fn fire(self, completed_state: TimerResult) -> Option<Waker> {
        unsafe { self.inner.as_ref().state.fire(completed_state) }
    }
}
