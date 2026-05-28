// # 任务状态机模块
//
// 任务的所有状态信息被压缩存储在一个 `AtomicUsize` 中，通过位域（bitfield）管理。
//
// ## 低位：状态位
//
// - bit 0 (`RUNNING`)：任务正在被 `poll` 或取消中，相当于互斥锁。
// - bit 1 (`COMPLETE`)：`Future` 已完成并被 drop，一旦置位永不清除。
// - bit 2 (`NOTIFIED`)：存在一个 `Notified` 对象，任务已入队。
// - bit 3 (`JOIN_INTEREST`)：`JoinHandle` 仍然存活。
// - bit 4 (`JOIN_WAKER`)：`JoinHandle` 的 waker 已设置，用作访问控制位。
// - bit 5 (`CANCELLED`)：任务应尽快被取消。
//
// ## 高位：引用计数
//
// bit 6 及以上保存引用计数，每个引用占 `REF_ONE = 1 << 6`。
//
// 所有状态转换通过 CAS（compare-and-swap）原子操作完成，建立明确的修改顺序。

use crate::loom::sync::atomic::AtomicUsize;

use std::fmt;
use std::sync::atomic::Ordering::{AcqRel, Acquire, Release};

/// 任务状态，内部是一个原子整数，同时编码状态位和引用计数。
pub(super) struct State {
    val: AtomicUsize,
}

/// 状态快照。
///
/// 表示某一时刻的状态值副本，用于读取各状态位。
#[derive(Copy, Clone)]
pub(super) struct Snapshot(usize);

type UpdateResult = Result<Snapshot, Snapshot>;

/// 任务正在被 `poll` 或取消。
///
/// 该位充当互斥锁，防止并发 `poll`。
const RUNNING: usize = 0b0001;

/// `Future` 已完成并被 drop。
///
/// 一旦置位永不清除，并与 `RUNNING` 互斥。
const COMPLETE: usize = 0b0010;

/// 生命周期掩码：提取 `RUNNING` 和 `COMPLETE` 两位。
const LIFECYCLE_MASK: usize = 0b11;

/// 任务已被推入运行队列（存在一个 `Notified` 对象）。
const NOTIFIED: usize = 0b100;

/// `JoinHandle` 仍然存活。
const JOIN_INTEREST: usize = 0b1_000;

/// `JoinHandle` 的 waker 已设置。
///
/// 详细访问控制规则见 `task/mod.rs`。
const JOIN_WAKER: usize = 0b10_000;

/// 任务已被强制取消（应尽快终止）
const CANCELLED: usize = 0b100_000;

/// 所有状态位的掩码。
const STATE_MASK: usize = LIFECYCLE_MASK | NOTIFIED | JOIN_INTEREST | JOIN_WAKER | CANCELLED;

/// 引用计数部分的掩码（高位）。
const REF_COUNT_MASK: usize = !STATE_MASK;

/// 引用计数在整数中的起始位位置。
const REF_COUNT_SHIFT: usize = REF_COUNT_MASK.count_zeros() as usize;

/// 一个引用计数单位（等于 `1 << REF_COUNT_SHIFT`）。
const REF_ONE: usize = 1 << REF_COUNT_SHIFT;

/// 任务初始状态：引用计数为 3，设置 `JOIN_INTEREST` 和 `NOTIFIED` 位。
///
/// 初始 3 个引用：
///
/// 1. 存入 `OwnedTasks` 的引用。
/// 2. 作为 `Notified` 提交给调度器的引用。
/// 3. `JoinHandle` 持有的引用。
const INITIAL_STATE: usize = (REF_ONE * 3) | JOIN_INTEREST | NOTIFIED;

/// `transition_to_running` 的返回值。
#[must_use]
pub(super) enum TransitionToRunning {
    /// 成功获取 `RUNNING` 锁，可以开始 `poll`。
    Success,
    /// 任务已被取消，应直接执行取消逻辑。
    Cancelled,
    /// 任务不在 Idle 状态（已在运行或已完成），无需操作。
    Failed,
    /// 引用计数归零，应释放内存。
    Dealloc,
}

/// `transition_to_idle` 的返回值。
///
/// 表示 `poll` 完成后从 Running 回到 Idle 的结果。
#[must_use]
pub(super) enum TransitionToIdle {
    /// 成功回到 Idle，无需重新调度。
    Ok,
    /// 成功回到 Idle，但 `poll` 期间收到了新的唤醒通知，需要重新调度。
    OkNotified,
    /// 引用计数归零，应释放内存。
    OkDealloc,
    /// `poll` 期间任务被取消，应执行取消逻辑。
    Cancelled,
}

/// `wake_by_val`（消费型唤醒）的状态转换结果。
#[must_use]
pub(super) enum TransitionToNotifiedByVal {
    /// 无需操作（任务已在运行、已通知或已完成）。
    DoNothing,
    /// 需要将任务提交到运行队列。
    Submit,
    /// 引用计数归零，应释放内存。
    Dealloc,
}

/// `wake_by_ref`（借用型唤醒）的状态转换结果。
#[must_use]
pub(crate) enum TransitionToNotifiedByRef {
    /// 无需操作。
    DoNothing,
    /// 需要将任务提交到运行队列。
    Submit,
}

/// `drop_join_handle` 的状态转换结果。
#[must_use]
pub(super) struct TransitionToJoinHandleDrop {
    /// `JoinHandle` 是否需要 drop waker。
    pub(super) drop_waker: bool,
    /// `JoinHandle` 是否需要 drop 任务输出。
    pub(super) drop_output: bool,
}

/// 所有状态转换通过 RMW（Read-Modify-Write）原子操作完成，建立明确的修改顺序。
impl State {
    /// 创建初始状态：引用计数为 3，设置 `JOIN_INTEREST` 和 `NOTIFIED`。
    pub(super) fn new() -> State {
        State {
            val: AtomicUsize::new(INITIAL_STATE),
        }
    }

    /// 以 `Acquire` 顺序加载当前状态快照。
    pub(super) fn load(&self) -> Snapshot {
        Snapshot(self.val.load(Acquire))
    }

    /// 尝试将生命周期从 Idle 转换为 Running。
    ///
    /// 同时清除 `NOTIFIED` 位，以便在 `poll` 期间检测到新的唤醒通知。
    /// 消费一个引用计数（对应 `Notified` 对象的引用）。
    pub(super) fn transition_to_running(&self) -> TransitionToRunning {
        self.fetch_update_action(|mut next| {
            let action;
            assert!(next.is_notified());

            if !next.is_idle() {
                // 任务正在运行或已完成（例如关闭期间被取消），消费引用计数并返回。
                next.ref_dec();
                if next.ref_count() == 0 {
                    action = TransitionToRunning::Dealloc;
                } else {
                    action = TransitionToRunning::Failed;
                }
            } else {
                // 成功获取 `RUNNING` 锁。
                next.set_running();
                next.unset_notified(); // 清除通知位，以便检测 `poll` 期间的新唤醒。

                if next.is_cancelled() {
                    action = TransitionToRunning::Cancelled;
                } else {
                    action = TransitionToRunning::Success;
                }
            }
            (action, Some(next))
        })
    }

    /// 将任务从 Running 转换回 Idle。
    ///
    /// 如果 `poll` 期间收到了新的唤醒通知（`NOTIFIED` 位被设置），
    /// 则增加引用计数并返回 `OkNotified`，调用者需要重新调度任务。
    pub(super) fn transition_to_idle(&self) -> TransitionToIdle {
        self.fetch_update_action(|curr| {
            assert!(curr.is_running());

            if curr.is_cancelled() {
                // `poll` 期间任务被取消，不转换到 Idle。
                return (TransitionToIdle::Cancelled, None);
            }

            let mut next = curr;
            let action;
            next.unset_running(); // 释放 `RUNNING` 锁。

            if !next.is_notified() {
                // `poll` 期间没有新的唤醒通知，消费 `Notified` 的引用计数。
                next.ref_dec();
                if next.ref_count() == 0 {
                    action = TransitionToIdle::OkDealloc;
                } else {
                    action = TransitionToIdle::Ok;
                }
            } else {
                // `poll` 期间收到了新的唤醒通知，需要重新调度。
                // 为新的 `Notified` 增加引用计数，调用者的引用计数稍后释放。
                next.ref_inc();
                action = TransitionToIdle::OkNotified;
            }

            (action, Some(next))
        })
    }

    /// 将任务从 Running 转换为 Complete（`Future` 已完成）。
    ///
    /// 使用 XOR 原子操作同时清除 `RUNNING` 位并设置 `COMPLETE` 位。
    /// 返回转换后的状态快照。
    pub(super) fn transition_to_complete(&self) -> Snapshot {
        const DELTA: usize = RUNNING | COMPLETE;

        let prev = Snapshot(self.val.fetch_xor(DELTA, AcqRel));
        assert!(prev.is_running());
        assert!(!prev.is_complete());

        Snapshot(prev.0 ^ DELTA)
    }

    /// 从 Complete 转换为 Terminal（最终状态），减少指定次数的引用计数。
    ///
    /// 返回 true 表示引用计数归零，应释放内存。
    pub(super) fn transition_to_terminal(&self, count: usize) -> bool {
        let prev = Snapshot(self.val.fetch_sub(count * REF_ONE, AcqRel));
        assert!(
            prev.ref_count() >= count,
            "current: {}, sub: {}",
            prev.ref_count(),
            count
        );
        prev.ref_count() == count
    }

    /// 消费型唤醒（wake_by_val）的状态转换。
    ///
        /// 调用者传入一个引用计数（即 `Waker` 的所有权）。
        /// 根据当前状态决定是否需要提交新的 `Notified` 到运行队列。
    pub(super) fn transition_to_notified_by_val(&self) -> TransitionToNotifiedByVal {
        self.fetch_update_action(|mut snapshot| {
            let action;

            if snapshot.is_running() {
                // 任务正在运行：设置 `NOTIFIED` 位，让运行中的线程负责重新调度。
                // 消费调用者传入的引用计数（运行中的线程持有另一个引用）。
                snapshot.set_notified();
                snapshot.ref_dec();
                assert!(snapshot.ref_count() > 0);
                action = TransitionToNotifiedByVal::DoNothing;
            } else if snapshot.is_complete() || snapshot.is_notified() {
                // 任务已完成或已通知：无需提交，消费引用计数。
                snapshot.ref_dec();
                if snapshot.ref_count() == 0 {
                    action = TransitionToNotifiedByVal::Dealloc;
                } else {
                    action = TransitionToNotifiedByVal::DoNothing;
                }
            } else {
                // 任务处于 Idle 且未通知：设置 `NOTIFIED` 位，增加引用计数，提交新 `Notified`。
                // 调用者的引用计数保留，用于防止 `schedule` 调用期间任务被释放。
                snapshot.set_notified();
                snapshot.ref_inc();
                action = TransitionToNotifiedByVal::Submit;
            }

            (action, Some(snapshot))
        })
    }

    /// 借用型唤醒（wake_by_ref）的状态转换。
    ///
        /// 调用者不传入引用计数，但持有一个引用。
        /// 若需要提交 `Notified`，内部会增加引用计数。
    pub(super) fn transition_to_notified_by_ref(&self) -> TransitionToNotifiedByRef {
        self.fetch_update_action(|mut snapshot| {
            if snapshot.is_complete() {
                // 已完成，无需操作。
                (TransitionToNotifiedByRef::DoNothing, None)
            } else if snapshot.is_notified() {
                // 已通知：虽然无需操作，但仍需 `Release` 存储以与 `transition_to_running` 的
                // `Acquire` 配对，保证内存顺序（happens-before 关系）。
                (TransitionToNotifiedByRef::DoNothing, Some(snapshot))
            } else if snapshot.is_running() {
                // 任务正在运行：设置 `NOTIFIED` 位，让运行中的线程负责重新调度。
                snapshot.set_notified();
                (TransitionToNotifiedByRef::DoNothing, Some(snapshot))
            } else {
                // 任务处于 Idle：设置 `NOTIFIED` 位，增加引用计数，提交新 `Notified`。
                snapshot.set_notified();
                snapshot.ref_inc();
                (TransitionToNotifiedByRef::Submit, Some(snapshot))
            }
        })
    }

    /// 为任务追踪（taskdump）无条件设置 NOTIFIED 位并增加引用计数。
    ///
        /// 返回 `true` 表示 `NOTIFIED` 位从 0 变为 1，即成功设置。
    #[cfg(all(
        tokio_unstable,
        feature = "taskdump",
        feature = "rt",
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86", target_arch = "x86_64")
    ))]
    pub(super) fn transition_to_notified_for_tracing(&self) -> bool {
        self.fetch_update_action(|mut snapshot| {
            if snapshot.is_notified() {
                (false, None)
            } else {
                snapshot.set_notified();
                snapshot.ref_inc();
                (true, Some(snapshot))
            }
        })
    }

        /// 设置 `CANCELLED` 位，并在任务处于 Idle 时将其转换为 `NOTIFIED`。
    ///
        /// 返回 `true` 表示需要将任务提交到运行队列执行取消逻辑。
    pub(super) fn transition_to_notified_and_cancel(&self) -> bool {
        self.fetch_update_action(|mut snapshot| {
            if snapshot.is_cancelled() || snapshot.is_complete() {
                // 已取消或已完成，无需操作。
                (false, None)
            } else if snapshot.is_running() {
                // 任务正在运行：设置取消位，运行中的线程 `poll` 完成后会检测到并取消。
                // 同时设置 `NOTIFIED` 位，优化 `wake_by_ref` 的快速返回路径。
                snapshot.set_notified();
                snapshot.set_cancelled();
                (false, Some(snapshot))
            } else {
                // 任务处于 Idle：设置取消位，若未通知则提交新 `Notified`。
                snapshot.set_cancelled();
                if !snapshot.is_notified() {
                    snapshot.set_notified();
                    snapshot.ref_inc();
                    (true, Some(snapshot))
                } else {
                    (false, Some(snapshot))
                }
            }
        })
    }

        /// 设置 `CANCELLED` 位并尝试将任务转换为 Running。
    ///
        /// 用于调度器关闭时强制取消。返回 `true` 表示成功转换为 Running，
        /// 即任务之前处于 Idle 状态。
    pub(super) fn transition_to_shutdown(&self) -> bool {
        let mut prev = Snapshot(0);

        let _ = self.fetch_update(|mut snapshot| {
            prev = snapshot;

            if snapshot.is_idle() {
                // 任务处于 Idle，直接转换为 Running。
                snapshot.set_running();
            }
            // 若任务正在运行，运行中的线程会检测到 `CANCELLED` 位并取消。

            snapshot.set_cancelled();
            Some(snapshot)
        });

        prev.is_idle()
    }

    /// 快速路径：尝试在 spawn 后立即丢弃 JoinHandle（假设 JoinHandle 从未被使用）。
    ///
        /// 使用 `Relaxed` 顺序，因为如果 `JoinHandle` 从未被 `poll`，则不存在竞争。
    pub(super) fn drop_join_handle_fast(&self) -> Result<(), ()> {
        use std::sync::atomic::Ordering::Relaxed;

        self.val
            .compare_exchange_weak(
                INITIAL_STATE,
                (INITIAL_STATE - REF_ONE) & !JOIN_INTEREST,
                Release,
                Relaxed,
            )
            .map(|_| ())
            .map_err(|_| ())
    }

        /// 清除 `JOIN_INTEREST` 位（`JoinHandle` 被丢弃时调用）。
    ///
        /// 若任务未完成，同时清除 `JOIN_WAKER` 位，让 `JoinHandle` 获得 waker 的独占访问权。
        /// 返回值指示 `JoinHandle` 是否需要 drop waker 和/或 drop 输出。
    pub(super) fn transition_to_join_handle_dropped(&self) -> TransitionToJoinHandleDrop {
        self.fetch_update_action(|mut snapshot| {
            assert!(snapshot.is_join_interested());

            let mut transition = TransitionToJoinHandleDrop {
                drop_waker: false,
                drop_output: false,
            };

            snapshot.unset_join_interested();

            if !snapshot.is_complete() {
                // 任务未完成：清除 `JOIN_WAKER` 位，让 `JoinHandle` 独占 waker 访问权。
                snapshot.unset_join_waker();
            } else {
                // 任务已完成：`JoinHandle` 负责 drop 输出。
                transition.drop_output = true;
            }

            if !snapshot.is_join_waker_set() {
                // `JOIN_WAKER` 未设置：`JoinHandle` 有独占访问权，负责 drop waker。
                transition.drop_waker = true;
            }

            (transition, Some(snapshot))
        })
    }

        /// 设置 `JOIN_WAKER` 位（`JoinHandle` 存储 waker 后调用）。
    ///
        /// 若任务已完成则返回 `Err`，表示不能设置。
    pub(super) fn set_join_waker(&self) -> UpdateResult {
        self.fetch_update(|curr| {
            assert!(curr.is_join_interested());
            assert!(!curr.is_join_waker_set());

            if curr.is_complete() {
                    return None; // 任务已完成，不能设置。
            }

            let mut next = curr;
            next.set_join_waker();

            Some(next)
        })
    }

        /// 清除 `JOIN_WAKER` 位（`JoinHandle` 需要更新 waker 时先清除）。
    ///
        /// 若任务已完成则返回 `Err`。
    pub(super) fn unset_waker(&self) -> UpdateResult {
        self.fetch_update(|curr| {
            assert!(curr.is_join_interested());

            if curr.is_complete() {
                return None;
            }

            assert!(curr.is_join_waker_set());

            let mut next = curr;
            next.unset_join_waker();

            Some(next)
        })
    }

        /// 任务完成后无条件清除 `JOIN_WAKER` 位。
        ///
        /// 运行时调用此函数，将 waker 访问权归还给 `JoinHandle`。
    pub(super) fn unset_waker_after_complete(&self) -> Snapshot {
        let prev = Snapshot(self.val.fetch_and(!JOIN_WAKER, AcqRel));
        assert!(prev.is_complete());
        assert!(prev.is_join_waker_set());
        Snapshot(prev.0 & !JOIN_WAKER)
    }

        /// 增加引用计数。
        ///
        /// 使用 `Relaxed` 顺序，因为已有引用保证对象存活。
    pub(super) fn ref_inc(&self) {
        use std::process;
        use std::sync::atomic::Ordering::Relaxed;

        // `Relaxed` 顺序足够：已有引用的存在防止了其他线程错误地释放对象。
        // 参考 Boost 文档关于引用计数的说明：
        // www.boost.org/doc/libs/1_55_0/doc/html/atomic/usage_examples.html
        let prev = self.val.fetch_add(REF_ONE, Relaxed);

        // 引用计数溢出时中止进程。
        if prev > isize::MAX as usize {
            process::abort();
        }
    }

        /// 减少引用计数（`AcqRel` 顺序）。
    ///
    /// 返回 true 表示引用计数归零，调用者应释放内存。
    pub(super) fn ref_dec(&self) -> bool {
        let prev = Snapshot(self.val.fetch_sub(REF_ONE, AcqRel));
        assert!(prev.ref_count() >= 1);
        prev.ref_count() == 1
    }

        /// 一次减少两个引用计数。
        ///
        /// 用于 `UnownedTask`，因为它持有两个引用。
    ///
    /// 返回 true 表示引用计数归零，调用者应释放内存。
    pub(super) fn ref_dec_twice(&self) -> bool {
        let prev = Snapshot(self.val.fetch_sub(2 * REF_ONE, AcqRel));
        assert!(prev.ref_count() >= 2);
        prev.ref_count() == 2
    }

    /// 通用的 fetch-update-action 原语：在 CAS 循环中执行状态转换并返回动作值。
    ///
        /// `f` 接收当前状态快照，返回 `(动作值, 新状态)`。
        /// 若新状态为 `None`，则不执行 CAS，直接返回动作值。
    fn fetch_update_action<F, T>(&self, mut f: F) -> T
    where
        F: FnMut(Snapshot) -> (T, Option<Snapshot>),
    {
        let mut curr = self.load();

        loop {
            let (output, next) = f(curr);
            let next = match next {
                Some(next) => next,
                None => return output,
            };

            // `AcqRel` 成功，`Acquire` 失败（读取最新值重试）。
            let res = self.val.compare_exchange(curr.0, next.0, AcqRel, Acquire);

            match res {
                Ok(_) => return output,
                Err(actual) => curr = Snapshot(actual), // CAS 失败，用最新值重试。
            }
        }
    }

    /// 通用的 fetch-update 原语：在 CAS 循环中执行状态转换。
    ///
        /// `f` 接收当前状态快照，返回新状态（`None` 表示放弃更新）。
    fn fetch_update<F>(&self, mut f: F) -> Result<Snapshot, Snapshot>
    where
        F: FnMut(Snapshot) -> Option<Snapshot>,
    {
        let mut curr = self.load();

        loop {
            let next = match f(curr) {
                Some(next) => next,
                None => return Err(curr),
            };

            let res = self.val.compare_exchange(curr.0, next.0, AcqRel, Acquire);

            match res {
                Ok(_) => return Ok(next),
                Err(actual) => curr = Snapshot(actual),
            }
        }
    }
}

// # Snapshot 方法

impl Snapshot {
    /// 任务处于 Idle 状态（既未运行也未完成）。
    pub(super) fn is_idle(self) -> bool {
        self.0 & (RUNNING | COMPLETE) == 0
    }

    /// `NOTIFIED` 位是否已设置（任务已入队）。
    pub(super) fn is_notified(self) -> bool {
        self.0 & NOTIFIED == NOTIFIED
    }

    fn unset_notified(&mut self) {
        self.0 &= !NOTIFIED;
    }

    fn set_notified(&mut self) {
        self.0 |= NOTIFIED;
    }

    /// `RUNNING` 位是否已设置（任务正在被 `poll`）。
    pub(super) fn is_running(self) -> bool {
        self.0 & RUNNING == RUNNING
    }

    fn set_running(&mut self) {
        self.0 |= RUNNING;
    }

    fn unset_running(&mut self) {
        self.0 &= !RUNNING;
    }

    /// `CANCELLED` 位是否已设置（任务应被取消）。
    pub(super) fn is_cancelled(self) -> bool {
        self.0 & CANCELLED == CANCELLED
    }

    fn set_cancelled(&mut self) {
        self.0 |= CANCELLED;
    }

    /// `COMPLETE` 位是否已设置（`Future` 已完成）。
    pub(super) fn is_complete(self) -> bool {
        self.0 & COMPLETE == COMPLETE
    }

    /// `JOIN_INTEREST` 位是否已设置（`JoinHandle` 仍存活）。
    pub(super) fn is_join_interested(self) -> bool {
        self.0 & JOIN_INTEREST == JOIN_INTEREST
    }

    fn unset_join_interested(&mut self) {
        self.0 &= !JOIN_INTEREST;
    }

    /// `JOIN_WAKER` 位是否已设置（`JoinHandle` 的 waker 已存储）。
    pub(super) fn is_join_waker_set(self) -> bool {
        self.0 & JOIN_WAKER == JOIN_WAKER
    }

    fn set_join_waker(&mut self) {
        self.0 |= JOIN_WAKER;
    }

    fn unset_join_waker(&mut self) {
        self.0 &= !JOIN_WAKER;
    }

    /// 读取引用计数值。
    pub(super) fn ref_count(self) -> usize {
        (self.0 & REF_COUNT_MASK) >> REF_COUNT_SHIFT
    }

    fn ref_inc(&mut self) {
        assert!(self.0 <= isize::MAX as usize);
        self.0 += REF_ONE;
    }

    pub(super) fn ref_dec(&mut self) {
        assert!(self.ref_count() > 0);
        self.0 -= REF_ONE;
    }
}

impl fmt::Debug for State {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        let snapshot = self.load();
        snapshot.fmt(fmt)
    }
}

impl fmt::Debug for Snapshot {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Snapshot")
            .field("is_running", &self.is_running())
            .field("is_complete", &self.is_complete())
            .field("is_notified", &self.is_notified())
            .field("is_cancelled", &self.is_cancelled())
            .field("is_join_interested", &self.is_join_interested())
            .field("is_join_waker_set", &self.is_join_waker_set())
            .field("ref_count", &self.ref_count())
            .finish()
    }
}
