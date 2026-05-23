//! 空闲工作线程协调器（Idle）
//!
//! 负责追踪哪些 worker 线程处于休眠状态，以及有多少 worker 正在搜索任务。
//! 当有新任务到来时，决定是否需要唤醒某个休眠的 worker。
//!
//! # 核心设计
//!
//! 使用一个 AtomicUsize 同时编码两个计数器（避免锁竞争的快速路径）：
//!   - 低 16 位（SEARCH_MASK）：正在搜索任务的 worker 数量
//!   - 高 16 位（UNPARK_MASK）：已被唤醒（unparked）的 worker 数量
//!
//! 休眠 worker 的列表（sleepers）存储在 Synced 中，通过调度器互斥锁保护。
//!
//! # 唤醒策略
//!
//! 若有 worker 正在搜索任务（num_searching > 0），则不需要唤醒新的 worker，
//! 因为搜索中的 worker 最终会找到任务并通知其他 worker。
//! 只有当没有 worker 在搜索，且有 worker 处于休眠时，才需要唤醒一个 worker。

use crate::loom::sync::atomic::AtomicUsize;
use crate::runtime::scheduler::multi_thread::Shared;

use std::fmt;
use std::sync::atomic::Ordering::{self, SeqCst};

/// 空闲 worker 协调器
pub(super) struct Idle {
    /// 原子状态：同时编码 num_searching（低位）和 num_unparked（高位）
    ///
    /// 使用单个原子整数避免在快速路径上获取锁。
    state: AtomicUsize,

    /// worker 总数（不变量，用于判断是否所有 worker 都已休眠）
    num_workers: usize,
}

/// 由调度器互斥锁保护的同步状态
pub(super) struct Synced {
    /// 当前处于休眠状态的 worker 索引列表
    sleepers: Vec<usize>,
}

/// 状态字段的位布局：
///   - 低 UNPARK_SHIFT 位（0..15）：num_searching（正在搜索任务的 worker 数）
///   - 高位（16..31）：num_unparked（已被唤醒的 worker 数）
const UNPARK_SHIFT: usize = 16;
const UNPARK_MASK: usize = !SEARCH_MASK;   // 高位掩码（num_unparked）
const SEARCH_MASK: usize = (1 << UNPARK_SHIFT) - 1; // 低位掩码（num_searching）

/// 内部状态值的包装类型
#[derive(Copy, Clone)]
struct State(usize);

impl Idle {
    /// 创建 Idle 协调器，初始时所有 worker 都处于 unparked 状态
    pub(super) fn new(num_workers: usize) -> (Idle, Synced) {
        let init = State::new(num_workers);

        let idle = Idle {
            state: AtomicUsize::new(init.into()),
            num_workers,
        };

        let synced = Synced {
            sleepers: Vec::with_capacity(num_workers),
        };

        (idle, synced)
    }

    /// 确定是否需要唤醒一个休眠的 worker，若需要则返回其索引。
    ///
    /// 若有 worker 正在搜索任务，则无需唤醒（搜索中的 worker 会找到任务并通知其他人）。
    /// 使用 SeqCst 顺序，确保此加载发生在 num_searching 减为零之前，
    /// 防止遗漏任务通知。
    pub(super) fn worker_to_notify(&self, shared: &Shared) -> Option<usize> {
        // 快速路径：若有 worker 正在搜索，无需唤醒
        // 此加载必须使用 SeqCst，与 transition_worker_from_searching 中的
        // fetch_sub(1) 配对，建立 happens-before 关系
        if !self.notify_should_wakeup() {
            return None;
        }

        // 获取锁后再次检查（防止 TOCTOU 竞争）
        let mut lock = shared.synced.lock();

        if !self.notify_should_wakeup() {
            return None;
        }

        // 需要唤醒一个 worker：原子地增加 num_searching 和 num_unparked
        State::unpark_one(&self.state, 1);

        // 从休眠列表中取出一个 worker
        let ret = lock.idle.sleepers.pop();
        debug_assert!(ret.is_some());

        ret
    }

    /// 将 worker 转换为休眠状态（park）。
    ///
    /// 减少 num_unparked 计数，将 worker 索引加入休眠列表。
    /// 返回 true 表示这是最后一个搜索中的 worker（调用者需要做最终的任务检查）。
    pub(super) fn transition_worker_to_parked(
        &self,
        shared: &Shared,
        worker: usize,
        is_searching: bool,
    ) -> bool {
        // 获取锁
        let mut lock = shared.synced.lock();

        // 减少 num_unparked（若 worker 正在搜索，同时减少 num_searching）
        let ret = State::dec_num_unparked(&self.state, is_searching);

        // 将 worker 加入休眠列表
        lock.idle.sleepers.push(worker);

        ret
    }

    /// 尝试将 worker 转换为搜索状态（searching）。
    ///
    /// 若已有超过一半的 worker 在搜索，则拒绝（避免过多竞争）。
    /// 返回 true 表示成功进入搜索状态。
    pub(super) fn transition_worker_to_searching(&self) -> bool {
        let state = State::load(&self.state, SeqCst);
        if 2 * state.num_searching() >= self.num_workers {
            // 超过一半的 worker 已在搜索，拒绝（这只是优化，允许偶尔超过 50%）
            return false;
        }

        State::inc_num_searching(&self.state, SeqCst);
        true
    }

    /// 将 worker 从搜索状态转换为运行状态（找到任务后调用）。
    ///
    /// 返回 true 表示这是最后一个搜索中的 worker。
    /// 调用者**必须**在返回 true 时通知另一个 worker（因为找到了任务）。
    pub(super) fn transition_worker_from_searching(&self) -> bool {
        State::dec_num_searching(&self.state)
    }

    /// 通过 worker ID 唤醒特定的休眠 worker（用于 park 例程内部提交任务的情况）。
    ///
    /// 返回 true 表示该 worker 之前处于休眠状态（成功唤醒）。
    pub(super) fn unpark_worker_by_id(&self, shared: &Shared, worker_id: usize) -> bool {
        let mut lock = shared.synced.lock();
        let sleepers = &mut lock.idle.sleepers;

        for index in 0..sleepers.len() {
            if sleepers[index] == worker_id {
                sleepers.swap_remove(index);

                // 持锁更新状态（增加 num_unparked，不增加 num_searching）
                State::unpark_one(&self.state, 0);

                return true;
            }
        }

        false
    }

    /// 检查指定 worker 是否处于休眠状态
    pub(super) fn is_parked(&self, shared: &Shared, worker_id: usize) -> bool {
        let lock = shared.synced.lock();
        lock.idle.sleepers.contains(&worker_id)
    }

    /// 判断是否应该唤醒一个 worker（快速路径检查，无锁）
    ///
    /// 条件：没有 worker 在搜索，且有 worker 处于休眠（num_unparked < num_workers）
    fn notify_should_wakeup(&self) -> bool {
        let state = State(self.state.fetch_add(0, SeqCst));
        state.num_searching() == 0 && state.num_unparked() < self.num_workers
    }
}

impl State {
    /// 创建初始状态：所有 worker 都处于 unparked 状态，没有 worker 在搜索
    fn new(num_workers: usize) -> State {
        // num_unparked = num_workers，num_searching = 0
        let ret = State(num_workers << UNPARK_SHIFT);
        debug_assert_eq!(num_workers, ret.num_unparked());
        debug_assert_eq!(0, ret.num_searching());
        ret
    }

    fn load(cell: &AtomicUsize, ordering: Ordering) -> State {
        State(cell.load(ordering))
    }

    /// 唤醒一个 worker：增加 num_unparked，可选地增加 num_searching
    ///
    /// num_searching 参数：1 表示被唤醒的 worker 进入搜索状态，0 表示不搜索
    fn unpark_one(cell: &AtomicUsize, num_searching: usize) {
        cell.fetch_add(num_searching | (1 << UNPARK_SHIFT), SeqCst);
    }

    /// 增加 num_searching（worker 开始搜索任务）
    fn inc_num_searching(cell: &AtomicUsize, ordering: Ordering) {
        cell.fetch_add(1, ordering);
    }

    /// 减少 num_searching（worker 找到任务或放弃搜索）。
    ///
    /// 返回 true 表示这是最后一个搜索中的 worker（num_searching 从 1 变为 0）。
    fn dec_num_searching(cell: &AtomicUsize) -> bool {
        let state = State(cell.fetch_sub(1, SeqCst));
        state.num_searching() == 1
    }

    /// 减少 num_unparked（worker 进入休眠）。
    ///
    /// 若 worker 正在搜索，同时减少 num_searching。
    /// 返回 true 表示这是最后一个搜索中的 worker（需要做最终任务检查）。
    fn dec_num_unparked(cell: &AtomicUsize, is_searching: bool) -> bool {
        let mut dec = 1 << UNPARK_SHIFT; // 减少 num_unparked

        if is_searching {
            dec += 1; // 同时减少 num_searching
        }

        let prev = State(cell.fetch_sub(dec, SeqCst));
        is_searching && prev.num_searching() == 1
    }

    /// 读取正在搜索任务的 worker 数量（低位）
    fn num_searching(self) -> usize {
        self.0 & SEARCH_MASK
    }

    /// 读取已被唤醒的 worker 数量（高位）
    fn num_unparked(self) -> usize {
        (self.0 & UNPARK_MASK) >> UNPARK_SHIFT
    }
}

impl From<usize> for State {
    fn from(src: usize) -> State {
        State(src)
    }
}

impl From<State> for usize {
    fn from(src: State) -> usize {
        src.0
    }
}

impl fmt::Debug for State {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("worker::State")
            .field("num_unparked", &self.num_unparked())
            .field("num_searching", &self.num_searching())
            .finish()
    }
}

#[test]
fn test_state() {
    assert_eq!(0, UNPARK_MASK & SEARCH_MASK);
    assert_eq!(0, !(UNPARK_MASK | SEARCH_MASK));

    let state = State::new(10);
    assert_eq!(10, state.num_unparked());
    assert_eq!(0, state.num_searching());
}
