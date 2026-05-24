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
//!
//! 这背后的思想是：
//!
//! - “搜索中的 worker”本身就是活跃找活干的执行资源
//! - 如果系统里已经有人在搜索，再盲目唤醒更多线程，往往只是增加竞争和空转
//! - 因此 Tokio 会尽量让“搜索任务”和“唤醒新线程”两件事保持节制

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

    /// worker 总数。
    ///
    /// 这是一个不变量，主要用于：
    ///
    /// - 判断当前还有多少 worker 是“已唤醒”状态
    /// - 控制 searching worker 的比例
    /// - 推导是否仍有休眠 worker 可被唤醒
    num_workers: usize,
}

/// 由调度器互斥锁保护的同步状态
pub(super) struct Synced {
    /// 当前处于休眠状态的 worker 索引列表。
    ///
    /// 注意这个列表只保存“具体是谁睡着了”；
    /// “睡着的数量/仍醒着的数量/有多少人在搜索”则主要编码在 `Idle::state` 中。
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
    /// 创建 `Idle` 协调器。
    ///
    /// 初始语义是：
    ///
    /// - 没有 worker 在搜索
    /// - 所有 worker 都视为“已唤醒”状态
    /// - `sleepers` 列表为空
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

    /// 判断是否应该唤醒一个休眠 worker；若需要，则返回其索引。
    ///
    /// 这条路径的核心判断是：
    ///
    /// - 若已经有 worker 在 searching，则先不唤醒新的线程
    /// - 若没有 searching worker，且确实有人睡着了，才选一个唤醒
    ///
    /// 这里要先做一次**无锁快速检查**，再在持锁状态下**重复检查**。
    /// 这是典型的“双重检查”模式：
    ///
    /// - 第一次快速过滤大多数不需要唤醒的情况
    /// - 第二次在锁内兜住竞态，避免 TOCTOU 问题
    ///
    /// 使用 `SeqCst` 的关键原因，是要和 searching 计数减为零的路径建立足够强的顺序关系，
    /// 避免“明明已经没人搜索了，但这里还没看见”的漏唤醒。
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

        // 需要唤醒一个 worker：
        // - `num_unparked += 1`，表示系统里又多了一个活跃线程
        // - `num_searching += 1`，表示这个刚唤醒的 worker 初始会带着“搜索工作”的职责
        State::unpark_one(&self.state, 1);

        // 从休眠列表中取出一个 worker
        let ret = lock.idle.sleepers.pop();
        debug_assert!(ret.is_some());

        ret
    }

    /// 将某个 worker 标记为进入休眠状态。
    ///
    /// 这一步做两件事：
    ///
    /// - 从原子计数里扣掉 `num_unparked`
    /// - 把具体的 worker ID 放进 `sleepers` 列表
    ///
    /// 如果该 worker 此前还处于 searching 状态，那么这里还会同步扣掉 `num_searching`。
    ///
    /// 返回 `true` 表示：
    ///
    /// - 当前这个 worker 恰好是“最后一个仍在搜索中的 worker”
    /// - 调用方接下来需要额外做一次最终任务检查，避免系统里还有工作但所有搜索者都消失了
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

    /// 尝试把一个 worker 转换为 searching 状态。
    ///
    /// Tokio 不希望“太多线程同时出去偷任务”，因为那会导致：
    ///
    /// - 大量无效扫描
    /// - 更高的缓存与同步开销
    /// - 受害者队列被过度争抢
    ///
    /// 因此这里用了一个简单上限：
    ///
    /// - 如果已经有至少一半 worker 在搜索，则拒绝再新增搜索者
    ///
    /// 这个约束不是绝对硬性的正确性条件，更像是调度层面的性能启发式。
    pub(super) fn transition_worker_to_searching(&self) -> bool {
        let state = State::load(&self.state, SeqCst);
        if 2 * state.num_searching() >= self.num_workers {
            // 超过一半的 worker 已在搜索，拒绝（这只是优化，允许偶尔超过 50%）
            return false;
        }

        State::inc_num_searching(&self.state, SeqCst);
        true
    }

    /// 将 worker 从 searching 状态切回普通运行状态。
    ///
    /// 一般发生在：
    ///
    /// - 当前 worker 终于找到了任务
    /// - 不再需要继续扮演“搜索者”
    ///
    /// 返回 `true` 表示它是最后一个搜索者。
    /// 这种情况下，调用者通常要负责重新扩张并发度，比如通知另一个休眠 worker。
    pub(super) fn transition_worker_from_searching(&self) -> bool {
        State::dec_num_searching(&self.state)
    }

    /// 按 worker ID 唤醒一个特定的休眠 worker。
    ///
    /// 这不是常规“任意挑一个人叫醒”的路径，而是：
    ///
    /// - 某些场景已经知道要叫醒哪一个 worker
    /// - 例如 park/driver 协作中，需要定向唤回某个线程
    ///
    /// 返回 `true` 表示该 worker 确实原本在睡眠列表中，并被成功移出。
    pub(super) fn unpark_worker_by_id(&self, shared: &Shared, worker_id: usize) -> bool {
        let mut lock = shared.synced.lock();
        let sleepers = &mut lock.idle.sleepers;

        for index in 0..sleepers.len() {
            if sleepers[index] == worker_id {
                sleepers.swap_remove(index);

                // 这里只增加 `num_unparked`，不增加 `num_searching`。
                // 说明这个被定向唤醒的 worker 不一定是以“搜索者”角色醒来的。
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

    /// 无锁快速判断“当前是否值得唤醒一个 worker”。
    ///
    /// 唯一条件是：
    ///
    /// - 当前没有 worker 在 searching
    /// - 且系统里至少有一个 worker 是睡着的（`num_unparked < num_workers`）
    fn notify_should_wakeup(&self) -> bool {
        let state = State(self.state.fetch_add(0, SeqCst));
        state.num_searching() == 0 && state.num_unparked() < self.num_workers
    }
}

impl State {
    /// 创建初始状态。
    ///
    /// 初始时：
    ///
    /// - `num_unparked = num_workers`
    /// - `num_searching = 0`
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

    /// 记录“唤醒了一个 worker”。
    ///
    /// `num_searching` 参数表示这个被唤醒的 worker 是否立刻承担 searching 角色：
    ///
    /// - `1`：唤醒后立即算作 searching
    /// - `0`：只是恢复成活跃线程，但不计入 searching
    fn unpark_one(cell: &AtomicUsize, num_searching: usize) {
        cell.fetch_add(num_searching | (1 << UNPARK_SHIFT), SeqCst);
    }

    /// `num_searching += 1`。
    fn inc_num_searching(cell: &AtomicUsize, ordering: Ordering) {
        cell.fetch_add(1, ordering);
    }

    /// `num_searching -= 1`。
    ///
    /// 返回 `true` 表示这次操作把 searching 数从 `1` 减到了 `0`，
    /// 即“最后一个搜索者刚刚退出”。
    fn dec_num_searching(cell: &AtomicUsize) -> bool {
        let state = State(cell.fetch_sub(1, SeqCst));
        state.num_searching() == 1
    }

    /// 记录“一个 worker 进入休眠”。
    ///
    /// 若该 worker 此前还处于 searching，则这里会同时做：
    ///
    /// - `num_unparked -= 1`
    /// - `num_searching -= 1`
    ///
    /// 返回 `true` 表示它刚好是最后一个搜索者。
    fn dec_num_unparked(cell: &AtomicUsize, is_searching: bool) -> bool {
        let mut dec = 1 << UNPARK_SHIFT; // 减少 num_unparked

        if is_searching {
            dec += 1; // 同时减少 num_searching
        }

        let prev = State(cell.fetch_sub(dec, SeqCst));
        is_searching && prev.num_searching() == 1
    }

    /// 读取正在 searching 的 worker 数量（低位）。
    fn num_searching(self) -> usize {
        self.0 & SEARCH_MASK
    }

    /// 读取当前仍处于“已唤醒”状态的 worker 数量（高位）。
    ///
    /// 它不是“历史上被唤醒过多少次”，而是当前快照值。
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
