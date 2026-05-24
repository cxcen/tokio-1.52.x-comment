mod level;
pub(crate) use self::level::Expiration;
use self::level::Level;

use super::cancellation_queue::Sender;
use super::{EntryHandle, EntryList, WakeQueue};

/// 替代时间驱动使用的分层时间轮。
///
/// 它和传统 `runtime::time::wheel::Wheel` 的核心算法相同，区别主要在于：
///
/// - 这里不维护单独的 `pending` 链表；
/// - 到期条目会直接送入外部传入的 [`WakeQueue`]；
/// - 取消路径通过独立的 `cancellation_queue` 协调。
///
/// 因此这个时间轮更像“纯粹的层级搬运器”，只负责根据 `elapsed` 找到该下沉或该唤醒
/// 的条目，把后续动作交给外部上下文。
///
/// [`Driver`]: crate::runtime::time::Driver
#[derive(Debug)]
pub(crate) struct Wheel {
    /// 自时间轮启动以来已经推进的毫秒数。
    elapsed: u64,

    /// 各层时间轮。
    ///
    /// 层级划分与传统实现一致：6 层，每层 64 槽位，最低层 1ms 精度，最高层覆盖约 2 年。
    levels: Box<[Level; NUM_LEVELS]>,
}

/// 时间轮层数。
const NUM_LEVELS: usize = 6;

/// 可表示的最大定时跨度。
pub(super) const MAX_DURATION: u64 = (1 << (6 * NUM_LEVELS)) - 1;

impl Wheel {
    /// 创建空时间轮。
    pub(crate) fn new() -> Wheel {
        let mut levels = Vec::with_capacity(NUM_LEVELS);
        for i in 0..NUM_LEVELS {
            levels.push(Level::new(i));
        }
        Wheel {
            elapsed: 0,
            levels: levels.into_boxed_slice().try_into().unwrap(),
        }
    }

    /// 返回内部已经推进的 tick。
    pub(crate) fn elapsed(&self) -> u64 {
        self.elapsed
    }

    /// 把条目插入时间轮。
    ///
    /// 和传统实现不同，这里不会返回 `Elapsed` 错误，而是假定调用方已经在更外层保证：
    /// 送进来的 deadline 必然严格晚于当前 `elapsed``。
    ///
    /// 插入流程：
    ///
    /// 1. 读取条目 deadline。
    /// 2. 为条目登记取消队列发送端，供之后异步摘除。
    /// 3. 依据当前 `elapsed` 与 deadline 的距离选择层级。
    /// 4. 把条目挂入该层对应槽位。
    ///
    /// SAFETY:
    ///
    /// 调用方必须保证该条目当前没有注册在任何时间轮中。
    pub(crate) unsafe fn insert(&mut self, hdl: EntryHandle, cancel_tx: Sender) {
        let deadline = hdl.deadline();

        assert!(deadline > self.elapsed);

        hdl.register_cancel_tx(cancel_tx);

        // 按“距离当前时间多远”选择层级。
        let level = self.level_for(deadline);
        unsafe {
            self.levels[level].add_entry(hdl);
        }

        debug_assert!({
            self.levels[level]
                .next_expiration(self.elapsed)
                .map(|e| e.deadline >= self.elapsed)
                .unwrap_or(true)
        });
    }

    /// 从当前时间轮移除条目。
    ///
    /// SAFETY:
    ///
    /// 调用方必须保证该条目确实注册在当前这一个时间轮中。
    pub(crate) unsafe fn remove(&mut self, hdl: EntryHandle) {
        let deadline = hdl.deadline();
        debug_assert!(
            self.elapsed <= deadline,
            "elapsed={}; deadline={}",
            self.elapsed,
            deadline
        );

        let level = self.level_for(deadline);
        unsafe { self.levels[level].remove_entry(hdl.clone()) };
    }

    /// 把时间轮推进到 `now`，并把到期条目送入 `wake_queue`。
    ///
    /// 这里不会像传统实现那样逐个返回条目，而是一次性把 `now` 之前所有需要处理的
    /// 槽位都清掉，并把真正到期者批量推给唤醒队列。
    pub(crate) fn take_expired(&mut self, now: u64, wake_queue: &mut WakeQueue) {
        while let Some(expiration) = self
            .next_expiration()
            .filter(|expiration| expiration.deadline <= now)
        {
            self.process_expiration(&expiration, wake_queue);

            self.set_elapsed(expiration.deadline);
        }
        self.set_elapsed(now);
    }

    /// 返回下一个需要处理的过期槽位信息。
    fn next_expiration(&self) -> Option<Expiration> {
        // 从低层到高层扫描，找到最早的下一次过期点。
        self.levels
            .iter()
            .enumerate()
            .find_map(|(level_num, level)| {
                let expiration = level.next_expiration(self.elapsed)?;
                // 调试断言：更高层不应存在更早的真实过期点。
                debug_assert!(self.no_expirations_before(level_num + 1, expiration.deadline));

                Some(expiration)
            })
    }

    /// 返回时间轮下一次需要被唤醒处理的 tick。
    pub(crate) fn next_expiration_time(&self) -> Option<u64> {
        self.next_expiration().map(|ex| ex.deadline)
    }

    /// 调试辅助：检查更高层不存在更早过期点。
    fn no_expirations_before(&self, start_level: usize, before: u64) -> bool {
        self.levels[start_level..]
            .iter()
            .flat_map(|level| level.next_expiration(self.elapsed))
            .all(|e2| before <= e2.deadline)
    }

    /// 处理某个槽位的过期事件。
    ///
    /// 取出的条目分两类：
    ///
    /// - 真实 deadline 仍在未来：重新分层插回去。
    /// - 真实 deadline 已到：直接推入 `wake_queue`，等待后续统一唤醒。
    pub(crate) fn process_expiration(
        &mut self,
        expiration: &Expiration,
        wake_queue: &mut WakeQueue,
    ) {
        // 同样必须先整槽取空，避免最高层环形复用导致“刚插回去又被本轮再次处理”。
        let mut entries = self.take_entries(expiration);

        while let Some(hdl) = entries.pop_back() {
            if expiration.level == 0 {
                debug_assert_eq!(hdl.deadline(), expiration.deadline);
            }

            let deadline = hdl.deadline();

            if deadline > expiration.deadline {
                // 只是从高层往下搬，没有真正到期。
                let level = level_for(expiration.deadline, deadline);
                unsafe {
                    self.levels[level].add_entry(hdl);
                }
            } else {
                // 真正到期，交给唤醒队列。
                unsafe {
                    wake_queue.push_front(hdl);
                }
            }
        }
    }

    fn set_elapsed(&mut self, when: u64) {
        assert!(
            self.elapsed <= when,
            "elapsed={:?}; when={:?}",
            self.elapsed,
            when
        );

        if when > self.elapsed {
            self.elapsed = when;
        }
    }

    /// 取出指定槽位中的全部条目。
    fn take_entries(&mut self, expiration: &Expiration) -> EntryList {
        self.levels[expiration.level].take_slot(expiration.slot)
    }

    /// 根据当前 `elapsed` 与目标 deadline 计算目标层级。
    fn level_for(&self, when: u64) -> usize {
        level_for(self.elapsed, when)
    }
}

fn level_for(elapsed: u64, when: u64) -> usize {
    const SLOT_MASK: u64 = (1 << 6) - 1;

    // 通过比较 `elapsed` 与 `when` 在二进制上第一次出现差异的高位，判断这个
    // deadline 该落在哪个 6-bit 分组，也就是哪一层。
    let mut masked = elapsed ^ when | SLOT_MASK;

    if masked >= MAX_DURATION {
        // 超范围时统一塞进最高层做环形处理。
        masked = MAX_DURATION - 1;
    }

    let leading_zeros = masked.leading_zeros() as usize;
    let significant = 63 - leading_zeros;

    significant / NUM_LEVELS
}

#[cfg(all(test, not(loom)))]
mod test {
    use super::*;

    #[test]
    fn test_level_for() {
        for pos in 0..64 {
            assert_eq!(0, level_for(0, pos), "level_for({pos}) -- binary = {pos:b}");
        }

        for level in 1..5 {
            for pos in level..64 {
                let a = pos * 64_usize.pow(level as u32);
                assert_eq!(
                    level,
                    level_for(0, a as u64),
                    "level_for({a}) -- binary = {a:b}"
                );

                if pos > level {
                    let a = a - 1;
                    assert_eq!(
                        level,
                        level_for(0, a as u64),
                        "level_for({a}) -- binary = {a:b}"
                    );
                }

                if pos < 64 {
                    let a = a + 1;
                    assert_eq!(
                        level,
                        level_for(0, a as u64),
                        "level_for({a}) -- binary = {a:b}"
                    );
                }
            }
        }
    }
}
