use crate::runtime::time::{TimerHandle, TimerShared};
use crate::time::error::InsertError;

mod level;
pub(crate) use self::level::Expiration;
use self::level::Level;

use std::ptr::NonNull;

use super::entry::STATE_DEREGISTERED;
use super::EntryList;

/// 分层时间轮实现。
///
/// 这是 `runtime::time::Driver` 底层真正保存定时器的核心数据结构。它负责两件事：
///
/// - 把一个定时器按 deadline 放进合适层级与槽位。
/// - 随着 `elapsed` 推进，把到期条目转移到 `pending` 队列，等待外层真正触发。
///
/// 需要注意，这个结构本身不直接唤醒任务。它只负责“找出哪些 timer 现在该被处理”。
/// 真正把条目标为完成并唤醒 waker，是 `time::Handle::process*` 的职责。
///
/// 关于整体算法背景，可参见 [`Driver`] 上的模块文档。
///
/// [`Driver`]: crate::runtime::time::Driver
#[derive(Debug)]
pub(crate) struct Wheel {
    /// 自时间轮创建以来已经推进的毫秒数。
    ///
    /// 这是时间轮内部的“当前时间”，所有层级计算都围绕它展开。
    elapsed: u64,

    /// 各层时间轮。
    ///
    /// 每层都有 64 个槽位，层级越高单槽位代表的时间跨度越大：
    ///
    /// - 第 0 层：1ms 槽位，总覆盖 64ms。
    /// - 第 1 层：64ms 槽位，总覆盖约 4s。
    /// - 第 2 层：约 4s 槽位，总覆盖约 4min。
    /// - 第 3 层：约 4min 槽位，总覆盖约 4h。
    /// - 第 4 层：约 4h 槽位，总覆盖约 12d。
    /// - 第 5 层：约 12d 槽位，总覆盖约 2y。
    levels: Box<[Level; NUM_LEVELS]>,

    /// 已经确认到期、等待外层真正触发的条目队列。
    ///
    /// 时间轮推进时先把条目从某个槽位摘出来并移入这里；之后 `Driver::process` 再逐个
    /// 把它们推进到终态并唤醒任务。
    pending: EntryList,
}

/// 时间轮层数。
///
/// 6 层 * 每层 64 槽位，使得 Tokio 能以 1ms 精度覆盖约 2 年的最大定时范围。
const NUM_LEVELS: usize = 6;

/// 一个定时器允许表达的最大持续时间 tick。
///
/// 再大的 deadline 不会继续增加层数，而是被折叠进最高层做环形处理。
pub(super) const MAX_DURATION: u64 = (1 << (6 * NUM_LEVELS)) - 1;

impl Wheel {
    /// 创建一个空时间轮。
    pub(crate) fn new() -> Wheel {
        let mut levels = Vec::with_capacity(NUM_LEVELS);
        for i in 0..NUM_LEVELS {
            levels.push(Level::new(i));
        }
        Wheel {
            elapsed: 0,
            levels: levels.into_boxed_slice().try_into().unwrap(),
            pending: EntryList::new(),
        }
    }

    /// 返回时间轮内部已经推进的毫秒数。
    pub(crate) fn elapsed(&self) -> u64 {
        self.elapsed
    }

    /// 把一个定时器插入时间轮。
    ///
    /// 返回：
    ///
    /// - `Ok(when)`：插入成功，`when` 是条目的真正 deadline。
    /// - `Err((item, InsertError::Elapsed))`：deadline 已经过去，调用方应立即触发。
    ///
    /// `insert` 的核心逻辑并不复杂：
    ///
    /// 1. 先同步得到条目的真正 deadline。
    /// 2. 若它已经不晚于 `elapsed`，说明当前就该到期。
    /// 3. 否则根据 `elapsed` 与 `when` 的距离，算出应落入哪一层。
    /// 4. 再由对应层级把它插入该层的某个槽位链表。
    ///
    /// SAFETY:
    ///
    /// 这是 intrusive 链表注册操作，调用方必须保证条目地址稳定，且在被显式摘除前
    /// 不会被释放。
    pub(crate) unsafe fn insert(
        &mut self,
        item: TimerHandle,
    ) -> Result<u64, (TimerHandle, InsertError)> {
        let when = unsafe { item.sync_when() };

        if when <= self.elapsed {
            return Err((item, InsertError::Elapsed));
        }

        // 按“距离当前时间有多远”选择一个合适层级。越远的 deadline 越放在高层，
        // 避免把大量远期定时器都塞进低层导致频繁搬运。
        let level = self.level_for(when);

        unsafe {
            self.levels[level].add_entry(item);
        }

        debug_assert!({
            self.levels[level]
                .next_expiration(self.elapsed)
                .map(|e| e.deadline >= self.elapsed)
                .unwrap_or(true)
        });

        Ok(when)
    }

    /// 从时间轮中移除一个条目。
    ///
    /// 条目可能有两种位置：
    ///
    /// - 仍挂在某层某槽位中；
    /// - 已经被判定到期，暂存在 `pending` 队列里等待真正 `fire`。
    ///
    /// 因此移除时需要先看 `registered_when` 是否已经被改成哨兵值。
    pub(crate) unsafe fn remove(&mut self, item: NonNull<TimerShared>) {
        unsafe {
            let when = item.as_ref().registered_when();
            if when == STATE_DEREGISTERED {
                self.pending.remove(item);
            } else {
                debug_assert!(
                    self.elapsed <= when,
                    "elapsed={}; when={}",
                    self.elapsed,
                    when
                );

                let level = self.level_for(when);
                self.levels[level].remove_entry(item);
            }
        }
    }

    /// 返回下一次值得唤醒并处理时间轮的 tick。
    pub(crate) fn poll_at(&self) -> Option<u64> {
        self.next_expiration().map(|expiration| expiration.deadline)
    }

    /// 把时间轮推进到 `now`，并返回一个已经确认到期的条目。
    ///
    /// 这是一个“逐步推进 + 逐个吐出 pending 条目”的接口：
    ///
    /// - 如果 `pending` 非空，先直接返回一个待触发条目。
    /// - 否则寻找下一次过期槽位。
    /// - 若该槽位 deadline 不晚于 `now`，就处理它，并重复循环。
    /// - 若当前没有任何需要处理的槽位，则仅把 `elapsed` 推到 `now`。
    ///
    /// 这样外层可以反复调用 `poll(now)`，直到取空所有当前已到期条目。
    pub(crate) fn poll(&mut self, now: u64) -> Option<TimerHandle> {
        loop {
            if let Some(handle) = self.pending.pop_back() {
                return Some(handle);
            }

            match self.next_expiration() {
                Some(ref expiration) if expiration.deadline <= now => {
                    self.process_expiration(expiration);

                    self.set_elapsed(expiration.deadline);
                }
                _ => {
                    // 当前没有任何 deadline 不晚于 `now` 的槽位可处理，或者时间轮
                    // 已经为空；此时只更新时间轮当前时间，不做别的动作。
                    self.set_elapsed(now);
                    break;
                }
            }
        }

        self.pending.pop_back()
    }

    /// 返回下一次需要处理的过期信息。
    ///
    /// 若 `pending` 不为空，说明已经有条目确定到期，deadline 视为当前 `elapsed`；
    /// 否则逐层查找最早需要处理的槽位。
    fn next_expiration(&self) -> Option<Expiration> {
        if !self.pending.is_empty() {
            // `pending` 中的条目已经处于“现在就该被外层取走”的状态。
            return Some(Expiration {
                level: 0,
                slot: 0,
                deadline: self.elapsed,
            });
        }

        // 从低层到高层检查。低层粒度更细，因此一旦低层找到候选，就不可能存在
        // 更高层但更早的真正过期点。
        for (level_num, level) in self.levels.iter().enumerate() {
            if let Some(expiration) = level.next_expiration(self.elapsed) {
                // 仅用于调试断言：验证“更高层不存在更早过期点”这条不变量。
                debug_assert!(self.no_expirations_before(level_num + 1, expiration.deadline));

                return Some(expiration);
            }
        }

        None
    }

    /// 返回时间轮下一次需要被处理的 tick；若完全为空则返回 `None`。
    pub(super) fn next_expiration_time(&self) -> Option<u64> {
        self.next_expiration().map(|ex| ex.deadline)
    }

    /// 调试辅助：检查指定层级以上是否不存在更早的过期点。
    fn no_expirations_before(&self, start_level: usize, before: u64) -> bool {
        let mut res = true;

        for level in &self.levels[start_level..] {
            if let Some(e2) = level.next_expiration(self.elapsed) {
                if e2.deadline < before {
                    res = false;
                }
            }
        }

        res
    }

    /// 处理某个槽位的过期事件。
    ///
    /// 从这个槽位取出的条目会分成两类：
    ///
    /// - 真正已经到期：移入 `pending`，等待外层触发。
    /// - 只是因为高层槽位轮转到这里，需要继续下沉：重新插回更低层合适位置。
    ///
    /// 因此“处理一个过期槽位”并不等于“里面所有 timer 都要完成”，高层多数只是搬运。
    pub(crate) fn process_expiration(&mut self, expiration: &Expiration) {
        // 必须先整槽摘空，再逐个处理。
        //
        // 原因是最高层存在环形复用：一个非常远的 timer 可能在本次处理后仍然落回同一
        // 个槽位。若边遍历边插回，就可能把“本轮新插回来的条目”再次处理，形成死循环。
        let mut entries = self.take_entries(expiration);

        while let Some(item) = entries.pop_back() {
            if expiration.level == 0 {
                debug_assert_eq!(unsafe { item.registered_when() }, expiration.deadline);
            }

            // 先尝试把条目标成“待触发”：
            //
            // - 成功：说明 deadline 确实不晚于当前处理点。
            // - 失败：说明它实际已被延后，需要按新的 deadline 重新分层插回。
            match unsafe { item.mark_pending(expiration.deadline) } {
                Ok(()) => {
                    // 真实到期，放进 pending，交给外层后续 `fire`。
                    self.pending.push_front(item);
                }
                Err(expiration_tick) => {
                    // 并没有真正到期，而是 reset 到更晚时间了；重新选择层级并插回去。
                    let level = level_for(expiration.deadline, expiration_tick);
                    unsafe {
                        self.levels[level].add_entry(item);
                    }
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

    /// 取出某个过期槽位中的全部条目。
    fn take_entries(&mut self, expiration: &Expiration) -> EntryList {
        self.levels[expiration.level].take_slot(expiration.slot)
    }

    /// 依据当前 `elapsed` 与目标 deadline，计算应放入哪一层。
    fn level_for(&self, when: u64) -> usize {
        level_for(self.elapsed, when)
    }
}

fn level_for(elapsed: u64, when: u64) -> usize {
    const SLOT_MASK: u64 = (1 << 6) - 1;

    // 计算思路：
    //
    // - `elapsed ^ when` 能找出“当前时间与目标时间在哪一位开始不同”。
    // - 槽位是 64 进制，也就是每层消费 6 bit，因此把最低 6 bit 补成全 1，
    //   避免极小差值导致层级计算落到非法结果。
    let mut masked = elapsed ^ when | SLOT_MASK;

    if masked >= MAX_DURATION {
        // 超出可精确区分的范围后，统一塞到最高层，让最高层作为一个伪环形缓冲区使用。
        masked = MAX_DURATION - 1;
    }

    let leading_zeros = masked.leading_zeros() as usize;
    let significant = 63 - leading_zeros;

    // 每层负责 6 bit 的时间分辨率，因此按 6 bit 一组决定层级。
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
