use crate::runtime::time::{EntryList, TimerHandle, TimerShared};

use std::{array, fmt, ptr::NonNull};

/// 时间轮中的单层。
///
/// 每一层固定有 64 个槽位。层级越高，单个槽位覆盖的时间范围越大。
pub(crate) struct Level {
    /// 当前层级编号，0 表示最细粒度层。
    level: usize,

    /// 记录哪些槽位当前非空的位图。
    ///
    /// 这样在寻找“下一个要处理的槽位”时，不必线性扫描 64 个链表，只需做一次位运算。
    /// 最低位对应槽位 0。
    occupied: u64,

    /// 这一层的 64 个槽位，每个槽位都是一个 intrusive 链表。
    slot: [EntryList; LEVEL_MULT],
}

/// 描述某一层某个槽位下一次应被处理的时刻。
#[derive(Debug)]
pub(crate) struct Expiration {
    /// 槽位所在层级。
    pub(crate) level: usize,

    /// 槽位索引。
    pub(crate) slot: usize,

    /// 这个槽位应被处理的 tick。
    pub(crate) deadline: u64,
}

/// 每层槽位数。
///
/// 必须是 2 的幂，这样才能把“按层分组时间”简化为移位和掩码运算。
const LEVEL_MULT: usize = 64;

impl Level {
    pub(crate) fn new(level: usize) -> Level {
        Level {
            level,
            occupied: 0,
            slot: array::from_fn(|_| EntryList::default()),
        }
    }

    /// 找出本层下一个需要处理的槽位及其对应 deadline。
    ///
    /// 结果保证不早于 `now`；如果算出来落在“当前时间之前”，说明这是最高层的环形复用
    /// 情况，需要向未来平移一整层范围。
    pub(crate) fn next_expiration(&self, now: u64) -> Option<Expiration> {
        // 先用位图快速找到下一个非空槽位。
        let slot = self.next_occupied_slot(now)?;

        // 再根据层级跨度和槽位跨度，反推出这个槽位下一次轮到被处理的真实时刻。

        let level_range = level_range(self.level);
        let slot_range = slot_range(self.level);

        // 把 `now` 对齐到当前层的起始边界，相当于把比本层更低粒度的 bit 清零。
        let level_start = now & !(level_range - 1);
        let mut deadline = level_start + slot as u64 * slot_range;

        if deadline <= now {
            // 如果算出的 deadline 在“当前时间之前”，通常表示这个槽位编号在当前层环上
            // 已经转过去了。
            //
            // 正常情况下这不应发生；但最高层会被当作伪环形缓冲区复用，用来承载那些
            // 逻辑上已经超出层级上限、但仍需继续等待的超远期定时器。
            //
            // 因此对于最高层，这里把 deadline 平移一个整层周期后，它就重新落回未来。
            debug_assert_eq!(self.level, super::NUM_LEVELS - 1);

            deadline += level_range;
        }

        debug_assert!(
            deadline >= now,
            "deadline={:016X}; now={:016X}; level={}; lr={:016X}, sr={:016X}, slot={}; occupied={:b}",
            deadline,
            now,
            self.level,
            level_range,
            slot_range,
            slot,
            self.occupied
        );

        Some(Expiration {
            level: self.level,
            slot,
            deadline,
        })
    }

    fn next_occupied_slot(&self, now: u64) -> Option<usize> {
        if self.occupied == 0 {
            return None;
        }

        // 先算出“当前时间在这一层对应哪个槽位”，再把位图旋转，让这个槽位对齐到最低位。
        // 旋转后的 trailing zeros 就是“向后第一个非空槽位距离当前槽位多远”。
        let now_slot = (now / slot_range(self.level)) as usize;
        let occupied = self.occupied.rotate_right(now_slot as u32);
        let zeros = occupied.trailing_zeros() as usize;
        let slot = (zeros + now_slot) % LEVEL_MULT;

        Some(slot)
    }

    pub(crate) unsafe fn add_entry(&mut self, item: TimerHandle) {
        // 当前层只负责“本层内落到哪个槽位”，不重新判断层级。
        let slot = slot_for(unsafe { item.registered_when() }, self.level);

        self.slot[slot].push_front(item);

        self.occupied |= occupied_bit(slot);
    }

    pub(crate) unsafe fn remove_entry(&mut self, item: NonNull<TimerShared>) {
        let slot = slot_for(unsafe { item.as_ref().registered_when() }, self.level);

        unsafe { self.slot[slot].remove(item) };
        if self.slot[slot].is_empty() {
            // 对应槽位链表已空，需要同步清掉 occupied 位。
            debug_assert!(self.occupied & occupied_bit(slot) != 0);

            // 清除此槽位的非空标记。
            self.occupied ^= occupied_bit(slot);
        }
    }

    pub(crate) fn take_slot(&mut self, slot: usize) -> EntryList {
        // 整槽取走时，也要同步清理非空位图。
        self.occupied &= !occupied_bit(slot);

        std::mem::take(&mut self.slot[slot])
    }
}

impl fmt::Debug for Level {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Level")
            .field("occupied", &self.occupied)
            .finish()
    }
}

fn occupied_bit(slot: usize) -> u64 {
    1 << slot
}

fn slot_range(level: usize) -> u64 {
    // 第 `level` 层单槽位代表的时间跨度。
    LEVEL_MULT.pow(level as u32) as u64
}

fn level_range(level: usize) -> u64 {
    // 第 `level` 层整整一圈覆盖的时间范围。
    LEVEL_MULT as u64 * slot_range(level)
}

/// 根据 tick 和层级，计算它在该层应落入哪个槽位。
///
/// 每层消耗 6 bit，因此这里可以直接通过移位取出对应层的那一段。
fn slot_for(duration: u64, level: usize) -> usize {
    ((duration >> (level * 6)) % LEVEL_MULT as u64) as usize
}

#[cfg(all(test, not(loom)))]
mod test {
    use super::*;

    #[test]
    fn test_slot_for() {
        for pos in 0..64 {
            assert_eq!(pos as usize, slot_for(pos, 0));
        }

        for level in 1..5 {
            for pos in level..64 {
                let a = pos * 64_usize.pow(level as u32);
                assert_eq!(pos, slot_for(a as u64, level));
            }
        }
    }
}
