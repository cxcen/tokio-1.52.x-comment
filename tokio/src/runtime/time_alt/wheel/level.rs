use super::{EntryHandle, EntryList};
use std::ptr::NonNull;
use std::{array, fmt};

/// 替代时间轮中的单层。
///
/// 每层固定 64 个槽位，按层级决定单槽位覆盖的时间跨度。
pub(crate) struct Level {
    /// 当前层级编号。
    level: usize,

    /// 非空槽位位图，最低位对应槽位 0。
    ///
    /// 借助位运算可以快速找到下一个候选槽位，避免线性扫描全部 64 个槽位。
    occupied: u64,

    /// 各槽位上的 intrusive 链表。
    slot: [EntryList; LEVEL_MULT],
}

/// 描述某个槽位下一次应被处理的时刻。
#[derive(Debug)]
pub(crate) struct Expiration {
    /// 层级编号。
    pub(crate) level: usize,

    /// 槽位编号。
    pub(crate) slot: usize,

    /// 该槽位应被处理的 tick。
    pub(crate) deadline: u64,
}

/// 每层槽位数，必须为 2 的幂。
const LEVEL_MULT: usize = 64;

impl Level {
    pub(crate) fn new(level: usize) -> Level {
        Level {
            level,
            occupied: 0,
            slot: array::from_fn(|_| EntryList::default()),
        }
    }

    /// 找出本层下一个需要处理的槽位及 deadline。
    pub(crate) fn next_expiration(&self, now: u64) -> Option<Expiration> {
        // 先通过位图找到下一个非空槽位。
        let slot = self.next_occupied_slot(now)?;

        // 再根据当前层的粒度，推导这个槽位下一次应该被处理的真实时间点。

        let level_range = level_range(self.level);
        let slot_range = slot_range(self.level);

        // 把当前时间对齐到本层边界。
        let level_start = now & !(level_range - 1);
        let mut deadline = level_start + slot as u64 * slot_range;

        if deadline <= now {
            // 最高层会作为伪环形缓冲区复用。若算出的 deadline 已落在过去，说明我们
            // 实际上看到的是“下一圈”的同一槽位，因此需要加上整层跨度平移到未来。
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

        // 把位图旋转到“当前槽位对齐最低位”，之后 trailing zeros 就能直接给出
        // 距离当前最近的非空槽位偏移。
        let now_slot = (now / slot_range(self.level)) as usize;
        let occupied = self.occupied.rotate_right(now_slot as u32);
        let zeros = occupied.trailing_zeros() as usize;
        let slot = (zeros + now_slot) % LEVEL_MULT;

        Some(slot)
    }

    pub(crate) unsafe fn add_entry(&mut self, hdl: EntryHandle) {
        // 调用方保证句柄仍然有效，且当前不在其他时间轮中。
        let deadline = hdl.deadline();
        let slot = slot_for(deadline, self.level);

        self.slot[slot].push_front(hdl);

        self.occupied |= occupied_bit(slot);
    }

    pub(crate) unsafe fn remove_entry(&mut self, hdl: EntryHandle) {
        let slot = slot_for(hdl.deadline(), self.level);

        unsafe { self.slot[slot].remove(NonNull::from(&hdl)) };
        if self.slot[slot].is_empty() {
            // 槽位已空，清掉占用标记。
            debug_assert!(self.occupied & occupied_bit(slot) != 0);

            self.occupied ^= occupied_bit(slot);
        }
    }

    pub(crate) fn take_slot(&mut self, slot: usize) -> EntryList {
        // 整槽取走时，同步清除非空位。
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
    // 当前层单槽位覆盖的时间跨度。
    LEVEL_MULT.pow(level as u32) as u64
}

fn level_range(level: usize) -> u64 {
    // 当前层一整圈覆盖的时间跨度。
    LEVEL_MULT as u64 * slot_range(level)
}

/// 根据 deadline 与层级计算槽位编号。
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
