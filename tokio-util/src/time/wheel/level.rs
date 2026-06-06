use crate::time::wheel::Stack;

use std::fmt;

/// 时间轮中的单个层级（level）。每个层级恰好包含 64 个槽（slot）。
///
/// 分层时间轮把「未来某时刻到期」映射成「落在某层的某槽」。同一层内，相邻槽之间
/// 的时间跨度固定（见 `slot_range`）：第 0 层每槽 1ms，第 1 层每槽 64ms，依此
/// 类推，每升一层跨度乘以 64。越靠近到期，条目会被逐层「降级」到更精细的层，最终
/// 在第 0 层被取出。
pub(crate) struct Level<T> {
    /// 本层在时间轮中的层号（0 为最精细层）。
    level: usize,

    /// 记录哪些槽当前含有条目的位图（bit field）。
    ///
    /// 用位图标记非空槽，可以避免线性扫描 64 个槽来寻找下一个待处理项——只需对位图
    /// 做位运算即可定位。每当槽中条目被加入或移除时，对应位会被同步更新。
    ///
    /// 最低有效位（least-significant bit）对应槽 0。
    occupied: u64,

    /// 64 个槽，每个槽是一个 `Stack`（侵入式链表/栈），存放被哈希到此槽的条目。
    slot: [T; LEVEL_MULT],
}

/// 描述某个槽「下一次需要被处理」的时机。
///
/// 由 `next_expiration` 计算得出，告知调用方应在哪个层、哪个槽、以及在哪个绝对
/// 毫秒刻度（`deadline`）上推进时间轮。
#[derive(Debug)]
pub(crate) struct Expiration {
    /// 该槽所在的层号。
    pub(crate) level: usize,

    /// 槽索引（0..64）。
    pub(crate) slot: usize,

    /// 该槽需要被处理的绝对时刻（自时间轮创建起的毫秒数）。
    pub(crate) deadline: u64,
}

/// 每层的槽数（即层与层之间的进制因子）。
///
/// 取 2 的幂（64 = 2^6）至关重要：层内寻址、跨层换算都依赖位运算（`>> 6`、
/// `% 64` 等价于掩码），从而保持 O(1) 复杂度。
const LEVEL_MULT: usize = 64;

impl<T: Stack> Level<T> {
    pub(crate) fn new(level: usize) -> Level<T> {
        Level {
            level,
            occupied: 0,
            slot: std::array::from_fn(|_| T::default()),
        }
    }

    /// 在本层中找出下一个需要处理的槽，并返回该槽及其应被处理的绝对时刻。
    ///
    /// 返回的 `deadline` 必然不早于 `now`（见下方对顶层环形缓冲的特殊处理）。
    pub(crate) fn next_expiration(&self, now: u64) -> Option<Expiration> {
        // 借助 `occupied` 位图直接得到下一个非空槽的索引，无需逐槽扫描。
        let slot = self.next_occupied_slot(now)?;

        // 由槽索引反推出它应被处理的绝对时刻。该值「必须」相对 `now` 位于未来。

        let level_range = level_range(self.level);
        let slot_range = slot_range(self.level);

        // TODO: This can probably be simplified w/ power of 2 math
        // TODO：这里大概可以用「2 的幂」相关的位运算进一步化简。
        // 把 `now` 向下对齐到本层的起点，再加上「槽索引 × 单槽跨度」得到截止时刻。
        let level_start = now - (now % level_range);
        let mut deadline = level_start + slot as u64 * slot_range;
        if deadline < now {
            // 出现了「定时器落在早于当前时间的槽」的情况。这是因为我们没有无限多
            // 的层级，调度到极远未来的定时器最终可能落进超出所有数组范围的槽。
            //
            // 应对方式分两步：首先把定时器限制为最多 MAX_DURATION 个 tick 之后
            // 才到期，也就是至多距顶层一整圈；其次，把逻辑上本应进入「顶层+1 层」
            // 的定时器强行塞回顶层的槽里。
            //
            // 这样一来，顶层的槽就充当了一个伪环形缓冲（pseudo-ring buffer），
            // 我们在其上无限循环旋转。如果算出的 deadline 早于 now 且当前正处于
            // 顶层，那就说明我们其实看的是「下一圈」里位于未来的那个槽。
            debug_assert_eq!(self.level, super::NUM_LEVELS - 1);

            deadline += level_range;
        }
        debug_assert!(
            deadline >= now,
            "deadline={:016X}; now={:016X}; level={}; slot={}; occupied={:b}",
            deadline,
            now,
            self.level,
            slot,
            self.occupied
        );

        Some(Expiration {
            level: self.level,
            slot,
            deadline,
        })
    }

    /// 从当前时刻 `now` 出发，环绕地找到下一个被占用的槽索引。
    ///
    /// 实现要点：先算出 `now` 对应的槽 `now_slot`，把 `occupied` 位图右旋
    /// `now_slot` 位，使「当前槽」对齐到第 0 位；此时位图尾部的连续零的个数
    /// （`trailing_zeros`）即表示「从当前槽起还要走多少个槽」才碰到下一个非空槽。
    /// 最后把偏移加回 `now_slot` 并对 64 取模还原成真实槽索引。
    fn next_occupied_slot(&self, now: u64) -> Option<usize> {
        if self.occupied == 0 {
            return None;
        }

        // 用算术运算得到 `now` 当前所处的槽索引。
        let now_slot = (now / slot_range(self.level)) as usize;
        let occupied = self.occupied.rotate_right(now_slot as u32);
        let zeros = occupied.trailing_zeros() as usize;
        let slot = (zeros + now_slot) % 64;

        Some(slot)
    }

    /// 把一个到期时刻为 `when` 的条目加入本层对应的槽，并置位 `occupied`。
    pub(crate) fn add_entry(&mut self, when: u64, item: T::Owned, store: &mut T::Store) {
        let slot = slot_for(when, self.level);

        self.slot[slot].push(item, store);
        self.occupied |= occupied_bit(slot);
    }

    /// 从本层对应的槽中移除指定条目；若该槽因此变空，则清除其 `occupied` 位。
    pub(crate) fn remove_entry(&mut self, when: u64, item: &T::Borrowed, store: &mut T::Store) {
        let slot = slot_for(when, self.level);

        self.slot[slot].remove(item, store);

        if self.slot[slot].is_empty() {
            // 该位此刻必定是置位状态。
            debug_assert!(self.occupied & occupied_bit(slot) != 0);

            // 通过异或清除该位。
            self.occupied ^= occupied_bit(slot);
        }
    }

    /// 从指定槽弹出一个条目；若弹出后该槽变空，则同步清除 `occupied` 位。
    pub(crate) fn pop_entry_slot(&mut self, slot: usize, store: &mut T::Store) -> Option<T::Owned> {
        let ret = self.slot[slot].pop(store);

        if ret.is_some() && self.slot[slot].is_empty() {
            // 弹出成功且槽已空，对应位此刻必定是置位状态。
            debug_assert!(self.occupied & occupied_bit(slot) != 0);

            self.occupied ^= occupied_bit(slot);
        }

        ret
    }

    /// 查看指定槽顶部的条目而不将其弹出。
    pub(crate) fn peek_entry_slot(&self, slot: usize) -> Option<T::Owned> {
        self.slot[slot].peek()
    }
}

impl<T> fmt::Debug for Level<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Level")
            .field("occupied", &self.occupied)
            .finish()
    }
}

/// 返回槽 `slot` 在 `occupied` 位图中对应的掩码（第 `slot` 位为 1）。
fn occupied_bit(slot: usize) -> u64 {
    1 << slot
}

/// 本层中「单个槽」覆盖的毫秒跨度：64^level。
///
/// 第 0 层为 1ms，每升一层乘以 64。
fn slot_range(level: usize) -> u64 {
    LEVEL_MULT.pow(level as u32) as u64
}

/// 本层「整层」覆盖的毫秒跨度：64 × `slot_range`，即 64^(level+1)。
fn level_range(level: usize) -> u64 {
    LEVEL_MULT as u64 * slot_range(level)
}

/// 将一个时刻（毫秒）连同层号换算为该层内的槽索引。
///
/// 等价于先右移 `level * 6` 位（除以本层单槽跨度 64^level），再对 64 取模。由于
/// 64 是 2 的幂，乘除取模都退化为位运算，保持 O(1)。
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
