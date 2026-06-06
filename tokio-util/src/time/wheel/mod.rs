mod level;
pub(crate) use self::level::Expiration;
use self::level::Level;

mod stack;
pub(crate) use self::stack::Stack;

use std::borrow::Borrow;
use std::fmt::Debug;

/// 分层哈希时间轮（hashed timing wheel）的实现。
///
/// 该类型是 [`DelayQueue`] 背后的核心数据结构，用于以接近 O(1) 的代价管理大量
/// 定时项。
///
/// 它对 `T: Stack` 泛型，从而把「超时数据存放在哪里」与「时间轮的调度逻辑」解耦：
/// 数据既可以放在堆上，也可以放进 slab。为支持后者，几乎每个方法都要求把存储
/// （slab）作为 `store` 参数传入，实现才能据此查找定时项的实际数据。
///
/// 工作原理简述：时间轮分为若干层，每层 64 个槽。一个定时项依据「到期时刻与当前
/// 已流逝时间的差距」被哈希到某层某槽；随着时间推进（`poll`），高层槽里的项会被
/// 逐层「降级」到更精细的低层，最终在第 0 层被取出触发。具体的层级换算见
/// `Driver` 的实现说明。
///
/// [`DelayQueue`]: crate::time::DelayQueue
#[derive(Debug)]
pub(crate) struct Wheel<T> {
    /// 自时间轮启动以来已经流逝的毫秒数（即时间轮的「当前时刻」游标）。
    elapsed: u64,

    /// 各层级构成的定时器轮。
    ///
    /// 各层的精度 / 覆盖范围如下（每层 64 槽，逐层 ×64）：
    ///
    /// * 1ms 槽 / 64ms 范围
    /// * 64ms 槽 / 约 4 秒 范围
    /// * 约 4 秒 槽 / 约 4 分钟 范围
    /// * 约 4 分钟 槽 / 约 4 小时 范围
    /// * 约 4 小时 槽 / 约 12 天 范围
    /// * 约 12 天 槽 / 约 2 年 范围
    levels: Box<[Level<T>]>,
}

/// 层级数量。每层 64 槽。采用 6 层 × 64 槽，时间轮即可以 1 毫秒精度追踪未来约
/// 2 年内的时刻。
const NUM_LEVELS: usize = 6;

/// 一个延迟所允许的最大时长（毫秒）。
///
/// 等于 `2^(6*6) - 1`：6 层、每层 6 位寻址，正好用满全部层级覆盖范围。超过此值的
/// 插入会被判为 `InsertError::Invalid`。
const MAX_DURATION: u64 = (1 << (6 * NUM_LEVELS)) - 1;

/// 插入定时项失败的原因。
#[derive(Debug)]
pub(crate) enum InsertError {
    /// `when` 所代表的时刻已经过去（早于或等于当前已流逝时间），调用方应立即触发。
    Elapsed,
    /// `when` 超出了时间轮可表示的最大范围（`MAX_DURATION`），属于非法参数。
    Invalid,
}

impl<T> Wheel<T>
where
    T: Stack,
{
    /// 创建一个新的时间轮。
    pub(crate) fn new() -> Wheel<T> {
        let levels = (0..NUM_LEVELS).map(Level::new).collect();

        Wheel { elapsed: 0, levels }
    }

    /// 返回自时间轮创建以来已流逝的毫秒数。
    pub(crate) fn elapsed(&self) -> u64 {
        self.elapsed
    }

    /// 向时间轮插入一个定时项。
    ///
    /// # 参数
    ///
    /// * `when`：该项应被触发的时刻，以「自时间轮创建起的毫秒数」表示（绝对刻度，
    ///   而非相对时长）。
    ///
    /// * `item`：要插入的项。
    ///
    /// * `store`：slab 存储；当采用堆存储时为 `()`。
    ///
    /// # 返回值
    ///
    /// 插入成功返回 `Ok`，否则返回 `Err`，并将 `item` 的所有权一并交还给调用方
    /// （以便调用方据情况立即触发或丢弃）。
    ///
    /// `Err(Elapsed)` 表示 `when` 所代表的时刻已经过去；此时调用方应立即触发该
    /// 超时。
    ///
    /// `Err(Invalid)` 表示 `when` 超出可表示范围，是非法参数。
    pub(crate) fn insert(
        &mut self,
        when: u64,
        item: T::Owned,
        store: &mut T::Store,
    ) -> Result<(), (T::Owned, InsertError)> {
        if when <= self.elapsed {
            return Err((item, InsertError::Elapsed));
        } else if when - self.elapsed > MAX_DURATION {
            return Err((item, InsertError::Invalid));
        }

        // 根据 `when` 与当前已流逝时间的差距，决定该项应落在哪一层。
        let level = self.level_for(when);

        self.levels[level].add_entry(when, item, store);

        // 不变量校验：插入后，该层算出的下一个到期时刻不应早于当前已流逝时间。
        debug_assert!({
            self.levels[level]
                .next_expiration(self.elapsed)
                .map(|e| e.deadline >= self.elapsed)
                .unwrap_or(true)
        });

        Ok(())
    }

    /// 从时间轮中移除 `item`。
    ///
    /// 调用方必须保证该项确实在轮中且其到期时刻不早于当前已流逝时间，否则触发
    /// 断言失败（`#[track_caller]` 使 panic 指向真正的调用点）。
    #[track_caller]
    pub(crate) fn remove(&mut self, item: &T::Borrowed, store: &mut T::Store) {
        let when = T::when(item, store);

        assert!(
            self.elapsed <= when,
            "elapsed={}; when={}",
            self.elapsed,
            when
        );

        let level = self.level_for(when);

        self.levels[level].remove_entry(when, item, store);
    }

    /// 返回应在何时再次轮询时间轮（即最近一个到期时刻），无定时项时返回 `None`。
    pub(crate) fn poll_at(&self) -> Option<u64> {
        self.next_expiration().map(|expiration| expiration.deadline)
    }

    /// 查看下一个即将到期的项（不取出）。
    pub(crate) fn peek(&self) -> Option<T::Owned> {
        self.next_expiration()
            .and_then(|expiration| self.peek_entry(&expiration))
    }

    /// 将时间轮推进到 `now` 所代表的时刻，并返回此刻应触发的一个定时项。
    ///
    /// 该方法每次调用至多返回一个到期项；调用方通常在循环中反复调用直到返回
    /// `None`。循环内部逻辑：
    ///
    /// * 若存在不晚于 `now` 的到期槽，则处理该槽。`poll_expiration` 可能返回一个
    ///   真正到期的项（位于第 0 层），也可能因为只是把高层项降级到低层而返回
    ///   `None`——后者情况下需把 `elapsed` 推进到该槽的 deadline 后继续循环。
    /// * 若找不到任何不晚于 `now` 的到期项，则直接把 `elapsed` 推进到 `now` 并
    ///   返回 `None`，结束本轮推进。
    pub(crate) fn poll(&mut self, now: u64, store: &mut T::Store) -> Option<T::Owned> {
        loop {
            let expiration = self.next_expiration().and_then(|expiration| {
                if expiration.deadline > now {
                    None
                } else {
                    Some(expiration)
                }
            });

            match expiration {
                Some(ref expiration) => {
                    if let Some(item) = self.poll_expiration(expiration, store) {
                        return Some(item);
                    }

                    self.set_elapsed(expiration.deadline);
                }
                None => {
                    // 此处表示：本次轮询既没有可触发的到期项，也无法在当前定时器
                    // 列表中找到更近的到期点。于是仅把时间推进到 `now`，不做其他
                    // 处理。
                    self.set_elapsed(now);
                    return None;
                }
            }
        }
    }

    /// 返回下一个超时项的到期时刻。
    ///
    /// 从最精细的第 0 层开始逐层探查：一旦某层给出一个到期时刻，更高层就不可能存在
    /// 比它更早的到期（由分层结构保证），因此可立即返回。
    fn next_expiration(&self) -> Option<Expiration> {
        // 逐层检查。
        for level in 0..NUM_LEVELS {
            if let Some(expiration) = self.levels[level].next_expiration(self.elapsed) {
                // 更高层级不可能存在早于此刻的到期项。
                debug_assert!(self.no_expirations_before(level + 1, expiration.deadline));

                return Some(expiration);
            }
        }

        None
    }

    /// 仅用于调试断言：校验从 `start_level` 起的更高层级中，没有早于 `before` 的
    /// 到期项。
    fn no_expirations_before(&self, start_level: usize, before: u64) -> bool {
        let mut res = true;

        for l2 in start_level..NUM_LEVELS {
            if let Some(e2) = self.levels[l2].next_expiration(self.elapsed) {
                if e2.deadline < before {
                    res = false;
                }
            }
        }

        res
    }

    /// 迭代处理介于时间轮当前时刻与 `expiration` 截止时刻之间的所有条目。对其中
    /// 每一项：若已处于最精细的第 0 层，则直接取出用于触发通知；否则把它「降级」
    /// 到下一更精细的层级重新安放（基于它真实的到期时刻 `when` 重新哈希）。
    ///
    /// 返回首个真正到期（第 0 层）的项；若本槽内所有项都只是被降级，则返回
    /// `None`。
    pub(crate) fn poll_expiration(
        &mut self,
        expiration: &Expiration,
        store: &mut T::Store,
    ) -> Option<T::Owned> {
        while let Some(item) = self.pop_entry(expiration, store) {
            if expiration.level == 0 {
                debug_assert_eq!(T::when(item.borrow(), store), expiration.deadline);

                return Some(item);
            } else {
                let when = T::when(item.borrow(), store);

                let next_level = expiration.level - 1;

                self.levels[next_level].add_entry(when, item, store);
            }
        }

        None
    }

    /// 把已流逝时间推进到 `when`。`when` 不得早于当前已流逝时间（断言保证单调
    /// 递增）。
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

    /// 从 `expiration` 指定的层与槽中弹出一个条目。
    fn pop_entry(&mut self, expiration: &Expiration, store: &mut T::Store) -> Option<T::Owned> {
        self.levels[expiration.level].pop_entry_slot(expiration.slot, store)
    }

    /// 查看 `expiration` 指定的层与槽顶部的条目（不弹出）。
    fn peek_entry(&self, expiration: &Expiration) -> Option<T::Owned> {
        self.levels[expiration.level].peek_entry_slot(expiration.slot)
    }

    /// 计算到期时刻为 `when` 的项相对当前 `elapsed` 应落在的层级。
    fn level_for(&self, when: u64) -> usize {
        level_for(self.elapsed, when)
    }
}

/// 根据「当前已流逝时间 `elapsed`」与「目标时刻 `when`」计算定时项应落入的层级。
///
/// 核心思路：`elapsed ^ when` 中最高的有效位决定了二者在哪一层「分叉」——位越高
/// 说明距离越远、应放进越粗的层。具体地，把它们异或后，按每 6 位一层（64 进制）
/// 取最高有效位所在的层号即可。
fn level_for(elapsed: u64, when: u64) -> usize {
    const SLOT_MASK: u64 = (1 << 6) - 1;

    // 把被层级计算忽略的低 6 位掩入（置 1），以此给前导零数量设一个上限——
    // 否则当 `elapsed == when` 时异或结果为 0，会得到全部 64 个前导零的退化情形。
    let mut masked = elapsed ^ when | SLOT_MASK;
    if masked >= MAX_DURATION {
        // 超出范围则强行折算进顶层。
        masked = MAX_DURATION - 1;
    }
    let leading_zeros = masked.leading_zeros() as usize;
    let significant = 63 - leading_zeros;
    significant / 6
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
