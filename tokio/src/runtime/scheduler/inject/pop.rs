// 注入队列批量弹出迭代器（Pop）
//
// Pop 是一个有界迭代器，用于从注入队列批量取出 n 个任务。它在 Shared::pop_n 中
// 创建，生命周期绑定到持锁状态下的 Synced 可变引用。
//
// 设计要点：
//   - 创建时已经通过 Shared::pop_n 预先减少 len 计数
//   - 实际链表节点弹出在迭代时懒执行（通过 Synced::pop）
//   - Drop 确保即使调用方提前停止迭代，也会消费并 drop 所有已预留任务
//     这样 len 计数不会重新指向仍留在链表里的任务

use super::Synced;

use crate::runtime::task;

use std::marker::PhantomData;

/// 注入队列批量弹出迭代器。
///
/// 生命周期 `'a` 绑定到 [`Synced`] 的可变引用，因此 `Pop` 只能在持锁临界区内存在。
/// 泛型 `T` 保留调度器类型，用于把 raw task 恢复成 `Notified<T>`。
pub(crate) struct Pop<'a, T: 'static> {
    /// 剩余待弹出的任务数量。
    len: usize,

    /// 注入队列的链表状态；借用它就等价于持有该队列的临界区。
    synced: &'a mut Synced,

    /// 调度器类型标记，只用于恢复 `Notified<T>`。
    _p: PhantomData<T>,
}

impl<'a, T: 'static> Pop<'a, T> {
    /// 创建 `Pop` 迭代器。
    ///
    /// `len` 已经从 [`Shared::len`](super::Shared::len) 中预先扣减，因此后续必须
    /// 通过迭代或 Drop 把这些任务从链表中实际摘除。
    pub(super) fn new(len: usize, synced: &'a mut Synced) -> Pop<'a, T> {
        Pop {
            len,
            synced,
            _p: PhantomData,
        }
    }
}

impl<'a, T: 'static> Iterator for Pop<'a, T> {
    type Item = task::Notified<T>;

    /// 从链表头部弹出下一个任务。
    ///
    /// 每次调用都会消耗一个预留名额；当预留名额用尽时返回 `None`。
    fn next(&mut self) -> Option<Self::Item> {
        if self.len == 0 {
            return None;
        }

        let ret = self.synced.pop();

        // 当 `len > 0` 时，链表中必然有任务；这是 `Shared::pop_n` 的预留保证。
        debug_assert!(ret.is_some());

        self.len -= 1;
        ret
    }

    /// 返回精确的剩余元素数量，便于 `Vec::extend` 等调用方预分配。
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.len, Some(self.len))
    }
}

/// 允许调用者精确知道剩余任务数量。
impl<'a, T: 'static> ExactSizeIterator for Pop<'a, T> {
    fn len(&self) -> usize {
        self.len
    }
}

/// 确保所有预留的任务都被消费。
///
/// 若调用者提前停止迭代，`Drop` 会继续弹出剩余任务并直接丢弃它们。因为 `len`
/// 已经在创建 `Pop` 时扣减，不能把这些任务继续留在链表中等待未来消费者。
impl<'a, T: 'static> Drop for Pop<'a, T> {
    fn drop(&mut self) {
        // 消费所有剩余任务；`by_ref` 避免移动迭代器本身。
        for _ in self.by_ref() {}
    }
}
