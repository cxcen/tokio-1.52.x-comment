// 注入队列批量弹出迭代器（Pop）
//
// Pop 是一个有界迭代器，用于从注入队列批量取出 n 个任务。
// 在 Shared::pop_n 中创建，调用者持有 Synced 的可变引用（已持锁）。
//
// 设计要点：
//   - 在创建时已通过 Shared::pop_n 预先减少了 len 计数（原子操作）
//   - 实际的链表节点弹出在迭代时懒执行（通过 Synced::pop）
//   - Drop 实现确保即使迭代未完成也会消费所有预留的任务
//     （防止 len 计数与实际链表长度不一致）

use super::Synced;

use crate::runtime::task;

use std::marker::PhantomData;

/// 注入队列批量弹出迭代器
///
/// 生命周期 'a 绑定到 Synced 的可变引用（持锁期间有效）。
/// 泛型 T 是调度器类型（用于恢复 Notified<T> 的类型信息）。
pub(crate) struct Pop<'a, T: 'static> {
    /// 剩余待弹出的任务数量
    len: usize,
    /// 注入队列的同步状态（持锁访问）
    synced: &'a mut Synced,
    /// 调度器类型标记（零大小）
    _p: PhantomData<T>,
}

impl<'a, T: 'static> Pop<'a, T> {
    /// 创建 Pop 迭代器（由 Shared::pop_n 调用）
    ///
    /// len 是预先从 Shared::len 原子计数器中减去的数量，
    /// 必须与实际链表中的可用任务数量一致。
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
    /// 每次调用减少 len 计数，直到 len 为 0 时返回 None。
    fn next(&mut self) -> Option<Self::Item> {
        if self.len == 0 {
            return None;
        }

        let ret = self.synced.pop();

        // 当 len > 0 时，链表中必然有任务（由 Shared::pop_n 保证）
        debug_assert!(ret.is_some());

        self.len -= 1;
        ret
    }

    /// 返回精确的剩余元素数量（用于优化，如 Vec::extend）
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.len, Some(self.len))
    }
}

/// 实现 ExactSizeIterator，允许调用者精确知道剩余任务数量
impl<'a, T: 'static> ExactSizeIterator for Pop<'a, T> {
    fn len(&self) -> usize {
        self.len
    }
}

/// Drop 实现：确保所有预留的任务都被消费。
///
/// 若迭代器未被完全消费（如调用者提前 break），
/// Drop 会继续弹出剩余任务并 drop 它们，
/// 防止 Shared::len 计数与实际链表长度不一致。
impl<'a, T: 'static> Drop for Pop<'a, T> {
    fn drop(&mut self) {
        // 消费所有剩余任务（by_ref 借用 self，避免移动）
        for _ in self.by_ref() {}
    }
}
