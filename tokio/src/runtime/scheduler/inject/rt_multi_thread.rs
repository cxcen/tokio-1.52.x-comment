// 多线程调度器专用的注入队列扩展（push_batch）
//
// 本文件为 inject::Shared<T> 提供批量推入（push_batch）功能，
// 专用于多线程调度器的溢出场景：
//
//   当 worker 本地队列满时，push_back_or_overflow 会调用 push_batch，
//   将当前任务和本地队列后半部分的任务一次性批量推入全局注入队列。
//
// # 批量推入的优化
//
// 相比逐个推入（每次都要获取锁），批量推入只需获取一次锁：
//   1. 先在无锁状态下将所有任务串联成链表（通过 queue_next 指针）
//   2. 再获取一次锁，将整个链表追加到注入队列尾部
//   3. 一次性更新 len 计数器
//
// 这大幅减少了锁竞争，提升了溢出场景的性能。

use super::{Shared, Synced};

use crate::runtime::scheduler::Lock;
use crate::runtime::task;

use std::sync::atomic::Ordering::Release;

/// Lock trait 的实现：允许 &mut Synced 直接作为锁句柄使用（已持锁场景）
impl<'a> Lock<Synced> for &'a mut Synced {
    type Handle = &'a mut Synced;

    fn lock(self) -> Self::Handle {
        self
    }
}

impl AsMut<Synced> for Synced {
    fn as_mut(&mut self) -> &mut Synced {
        self
    }
}

impl<T: 'static> Shared<T> {
    /// 批量将任务推入注入队列。
    ///
    /// 步骤：
    ///   1. 取出迭代器的第一个任务（若为空则直接返回）
    ///   2. 遍历剩余任务，通过 queue_next 指针串联成链表
    ///   3. 调用 push_batch_inner 将整个链表追加到注入队列
    ///
    /// 使用 iter.for_each 而非 for 循环，因为 std::iter::Chain 对 for_each
    /// 有特殊优化，编译器更容易生成高效代码。
    ///
    /// # Safety
    ///
    /// 必须传入与 `Inject::new` 返回的相同 `Synced` 实例（通过 Lock trait 传入）。
    #[inline]
    pub(crate) unsafe fn push_batch<L, I>(&self, shared: L, mut iter: I)
    where
        L: Lock<Synced>,
        I: Iterator<Item = task::Notified<T>>,
    {
        // 取出第一个任务（若迭代器为空则直接返回）
        let first = match iter.next() {
            Some(first) => first.into_raw(),
            None => return,
        };

        // 将所有任务串联成链表（无锁操作，只修改 queue_next 指针）
        let mut prev = first;
        let mut counter = 1;

        // 使用 for_each 而非 for 循环（std::iter::Chain 对 for_each 有优化）
        iter.for_each(|next| {
            let next = next.into_raw();

            // Safety: 持有 Notified 保证对 queue_next 字段的独占访问
            unsafe { prev.set_queue_next(Some(next)) };
            prev = next;
            counter += 1;
        });

        // 将串联好的链表（first → ... → prev）追加到注入队列
        // Safety: 调用者保证传入正确的 Synced 实例
        unsafe {
            self.push_batch_inner(shared, first, prev, counter);
        }
    }

    /// 将已串联的任务链表追加到注入队列（需要获取锁）。
    ///
    /// 参数：
    ///   - batch_head：链表头部（第一个任务）
    ///   - batch_tail：链表尾部（最后一个任务，queue_next 为 None）
    ///   - num：链表中的任务数量
    ///
    /// 若队列已关闭，drop 所有任务（通过 Notified::from_raw 恢复所有权后 drop）。
    ///
    /// # Safety
    ///
    /// 必须传入与 `Inject::new` 返回的相同 `Synced` 实例。
    #[inline]
    unsafe fn push_batch_inner<L>(
        &self,
        shared: L,
        batch_head: task::RawTask,
        batch_tail: task::RawTask,
        num: usize,
    ) where
        L: Lock<Synced>,
    {
        debug_assert!(unsafe { batch_tail.get_queue_next().is_none() });

        // 获取锁（通过 Lock trait，支持 &mut Synced 和 MutexGuard 两种形式）
        let mut synced = shared.lock();

        if synced.as_mut().is_closed {
            // 队列已关闭，drop 所有任务
            drop(synced);

            let mut curr = Some(batch_head);

            while let Some(task) = curr {
                // Safety: 这些任务是作为 Notified 传入的，恢复所有权后 drop
                curr = unsafe { task.get_queue_next() };
                let _ = unsafe { task::Notified::<T>::from_raw(task) };
            }

            return;
        }

        let synced = synced.as_mut();

        // 将批量链表追加到注入队列尾部
        if let Some(tail) = synced.tail {
            // 队列非空：将批量链表头部连接到当前尾部
            unsafe {
                tail.set_queue_next(Some(batch_head));
            }
        } else {
            // 队列为空：批量链表头部成为新的队列头部
            synced.head = Some(batch_head);
        }

        // 更新队列尾部为批量链表的尾部
        synced.tail = Some(batch_tail);

        // 更新 len 计数器（持锁时使用非原子加载，Release 顺序写入）
        // Safety: 持锁时只有当前线程修改 len，非原子加载安全
        let len = unsafe { self.len.unsync_load() };
        self.len.store(len + num, Release);
    }
}
