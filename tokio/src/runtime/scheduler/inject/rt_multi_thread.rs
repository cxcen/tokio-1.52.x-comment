// 多线程调度器专用的注入队列扩展（push_batch）
//
// 本文件为 inject::Shared<T> 提供批量推入（push_batch）功能，
// 专用于多线程调度器的溢出场景：
//
//   当 worker 本地队列满时，push_back_or_overflow 会调用 push_batch，
//   将当前任务和本地队列后半部分的任务一次性推入全局注入队列。
//
// # 批量推入的优化
//
// 相比逐个推入（每次都要获取锁），批量推入只需进入一次注入队列临界区：
//   1. 先在注入队列锁外把待转移任务串成链表（通过 queue_next 指针）
//   2. 再获取一次锁，将整条链表追加到注入队列尾部
//   3. 一次性更新 len 计数器
//
// 这大幅减少了锁竞争，提升了溢出场景的性能。

use super::{Shared, Synced};

use crate::runtime::scheduler::Lock;
use crate::runtime::task;

use std::sync::atomic::Ordering::Release;

/// 允许 `&mut Synced` 直接作为锁句柄使用。
///
/// multi-thread 调度器有时已经持有包含 `Synced` 的外层锁。这个实现让批量推入路径
/// 可以复用同一套泛型接口，而不必为了已持锁场景再加一层锁。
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
    /// 使用 `iter.for_each` 而非 `for` 循环，因为 `std::iter::Chain` 对 `for_each`
    /// 有特殊优化，编译器更容易生成高效代码。
    ///
    /// # Safety
    ///
    /// `shared` 必须锁住与当前 `Shared` 配对的 `Synced` 实例，或者本身就是已经持锁
    /// 得到的 `&mut Synced`。传入的任务必须尚未挂在其他 intrusive 队列中。
    #[inline]
    pub(crate) unsafe fn push_batch<L, I>(&self, shared: L, mut iter: I)
    where
        L: Lock<Synced>,
        I: Iterator<Item = task::Notified<T>>,
    {
        // 取出第一个任务；空批次不需要进入锁。
        let first = match iter.next() {
            Some(first) => first.into_raw(),
            None => return,
        };

        // 在进入注入队列锁之前，把待转移任务先串成一条链表。
        let mut prev = first;
        let mut counter = 1;

        // 使用 `for_each` 而非 `for` 循环，保留 `std::iter::Chain` 的专门优化。
        iter.for_each(|next| {
            let next = next.into_raw();

            // Safety: 每个 `next` 都刚从 `Notified` 转成 raw，尚未暴露给共享队列。
            unsafe { prev.set_queue_next(Some(next)) };
            prev = next;
            counter += 1;
        });

        // 将串联好的链表（first -> ... -> prev）追加到注入队列。
        // Safety: 调用者保证传入正确的 `Synced` 访问句柄。
        unsafe {
            self.push_batch_inner(shared, first, prev, counter);
        }
    }

    /// 将已串联的任务链表追加到注入队列。
    ///
    /// 参数：
    ///   - batch_head：链表头部（第一个任务）
    ///   - batch_tail：链表尾部（最后一个任务，queue_next 为 None）
    ///   - num：链表中的任务数量
    ///
    /// 若队列已关闭，恢复每个 raw task 的 `Notified` 所有权并立即 drop。
    ///
    /// # Safety
    ///
    /// `shared` 必须能访问与当前 `Shared` 配对的 `Synced` 实例；`batch_head..batch_tail`
    /// 必须是一条以 `batch_tail.queue_next == None` 结尾的任务链表。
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

        // 获取注入队列临界区；`Lock` 同时支持 mutex 和已经持有的 `&mut Synced`。
        let mut synced = shared.lock();

        if synced.as_mut().is_closed {
            // 队列已关闭，不能把批次挂进去；先释放锁，再逐个恢复所有权并 drop。
            drop(synced);

            let mut curr = Some(batch_head);

            while let Some(task) = curr {
                // Safety: 这些任务都来自 `Notified::into_raw`，且尚未交给共享队列。
                curr = unsafe { task.get_queue_next() };
                let _ = unsafe { task::Notified::<T>::from_raw(task) };
            }

            return;
        }

        let synced = synced.as_mut();

        // 将批量链表追加到注入队列尾部。
        if let Some(tail) = synced.tail {
            // 队列非空：把当前尾节点接到批次头部。
            unsafe {
                tail.set_queue_next(Some(batch_head));
            }
        } else {
            // 队列为空：批次头部成为新的队列头部。
            synced.head = Some(batch_head);
        }

        // 队列尾部更新为批次尾部。
        synced.tail = Some(batch_tail);

        // 更新 len 计数器。
        // Safety: 持有对应锁时，没有其他线程会同时修改 `len`。
        let len = unsafe { self.len.unsync_load() };
        self.len.store(len + num, Release);
    }
}
