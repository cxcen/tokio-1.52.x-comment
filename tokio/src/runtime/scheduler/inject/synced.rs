// 注入队列的同步状态（Synced）
//
// 全局注入队列（inject queue）是一个无锁单链表，
// 通过任务 Header 中的 queue_next 字段串联。
//
// Synced 存储链表的头尾指针，由调度器互斥锁（Mutex<Synced>）保护。
// 所有对 Synced 的访问都必须在持有锁的情况下进行。
//
// 链表结构：
//   head → task1 → task2 → ... → taskN → None
//                                  ↑
//                                 tail

#![cfg_attr(
    any(not(all(tokio_unstable, feature = "full")), target_family = "wasm"),
    allow(dead_code)
)]

use crate::runtime::task;

/// 注入队列的同步状态（由调度器互斥锁保护）
pub(crate) struct Synced {
    /// 队列是否已关闭（关闭后不再接受新任务）
    pub(super) is_closed: bool,

    /// 链表头部（下一个要弹出的任务）
    pub(super) head: Option<task::RawTask>,

    /// 链表尾部（最后一个推入的任务，用于 O(1) 追加）
    pub(super) tail: Option<task::RawTask>,
}

// Safety: Synced 通过互斥锁保护，可以安全地跨线程传递
unsafe impl Send for Synced {}
unsafe impl Sync for Synced {}

impl Synced {
    /// 从链表头部弹出一个任务（FIFO 顺序）。
    ///
    /// 操作：
    ///   1. 取出 head 指向的任务
    ///   2. 将 head 更新为该任务的 queue_next
    ///   3. 若链表变空，同时清空 tail
    ///   4. 清除弹出任务的 queue_next 指针（防止悬空引用）
    ///   5. 将 RawTask 转换为 Notified（恢复所有权语义）
    pub(super) fn pop<T: 'static>(&mut self) -> Option<task::Notified<T>> {
        // 取出头部任务（若链表为空则返回 None）
        let task = self.head?;

        // 将 head 更新为下一个任务
        self.head = unsafe { task.get_queue_next() };

        // 若链表变空，清空 tail
        if self.head.is_none() {
            self.tail = None;
        }

        // 清除弹出任务的 queue_next 指针（避免悬空引用）
        unsafe { task.set_queue_next(None) };

        // Safety: 此任务是作为 Notified 推入队列的，现在弹出时恢复其所有权
        Some(unsafe { task::Notified::from_raw(task) })
    }
}
