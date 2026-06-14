// 注入队列的同步状态（Synced）
//
// 全局注入队列底层是一条 intrusive 单链表，通过任务 Header 中的 queue_next 字段
// 串联。链表本身不是无锁结构；head/tail/is_closed 都必须在对应 mutex 保护下访问。
//
// Synced 只保存需要同步保护的状态，Shared 则保存可无锁读取的 len。拆分这两部分，
// 是为了让空队列检查可以避开锁，而实际链表修改仍保持简单的互斥协议。
//
// 链表结构：
//   head（头） → task1 → task2 → ... → taskN → None（空）
//                                  ↑
//                                 tail

#![cfg_attr(
    any(not(all(tokio_unstable, feature = "full")), target_family = "wasm"),
    allow(dead_code)
)]

use crate::runtime::task;

/// 注入队列中必须持锁访问的状态。
pub(crate) struct Synced {
    /// 队列是否已关闭；关闭后不再接受新任务。
    pub(super) is_closed: bool,

    /// 链表头部，也就是下一个要弹出的任务。
    pub(super) head: Option<task::RawTask>,

    /// 链表尾部，也就是最后一个推入的任务，用于 O(1) 追加。
    pub(super) tail: Option<task::RawTask>,
}

// Safety: `Synced` 不提供无锁内部可变性；调度器始终通过 mutex 临界区访问它。
unsafe impl Send for Synced {}
unsafe impl Sync for Synced {}

impl Synced {
    /// 从链表头部弹出一个任务（FIFO 顺序）。
    ///
    /// 操作：
    ///   1. 取出 head 指向的任务
    ///   2. 将 head 更新为该任务的 queue_next
    ///   3. 若链表变空，同时清空 tail
    ///   4. 清除弹出任务的 queue_next 指针，让任务离开该 intrusive 队列
    ///   5. 将 RawTask 转换为 Notified（恢复所有权语义）
    pub(super) fn pop<T: 'static>(&mut self) -> Option<task::Notified<T>> {
        // 取出头部任务；链表为空时直接返回。
        let task = self.head?;

        // 将 head 更新为下一个任务。
        self.head = unsafe { task.get_queue_next() };

        // 若链表变空，tail 也必须同步清空，保持 head/tail 一致。
        if self.head.is_none() {
            self.tail = None;
        }

        // 弹出的任务不再属于注入队列，必须清空 intrusive next 指针。
        unsafe { task.set_queue_next(None) };

        // Safety: 任务入队时由 `Notified::into_raw` 交给队列；现在从队列摘下后恢复所有权。
        Some(unsafe { task::Notified::from_raw(task) })
    }
}
