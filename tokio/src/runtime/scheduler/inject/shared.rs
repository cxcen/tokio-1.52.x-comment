// 注入队列共享状态（Shared）
//
// 全局注入队列（inject queue）是多线程调度器的核心数据结构之一，
// 用于在以下场景中提交任务：
//   1. 从非 worker 线程 spawn 任务（tokio::spawn 在运行时外部调用）
//   2. worker 本地队列满时的溢出（push_back_or_overflow）
//
// # 设计
//
// 队列由两部分组成：
//   - Shared：无锁的原子计数器（len），用于快速判断队列是否为空
//   - Synced：链表头尾指针和关闭标志，由调度器互斥锁保护
//
// 这种分离设计允许在不获取锁的情况下快速检查队列是否为空（热路径优化）。
// 只有在实际推入/弹出任务时才需要获取锁。
//
// # 链表结构
//
// 任务通过 Header::queue_next 字段串联成单链表：
//   Synced::head → task1.queue_next → task2.queue_next → ... → None
//                                                          ↑
//                                                    Synced::tail
//
// 推入：追加到 tail（O(1)）
// 弹出：从 head 取出（O(1)）

use super::{Pop, Synced};

use crate::loom::sync::atomic::AtomicUsize;
use crate::runtime::task;

use std::marker::PhantomData;
use std::sync::atomic::Ordering::{Acquire, Release};

/// 注入队列的共享（无锁）部分
///
/// 通过 Arc<Handle> 在所有 worker 之间共享。
/// 实际的链表操作需要配合 Synced（持锁）进行。
pub(crate) struct Shared<T: 'static> {
    /// 队列中待处理任务的数量（原子计数器）。
    ///
    /// 用于快速判断队列是否为空（避免不必要的锁竞争）。
    /// 在持锁状态下更新（unsync_load + store），在无锁状态下读取（Acquire load）。
    pub(super) len: AtomicUsize,

    /// 调度器类型标记（零大小）
    _p: PhantomData<T>,
}

unsafe impl<T> Send for Shared<T> {}
unsafe impl<T> Sync for Shared<T> {}

impl<T: 'static> Shared<T> {
    /// 创建新的注入队列，返回 (Shared, Synced) 对。
    ///
    /// Shared 存储在 Handle 中（通过 Arc 共享），
    /// Synced 存储在 Mutex<Synced> 中（通过锁保护）。
    pub(crate) fn new() -> (Shared<T>, Synced) {
        let inject = Shared {
            len: AtomicUsize::new(0),
            _p: PhantomData,
        };

        let synced = Synced {
            is_closed: false,
            head: None,
            tail: None,
        };

        (inject, synced)
    }

    /// 队列是否为空（无锁快速检查）
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 检查队列是否已关闭（需要持锁）
    #[cfg(any(feature = "taskdump", feature = "rt-multi-thread"))]
    pub(crate) fn is_closed(&self, synced: &Synced) -> bool {
        synced.is_closed
    }

    /// 关闭队列（需要持锁）。
    ///
    /// 关闭后不再接受新任务推入（push 会静默忽略）。
    /// 返回 true 表示队列之前是开放的（成功关闭）。
    pub(crate) fn close(&self, synced: &mut Synced) -> bool {
        if synced.is_closed {
            return false; // 已经关闭
        }
        synced.is_closed = true;
        true
    }

    /// 返回队列中的任务数量（Acquire 顺序，与 push 的 Release 配对）
    pub(crate) fn len(&self) -> usize {
        self.len.load(Acquire)
    }

    /// 将任务推入队列尾部（需要持锁）。
    ///
    /// 若队列已关闭，静默忽略（任务会被 drop）。
    ///
    /// 操作：
    ///   1. 检查 is_closed（持锁保证原子性）
    ///   2. 读取当前 len（unsync_load，持锁时安全）
    ///   3. 将任务追加到链表尾部
    ///   4. 更新 len（Release 顺序，与 len() 的 Acquire 配对）
    ///
    /// # Safety
    ///
    /// 必须传入与 `Inject::new` 返回的相同 `Synced` 实例。
    pub(crate) unsafe fn push(&self, synced: &mut Synced, task: task::Notified<T>) {
        if synced.is_closed {
            return; // 队列已关闭，丢弃任务
        }

        // Safety: 持锁时可以使用非原子加载（只有持锁的线程会修改 len）
        let len = unsafe { self.len.unsync_load() };
        let task = task.into_raw();

        // 验证任务的 queue_next 指针为空（任务不应已在某个队列中）
        debug_assert!(unsafe { task.get_queue_next().is_none() });

        if let Some(tail) = synced.tail {
            // 链表非空：将新任务追加到尾部
            // Safety: 持有 Notified 保证对 queue_next 字段的独占访问
            unsafe { tail.set_queue_next(Some(task)) };
        } else {
            // 链表为空：新任务同时是头部
            synced.head = Some(task);
        }

        synced.tail = Some(task);
        // Release 顺序：确保链表写入对其他线程可见（与 len() 的 Acquire 配对）
        self.len.store(len + 1, Release);
    }

    /// 从队列头部弹出一个任务（需要持锁）。
    ///
    /// # Safety
    ///
    /// 必须传入与 `Inject::new` 返回的相同 `Synced` 实例。
    pub(crate) unsafe fn pop(&self, synced: &mut Synced) -> Option<task::Notified<T>> {
        // 复用 pop_n 的实现（弹出 1 个任务）
        unsafe { self.pop_n(synced, 1).next() }
    }

    /// 从队列头部批量弹出最多 n 个任务（需要持锁）。
    ///
    /// 返回一个 Pop 迭代器，懒执行实际的链表弹出操作。
    /// 在创建迭代器时预先减少 len 计数（原子操作），
    /// 实际弹出在迭代时进行。
    ///
    /// # Safety
    ///
    /// 必须传入与 `Inject::new` 返回的相同 `Synced` 实例。
    pub(crate) unsafe fn pop_n<'a>(&'a self, synced: &'a mut Synced, n: usize) -> Pop<'a, T> {
        use std::cmp;

        debug_assert!(n > 0);

        // Safety: 持锁时可以使用非原子加载
        let len = unsafe { self.len.unsync_load() };
        // 实际弹出数量不超过队列长度
        let n = cmp::min(n, len);

        // 预先减少 len 计数（Release 顺序）
        // Pop 迭代器会在迭代时实际弹出任务
        self.len.store(len - n, Release);

        Pop::new(n, synced)
    }
}
