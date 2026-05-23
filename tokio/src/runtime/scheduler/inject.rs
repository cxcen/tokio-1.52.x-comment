// 注入队列（Inject）— 单线程调度器和多线程调度器共用的全局任务队列
//
// Inject<T> 是对 Shared<T> + Mutex<Synced> 的封装，提供线程安全的任务队列接口。
//
// # 与 Shared/Synced 的关系
//
//   - Shared：无锁部分（原子计数器 len），用于快速判断队列是否为空
//   - Synced：需要互斥保护的部分（链表头尾指针、关闭标志）
//   - Inject：将两者组合，提供统一的 push/pop/close 接口
//
// # 使用场景
//
//   - 单线程调度器（current_thread）：直接使用 Inject，内部持有 Mutex<Synced>
//   - 多线程调度器（multi_thread）：Shared 和 Synced 分开存储，
//     Synced 存储在调度器的 Mutex<Synced> 中（与其他同步状态共享一把锁）

//! Inject queue used to send wakeups to a work-stealing scheduler

use crate::loom::sync::Mutex;
use crate::runtime::task;

mod pop;
pub(crate) use pop::Pop;

mod shared;
pub(crate) use shared::Shared;

mod synced;
pub(crate) use synced::Synced;

cfg_rt_multi_thread! {
    mod rt_multi_thread;
}

mod metrics;

/// 可增长的 MPMC 队列，用于向调度器注入新任务，
/// 以及在本地固定大小队列溢出时作为溢出队列。
///
/// 单线程调度器直接使用此类型（内部持有 Mutex<Synced>）。
/// 多线程调度器使用 Shared + 外部 Mutex<Synced>（共享调度器锁）。
pub(crate) struct Inject<T: 'static> {
    /// 无锁部分（原子计数器 len）
    shared: Shared<T>,
    /// 需要互斥保护的部分（链表头尾指针、关闭标志）
    synced: Mutex<Synced>,
}

impl<T: 'static> Inject<T> {
    pub(crate) fn new() -> Inject<T> {
        let (shared, synced) = Shared::new();

        Inject {
            shared,
            synced: Mutex::new(synced),
        }
    }

    // Kind of annoying to have to include the cfg here
    #[cfg(feature = "taskdump")]
    pub(crate) fn is_closed(&self) -> bool {
        let synced = self.synced.lock();
        self.shared.is_closed(&synced)
    }

    /// Closes the injection queue, returns `true` if the queue is open when the
    /// transition is made.
    pub(crate) fn close(&self) -> bool {
        let mut synced = self.synced.lock();
        self.shared.close(&mut synced)
    }

    /// Pushes a value into the queue.
    ///
    /// This does nothing if the queue is closed.
    pub(crate) fn push(&self, task: task::Notified<T>) {
        let mut synced = self.synced.lock();
        // safety: passing correct `Synced`
        unsafe { self.shared.push(&mut synced, task) }
    }

    pub(crate) fn pop(&self) -> Option<task::Notified<T>> {
        if self.shared.is_empty() {
            return None;
        }

        let mut synced = self.synced.lock();
        // safety: passing correct `Synced`
        unsafe { self.shared.pop(&mut synced) }
    }
}
