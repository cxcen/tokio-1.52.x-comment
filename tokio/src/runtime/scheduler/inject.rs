// 注入队列（Inject）— current-thread 和 multi-thread 调度器共用的全局任务入口
//
// Inject<T> 是对 Shared<T> + Mutex<Synced> 的封装，提供线程安全的 push/pop/close
// 接口。任务从 runtime 外部或非本地队列路径进入调度器时，会先进入这条全局队列。
//
// # 与 Shared/Synced 的关系
//
//   - Shared：可跨线程共享的轻量部分，主要保存原子 len，用于无锁判断队列是否为空
//   - Synced：需要互斥保护的链表头尾指针和关闭标志
//   - Inject：current-thread 使用的组合体，内部自带一把 Mutex<Synced>
//
// # 使用场景
//
//   - current_thread：直接持有 Inject，由它内部的 mutex 保护链表
//   - multi_thread：只复用 Shared/Synced；Synced 会放进调度器的共享锁中，
//     与其他需要同一临界区维护的 scheduler 状态一起同步

//! 向调度器注入已唤醒任务的全局队列。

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

/// 可增长的 MPMC 队列。
///
/// 它既用于从 runtime 外部提交已唤醒任务，也用于 multi-thread 本地固定容量队列
/// 溢出时的后备队列。current-thread 直接使用此类型；multi-thread 为了减少锁数量，
/// 会把 [`Shared`] 和 [`Synced`] 拆开嵌入自己的共享状态。
pub(crate) struct Inject<T: 'static> {
    /// 可无锁读取的共享状态，主要用于快速判断队列是否为空。
    shared: Shared<T>,

    /// 需要互斥保护的链表状态和关闭标志。
    synced: Mutex<Synced>,
}

impl<T: 'static> Inject<T> {
    /// 创建一个空的注入队列。
    pub(crate) fn new() -> Inject<T> {
        let (shared, synced) = Shared::new();

        Inject {
            shared,
            synced: Mutex::new(synced),
        }
    }

    // taskdump 只需要观察关闭状态，不参与常规调度热路径。
    #[cfg(feature = "taskdump")]
    pub(crate) fn is_closed(&self) -> bool {
        let synced = self.synced.lock();
        self.shared.is_closed(&synced)
    }

    /// 关闭注入队列。
    ///
    /// 返回 `true` 表示本次调用完成了从 open 到 closed 的转换；已经关闭时返回
    /// `false`。关闭后新的 `push` 会直接丢弃任务句柄。
    pub(crate) fn close(&self) -> bool {
        let mut synced = self.synced.lock();
        self.shared.close(&mut synced)
    }

    /// 把一个已通知任务推入队列尾部。
    ///
    /// 队列关闭时不会入队；传入的 `Notified` 会在函数返回时被 drop。
    pub(crate) fn push(&self, task: task::Notified<T>) {
        let mut synced = self.synced.lock();
        // Safety: `synced` 正是与 `self.shared` 配对创建的同步状态。
        unsafe { self.shared.push(&mut synced, task) }
    }

    /// 从队列头部弹出一个任务。
    ///
    /// 先用 `Shared::is_empty` 做无锁快路径，避免空队列时进入 mutex 临界区。
    pub(crate) fn pop(&self) -> Option<task::Notified<T>> {
        if self.shared.is_empty() {
            return None;
        }

        let mut synced = self.synced.lock();
        // Safety: `synced` 正是与 `self.shared` 配对创建的同步状态。
        unsafe { self.shared.pop(&mut synced) }
    }
}
