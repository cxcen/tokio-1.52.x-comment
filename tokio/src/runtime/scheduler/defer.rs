// # 延迟唤醒队列（`Defer`）
//
// `Defer` 用于收集在资源驱动器（I/O/时间）`poll` 期间产生的 `Waker`，
// 在 `park` 完成后统一唤醒，避免在驱动器 `poll` 期间立即调度任务。
//
// ## 主要使用场景
//
// 1. `yield_now`：任务主动让出 CPU，将自身 `Waker` 加入 defer 队列；
//    `park` 完成后被唤醒重新入队。
// 2. `block_in_place`：`Core` 被转移后，新任务的 `Waker` 无法通过本地队列调度，
//    需要直接调用 `wake_by_ref` 立即唤醒。
//
// ## 去重策略
//
// 若队列末尾已有相同 `Waker`（`will_wake` 返回 `true`），不重复添加。
// 这可以防止同一任务多次 `yield_now` 时重复入队。

use std::cell::RefCell;
use std::task::Waker;

/// 延迟唤醒队列。
///
/// 该队列是线程局部数据，使用 `RefCell` 提供内部可变性，不需要跨线程同步。
pub(crate) struct Defer {
    /// 待唤醒的 `Waker` 列表。
    deferred: RefCell<Vec<Waker>>,
}

impl Defer {
    pub(crate) fn new() -> Defer {
        Defer {
            deferred: RefCell::default(),
        }
    }

    /// 将 `Waker` 加入延迟队列。
    ///
    /// 若队列末尾已有相同 `Waker`（`will_wake` 返回 `true`），跳过添加。
    /// 这防止同一任务连续多次 `yield_now` 时重复入队；只需唤醒一次即可。
    pub(crate) fn defer(&self, waker: &Waker) {
        let mut deferred = self.deferred.borrow_mut();

        // 去重：若末尾 `Waker` 与新 `Waker` 等价，不重复添加。
        if let Some(last) = deferred.last() {
            if last.will_wake(waker) {
                return;
            }
        }

        deferred.push(waker.clone());
    }

    /// 队列是否为空。
    pub(crate) fn is_empty(&self) -> bool {
        self.deferred.borrow().is_empty()
    }

    /// 唤醒所有延迟的 `Waker`（`park` 完成后调用）。
    ///
    /// 从队列末尾开始唤醒（LIFO 顺序），与 `yield_now` 的语义一致：
    /// 最后 yield 的任务最先被重新调度。
    pub(crate) fn wake(&self) {
        while let Some(waker) = self.deferred.borrow_mut().pop() {
            waker.wake();
        }
    }

    /// 取出所有延迟的 `Waker`（用于 taskdump 功能）。
    #[cfg(feature = "taskdump")]
    pub(crate) fn take_deferred(&self) -> Vec<Waker> {
        let mut deferred = self.deferred.borrow_mut();
        std::mem::take(&mut *deferred)
    }
}
