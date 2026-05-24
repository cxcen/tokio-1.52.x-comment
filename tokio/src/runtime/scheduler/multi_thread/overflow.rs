//! 本地队列溢出时使用的抽象接口。
//!
//! 多线程调度器里的本地队列是固定容量的。
//! 当 `queue::Local` 放不下更多任务时，Tokio 不会在队列内部直接硬编码
//! “把任务送到哪里”，而是通过 `Overflow` trait 抽象出一个溢出目标。
//!
//! 在真正的运行时里，这个溢出目标通常就是：
//!
//! - 多线程调度器的全局注入队列 `inject`
//!
//! 在测试里，则可以替换成：
//!
//! - `RefCell<Vec<_>>`
//!
//! 这样 `queue` 模块就不需要直接依赖“具体的全局队列实现”，
//! 只需要知道：当本地塞不下时，我能把一个或一批 `Notified` 推给某个接收方。

use crate::runtime::task;

#[cfg(test)]
use std::cell::RefCell;

/// 本地队列溢出目标的抽象接口。
///
/// 设计这个 trait 的目的，是把“本地队列满了以后怎么办”从 `queue.rs`
/// 里拆出来，让 `queue` 只关心：
///
/// - 自己什么时候满
/// - 需要移出哪些任务
///
/// 而不需要关心这些任务最终被谁接管。
pub(crate) trait Overflow<T: 'static> {
    /// 推入单个任务。
    ///
    /// 常见于：
    ///
    /// - 正在并发 steal，队列暂时不可安全 overflow
    /// - 当前只有一个新任务需要退回全局路径
    fn push(&self, task: task::Notified<T>);

    /// 批量推入一串任务。
    ///
    /// 常见于本地队列真正 overflow 时：
    ///
    /// - 一批从本地队列后半段搬出来的任务
    /// - 再加上当前这个新来的任务
    fn push_batch<I>(&self, iter: I)
    where
        I: Iterator<Item = task::Notified<T>>;
}

#[cfg(test)]
impl<T: 'static> Overflow<T> for RefCell<Vec<task::Notified<T>>> {
    /// 测试用实现：直接把单个任务追加进 Vec。
    fn push(&self, task: task::Notified<T>) {
        self.borrow_mut().push(task);
    }

    /// 测试用实现：把一串任务批量 extend 到 Vec。
    fn push_batch<I>(&self, iter: I)
    where
        I: Iterator<Item = task::Notified<T>>,
    {
        self.borrow_mut().extend(iter);
    }
}
