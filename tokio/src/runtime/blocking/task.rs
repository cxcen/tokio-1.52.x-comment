// 阻塞任务包装器（BlockingTask）
//
// spawn_blocking 的核心：将一个同步闭包包装成 Future，
// 使其可以通过 Tokio 的任务系统执行。
//
// # 设计要点
//
// BlockingTask 是一个"一次性 Future"：
//   - 第一次 poll 时立即执行闭包并返回 Ready（不会挂起）
//   - 第二次 poll 会 panic（func 已被 take）
//
// # coop budget 处理
//
// 阻塞任务通过 Task::poll 执行，会受到 coop budget 限制。
// 但阻塞任务本身可能需要运行其他任务（如 block_in_place 中的 worker），
// 因此在执行前调用 coop::stop() 清除 budget 限制，
// 确保阻塞任务不受协作式调度的约束。

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// 将同步闭包包装成 Future 的阻塞任务。
///
/// 第一次 poll 时立即执行闭包并返回 Poll::Ready，
/// 不会挂起（Pending），因为阻塞操作是同步的。
pub(crate) struct BlockingTask<T> {
    /// 待执行的闭包（Option 用于 take，防止重复执行）
    func: Option<T>,
}

impl<T> BlockingTask<T> {
    /// 从闭包创建阻塞任务
    pub(crate) fn new(func: T) -> BlockingTask<T> {
        BlockingTask { func: Some(func) }
    }
}

// 闭包 F 不需要被 pin（不是自引用结构）
impl<T> Unpin for BlockingTask<T> {}

impl<T, R> Future for BlockingTask<T>
where
    T: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    type Output = R;

    /// 第一次 poll 时立即执行闭包并返回 Ready。
    ///
    /// 关键：调用 coop::stop() 清除 budget 限制。
    /// 原因：阻塞任务可能内部运行其他任务（如 block_in_place 中的 worker），
    /// 不应受协作式调度的 budget 约束。
    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<R> {
        let me = &mut *self;
        let func = me
            .func
            .take()
            .expect("[internal exception] blocking task ran twice.");

        // 清除 coop budget 限制（阻塞任务不受协作式调度约束）
        crate::task::coop::stop();

        Poll::Ready(func())
    }
}
