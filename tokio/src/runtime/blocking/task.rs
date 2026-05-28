// 阻塞任务包装器（BlockingTask）
//
// `spawn_blocking` 的核心：将一个同步闭包包装成 Future，
// 使其可以通过 Tokio 的任务系统执行。
//
// # 设计要点
//
// BlockingTask 是一个“一次性 Future”：
//   - 第一次 poll 时立即执行闭包并返回 Ready（不会挂起）
//   - 第二次 poll 会 panic（func 已被 take）
//
// # coop budget 处理
//
// 阻塞任务仍通过通用 task harness 的 `Task::poll` 执行，默认会进入 coop budget。
// 但阻塞任务本身可能运行很长时间，甚至在 `block_in_place` 等路径中驱动其他任务；
// 因此在执行闭包前调用 `coop::stop()` 清除 budget 限制，
// 确保阻塞任务不受协作式调度的约束。

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// 将同步闭包包装成 Future 的阻塞任务。
///
/// 第一次 poll 时立即执行闭包并返回 `Poll::Ready`，不会返回 `Pending`。这也是
/// `BlockingSchedule::schedule` 永远不应被调用的原因。
pub(crate) struct BlockingTask<T> {
    /// 待执行的闭包。
    ///
    /// 使用 `Option` 是为了在第一次 poll 时 move 出 `FnOnce`；如果 task 被错误地再次
    /// poll，这里会变成 `None` 并触发内部 panic。
    func: Option<T>,
}

impl<T> BlockingTask<T> {
    /// 从同步闭包创建阻塞任务。
    pub(crate) fn new(func: T) -> BlockingTask<T> {
        BlockingTask { func: Some(func) }
    }
}

// `BlockingTask` 不包含自引用字段，闭包从 `Option` 中 move 出即可，不依赖 pinning。
impl<T> Unpin for BlockingTask<T> {}

impl<T, R> Future for BlockingTask<T>
where
    T: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    type Output = R;

    /// 第一次 poll 时立即执行闭包并返回 Ready。
    ///
    /// 关键：调用 `coop::stop()` 清除 budget 限制。
    /// 原因：阻塞任务可能内部运行其他任务（如 block_in_place 中的 worker），
    /// 不应受协作式调度的 budget 约束。
    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<R> {
        let me = &mut *self;
        let func = me
            .func
            .take()
            .expect("[internal exception] blocking task ran twice.");

        // 清除 coop budget 限制；阻塞闭包不应因为普通 async task 的预算耗尽而受限。
        crate::task::coop::stop();

        Poll::Ready(func())
    }
}
