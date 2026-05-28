use crate::runtime::context;

use std::future::poll_fn;
use std::task::{ready, Poll};

/// 把执行权让回 Tokio 运行时。
///
/// 任务通过等待 `yield_now()` 来让出执行权，并可在该 future 完成后继续运行。
/// 此 future 不产生输出。当前任务会作为 pending 任务重新加入 pending 队列尾部，
/// 其他 pending 任务将有机会被调度。当前任务继续运行不需要额外唤醒。
///
/// 另见 [task 模块](index.html#yield_now)中的用法示例。
///
/// ## 不保证事项
///
/// 如果调用栈上层存在特殊组合器，此函数未必会一路让出到执行器。
/// 例如，如果 [`tokio::select!`] 的另一个分支在与 `yield_now()` 相同的一次 poll 中完成，
/// 这次让出就不会继续传播到运行时。
///
/// 调用 `yield_now()` 后，运行时下一步调度哪个任务并不保证符合使用者的直觉。
/// 特别是，运行时可能立即再次 poll 刚刚执行 `yield_now()` 的任务，而不是先 poll 其他任务。
/// 例如，运行时不会在每次任务 poll 之间都驱动 IO driver；如果另一个任务正在等待 IO driver 通知，
/// 当前任务仍可能被立刻再次 poll，即使那个任务随后也能取得进展。
///
/// 一般来说，运行时 poll 任务顺序的变化不视为破坏性变更；
/// 程序不应依赖特定调度顺序才能保持正确。
///
/// [`tokio::select!`]: macro@crate::select
#[cfg_attr(docsrs, doc(cfg(feature = "rt")))]
pub async fn yield_now() {
    let mut yielded = false;
    poll_fn(|cx| {
        ready!(crate::trace::trace_leaf(cx));

        if yielded {
            return Poll::Ready(());
        }

        yielded = true;

        context::defer(cx.waker());

        Poll::Pending
    })
    .await
}
