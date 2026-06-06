use crate::Stream;

use core::marker::PhantomData;
use core::pin::Pin;
use core::task::{Context, Poll};

/// [`pending`](fn@pending) 函数返回的流类型。
///
/// 这是一个零大小类型（仅持有 `PhantomData<T>`），不保存任何状态：它在被
/// `poll` 时永远返回 `Poll::Pending`，也从不向 `Waker` 注册唤醒，因此一旦
/// 被 await 就会永久挂起。
#[derive(Debug)]
#[must_use = "streams do nothing unless polled"]
pub struct Pending<T>(PhantomData<T>);

// 与 `Empty` 同理：`Pending<T>` 只通过 `PhantomData<T>` 在类型层面“假装”关联
// `T`，并不真正存放 `T`，所以即使 `T: !Send`/`!Sync` 也可安全地手动实现这些
// 标记 trait，使该流不被 `T` 的线程约束所传染。
impl<T> Unpin for Pending<T> {}
unsafe impl<T> Send for Pending<T> {}
unsafe impl<T> Sync for Pending<T> {}

/// 创建一个永远不会就绪的流。
///
/// 返回的流永不就绪：对其调用
/// [`next()`](crate::StreamExt::next) 得到的 future 永远不会完成（始终
/// `Poll::Pending`，且不会注册唤醒）。若你想要的是一个**立即结束、不产出任何
/// 值**的流，请改用 [`stream::empty()`](super::empty())。
///
/// 该函数是 `const fn`，可用于常量上下文。
///
/// # 示例
///
/// 基本用法：
///
/// ```no_run
/// use tokio_stream::{self as stream, StreamExt};
///
/// #[tokio::main]
/// async fn main() {
///     let mut never = stream::pending::<i32>();
///
///     // 这一行永远不会完成
///     never.next().await;
///
///     unreachable!();
/// }
/// ```
pub const fn pending<T>() -> Pending<T> {
    Pending(PhantomData)
}

impl<T> Stream for Pending<T> {
    type Item = T;

    // 永远挂起：直接返回 `Pending`，并且**不**通过 `cx` 注册任何唤醒，因此
    // 一旦被挂起就不会再被调度器唤醒，await 它的任务会永久停留在此处。
    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<T>> {
        Poll::Pending
    }

    // 大小提示为 `(0, None)`：下界为 0，上界未知（因为它永不结束，潜在元素数
    // 无上限）。
    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, None)
    }
}
