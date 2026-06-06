use crate::Stream;

use core::marker::PhantomData;
use core::pin::Pin;
use core::task::{Context, Poll};

/// [`empty`](fn@empty) 函数返回的流类型。
///
/// 这是一个零大小类型（仅持有 `PhantomData<T>`），不保存任何状态：它在被
/// `poll` 时立即返回 `None`，表示流已经结束。
#[derive(Debug)]
#[must_use = "streams do nothing unless polled"]
pub struct Empty<T>(PhantomData<T>);

// `Empty<T>` 仅以 `PhantomData<T>` 形式“假装”持有 `T`，本身不存放任何 `T` 的
// 实例，因此无论 `T` 是否 `Unpin`/`Send`/`Sync`，它都可以安全地实现这些标记
// trait。这里手动 `unsafe impl Send`/`Sync` 是为了让流不被 `T` 的线程约束所
// 传染——即便 `T: !Send`，一个永远不会产出 `T` 的空流仍然可以跨线程传递。
impl<T> Unpin for Empty<T> {}
unsafe impl<T> Send for Empty<T> {}
unsafe impl<T> Sync for Empty<T> {}

/// 创建一个不产出任何元素的流。
///
/// 返回的流会**立即就绪**并返回 `None`，即从一开始就处于“已结束”状态。若需要
/// 一个永远不会就绪（即 `poll` 永远返回 `Poll::Pending`）的流，请改用
/// [`stream::pending()`](super::pending())。两者的区别在于：`empty()` 表示
/// “没有数据且立刻结束”，`pending()` 表示“永远不会有结果”。
///
/// # 示例
///
/// 基本用法：
///
/// ```
/// use tokio_stream::{self as stream, StreamExt};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let mut none = stream::empty::<i32>();
///
/// assert_eq!(None, none.next().await);
/// # }
/// ```
pub const fn empty<T>() -> Empty<T> {
    Empty(PhantomData)
}

impl<T> Stream for Empty<T> {
    type Item = T;

    // 空流没有任何状态可推进：每次 poll 都直接报告流已结束（`Ready(None)`）。
    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<T>> {
        Poll::Ready(None)
    }

    // 大小提示精确为 0：下界与上界都是 0，调用方可据此预分配容量。
    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, Some(0))
    }
}
