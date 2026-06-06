use crate::{Iter, Stream};

use core::option;
use core::pin::Pin;
use core::task::{Context, Poll};

/// [`once`](fn@once) 函数返回的流类型。
///
/// 内部复用 [`Iter`] 来包装标准库的 `option::IntoIter<T>`：一个 `Some(value)`
/// 转成的迭代器恰好只产出一个元素，因此该流产出一次后即结束。
#[derive(Debug)]
#[must_use = "streams do nothing unless polled"]
pub struct Once<T> {
    iter: Iter<option::IntoIter<T>>,
}

// 状态完全委托给底层 `Iter`（其本身即 `Unpin`），不存在自引用，移动安全，
// 故对任意 `T` 实现 `Unpin`。
impl<I> Unpin for Once<I> {}

/// 创建一个恰好产出一个元素的流。
///
/// 返回的流**立即就绪**：它先产出一次所提供的 `value`（包装为 `Some`），随后
/// 永远返回 `None` 表示结束。这等价于 `stream::iter(Some(value))`。
///
/// # 示例
///
/// ```
/// use tokio_stream::{self as stream, StreamExt};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// // 一是最孤独的数字
/// let mut one = stream::once(1);
///
/// assert_eq!(Some(1), one.next().await);
///
/// // 仅此一个，再无其它
/// assert_eq!(None, one.next().await);
/// # }
/// ```
pub fn once<T>(value: T) -> Once<T> {
    Once {
        iter: crate::iter(Some(value)),
    }
}

impl<T> Stream for Once<T> {
    type Item = T;

    // 直接把 poll 转发给内部的单元素 `Iter`：第一次产出 `Some(value)`，
    // 此后恒为 `None`。
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        Pin::new(&mut self.iter).poll_next(cx)
    }

    // 大小提示同样转发底层 `Iter`：剩余元素要么是 1（尚未产出），要么是 0。
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.iter.size_hint()
    }
}
