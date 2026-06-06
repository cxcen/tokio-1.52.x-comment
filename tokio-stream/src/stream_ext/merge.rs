use crate::stream_ext::Fuse;
use crate::Stream;

use core::pin::Pin;
use core::task::{Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// [`merge`](super::StreamExt::merge) 方法返回的流。
    ///
    /// 将两个流交织成一个：任一流就绪就产出其元素，直到两个流都耗尽才结束。
    /// 两个流都用 `Fuse` 包裹，使得其中一个耗尽后另一个仍可继续被安全 poll。
    pub struct Merge<T, U> {
        #[pin]
        a: Fuse<T>,
        #[pin]
        b: Fuse<U>,
        // 公平性标记：为 `true` 时本轮先 poll `a`，否则先 poll `b`。每次
        // `poll_next` 都会翻转它，使两个流轮流获得优先权，避免持续就绪的
        // `a` 长期遮蔽 `b`（反之亦然）造成饿死。
        a_first: bool,
    }
}

impl<T, U> Merge<T, U> {
    pub(super) fn new(a: T, b: U) -> Merge<T, U>
    where
        T: Stream,
        U: Stream,
    {
        Merge {
            a: Fuse::new(a),
            b: Fuse::new(b),
            a_first: true,
        }
    }
}

impl<T, U> Stream for Merge<T, U>
where
    T: Stream,
    U: Stream<Item = T::Item>,
{
    type Item = T::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T::Item>> {
        let me = self.project();
        let a_first = *me.a_first;

        // 翻转标记：下一轮调换两个流的优先顺序，实现公平轮询。
        *me.a_first = !a_first;

        // 按本轮顺序把「先 poll 的流」与「后 poll 的流」传给辅助函数。
        if a_first {
            poll_next(me.a, me.b, cx)
        } else {
            poll_next(me.b, me.a, cx)
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // 合并后总长度为两个流之和：下界相加、上界相加（任一无界则无界）。
        super::merge_size_hints(self.a.size_hint(), self.b.size_hint())
    }
}

// 依次 poll `first`、`second`：
// - 任一流产出 `Some` 立即返回该元素（`first` 优先）；
// - 流返回 `None` 表示已耗尽，记入「是否两者皆已结束」；
// - 流返回 `Pending` 则清除 `done` 标记，表示仍有流未结束。
// 仅当两个流本轮都返回 `None` 时，`done` 保持 `true`，整体才产出 `None` 结束；
// 否则只要有一方 `Pending` 就返回 `Pending`。
fn poll_next<T, U>(
    first: Pin<&mut T>,
    second: Pin<&mut U>,
    cx: &mut Context<'_>,
) -> Poll<Option<T::Item>>
where
    T: Stream,
    U: Stream<Item = T::Item>,
{
    let mut done = true;

    match first.poll_next(cx) {
        Poll::Ready(Some(val)) => return Poll::Ready(Some(val)),
        Poll::Ready(None) => {}
        Poll::Pending => done = false,
    }

    match second.poll_next(cx) {
        Poll::Ready(Some(val)) => return Poll::Ready(Some(val)),
        Poll::Ready(None) => {}
        Poll::Pending => done = false,
    }

    if done {
        // 两个流本轮都返回了 `None`：合并流真正结束。
        Poll::Ready(None)
    } else {
        // 至少有一个流仍是 `Pending`，等待下次唤醒。
        Poll::Pending
    }
}
