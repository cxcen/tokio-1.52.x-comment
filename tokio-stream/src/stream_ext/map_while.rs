use crate::Stream;

use core::fmt;
use core::pin::Pin;
use core::task::{Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// [`map_while`](super::StreamExt::map_while) 方法返回的流。
    ///
    /// 对每个元素调用 `f` 得到 `Option<T>`：返回 `Some(v)` 时产出 `v`；一旦
    /// `f` 返回 `None`，本流即视为结束并产出 `None`。注意：当前实现并未把
    /// 「结束」状态记忆下来（不像 `take_while` 有 `done` 标记），是否在终止后
    /// 重新拉取底层流，取决于底层流自身的契约。
    #[must_use = "streams do nothing unless polled"]
    pub struct MapWhile<St, F> {
        #[pin]
        stream: St,
        f: F,
    }
}

impl<St, F> fmt::Debug for MapWhile<St, F>
where
    St: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MapWhile")
            .field("stream", &self.stream)
            .finish()
    }
}

impl<St, F> MapWhile<St, F> {
    pub(super) fn new(stream: St, f: F) -> Self {
        MapWhile { stream, f }
    }
}

impl<St, F, T> Stream for MapWhile<St, F>
where
    St: Stream,
    F: FnMut(St::Item) -> Option<T>,
{
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let me = self.project();
        let f = me.f;
        // `and_then` 把底层流的 `Some(item)` 喂给 `f`：`f` 返回 `Some` 则产出，
        // 返回 `None` 则向下游表现为流结束。`Pending` 由 `Poll::map` 透传。
        me.stream.poll_next(cx).map(|opt| opt.and_then(f))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // 下界为 0（首个元素就可能令 `f` 返回 `None`），上界沿用底层流上界。
        let (_, upper) = self.stream.size_hint();
        (0, upper)
    }
}
