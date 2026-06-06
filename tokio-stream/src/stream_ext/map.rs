use crate::Stream;

use core::fmt;
use core::pin::Pin;
use core::task::{Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// [`map`](super::StreamExt::map) 方法返回的流。
    ///
    /// 对底层流的每个元素施加闭包 `f` 做一对一变换，元素数量与就绪时机都不变，
    /// 只改变 `Item` 类型（`St::Item` → `T`）。
    #[must_use = "streams do nothing unless polled"]
    pub struct Map<St, F> {
        #[pin]
        stream: St,
        f: F,
    }
}

impl<St, F> fmt::Debug for Map<St, F>
where
    St: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Map").field("stream", &self.stream).finish()
    }
}

impl<St, F> Map<St, F> {
    pub(super) fn new(stream: St, f: F) -> Self {
        Map { stream, f }
    }
}

impl<St, F, T> Stream for Map<St, F>
where
    St: Stream,
    F: FnMut(St::Item) -> T,
{
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        // 先借出 `stream` 投影完成 poll，再在 `map`/`map` 闭包里重新 `project()`
        // 借出 `f`：`Poll<Option<_>>` 的双层 `map` 仅在元素就绪（`Some`）时调用 `f`，
        // `Pending` 与 `None` 都原样透传。
        self.as_mut()
            .project()
            .stream
            .poll_next(cx)
            .map(|opt| opt.map(|x| (self.as_mut().project().f)(x)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // 一对一映射不增减元素，长度提示与底层流完全一致。
        self.stream.size_hint()
    }
}
