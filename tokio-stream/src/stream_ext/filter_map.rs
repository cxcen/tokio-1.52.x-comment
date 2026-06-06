use crate::Stream;

use core::fmt;
use core::pin::Pin;
use core::task::{ready, Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// [`filter_map`](super::StreamExt::filter_map) 方法返回的流。
    ///
    /// 把「过滤」与「映射」合二为一：闭包 `f` 接收元素的所有权并返回
    /// `Option<T>`，返回 `Some(v)` 时产出映射后的值 `v`，返回 `None` 时丢弃。
    #[must_use = "streams do nothing unless polled"]
    pub struct FilterMap<St, F> {
        #[pin]
        stream: St,
        f: F,
    }
}

impl<St, F> fmt::Debug for FilterMap<St, F>
where
    St: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FilterMap")
            .field("stream", &self.stream)
            .finish()
    }
}

impl<St, F> FilterMap<St, F> {
    pub(super) fn new(stream: St, f: F) -> Self {
        Self { stream, f }
    }
}

impl<St, F, T> Stream for FilterMap<St, F>
where
    St: Stream,
    F: FnMut(St::Item) -> Option<T>,
{
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        // 循环拉取，直到 `f` 产出一个 `Some` 或底层流耗尽。
        // 每次循环重新 `project()`，分别借出 `stream` 与 `f` 字段。
        loop {
            match ready!(self.as_mut().project().stream.poll_next(cx)) {
                Some(e) => {
                    if let Some(e) = (self.as_mut().project().f)(e) {
                        return Poll::Ready(Some(e));
                    }
                    // `f` 返回 `None`：丢弃该元素，继续拉取下一个。
                }
                None => return Poll::Ready(None),
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // 下界恒为 0：每个元素都可能被 `f` 映射成 `None` 而丢弃。
        // 上界沿用底层流上界，因为映射不会增加元素数量。
        (0, self.stream.size_hint().1) // can't know a lower bound, due to the predicate
    }
}
