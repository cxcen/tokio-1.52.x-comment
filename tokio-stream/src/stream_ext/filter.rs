use crate::Stream;

use core::fmt;
use core::pin::Pin;
use core::task::{ready, Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// [`filter`](super::StreamExt::filter) 方法返回的流。
    ///
    /// 只保留令谓词 `f` 返回 `true` 的元素，其余元素被丢弃。
    /// 谓词接收元素的引用 `&St::Item`，因此被保留的元素会原样向下游传递。
    #[must_use = "streams do nothing unless polled"]
    pub struct Filter<St, F> {
        #[pin]
        stream: St,
        f: F,
    }
}

impl<St, F> fmt::Debug for Filter<St, F>
where
    St: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Filter")
            .field("stream", &self.stream)
            .finish()
    }
}

impl<St, F> Filter<St, F> {
    pub(super) fn new(stream: St, f: F) -> Self {
        Self { stream, f }
    }
}

impl<St, F> Stream for Filter<St, F>
where
    St: Stream,
    F: FnMut(&St::Item) -> bool,
{
    type Item = St::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<St::Item>> {
        // 循环拉取，直到遇到一个满足谓词的元素或底层流耗尽。
        // 每次循环都重新 `project()`：先借出 `stream` 字段完成 poll，
        // 再借出 `f` 字段执行判定，避免同时持有两个可变投影。
        loop {
            match ready!(self.as_mut().project().stream.poll_next(cx)) {
                Some(e) => {
                    if (self.as_mut().project().f)(&e) {
                        return Poll::Ready(Some(e));
                    }
                    // 未通过谓词：丢弃该元素，继续拉取下一个。
                }
                None => return Poll::Ready(None),
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // 下界恒为 0：任意数量的元素都可能被谓词过滤掉。
        // 上界沿用底层流的上界，因为过滤不会凭空增加元素。
        (0, self.stream.size_hint().1) // can't know a lower bound, due to the predicate
    }
}
