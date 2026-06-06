use crate::Stream;

use core::fmt;
use core::pin::Pin;
use core::task::{Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// [`take_while`](super::StreamExt::take_while) 方法返回的流。
    ///
    /// 自流头开始产出满足谓词的元素，一旦遇到首个**不**满足谓词的元素就停止：
    /// 该元素被丢弃，本流就此结束（`done` 置位）。结束后再被 poll 会直接返回
    /// `None`，不会再触碰底层流，避免在终止后误取元素。
    #[must_use = "streams do nothing unless polled"]
    pub struct TakeWhile<St, F> {
        #[pin]
        stream: St,
        predicate: F,
        // 标记本流是否已终止：true 后所有 poll 直接返回 `None`。
        done: bool,
    }
}

impl<St, F> fmt::Debug for TakeWhile<St, F>
where
    St: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TakeWhile")
            .field("stream", &self.stream)
            .field("done", &self.done)
            .finish()
    }
}

impl<St, F> TakeWhile<St, F> {
    pub(super) fn new(stream: St, predicate: F) -> Self {
        Self {
            stream,
            predicate,
            done: false,
        }
    }
}

impl<St, F> Stream for TakeWhile<St, F>
where
    St: Stream,
    F: FnMut(&St::Item) -> bool,
{
    type Item = St::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if !*self.as_mut().project().done {
            self.as_mut().project().stream.poll_next(cx).map(|ready| {
                let ready = ready.and_then(|item| {
                    // 元素不满足谓词：丢弃它并把结果映射为 `None`（表示流结束）。
                    if !(self.as_mut().project().predicate)(&item) {
                        None
                    } else {
                        Some(item)
                    }
                });

                // 无论是底层流耗尽还是谓词判否，结果为 `None` 都意味着本流终止，
                // 置位 `done`，后续 poll 不再拉取底层流。
                if ready.is_none() {
                    *self.as_mut().project().done = true;
                }

                ready
            })
        } else {
            // 已终止：直接返回 `None`。
            Poll::Ready(None)
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.done {
            return (0, Some(0));
        }

        let (_, upper) = self.stream.size_hint();

        // 下界为 0（首个元素就可能不满足谓词），上界沿用底层流上界。
        (0, upper)
    }
}
