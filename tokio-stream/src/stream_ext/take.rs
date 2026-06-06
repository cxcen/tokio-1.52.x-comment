use crate::Stream;

use core::cmp;
use core::fmt;
use core::pin::Pin;
use core::task::{Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// [`take`](super::StreamExt::take) 方法返回的流。
    ///
    /// 最多产出底层流的前 `remaining` 个元素，达到上限后即结束（返回 `None`）
    /// 且不再 poll 底层流。若底层流提前耗尽，本流也随之结束。
    #[must_use = "streams do nothing unless polled"]
    pub struct Take<St> {
        #[pin]
        stream: St,
        remaining: usize,
    }
}

impl<St> fmt::Debug for Take<St>
where
    St: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Take")
            .field("stream", &self.stream)
            .finish()
    }
}

impl<St> Take<St> {
    pub(super) fn new(stream: St, remaining: usize) -> Self {
        Self { stream, remaining }
    }
}

impl<St> Stream for Take<St>
where
    St: Stream,
{
    type Item = St::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if *self.as_mut().project().remaining > 0 {
            self.as_mut().project().stream.poll_next(cx).map(|ready| {
                match &ready {
                    // 成功取到一个元素：剩余配额减一。
                    Some(_) => {
                        *self.as_mut().project().remaining -= 1;
                    }
                    // 底层流提前耗尽：把配额清零，使后续 poll 直接返回 `None`。
                    None => {
                        *self.as_mut().project().remaining = 0;
                    }
                }
                ready
            })
        } else {
            // 配额已用尽：直接结束，不再触碰底层流。
            Poll::Ready(None)
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.remaining == 0 {
            return (0, Some(0));
        }

        let (lower, upper) = self.stream.size_hint();

        // 实际产出数不会超过 `remaining`：下界取二者较小值。
        let lower = cmp::min(lower, self.remaining);

        // 上界同样以 `remaining` 封顶；底层流上界更小则取它。
        let upper = match upper {
            Some(x) if x < self.remaining => Some(x),
            _ => Some(self.remaining),
        };

        (lower, upper)
    }
}
