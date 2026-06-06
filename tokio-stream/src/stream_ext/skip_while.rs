use crate::Stream;

use core::fmt;
use core::pin::Pin;
use core::task::{ready, Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// [`skip_while`](super::StreamExt::skip_while) 方法返回的流。
    ///
    /// 从头开始丢弃所有满足谓词的元素，直到遇到首个**不**满足谓词的元素：
    /// 该元素及其之后的全部元素都原样产出，谓词不再生效。
    #[must_use = "streams do nothing unless polled"]
    pub struct SkipWhile<St, F> {
        #[pin]
        stream: St,
        // 谓词存在 `Option` 中：`Some` 表示仍处于「跳过」阶段；一旦遇到首个
        // 不满足谓词的元素就把它置为 `None`，标志跳过阶段结束、此后直通转发。
        predicate: Option<F>,
    }
}

impl<St, F> fmt::Debug for SkipWhile<St, F>
where
    St: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SkipWhile")
            .field("stream", &self.stream)
            .finish()
    }
}

impl<St, F> SkipWhile<St, F> {
    pub(super) fn new(stream: St, predicate: F) -> Self {
        Self {
            stream,
            predicate: Some(predicate),
        }
    }
}

impl<St, F> Stream for SkipWhile<St, F>
where
    St: Stream,
    F: FnMut(&St::Item) -> bool,
{
    type Item = St::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        if let Some(predicate) = this.predicate {
            // 仍在跳过阶段：循环拉取，丢弃所有满足谓词的元素。
            loop {
                match ready!(this.stream.as_mut().poll_next(cx)) {
                    Some(item) => {
                        if !(predicate)(&item) {
                            // 首个不满足谓词的元素：清除谓词结束跳过阶段，
                            // 并产出这个元素（它不应被丢弃）。
                            *this.predicate = None;
                            return Poll::Ready(Some(item));
                        }
                    }
                    None => return Poll::Ready(None),
                }
            }
        } else {
            // 跳过阶段已结束：直接透传底层流。
            this.stream.poll_next(cx)
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (lower, upper) = self.stream.size_hint();

        if self.predicate.is_some() {
            // 仍可能跳过任意数量的元素，故下界保守地取 0。
            return (0, upper);
        }

        // 跳过阶段已结束，长度提示与底层流一致。
        (lower, upper)
    }
}
