use crate::stream_ext::Fuse;
use crate::{Elapsed, Stream};
use tokio::time::Interval;

use core::pin::Pin;
use core::task::{ready, Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// [`timeout_repeating`](super::StreamExt::timeout_repeating) 方法返回的流。
    ///
    /// 与 `Timeout` 类似，但以一个 `Interval`（周期性计时器）代替单次 `Sleep`：
    /// 只要底层流在两个 tick 之间没有产出元素，每个 tick 到来时就产出一次
    /// `Err(Elapsed)`。因此当底层流长时间不产出元素时，可以**反复**收到超时
    /// 错误（而 `Timeout` 在一个时限内只报一次）。
    ///
    /// 一旦底层流产出真实元素，就调用 `interval.reset()` 重置周期计时器，使下一个
    /// 超时窗口从该元素之后重新计时。底层流用 `Fuse` 包裹以防耗尽后被重复 poll。
    #[must_use = "streams do nothing unless polled"]
    #[derive(Debug)]
    pub struct TimeoutRepeating<S> {
        #[pin]
        stream: Fuse<S>,
        // 周期性超时计时器。`Interval` 自身管理下一次 tick 的时刻。
        #[pin]
        interval: Interval,
    }
}

impl<S: Stream> TimeoutRepeating<S> {
    pub(super) fn new(stream: S, interval: Interval) -> Self {
        TimeoutRepeating {
            stream: Fuse::new(stream),
            interval,
        }
    }
}

impl<S: Stream> Stream for TimeoutRepeating<S> {
    type Item = Result<S::Item, Elapsed>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut me = self.project();

        // 优先尝试从底层流取元素。
        match me.stream.poll_next(cx) {
            Poll::Ready(v) => {
                if v.is_some() {
                    // 取到真实元素：重置周期计时器，让下一个超时窗口从此刻重新计时。
                    me.interval.reset();
                }
                // `Some(item)→Ok(item)`；`None`（底层流耗尽）→直接结束。
                return Poll::Ready(v.map(Ok));
            }
            Poll::Pending => {}
        };

        // 底层流暂无元素：等待下一个 tick。`ready!` 在未到 tick 时返回 `Pending`，
        // 到点则产出一次 `Elapsed`；由于是周期计时器，后续若仍无元素会持续报超时。
        ready!(me.interval.poll_tick(cx));
        Poll::Ready(Some(Err(Elapsed::new())))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (lower, _) = self.stream.size_hint();

        // 超时错误可能被插入无限多次，故上界为 None（未知/无上限）。
        (lower, None)
    }
}
