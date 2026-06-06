use crate::stream_ext::Fuse;
use crate::Stream;
use tokio::time::{Instant, Sleep};

use core::future::Future;
use core::pin::Pin;
use core::task::{ready, Context, Poll};
use pin_project_lite::pin_project;
use std::fmt;
use std::time::Duration;

pin_project! {
    /// [`timeout`](super::StreamExt::timeout) 方法返回的流。
    ///
    /// 为底层流的每个元素设置一个最长等待时限 `duration`：
    /// - 在时限内取到元素，就产出 `Ok(item)`，并把 `deadline` 重置为下一个时限；
    /// - 若在时限内底层流一直 `Pending`，到期后产出一次 `Err(Elapsed)`，随后继续
    ///   等待底层流（不会因超时而结束）。
    ///
    /// 底层流用 `Fuse` 包裹，避免其耗尽后被再次 poll。
    #[must_use = "streams do nothing unless polled"]
    #[derive(Debug)]
    pub struct Timeout<S> {
        #[pin]
        stream: Fuse<S>,
        // 当前元素的超时计时器（`Sleep` 为 `!Unpin`，需 `#[pin]`）。
        #[pin]
        deadline: Sleep,
        duration: Duration,
        // 是否还应针对当前时限 poll `deadline`。产出一次 `Elapsed` 后置为 false，
        // 防止在同一个时限内重复报告超时；取到新元素时重新置为 true。
        poll_deadline: bool,
    }
}

/// `Timeout` 与 `TimeoutRepeating` 返回的错误。
#[derive(Debug, PartialEq, Eq)]
pub struct Elapsed(());

impl<S: Stream> Timeout<S> {
    pub(super) fn new(stream: S, duration: Duration) -> Self {
        // 初始时限设为「现在 + duration」。
        let next = Instant::now() + duration;
        let deadline = tokio::time::sleep_until(next);

        Timeout {
            stream: Fuse::new(stream),
            deadline,
            duration,
            poll_deadline: true,
        }
    }
}

impl<S: Stream> Stream for Timeout<S> {
    type Item = Result<S::Item, Elapsed>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let me = self.project();

        // 优先尝试从底层流取元素。
        match me.stream.poll_next(cx) {
            Poll::Ready(v) => {
                if v.is_some() {
                    // 取到真实元素：把时限重置为新的「现在 + duration」，
                    // 并允许针对新时限再次 poll `deadline`。
                    let next = Instant::now() + *me.duration;
                    me.deadline.reset(next);
                    *me.poll_deadline = true;
                }
                // `Some(item)→Ok(item)`；`None`（底层流耗尽）→直接结束。
                return Poll::Ready(v.map(Ok));
            }
            Poll::Pending => {}
        };

        // 底层流暂无元素：检查当前时限是否到期。
        if *me.poll_deadline {
            // `ready!`：未到期返回 `Pending`；到期则产出一次 `Elapsed`，
            // 并清除 `poll_deadline`，避免在同一时限内重复报超时。
            ready!(me.deadline.poll(cx));
            *me.poll_deadline = false;
            return Poll::Ready(Some(Err(Elapsed::new())));
        }

        // 已就该时限报过超时，继续等待底层流产出下一个元素。
        Poll::Pending
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (lower, upper) = self.stream.size_hint();

        // 超时流可能在底层流每个元素的前后各插入一次错误，但相邻两个真实元素
        // 之间至多插入一次错误。因此上界按 2x+1 计算。

        // 用一个辅助函数以便使用 `?` 运算符。
        fn twice_plus_one(value: Option<usize>) -> Option<usize> {
            value?.checked_mul(2)?.checked_add(1)
        }

        (lower, twice_plus_one(upper))
    }
}

// ===== impl Elapsed =====

impl Elapsed {
    pub(crate) fn new() -> Self {
        Elapsed(())
    }
}

impl fmt::Display for Elapsed {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        "deadline has elapsed".fmt(fmt)
    }
}

impl std::error::Error for Elapsed {}

// 允许把超时错误转换为 `io::Error`，归类为 `TimedOut`，方便接入以 `io::Error`
// 为统一错误类型的代码路径。
impl From<Elapsed> for std::io::Error {
    fn from(_err: Elapsed) -> std::io::Error {
        std::io::ErrorKind::TimedOut.into()
    }
}
