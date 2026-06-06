//! 通过在相邻元素之间强制插入延迟来「限速」一个流。

use crate::Stream;
use tokio::time::{Duration, Instant, Sleep};

use std::future::Future;
use std::pin::Pin;
use std::task::{self, ready, Poll};

use pin_project_lite::pin_project;

pub(super) fn throttle<T>(duration: Duration, stream: T) -> Throttle<T>
where
    T: Stream,
{
    Throttle {
        // 初始 `delay` 设为「现在 + duration」并把 `has_delayed` 置为 true，
        // 表示首个元素无需额外等待即可立即产出（首元素不被限速）。
        delay: tokio::time::sleep_until(Instant::now() + duration),
        duration,
        has_delayed: true,
        stream,
    }
}

pin_project! {
    /// [`throttle`](throttle) 函数返回的流。本对象是 `!Unpin` 的；若需要它实现
    /// `Unpin`，可以这样把它固定下来：`Box::pin(your_throttle)`。
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    pub struct Throttle<T> {
        // 节流计时器（`Sleep` 为 `!Unpin`，故需 `#[pin]`）。
        #[pin]
        delay: Sleep,
        duration: Duration,

        // 当 `delay` 已就绪、但 `stream` 尚未产出新元素时置为 true。
        // 它把「等待延迟」与「等待上游元素」两个阶段解耦，避免在已等满延迟后
        // 又重置计时器导致额外等待。
        has_delayed: bool,

        // 被限速的底层流。
        #[pin]
        stream: T,
    }
}

impl<T> Throttle<T> {
    /// 获取该组合器正在拉取的底层流的不可变引用。
    pub fn get_ref(&self) -> &T {
        &self.stream
    }

    /// 获取该组合器正在拉取的底层流的可变引用。
    ///
    /// 注意：需谨慎操作，避免扰乱底层流的状态，否则可能干扰本组合器的工作。
    pub fn get_mut(&mut self) -> &mut T {
        &mut self.stream
    }

    /// 消费此组合器，返回底层流。
    ///
    /// 注意：这会丢弃本组合器的中间状态（如尚未走完的延迟），调用时应留意
    /// 避免丢失资源。
    pub fn into_inner(self) -> T {
        self.stream
    }
}

impl<T: Stream> Stream for Throttle<T> {
    type Item = T::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<Option<Self::Item>> {
        let mut me = self.project();
        let dur = *me.duration;

        // 第一阶段：若上一个元素之后尚未走完延迟（`has_delayed == false`），
        // 且节流时长非零，则先把 `delay` 计时器驱动到就绪。`ready!` 在未到期时
        // 返回 `Pending`。到期后置 `has_delayed = true`，进入取元素阶段。
        if !*me.has_delayed && !is_zero(dur) {
            ready!(me.delay.as_mut().poll(cx));
            *me.has_delayed = true;
        }

        // 第二阶段：延迟已满足，从底层流取下一个元素。
        let value = ready!(me.stream.poll_next(cx));

        if value.is_some() {
            // 成功取到元素：重置计时器到「现在 + duration」，并清除 `has_delayed`，
            // 这样下一次 poll 必须重新等满 `duration` 才能产出后续元素，从而在
            // 相邻元素之间强制最小间隔。零时长则跳过限速。
            if !is_zero(dur) {
                me.delay.reset(Instant::now() + dur);
            }

            *me.has_delayed = false;
        }

        Poll::Ready(value)
    }
}

fn is_zero(dur: Duration) -> bool {
    dur == Duration::from_millis(0)
}
