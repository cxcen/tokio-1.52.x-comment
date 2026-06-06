use crate::Stream;
use futures_core::stream::FusedStream;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::time::{Instant, Interval};

/// 将 [`Interval`] 适配为 [`Stream`] 的包装器。
///
/// `Interval` 是周期性定时器，每隔固定时长「滴答」一次。`IntervalStream` 把它的
/// `tick().await` 封装成 `Stream`，每次产出的 `Item` 是该次滴答对应的截止时刻
/// [`Instant`]（而非真正被唤醒的时刻）。
///
/// # 取值语义
///
/// - 流**永不结束**：`poll_next` 永远返回 `Some`，因此实现了 [`FusedStream`] 且
///   `is_terminated` 恒为 `false`，`size_hint` 也报告下界 `usize::MAX`。
/// - 错过的滴答（missed tick）：若某次轮询比预定时刻晚了很多（例如任务被阻塞），
///   后续如何补偿由底层 `Interval` 的 [`MissedTickBehavior`] 决定（默认 `Burst`，
///   会连续快速补齐落下的滴答）。`IntervalStream` 本身不改变这一行为，只是转发
///   `poll_tick` 的结果。
///
/// [`MissedTickBehavior`]: enum@tokio::time::MissedTickBehavior
///
/// # Example
///
/// ```
/// use tokio::time::{Duration, Instant, interval};
/// use tokio_stream::wrappers::IntervalStream;
/// use tokio_stream::StreamExt;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let start = Instant::now();
/// let interval = interval(Duration::from_millis(10));
/// let mut stream = IntervalStream::new(interval);
/// for _ in 0..3 {
///     if let Some(instant) = stream.next().await {
///         println!("elapsed: {:.1?}", instant.duration_since(start));
///     }
/// }
/// # }
/// ```
///
/// [`Interval`]: struct@tokio::time::Interval
/// [`Stream`]: trait@crate::Stream
#[derive(Debug)]
#[cfg_attr(docsrs, doc(cfg(feature = "time")))]
pub struct IntervalStream {
    inner: Interval,
}

impl IntervalStream {
    /// 创建一个 `IntervalStream`。
    pub fn new(interval: Interval) -> Self {
        Self { inner: interval }
    }

    /// 取回内部的 `Interval`。
    pub fn into_inner(self) -> Interval {
        self.inner
    }
}

impl Stream for IntervalStream {
    type Item = Instant;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Instant>> {
        self.inner.poll_tick(cx).map(Some)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (usize::MAX, None)
    }
}

impl FusedStream for IntervalStream {
    fn is_terminated(&self) -> bool {
        false
    }
}

impl AsRef<Interval> for IntervalStream {
    fn as_ref(&self) -> &Interval {
        &self.inner
    }
}

impl AsMut<Interval> for IntervalStream {
    fn as_mut(&mut self) -> &mut Interval {
        &mut self.inner
    }
}
