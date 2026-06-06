use crate::time::{sleep_until, Duration, Instant, Sleep};
use crate::util::trace;

use std::future::{poll_fn, Future};
use std::panic::Location;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// 创建一个按 `period` 周期产出 tick 的新 [`Interval`]。
///
/// 第一次 tick 会立即完成。默认 [`MissedTickBehavior`] 是
/// [`Burst`](MissedTickBehavior::Burst)，可以通过
/// [`set_missed_tick_behavior`](Interval::set_missed_tick_behavior) 修改。
///
/// [`Interval`] 会无限产出 tick。任何时候丢弃 [`Interval`] 值都会取消该 interval。
///
/// 该函数等价于 [`interval_at(Instant::now(), period)`](interval_at)。
///
/// # Panic 条件
///
/// 如果 `period` 为零，则 panic。
///
/// # 示例
///
/// ```
/// use tokio::time::{self, Duration};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let mut interval = time::interval(Duration::from_millis(10));
///
/// interval.tick().await; // 立即 tick。
/// interval.tick().await; // 10ms 后 tick。
/// interval.tick().await; // 再过 10ms 后 tick。
///
/// // 大约已经过 20ms。
/// # }
/// ```
///
/// 使用 `interval` 每两秒执行一次任务：
///
/// `interval` 和 [`sleep`] 的区别在于，[`Interval`] 会按上一次 tick 的计划时间继续计时。
/// 如果两次 [`.tick().await`] 调用之间已经经过了一段时间，下一次等待可能短于
/// interval 配置的周期。
///
/// 如果下面示例把 tick 换成 [`sleep`]，任务会变成每三秒执行一次，而不是每两秒执行一次。
///
/// ```
/// use tokio::time;
///
/// async fn task_that_takes_a_second() {
///     println!("hello");
///     time::sleep(time::Duration::from_secs(1)).await
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let mut interval = time::interval(time::Duration::from_secs(2));
/// for _i in 0..5 {
///     interval.tick().await;
///     task_that_takes_a_second().await;
/// }
/// # }
/// ```
///
/// [`sleep`]: crate::time::sleep()
/// [`.tick().await`]: Interval::tick
#[track_caller]
pub fn interval(period: Duration) -> Interval {
    assert!(period > Duration::new(0, 0), "`period` must be non-zero.");
    internal_interval_at(Instant::now(), period, trace::caller_location())
}

/// 创建一个按 `period` 周期产出 tick 的新 [`Interval`]，第一次 tick 在 `start` 完成。
///
/// 默认 [`MissedTickBehavior`] 是 [`Burst`](MissedTickBehavior::Burst)，可以通过
/// [`set_missed_tick_behavior`](Interval::set_missed_tick_behavior) 修改。
///
/// [`Interval`] 会无限产出 tick。任何时候丢弃 [`Interval`] 值都会取消该 interval。
///
/// # Panic 条件
///
/// 如果 `period` 为零，则 panic。
///
/// # 示例
///
/// ```
/// use tokio::time::{interval_at, Duration, Instant};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let start = Instant::now() + Duration::from_millis(50);
/// let mut interval = interval_at(start, Duration::from_millis(10));
///
/// interval.tick().await; // 50ms 后 tick。
/// interval.tick().await; // 10ms 后 tick。
/// interval.tick().await; // 再过 10ms 后 tick。
///
/// // 大约已经过 70ms。
/// # }
/// ```
#[track_caller]
pub fn interval_at(start: Instant, period: Duration) -> Interval {
    assert!(period > Duration::new(0, 0), "`period` must be non-zero.");
    internal_interval_at(start, period, trace::caller_location())
}

#[cfg_attr(not(all(tokio_unstable, feature = "tracing")), allow(unused_variables))]
fn internal_interval_at(
    start: Instant,
    period: Duration,
    location: Option<&'static Location<'static>>,
) -> Interval {
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    let resource_span = {
        let location = location.expect("should have location if tracing");

        tracing::trace_span!(
            parent: None,
            "runtime.resource",
            concrete_type = "Interval",
            kind = "timer",
            loc.file = location.file(),
            loc.line = location.line(),
            loc.col = location.column(),
        )
    };

    #[cfg(all(tokio_unstable, feature = "tracing"))]
    let delay = resource_span.in_scope(|| Box::pin(sleep_until(start)));

    #[cfg(not(all(tokio_unstable, feature = "tracing")))]
    let delay = Box::pin(sleep_until(start));

    Interval {
        delay,
        period,
        missed_tick_behavior: MissedTickBehavior::default(),
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        resource_span,
    }
}

/// 定义 [`Interval`] 错过 tick 时的行为。
///
/// 有时 [`Interval`] 可能错过原本应触发的 tick。例如：
///
/// ```
/// use tokio::time::{self, Duration};
/// # async fn task_that_takes_one_to_three_millis() {}
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// // 每 2 毫秒 tick 一次。
/// let mut interval = time::interval(Duration::from_millis(2));
/// for _ in 0..5 {
///     interval.tick().await;
///     // 如果这里耗时超过 2 毫秒，就会延迟某个 tick。
///     task_that_takes_one_to_three_millis().await;
/// }
/// # }
/// ```
///
/// 一般来说，如果两次调用 [`Interval::tick()`] 之间经过太长时间，就会错过 tick。
///
/// 默认情况下，错过 tick 后，[`Interval`] 会尽可能快地产出 tick，直到追上原本的时间进度。
/// `MissedTickBehavior` 可以为 [`Interval`] 指定不同策略；每个变体代表一种策略。
///
/// 注意：executor 无法保证 timer 的绝对精度，因此只有延迟超过 `5ms` 时才会应用这些策略。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissedTickBehavior {
    /// 尽可能快地 tick，直到追上原本进度。
    ///
    /// 使用该策略时，[`Interval`] 会按“未延迟时本应采用的计划”继续调度 tick。
    /// 结果是它会尽可能快地产出 tick，直到追上本应到达的时间进度。与 [`Delay`] 和
    /// [`Skip`] 不同，`Burst` 模式下 [`tick`](Interval::tick) 产出的 [`Instant`] 与
    /// 未错过 tick 时相同。与 [`Skip`] 一样、与 [`Delay`] 不同，后续 tick 间隔可能被缩短。
    ///
    /// 时间线大致如下：
    /// ```text
    /// 预期 tick: |     1     |     2     |     3     |     4     |     5     |     6     |
    /// 实际 tick: | work -----|          delay          | work | work | work -| work -----|
    /// ```
    ///
    /// 代码示例：
    ///
    /// ```
    /// use tokio::time::{interval, Duration};
    /// # async fn task_that_takes_200_millis() {}
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut interval = interval(Duration::from_millis(50));
    ///
    /// // 创建后的第一个 tick 会立即完成。
    /// interval.tick().await;
    ///
    /// task_that_takes_200_millis().await;
    /// // `Interval` 已经错过 tick。
    ///
    /// // 因为已经超过 timeout，这会立即完成。
    /// interval.tick().await;
    ///
    /// // 因为现在已经超过 `interval` 启动后 100ms，这也会立即完成。
    /// interval.tick().await;
    ///
    /// // 也会立即完成，因为它本应在 `interval` 启动后 150ms 完成。
    /// interval.tick().await;
    ///
    /// // 立即完成。
    /// interval.tick().await;
    ///
    /// // 因为已经追到 `interval` 启动后 200ms，这次会在 50ms 后完成。
    /// interval.tick().await;
    /// # }
    /// ```
    ///
    /// 这是通过 [`interval`] 和 [`interval_at`] 创建 [`Interval`] 时的默认行为。
    ///
    /// [`Delay`]: MissedTickBehavior::Delay
    /// [`Skip`]: MissedTickBehavior::Skip
    Burst,

    /// 从调用 [`tick`] 的时间开始，按 `period` 的倍数继续 tick，而不是从 `start` 起算。
    ///
    /// 使用该策略且 [`Interval`] 已经错过 tick 时，后续 tick 不再按 `start`
    /// 之后的 `period` 倍数触发，而是从当前 [`tick`] 调用点开始按固定 `period`
    /// 继续调度。与 [`Burst`] 和 [`Skip`] 不同，tick 间隔不会被缩短，并且后续 tick
    /// 不再保证落在相对 `start` 的 `period` 倍数上。
    ///
    /// 时间线大致如下：
    /// ```text
    /// 预期 tick: |     1     |     2     |     3     |     4     |     5     |     6     |
    /// 实际 tick: | work -----|          delay          | work -----| work -----| work -----|
    /// ```
    ///
    /// 代码示例：
    ///
    /// ```
    /// use tokio::time::{interval, Duration, MissedTickBehavior};
    /// # async fn task_that_takes_more_than_50_millis() {}
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut interval = interval(Duration::from_millis(50));
    /// interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ///
    /// task_that_takes_more_than_50_millis().await;
    /// // `Interval` 已经错过 tick。
    ///
    /// // 因为已经超过 timeout，这会立即完成。
    /// interval.tick().await;
    ///
    /// // 但这一次不会像 `Burst` 或 `Skip` 那样也立即完成，而是会在上一次
    /// // `tick` 调用后的 50ms 后完成。也就是说，`tick` 发现错过 tick 后，
    /// // 会从“发现错过”的那一刻开始重新排定下一个 `period`。
    /// interval.tick().await;
    /// # }
    /// ```
    ///
    /// [`Burst`]: MissedTickBehavior::Burst
    /// [`Skip`]: MissedTickBehavior::Skip
    /// [`tick`]: Interval::tick
    Delay,

    /// 跳过错过的 tick，并在相对 `start` 的下一个 `period` 倍数处继续 tick。
    ///
    /// 使用该策略时，[`Interval`] 会把下一次 tick 排到相对 `start` 的最近下一个
    /// `period` 倍数上。与 [`Burst`] 一样，所有 tick 都保持在相对 `start` 的
    /// `period` 倍数上；但与 [`Burst`] 不同，相邻两次 tick 不一定只差一个 `period`。
    /// 与 [`Delay`] 一样，错过后的 tick 不再等同于未错过 tick 时的序列；但与
    /// [`Delay`] 不同、与 [`Burst`] 一样，tick 间隔可能被缩短到小于一个 `period`。
    ///
    /// 时间线大致如下：
    /// ```text
    /// 预期 tick: |     1     |     2     |     3     |     4     |     5     |     6     |
    /// 实际 tick: | work -----|          delay          | work ---| work -----| work -----|
    /// ```
    ///
    /// 代码示例：
    ///
    /// ```
    /// use tokio::time::{interval, Duration, MissedTickBehavior};
    /// # async fn task_that_takes_75_millis() {}
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut interval = interval(Duration::from_millis(50));
    /// interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    ///
    /// task_that_takes_75_millis().await;
    /// // `Interval` 已经错过 tick。
    ///
    /// // 因为已经超过 timeout，这会立即完成。
    /// interval.tick().await;
    ///
    /// // 这一次会在 25ms 后完成，也就是 `interval` 启动后 100ms。
    /// // 这是上一次 `tick` 调用之后，距离 `interval` 起点最近的 `period` 倍数。
    /// interval.tick().await;
    /// # }
    /// ```
    ///
    /// [`Burst`]: MissedTickBehavior::Burst
    /// [`Delay`]: MissedTickBehavior::Delay
    Skip,
}

impl MissedTickBehavior {
    /// 错过 tick 时，计算下一次 tick 应该发生的时间点。
    fn next_timeout(&self, timeout: Instant, now: Instant, period: Duration) -> Instant {
        match self {
            Self::Burst => timeout + period,
            Self::Delay => now + period,
            Self::Skip => {
                now + period
                    - Duration::from_nanos(
                        ((now - timeout).as_nanos() % period.as_nanos())
                            .try_into()
                            // 这个转换在实践中几乎不会失败。要失败，`period` 必须比
                            // `now - timeout` 更长，并且二者都必须长于 584 年。
                            //
                            // 如果真的失败，也没有合适方式把错误传给用户，因此直接 panic。
                            .expect(
                                "too much time has elapsed since the interval was supposed to tick",
                            ),
                    )
            }
        }
    }
}

impl Default for MissedTickBehavior {
    /// 返回 [`MissedTickBehavior::Burst`]。
    ///
    /// 多数使用场景更符合 [`Burst`] 策略。为了保持向后兼容，默认策略也必须是
    /// [`Burst`]。因此 [`MissedTickBehavior`] 默认使用 [`MissedTickBehavior::Burst`]。
    /// 更多细节见 [`Burst`]。
    ///
    /// [`Burst`]: MissedTickBehavior::Burst
    fn default() -> Self {
        Self::Burst
    }
}

/// [`interval`] 和 [`interval_at`] 返回的 interval 类型。
///
/// 该类型允许调用方等待一系列按固定时长间隔排列的时间点。与在循环中调用 [`sleep`]
/// 不同，`Interval` 会把两次等待之间执行其它工作的耗时也计入周期。
///
/// 可以通过 [`IntervalStream`] 将 `Interval` 转换为 `Stream`。
///
/// [`IntervalStream`]: https://docs.rs/tokio-stream/latest/tokio_stream/wrappers/struct.IntervalStream.html
/// [`sleep`]: crate::time::sleep()
#[derive(Debug)]
pub struct Interval {
    /// 下一次 `Interval` 产出 tick 时完成的 future。
    delay: Pin<Box<Sleep>>,

    /// `Interval` 两次产出之间的目标周期。
    period: Duration,

    /// 错过 tick 时采用的补偿策略。
    missed_tick_behavior: MissedTickBehavior,

    #[cfg(all(tokio_unstable, feature = "tracing"))]
    resource_span: tracing::Span,
}

impl Interval {
    /// 在 interval 的下一个时间点到达时完成。
    ///
    /// # 取消安全性
    ///
    /// 该方法是取消安全的。如果 `tick` 作为 `tokio::select!` 的某个分支参与竞争，而其它
    /// 分支先完成，则不会消费这一次 tick。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::time;
    ///
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut interval = time::interval(Duration::from_millis(10));
    ///
    /// interval.tick().await;
    /// // 大约经过 0ms。第一次 tick 立即完成。
    /// interval.tick().await;
    /// interval.tick().await;
    ///
    /// // 大约已经过 20ms。
    /// # }
    /// ```
    pub async fn tick(&mut self) -> Instant {
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let resource_span = self.resource_span.clone();
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let instant = trace::async_op(
            || poll_fn(|cx| self.poll_tick(cx)),
            resource_span,
            "Interval::tick",
            "poll_tick",
            false,
        );
        #[cfg(not(all(tokio_unstable, feature = "tracing")))]
        let instant = poll_fn(|cx| self.poll_tick(cx));

        instant.await
    }

    /// 轮询 interval 的下一个时间点是否已经到达。
    ///
    /// # 返回值
    ///
    /// - 如果下一个时间点尚未到达，返回 `Poll::Pending`。
    /// - 如果下一个时间点已经到达，返回 `Poll::Ready(instant)`。
    ///
    /// 返回 `Poll::Pending` 时，当前任务会被安排在该时间点到达后唤醒。注意，多次调用
    /// `poll_tick` 时，只有最近一次调用传入的 [`Context`] 里的
    /// [`Waker`](std::task::Waker) 会被保存用于唤醒。
    pub fn poll_tick(&mut self, cx: &mut Context<'_>) -> Poll<Instant> {
        // 先等待内部 `Sleep` 完成。
        ready!(Pin::new(&mut self.delay).poll(cx));

        // 取出本次原计划 tick 的时间点。
        let timeout = self.delay.deadline();

        let now = Instant::now();

        // 如果没有错过 tick，也就是当前调用仍早于下一次 tick 的计划时间，
        // 那就按 `timeout + period` 正常排定下一个 tick。
        //
        // 如果某次 tick 之间耗时过长，当前时间已经落后于计划，则按用户配置的
        // `MissedTickBehavior` 计算下一次 tick。
        let next = if now > timeout + Duration::from_millis(5) {
            self.missed_tick_behavior
                .next_timeout(timeout, now, self.period)
        } else {
            timeout
                .checked_add(self.period)
                .unwrap_or_else(Instant::far_future)
        };

        // 走到这里说明内部 delay 已经返回 `Poll::Ready`。
        // 重置 delay，但暂不重新注册；下一次 `poll_tick` 调用会负责注册。
        self.delay.as_mut().reset_without_reregister(next);

        // 返回本次原计划 tick 的时间点。
        Poll::Ready(timeout)
    }

    /// 将 interval 重置为在当前时间一个周期后完成下一次 tick。
    ///
    /// 该方法会忽略 [`MissedTickBehavior`] 策略。
    ///
    /// 这等价于调用 `reset_at(Instant::now() + period)`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::time;
    ///
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut interval = time::interval(Duration::from_millis(100));
    ///
    /// interval.tick().await;
    ///
    /// time::sleep(Duration::from_millis(50)).await;
    /// interval.reset();
    ///
    /// interval.tick().await;
    /// interval.tick().await;
    ///
    /// // 大约已经过 250ms。
    /// # }
    /// ```
    pub fn reset(&mut self) {
        self.delay.as_mut().reset(Instant::now() + self.period);
    }

    /// 将 interval 重置为立即完成下一次 tick。
    ///
    /// 该方法会忽略 [`MissedTickBehavior`] 策略。
    ///
    /// 这等价于调用 `reset_at(Instant::now())`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::time;
    ///
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut interval = time::interval(Duration::from_millis(100));
    ///
    /// interval.tick().await;
    ///
    /// time::sleep(Duration::from_millis(50)).await;
    /// interval.reset_immediately();
    ///
    /// interval.tick().await;
    /// interval.tick().await;
    ///
    /// // 大约已经过 150ms。
    /// # }
    /// ```
    pub fn reset_immediately(&mut self) {
        self.delay.as_mut().reset(Instant::now());
    }

    /// 将 interval 重置为在指定 [`std::time::Duration`] 后完成下一次 tick。
    ///
    /// 该方法会忽略 [`MissedTickBehavior`] 策略。
    ///
    /// 这等价于调用 `reset_at(Instant::now() + after)`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::time;
    ///
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut interval = time::interval(Duration::from_millis(100));
    /// interval.tick().await;
    ///
    /// time::sleep(Duration::from_millis(50)).await;
    ///
    /// let after = Duration::from_millis(20);
    /// interval.reset_after(after);
    ///
    /// interval.tick().await;
    /// interval.tick().await;
    ///
    /// // 大约已经过 170ms。
    /// # }
    /// ```
    pub fn reset_after(&mut self, after: Duration) {
        self.delay.as_mut().reset(Instant::now() + after);
    }

    /// 将 interval 重置为在指定 [`crate::time::Instant`] deadline 完成下一次 tick。
    ///
    /// 如果该时间点在过去，会使用 [`MissedTickBehavior`] 策略追赶。如果该时间点在未来，
    /// 下一次 tick 会在给定时间点完成，即使这意味着等待时间长于当前 [`Interval`] 的周期。
    /// 调用本方法前已经错过的 tick 会被丢弃。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::time::{self, Instant};
    ///
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut interval = time::interval(Duration::from_millis(100));
    /// interval.tick().await;
    ///
    /// time::sleep(Duration::from_millis(50)).await;
    ///
    /// let deadline = Instant::now() + Duration::from_millis(30);
    /// interval.reset_at(deadline);
    ///
    /// interval.tick().await;
    /// interval.tick().await;
    ///
    /// // 大约已经过 180ms。
    /// # }
    /// ```
    pub fn reset_at(&mut self, deadline: Instant) {
        self.delay.as_mut().reset(deadline);
    }

    /// 返回当前使用的 [`MissedTickBehavior`] 策略。
    pub fn missed_tick_behavior(&self) -> MissedTickBehavior {
        self.missed_tick_behavior
    }

    /// 设置要使用的 [`MissedTickBehavior`] 策略。
    pub fn set_missed_tick_behavior(&mut self, behavior: MissedTickBehavior) {
        self.missed_tick_behavior = behavior;
    }

    /// 返回 interval 的周期。
    pub fn period(&self) -> Duration {
        self.period
    }
}
