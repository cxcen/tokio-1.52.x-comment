use crate::runtime::Timer;
use crate::time::{error::Error, Duration, Instant};
use crate::util::trace;

use pin_project_lite::pin_project;
use std::future::Future;
use std::panic::Location;
use std::pin::Pin;
use std::task::{self, ready, Poll};

/// 等待直到 `deadline` 到达。
///
/// 等待该 sleep future 完成期间不会执行额外工作。`Sleep` 以毫秒粒度工作，不适合需要
/// 高精度 timer 的任务。
///
/// 如果需要按固定计划定期执行某项工作，参见 [`interval`]。
///
/// # 取消
///
/// 取消 sleep 实例只需要丢弃返回的 future，不需要额外清理。
///
/// # 示例
///
/// 等待 `100ms` 后打印消息：
///
/// ```
/// use tokio::time::{sleep_until, Instant, Duration};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// sleep_until(Instant::now() + Duration::from_millis(100)).await;
/// println!("100 ms have elapsed");
/// # }
/// ```
///
/// 更多用法示例见 [`Sleep`] 类型文档。
///
/// # Panic 条件
///
/// 如果当前没有可用 timer，该函数会 panic。
///
/// 例如，使用 builder 创建 runtime 但没有调用 [`Builder::enable_time`] 或
/// [`Builder::enable_all`] 时会触发该 panic。
///
/// 在 Tokio runtime 外部创建 timer 也会 panic。因此 `rt.block_on(sleep(...))` 会 panic，
/// 因为 `sleep(...)` 在进入 runtime 前已经执行；而
/// `rt.block_on(async { sleep(...).await })` 不会 panic，因为把调用包进 async block 后，
/// `sleep(...)` 会惰性地在 runtime 内执行。
///
/// [`Sleep`]: struct@crate::time::Sleep
/// [`interval`]: crate::time::interval()
/// [`Builder::enable_time`]: crate::runtime::Builder::enable_time
/// [`Builder::enable_all`]: crate::runtime::Builder::enable_all
// 兼容 0.x 时代的旧名称。
#[cfg_attr(docsrs, doc(alias = "delay_until"))]
#[track_caller]
pub fn sleep_until(deadline: Instant) -> Sleep {
    Sleep::new_timeout(deadline, trace::caller_location())
}

/// 等待直到 `duration` 经过。
///
/// 这等价于 `sleep_until(Instant::now() + duration)`，是 `std::thread::sleep` 的异步版本。
///
/// 等待该 sleep future 完成期间不会执行额外工作。`Sleep` 以毫秒粒度工作，不适合需要
/// 高精度 timer 的任务。具体实现依赖平台，某些平台，尤其是 Windows，提供的 timer
/// 分辨率可能大于 `1ms`。
///
/// 如果需要按固定计划定期执行某项工作，参见 [`interval`]。
///
/// # 取消
///
/// 取消 sleep 实例只需要丢弃返回的 future，不需要额外清理。
///
/// # 示例
///
/// 等待 `100ms` 后打印消息：
///
/// ```
/// use tokio::time::{sleep, Duration};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// sleep(Duration::from_millis(100)).await;
/// println!("100 ms have elapsed");
/// # }
/// ```
///
/// 更多用法示例见 [`Sleep`] 类型文档。
///
/// # Panic 条件
///
/// 如果当前没有可用 timer，该函数会 panic。
///
/// 例如，使用 builder 创建 runtime 但没有调用 [`Builder::enable_time`] 或
/// [`Builder::enable_all`] 时会触发该 panic。
///
/// 在 Tokio runtime 外部创建 timer 也会 panic。因此 `rt.block_on(sleep(...))` 会 panic，
/// 因为 `sleep(...)` 在进入 runtime 前已经执行；而
/// `rt.block_on(async { sleep(...).await })` 不会 panic，因为把调用包进 async block 后，
/// `sleep(...)` 会惰性地在 runtime 内执行。
///
/// [`Sleep`]: struct@crate::time::Sleep
/// [`interval`]: crate::time::interval()
/// [`Builder::enable_time`]: crate::runtime::Builder::enable_time
/// [`Builder::enable_all`]: crate::runtime::Builder::enable_all
// 兼容 0.x 时代的旧名称。
#[cfg_attr(docsrs, doc(alias = "delay_for"))]
#[cfg_attr(docsrs, doc(alias = "wait"))]
#[track_caller]
pub fn sleep(duration: Duration) -> Sleep {
    let location = trace::caller_location();

    match Instant::now().checked_add(duration) {
        Some(deadline) => Sleep::new_timeout(deadline, location),
        None => Sleep::new_timeout(Instant::far_future(), location),
    }
}

pin_project! {
    /// [`sleep`](sleep) 和 [`sleep_until`](sleep_until) 返回的 future。
    ///
    /// 该类型不实现 `Unpin`。这意味着如果要在 [`select!`] 中复用它，或者手动调用
    /// `poll`，必须先 pin 住它。直接 `.await` 时不需要额外处理。
    ///
    /// # 示例
    ///
    /// 等待 `100ms` 后打印消息：
    ///
    /// ```
    /// use tokio::time::{sleep, Duration};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// sleep(Duration::from_millis(100)).await;
    /// println!("100 ms have elapsed");
    /// # }
    /// ```
    ///
    /// 配合 [`select!`] 使用。如果同一个 `Sleep` 会被多次放入 `select!`，则需要用
    /// [`tokio::pin!`] pin 住它。
    /// ```no_run
    /// use tokio::time::{self, Duration, Instant};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let sleep = time::sleep(Duration::from_millis(10));
    /// tokio::pin!(sleep);
    ///
    /// loop {
    ///     tokio::select! {
    ///         () = &mut sleep => {
    ///             println!("timer elapsed");
    ///             sleep.as_mut().reset(Instant::now() + Duration::from_millis(50));
    ///         },
    ///     }
    /// }
    /// # }
    /// ```
    /// 放在结构体中并通过 `Box` pin 住。虽然 `Sleep` 本身不是 `Unpin`，但这样可以让
    /// `HasSleep` 结构体实现 `Unpin`。
    /// ```
    /// use std::future::Future;
    /// use std::pin::Pin;
    /// use std::task::{Context, Poll};
    /// use tokio::time::Sleep;
    ///
    /// struct HasSleep {
    ///     sleep: Pin<Box<Sleep>>,
    /// }
    ///
    /// impl Future for HasSleep {
    ///     type Output = ();
    ///
    ///     fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    ///         self.sleep.as_mut().poll(cx)
    ///     }
    /// }
    /// ```
    /// 放在结构体中并使用 pin projection。该方法避免了 `Box`，但结果是 `HasSleep`
    /// 结构体不会实现 `Unpin`。
    /// ```
    /// use std::future::Future;
    /// use std::pin::Pin;
    /// use std::task::{Context, Poll};
    /// use tokio::time::Sleep;
    /// use pin_project_lite::pin_project;
    ///
    /// pin_project! {
    ///     struct HasSleep {
    ///         #[pin]
    ///         sleep: Sleep,
    ///     }
    /// }
    ///
    /// impl Future for HasSleep {
    ///     type Output = ();
    ///
    ///     fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    ///         self.project().sleep.poll(cx)
    ///     }
    /// }
    /// ```
    ///
    /// [`select!`]: ../macro.select.html
    /// [`tokio::pin!`]: ../macro.pin.html
    #[project(!Unpin)]
    // 兼容 0.2 时代的旧名称。
    #[cfg_attr(docsrs, doc(alias = "Delay"))]
    #[derive(Debug)]
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct Sleep {
        inner: Inner,

        // `Sleep` 实例与驱动它的 timer 之间的连接。
        #[pin]
        entry: Timer,
    }
}

cfg_trace! {
    #[derive(Debug)]
    struct Inner {
        ctx: trace::AsyncOpTracingCtx,
    }
}

cfg_not_trace! {
    #[derive(Debug)]
    struct Inner {
    }
}

impl Sleep {
    #[cfg_attr(not(all(tokio_unstable, feature = "tracing")), allow(unused_variables))]
    #[track_caller]
    pub(crate) fn new_timeout(
        deadline: Instant,
        location: Option<&'static Location<'static>>,
    ) -> Sleep {
        use crate::runtime::scheduler;
        let handle = scheduler::Handle::current();
        let entry = Timer::new(handle, deadline);
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let inner = {
            let handle = scheduler::Handle::current();
            let clock = handle.driver().clock();
            let handle = &handle.driver().time();
            let time_source = handle.time_source();
            let deadline_tick = time_source.deadline_to_tick(deadline);
            let duration = deadline_tick.saturating_sub(time_source.now(clock));

            let location = location.expect("should have location if tracing");
            let resource_span = tracing::trace_span!(
                parent: None,
                "runtime.resource",
                concrete_type = "Sleep",
                kind = "timer",
                loc.file = location.file(),
                loc.line = location.line(),
                loc.col = location.column(),
            );

            let async_op_span = resource_span.in_scope(|| {
                tracing::trace!(
                    target: "runtime::resource::state_update",
                    duration = duration,
                    duration.unit = "ms",
                    duration.op = "override",
                );

                tracing::trace_span!("runtime.resource.async_op", source = "Sleep::new_timeout")
            });

            let async_op_poll_span =
                async_op_span.in_scope(|| tracing::trace_span!("runtime.resource.async_op.poll"));

            let ctx = trace::AsyncOpTracingCtx {
                async_op_span,
                async_op_poll_span,
                resource_span,
            };

            Inner { ctx }
        };

        #[cfg(not(all(tokio_unstable, feature = "tracing")))]
        let inner = Inner {};

        Sleep { inner, entry }
    }

    pub(crate) fn far_future(location: Option<&'static Location<'static>>) -> Sleep {
        Self::new_timeout(Instant::far_future(), location)
    }

    /// 返回该 future 将会完成的时间点。
    pub fn deadline(&self) -> Instant {
        self.entry.deadline()
    }

    /// 如果 `Sleep` 已经到期，则返回 `true`。
    ///
    /// 当请求的时长已经经过时，`Sleep` 实例就处于已到期状态。
    pub fn is_elapsed(&self) -> bool {
        self.entry.is_elapsed()
    }

    /// 将 `Sleep` 实例重置到新的 deadline。
    ///
    /// 调用该函数可以修改 `Sleep` future 完成的时间点，而不需要创建新的关联状态。
    ///
    /// future 完成前和完成后都可以调用该函数。
    ///
    /// 调用该方法时通常会配合 [`Pin::as_mut`]，这样可以在不消耗 `Sleep` 本身的情况下调用。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::time::{Duration, Instant};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let sleep = tokio::time::sleep(Duration::from_millis(10));
    /// tokio::pin!(sleep);
    ///
    /// sleep.as_mut().reset(Instant::now() + Duration::from_millis(20));
    /// # }
    /// ```
    ///
    /// 也可以参考本类型顶部的示例。
    ///
    /// [`Pin::as_mut`]: fn@std::pin::Pin::as_mut
    pub fn reset(self: Pin<&mut Self>, deadline: Instant) {
        self.reset_inner(deadline);
    }

    /// 将 `Sleep` 实例重置到新的 deadline，但不重新注册唤醒。
    ///
    /// 调用该函数可以修改 `Sleep` future 完成的时间点，既不创建新的关联状态，也不重新注册。
    /// 例如 [`crate::time::Interval`] 会用它重置内部 [`Sleep`]，同时避免唤醒上一次 poll
    /// 该 `Sleep` 的任务。
    pub(crate) fn reset_without_reregister(self: Pin<&mut Self>, deadline: Instant) {
        let mut me = self.project();
        match me.entry.as_ref().flavor() {
            crate::runtime::TimerFlavor::Traditional => {
                me.entry.as_mut().reset(deadline, false);
            }
            #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
            crate::runtime::TimerFlavor::Alternative => {
                let handle = me.entry.as_ref().scheduler_handle().clone();
                me.entry.set(Timer::new(handle, deadline));
            }
        }
    }

    fn reset_inner(self: Pin<&mut Self>, deadline: Instant) {
        let mut me = self.project();
        match me.entry.as_ref().flavor() {
            crate::runtime::TimerFlavor::Traditional => {
                me.entry.as_mut().reset(deadline, true);
            }
            #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
            crate::runtime::TimerFlavor::Alternative => {
                let handle = me.entry.as_ref().scheduler_handle().clone();
                me.entry.set(Timer::new(handle, deadline));
            }
        }

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        {
            let _resource_enter = me.inner.ctx.resource_span.enter();
            me.inner.ctx.async_op_span =
                tracing::trace_span!("runtime.resource.async_op", source = "Sleep::reset");
            let _async_op_enter = me.inner.ctx.async_op_span.enter();

            me.inner.ctx.async_op_poll_span =
                tracing::trace_span!("runtime.resource.async_op.poll");

            let duration = {
                let clock = me.entry.as_ref().clock();
                let time_source = me.entry.as_ref().driver().time_source();
                let now = time_source.now(clock);
                let deadline_tick = time_source.deadline_to_tick(deadline);
                deadline_tick.saturating_sub(now)
            };

            tracing::trace!(
                target: "runtime::resource::state_update",
                duration = duration,
                duration.unit = "ms",
                duration.op = "override",
            );
        }
    }

    fn poll_elapsed(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<Result<(), Error>> {
        let me = self.project();

        ready!(crate::trace::trace_leaf(cx));

        // 跟踪协作式调度预算。
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let coop = ready!(trace_poll_op!(
            "poll_elapsed",
            crate::task::coop::poll_proceed(cx),
        ));

        #[cfg(any(not(tokio_unstable), not(feature = "tracing")))]
        let coop = ready!(crate::task::coop::poll_proceed(cx));

        let result = me.entry.poll_elapsed(cx).map(move |r| {
            coop.made_progress();
            r
        });

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        return trace_poll_op!("poll_elapsed", result);

        #[cfg(any(not(tokio_unstable), not(feature = "tracing")))]
        return result;
    }
}

impl Future for Sleep {
    type Output = ();

    // `poll_elapsed` 可能在两种情况下返回错误：
    //
    // - `AtCapacity`：调度了过多 sleep 实例，属于极端异常情况。
    // - `Shutdown`：没有设置 timer，属于误用错误。
    //
    // 这两类情况都非常少见，也更接近逻辑错误，因此这里直接 panic。
    // 即使把错误继续传给用户，调用方也很难做出更好的恢复处理。
    fn poll(mut self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<Self::Output> {
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let _res_span = self.inner.ctx.resource_span.clone().entered();
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let _ao_span = self.inner.ctx.async_op_span.clone().entered();
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let _ao_poll_span = self.inner.ctx.async_op_poll_span.clone().entered();
        match ready!(self.as_mut().poll_elapsed(cx)) {
            Ok(()) => Poll::Ready(()),
            Err(e) => panic!("timer error: {e}"),
        }
    }
}
