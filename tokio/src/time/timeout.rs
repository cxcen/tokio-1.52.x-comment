//! 限制 future 的最长执行时间。
//!
//! 更多细节见 [`Timeout`] 文档。
//!
//! [`Timeout`]: struct@Timeout

use crate::{
    task::coop,
    time::{error::Elapsed, sleep_until, Duration, Instant, Sleep},
    util::trace,
};

use pin_project_lite::pin_project;
use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::task::{self, Poll};

/// 要求一个 `Future` 在指定时长经过前完成。
///
/// 如果内部 future 先于该时长完成，则返回其完成值。否则返回错误，并取消内部 future。
///
/// 注意：timeout 会在 poll 内部 future 之前检查。如果内部 future 执行期间一直不让出，
/// 它就可能在超出 timeout 后仍完成，并且不会返回超时错误。
///
/// 该函数返回的 future 输出类型为 [`Result`]`<T,`[`Elapsed`]`>`，其中 `T` 是传入
/// future 的输出类型。
///
/// 如果传入的 future 立即完成，则无论设置的 duration 是多少，本函数返回的 future 都保证
/// 立即以 [`Ok`] 变体完成。
///
/// [`Ok`]: std::result::Result::Ok
/// [`Result`]: std::result::Result
/// [`Elapsed`]: crate::time::error::Elapsed
///
/// # 取消
///
/// 取消 timeout 只需要丢弃该 future，不需要额外清理或其它工作。
///
/// 可以通过调用 [`Timeout::into_inner`] 取回原始 future。该操作会消耗 `Timeout`。
///
/// # 示例
///
/// 创建一个 `10ms` 后到期的 `Timeout`：
///
/// ```rust
/// use tokio::time::timeout;
/// use tokio::sync::oneshot;
///
/// use std::time::Duration;
///
/// # async fn dox() {
/// let (tx, rx) = oneshot::channel();
/// # tx.send(()).unwrap();
///
/// // 用 10ms 后到期的 `Timeout` 包装 future。
/// if let Err(_) = timeout(Duration::from_millis(10), rx).await {
///     println!("did not receive value within 10 ms");
/// }
/// # }
/// ```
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
/// [`Builder::enable_time`]: crate::runtime::Builder::enable_time
/// [`Builder::enable_all`]: crate::runtime::Builder::enable_all
#[track_caller]
pub fn timeout<F>(duration: Duration, future: F) -> Timeout<F::IntoFuture>
where
    F: IntoFuture,
{
    let location = trace::caller_location();

    let deadline = Instant::now().checked_add(duration);
    let delay = match deadline {
        Some(deadline) => Sleep::new_timeout(deadline, location),
        None => Sleep::far_future(location),
    };
    Timeout::new_with_delay(future.into_future(), delay)
}

/// 要求一个 `Future` 在指定时间点到达前完成。
///
/// 如果内部 future 先于该时间点完成，则返回其完成值；否则返回错误。
///
/// 该函数返回的 future 输出类型为 [`Result`]`<T,`[`Elapsed`]`>`，其中 `T` 是传入
/// future 的输出类型。
///
/// 如果传入的 future 立即完成，则无论设置的 deadline 是多少，本函数返回的 future 都保证
/// 立即以 [`Ok`] 变体完成。
///
/// [`Ok`]: std::result::Result::Ok
/// [`Result`]: std::result::Result
/// [`Elapsed`]: crate::time::error::Elapsed
///
/// # 取消
///
/// 取消 timeout 只需要丢弃该 future，不需要额外清理或其它工作。
///
/// 可以通过调用 [`Timeout::into_inner`] 取回原始 future。该操作会消耗 `Timeout`。
///
/// # 示例
///
/// 创建一个 `10ms` 后到期的 `Timeout`：
///
/// ```rust
/// use tokio::time::{Instant, timeout_at};
/// use tokio::sync::oneshot;
///
/// use std::time::Duration;
///
/// # async fn dox() {
/// let (tx, rx) = oneshot::channel();
/// # tx.send(()).unwrap();
///
/// // 用未来 10ms 后到期的 `Timeout` 包装 future。
/// if let Err(_) = timeout_at(Instant::now() + Duration::from_millis(10), rx).await {
///     println!("did not receive value within 10 ms");
/// }
/// # }
/// ```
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
/// [`Builder::enable_time`]: crate::runtime::Builder::enable_time
/// [`Builder::enable_all`]: crate::runtime::Builder::enable_all
#[track_caller]
pub fn timeout_at<F>(deadline: Instant, future: F) -> Timeout<F::IntoFuture>
where
    F: IntoFuture,
{
    let delay = sleep_until(deadline);
    Timeout::new_with_delay(future.into_future(), delay)
}

pin_project! {
    /// [`timeout`](timeout) 和 [`timeout_at`](timeout_at) 返回的 future。
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    #[derive(Debug)]
    pub struct Timeout<T> {
        #[pin]
        value: T,
        #[pin]
        delay: Sleep,
    }
}

impl<T> Timeout<T> {
    pub(crate) fn new_with_delay(value: T, delay: Sleep) -> Timeout<T> {
        Timeout { value, delay }
    }

    /// 返回 timeout 内部值的共享引用。
    pub fn get_ref(&self) -> &T {
        &self.value
    }

    /// 返回 timeout 内部值的可变引用。
    pub fn get_mut(&mut self) -> &mut T {
        &mut self.value
    }

    /// 消耗该 timeout，并返回内部值。
    pub fn into_inner(self) -> T {
        self.value
    }
}

impl<T> Future for Timeout<T>
where
    T: Future,
{
    type Output = Result<T::Output, Elapsed>;

    fn poll(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<Self::Output> {
        let me = self.project();

        let had_budget_before = coop::has_budget_remaining();

        // 先尝试轮询内部 future。
        if let Poll::Ready(v) = me.value.poll(cx) {
            return Poll::Ready(Ok(v));
        }

        poll_delay(had_budget_before, me.delay, cx).map(Err)
    }
}

// `Timeout::<T>::poll` 中与 `T` 无关的部分。
//
// 拆出这个函数可以减少单态化时重复生成的代码量。
fn poll_delay(
    had_budget_before: bool,
    delay: Pin<&mut Sleep>,
    cx: &mut task::Context<'_>,
) -> Poll<Elapsed> {
    let delay_poll = || match delay.poll(cx) {
        Poll::Ready(()) => Poll::Ready(Elapsed::new()),
        Poll::Pending => Poll::Pending,
    };

    let has_budget_now = coop::has_budget_remaining();

    if let (true, false) = (had_budget_before, has_budget_now) {
        // 如果是内部 future 耗尽了预算，就在不受预算限制的上下文中 poll `delay`。
        // 这可以避免一种极端情况：内部 future 每次都耗尽预算，导致 timeout 分支永远
        // 没机会检查 deadline 是否已到达。
        coop::with_unconstrained(delay_poll)
    } else {
        delay_poll()
    }
}
