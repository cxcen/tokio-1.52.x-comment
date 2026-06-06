#![allow(clippy::trivially_copy_pass_by_ref)]

use std::fmt;
use std::ops;
use std::time::Duration;

/// 单调不递减时钟上的一个时间点。
///
/// `Instant` 是不透明类型，主要和 [`Duration`] 搭配使用。
///
/// 创建新的 `Instant` 时，它保证不会小于之前已经观测到的时间点，因此适合用于 benchmark、
/// 操作耗时统计等场景。
///
/// # 时钟语义
///
/// `Instant` 不保证是**匀速**的。底层时钟的每个 tick 不一定长度相同，例如某些秒可能比
/// 其它秒更长。时间点可能向前跳跃，也可能因为时间伸缩而变慢或变快，但不会倒退。
///
/// `Instant` 只能彼此比较或计算差值；它没有“取出秒数”这类接口。
///
/// # 平台差异
///
/// `Instant` 结构体大小可能随目标操作系统而变化。
///
/// # Tokio 时钟
///
/// 该类型包装内部的 `std::time::Instant`，并让 [`Instant::now`] 可以接入 Tokio
/// 自己的时钟源。启用 `test-util` feature 后，测试可以通过 `time::pause()` 和
/// `time::advance()` 控制 Tokio 看到的当前时间。
#[derive(Clone, Copy, Eq, PartialEq, PartialOrd, Ord, Hash)]
pub struct Instant {
    std: std::time::Instant,
}

impl Instant {
    /// 返回表示“当前时间”的 `Instant`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::time::Instant;
    ///
    /// let now = Instant::now();
    /// ```
    pub fn now() -> Instant {
        variant::now()
    }

    /// 从 `std::time::Instant` 创建一个 `tokio::time::Instant`。
    pub fn from_std(std: std::time::Instant) -> Instant {
        Instant { std }
    }

    pub(crate) fn far_future() -> Instant {
        // 取大约 30 年后的时间点作为“足够远的未来”。
        //
        // `Instant` API 不提供最大值，也无法把具体未来日期直接转换成 `Instant`。
        // 这里不能取太大：1000 年会在 macOS 上溢出，100 年会在 FreeBSD 上溢出。
        Self::now() + Duration::from_secs(86400 * 365 * 30)
    }

    /// 将该值转换回 `std::time::Instant`。
    pub fn into_std(self) -> std::time::Instant {
        self.std
    }

    /// 返回从另一个时间点到当前时间点经过的时长。
    ///
    /// 如果 `earlier` 晚于当前时间点，则返回零时长。
    pub fn duration_since(&self, earlier: Instant) -> Duration {
        self.std.saturating_duration_since(earlier.std)
    }

    /// 返回从另一个时间点到当前时间点经过的时长。
    ///
    /// 如果 `earlier` 晚于当前时间点，则返回 `None`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::time::{Duration, Instant, sleep};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let now = Instant::now();
    /// sleep(Duration::new(1, 0)).await;
    /// let new_now = Instant::now();
    /// println!("{:?}", new_now.checked_duration_since(now));
    /// println!("{:?}", now.checked_duration_since(new_now)); // None
    /// # }
    /// ```
    pub fn checked_duration_since(&self, earlier: Instant) -> Option<Duration> {
        self.std.checked_duration_since(earlier.std)
    }

    /// 返回从另一个时间点到当前时间点经过的时长。
    ///
    /// 如果 `earlier` 晚于当前时间点，则返回零时长。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::time::{Duration, Instant, sleep};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let now = Instant::now();
    /// sleep(Duration::new(1, 0)).await;
    /// let new_now = Instant::now();
    /// println!("{:?}", new_now.saturating_duration_since(now));
    /// println!("{:?}", now.saturating_duration_since(new_now)); // 0ns
    /// }
    /// ```
    pub fn saturating_duration_since(&self, earlier: Instant) -> Duration {
        self.std.saturating_duration_since(earlier.std)
    }

    /// 返回从该时间点到当前时间经过的时长。
    ///
    /// 如果该时间点位于未来，则返回零时长。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::time::{Duration, Instant, sleep};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let instant = Instant::now();
    /// let three_secs = Duration::from_secs(3);
    /// sleep(three_secs).await;
    /// assert!(instant.elapsed() >= three_secs);
    /// # }
    /// ```
    pub fn elapsed(&self) -> Duration {
        Instant::now().saturating_duration_since(*self)
    }

    /// 尝试返回 `self + duration` 对应的时间点。
    ///
    /// 如果结果仍能被底层 `Instant` 表示，则返回 `Some(t)`；否则返回 `None`。
    pub fn checked_add(&self, duration: Duration) -> Option<Instant> {
        self.std.checked_add(duration).map(Instant::from_std)
    }

    /// 尝试返回 `self - duration` 对应的时间点。
    ///
    /// 如果结果仍能被底层 `Instant` 表示，则返回 `Some(t)`；否则返回 `None`。
    pub fn checked_sub(&self, duration: Duration) -> Option<Instant> {
        self.std.checked_sub(duration).map(Instant::from_std)
    }
}

impl From<std::time::Instant> for Instant {
    fn from(time: std::time::Instant) -> Instant {
        Instant::from_std(time)
    }
}

impl From<Instant> for std::time::Instant {
    fn from(time: Instant) -> std::time::Instant {
        time.into_std()
    }
}

impl ops::Add<Duration> for Instant {
    type Output = Instant;

    fn add(self, other: Duration) -> Instant {
        Instant::from_std(self.std + other)
    }
}

impl ops::AddAssign<Duration> for Instant {
    fn add_assign(&mut self, rhs: Duration) {
        *self = *self + rhs;
    }
}

impl ops::Sub for Instant {
    type Output = Duration;

    fn sub(self, rhs: Instant) -> Duration {
        self.std.saturating_duration_since(rhs.std)
    }
}

impl ops::Sub<Duration> for Instant {
    type Output = Instant;

    fn sub(self, rhs: Duration) -> Instant {
        Instant::from_std(std::time::Instant::sub(self.std, rhs))
    }
}

impl ops::SubAssign<Duration> for Instant {
    fn sub_assign(&mut self, rhs: Duration) {
        *self = *self - rhs;
    }
}

impl fmt::Debug for Instant {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.std.fmt(fmt)
    }
}

#[cfg(not(feature = "test-util"))]
mod variant {
    use super::Instant;

    pub(super) fn now() -> Instant {
        Instant::from_std(std::time::Instant::now())
    }
}

#[cfg(feature = "test-util")]
mod variant {
    use super::Instant;

    pub(super) fn now() -> Instant {
        crate::time::clock::now()
    }
}
