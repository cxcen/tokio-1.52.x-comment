//! 时间跟踪工具。
//!
//! 本模块提供一组基于 runtime 时间驱动的类型，用于在指定时间点之后执行或限制异步代码。
//!
//! - [`Sleep`] 是一个不主动执行工作的 future，会在某个具体 [`Instant`] 到达后完成。
//!
//! - [`Interval`] 表示固定周期的 tick 序列。它用 [`Duration`] 初始化，并在每个周期到达时
//!   产出一次 tick。
//!
//! - [`Timeout`] 包装一个 future，为其执行时间设置上限。如果内部 future 没有及时完成，
//!   它会被取消，并返回超时错误。
//!
//! 这些类型覆盖了异步代码中常见的延迟、周期任务和超时控制场景。
//!
//! # Runtime 要求
//!
//! 这些类型必须在 [`Runtime`](crate::runtime::Runtime) 上下文中使用。通常需要通过
//! [`Builder::enable_time`](crate::runtime::Builder::enable_time) 或
//! [`Builder::enable_all`](crate::runtime::Builder::enable_all) 启用时间驱动。
//!
//! # 示例
//!
//! 等待 `100ms` 后打印消息：
//!
//! ```
//! use std::time::Duration;
//! use tokio::time::sleep;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! sleep(Duration::from_millis(100)).await;
//! println!("100 ms have elapsed");
//! # }
//! ```
//!
//! 限制一个操作必须在 `1s` 内完成：
//!
//! ```
//! use tokio::time::{timeout, Duration};
//!
//! async fn long_future() {
//!     // 在这里执行工作。
//! }
//!
//! # async fn dox() {
//! let res = timeout(Duration::from_secs(1), long_future()).await;
//!
//! if res.is_err() {
//!     println!("operation timed out");
//! }
//! # }
//! ```
//!
//! 使用 [`interval`] 每两秒执行一次任务：
//!
//! [`interval`] 和 [`sleep`] 的区别在于，[`interval`] 会按上一次 tick 的计划时间继续计时。
//! 如果两次 `.tick().await` 之间已经经过了一段时间，下一次等待可能短于配置的周期。
//!
//! 如果下面示例把 tick 换成 [`sleep`]，任务会变成每三秒执行一次，而不是每两秒执行一次。
//!
//! ```
//! use tokio::time;
//!
//! async fn task_that_takes_a_second() {
//!     println!("hello");
//!     time::sleep(time::Duration::from_secs(1)).await
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let mut interval = time::interval(time::Duration::from_secs(2));
//! for _i in 0..5 {
//!     interval.tick().await;
//!     task_that_takes_a_second().await;
//! }
//! # }
//! ```
//!
//! [`interval`]: crate::time::interval()
//! [`sleep`]: sleep()

mod clock;
pub(crate) use self::clock::Clock;
cfg_test_util! {
    pub use clock::{advance, pause, resume};
}

pub mod error;

mod instant;
pub use self::instant::Instant;

mod interval;
pub use interval::{interval, interval_at, Interval, MissedTickBehavior};

mod sleep;
pub use sleep::{sleep, sleep_until, Sleep};

mod timeout;
#[doc(inline)]
pub use timeout::{timeout, timeout_at, Timeout};

// 为调用方方便地从 `tokio::time` 导入，重新导出标准库的 `Duration`。
#[doc(no_inline)]
pub use std::time::Duration;
