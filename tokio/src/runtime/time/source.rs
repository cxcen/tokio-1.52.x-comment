use super::MAX_SAFE_MILLIS_DURATION;
use crate::time::{Clock, Duration, Instant};

/// 负责在 `Instant` 与内部 tick 表示之间做转换的时间源。
///
/// 时间轮内部全部使用 `u64` 毫秒 tick，而不是直接存 `Instant`。这样做有几个原因：
///
/// - 便于位运算分层，快速算出应落入哪一层、哪个槽位。
/// - 避免把平台相关的 `Instant` 语义直接泄漏到时间轮内部。
/// - 让“当前时间到期了吗”的判断退化成整数比较。
#[derive(Debug)]
pub(crate) struct TimeSource {
    /// 当前 runtime 时间坐标系的起点。
    ///
    /// 后续所有 tick 都是“距离这个起点已经过了多少毫秒”。
    start_time: Instant,
}

impl TimeSource {
    pub(crate) fn new(clock: &Clock) -> Self {
        Self {
            start_time: clock.now(),
        }
    }

    pub(crate) fn deadline_to_tick(&self, t: Instant) -> u64 {
        // 向上取整到所在毫秒的末尾，保证“还差不到 1ms”的 deadline 不会被过早视为
        // 已到期。
        self.instant_to_tick(t + Duration::from_nanos(999_999))
    }

    pub(crate) fn instant_to_tick(&self, t: Instant) -> u64 {
        // `Instant` 先换成相对 `start_time` 的持续时间，再压缩成毫秒。
        // 超出可表达范围时统一钳制到 timer 状态机允许的最大安全值。
        let dur: Duration = t.saturating_duration_since(self.start_time);
        let ms = dur
            .as_millis()
            .try_into()
            .unwrap_or(MAX_SAFE_MILLIS_DURATION);
        ms.min(MAX_SAFE_MILLIS_DURATION)
    }

    pub(crate) fn tick_to_duration(&self, t: u64) -> Duration {
        // 时间轮的最小单位就是毫秒，因此反向转换也按毫秒解释。
        Duration::from_millis(t)
    }

    pub(crate) fn now(&self, clock: &Clock) -> u64 {
        // 读取当前时钟并投影到时间轮内部 tick 坐标系。
        self.instant_to_tick(clock.now())
    }

    #[cfg(test)]
    #[allow(dead_code)]
    pub(super) fn start_time(&self) -> Instant {
        self.start_time
    }
}
