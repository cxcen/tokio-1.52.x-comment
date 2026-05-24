//! 调度器级别的共享指标。
//!
//! 与 `WorkerMetrics` 不同，这里的指标不归属于某个单独 worker，
//! 而是描述整个调度器共享层面的行为。
//!
//! 当前主要关注：
//!
//! - 从运行时外部进入调度器的远程调度次数
//! - 因 coop budget 用尽而被强制 yield 的次数

use crate::loom::sync::atomic::Ordering::Relaxed;
use crate::util::metric_atomics::MetricAtomicU64;

/// 调度器级指标存储。
///
/// 这些值通常由调度器共享路径直接更新，
/// 再由对外 metrics API 读取。
///
/// **注意**：这是 [unstable API][unstable] 的一部分。
///
/// [unstable]: crate#unstable-features
#[derive(Debug)]
pub(crate) struct SchedulerMetrics {
    /// 从运行时外部进入调度器的远程调度次数。
    ///
    /// 例如：
    ///
    /// - 非 worker 线程调用 `tokio::spawn`
    /// - 某些任务通过远程注入路径进入全局队列
    pub(super) remote_schedule_count: MetricAtomicU64,

    /// 因 coop budget 耗尽而被强制 yield 的次数。
    ///
    /// 它可用于观察：
    ///
    /// - 任务是否经常长时间占用线程
    /// - 协作式调度是否频繁介入
    pub(super) budget_forced_yield_count: MetricAtomicU64,
}

impl SchedulerMetrics {
    pub(crate) fn new() -> SchedulerMetrics {
        SchedulerMetrics {
            remote_schedule_count: MetricAtomicU64::new(0),
            budget_forced_yield_count: MetricAtomicU64::new(0),
        }
    }

    /// 远程调度次数加一。
    pub(crate) fn inc_remote_schedule_count(&self) {
        self.remote_schedule_count.add(1, Relaxed);
    }

    /// 因 budget 耗尽而强制 yield 的次数加一。
    pub(crate) fn inc_budget_forced_yield_count(&self) {
        self.budget_forced_yield_count.add(1, Relaxed);
    }
}
