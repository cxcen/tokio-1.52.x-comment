//! `src/runtime/metrics` 的 mock 类型。
//!
//! # 用途
//!
//! 当 metrics 相关 cfg 未启用时，调度器仍需要同名类型参与编译。这里提供零状态、
//! 零成本的占位实现，保证调用点无需散落更多条件编译。

/// scheduler metrics 的空实现。
pub(crate) struct SchedulerMetrics {}

/// histogram builder 的空实现。
#[derive(Clone, Default)]
pub(crate) struct HistogramBuilder {}

impl SchedulerMetrics {
    /// 创建空 metrics。
    pub(crate) fn new() -> Self {
        Self {}
    }

    /// 记录外部调度次数的空操作。
    pub(crate) fn inc_remote_schedule_count(&self) {}
}
