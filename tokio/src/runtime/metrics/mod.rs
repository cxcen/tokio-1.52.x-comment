//! 运行时指标模块。
//!
//! 这个模块提供的是“如何观察运行时当前表现”的相关类型。
//! 它关注的问题包括：
//!
//! - worker 数量
//! - 任务数量
//! - 全局/本地队列深度
//! - park / unpark / busy duration（忙碌时长）
//! - poll 时间分布
//!
//! 从分层上看：
//!
//! - `RuntimeMetrics`
//!   - 面向用户的统一读取入口
//! - `MetricsBatch`
//!   - worker 热路径上的批量统计缓存
//! - `WorkerMetrics`
//!   - 每个 worker 维度的底层原子指标
//! - `SchedulerMetrics`
//!   - 调度器级别的共享指标
//! - `Histogram*` 类型
//!   - poll 时间等分布型指标的 bucket 结构与配置
//!
//! **注意**：这是一个 [unstable API][unstable]。
//! 此模块中的公开 API 在 1.x 版本中仍可能发生变化。
//!
//! [unstable]: crate#unstable-features
#![allow(clippy::module_inception)]

mod runtime;
pub use runtime::RuntimeMetrics;

mod batch;
pub(crate) use batch::MetricsBatch;

mod worker;
pub(crate) use worker::WorkerMetrics;

cfg_unstable_metrics! {

    mod histogram;
    pub(crate) use histogram::{Histogram, HistogramBatch, HistogramBuilder};

    #[allow(unreachable_pub)] // rust-lang/rust#57411
    pub use histogram::{HistogramScale, HistogramConfiguration, LogHistogram, LogHistogramBuilder, InvalidHistogramConfiguration};

    mod scheduler;
    pub(crate) use scheduler::SchedulerMetrics;

    cfg_net! {
        mod io;
        pub(crate) use io::IoDriverMetrics;
    }
}

cfg_not_unstable_metrics! {
    mod mock;
    pub(crate) use mock::{SchedulerMetrics, HistogramBuilder};
}
