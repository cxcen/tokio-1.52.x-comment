//! 每个 worker 维度的底层指标存储。
//!
//! 若把 [`RuntimeMetrics`](crate::runtime::RuntimeMetrics) 视为用户读取指标的统一入口，
//! 那么 `WorkerMetrics` 就是调度器内部真正写入的“原始存储层”。
//!
//! 设计要点：
//!
//! - 大部分字段使用原子类型，便于并发读写
//! - 结构体做了 `#[repr(align(128))]`，尽量减少热点指标之间的伪共享
//! - 少数不适合原子存储的值（例如 `ThreadId`）用 `Mutex` 包装

use crate::runtime::Config;
use crate::util::metric_atomics::{MetricAtomicU64, MetricAtomicUsize};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Mutex;
use std::thread::ThreadId;

cfg_unstable_metrics! {
    use crate::runtime::metrics::Histogram;
}

/// worker 级别的运行时指标存储。
///
/// 这些字段本身通常不直接暴露给最终用户，而是作为：
///
/// - 调度器热路径更新的共享原子指标
/// - `RuntimeMetrics` 对外查询时的底层来源
///
/// **注意**：这是 [unstable API][unstable] 的一部分。
///
/// [unstable]: crate#unstable-features
#[derive(Debug, Default)]
#[repr(align(128))]
pub(crate) struct WorkerMetrics {
    /// worker 累计忙碌时长。
    pub(crate) busy_duration_total: MetricAtomicU64,

    /// 当前本地队列深度。
    ///
    /// 主要供 current-thread 调度器使用。
    pub(crate) queue_depth: MetricAtomicUsize,

    /// worker 线程的 `ThreadId`。
    ///
    /// 之所以不用原子，是因为 `ThreadId` 不是简单的原子标量。
    thread_id: Mutex<Option<ThreadId>>,

    /// worker 进入 park 的次数。
    pub(crate) park_count: MetricAtomicU64,

    /// worker 的 park/unpark 总次数。
    pub(crate) park_unpark_count: MetricAtomicU64,

    #[cfg(tokio_unstable)]
    /// worker 被唤醒后未做任何工作又重新 park 的次数。
    pub(crate) noop_count: MetricAtomicU64,

    #[cfg(tokio_unstable)]
    /// worker 窃取到的任务总数。
    pub(crate) steal_count: MetricAtomicU64,

    #[cfg(tokio_unstable)]
    /// worker 发起窃取动作的次数。
    pub(crate) steal_operations: MetricAtomicU64,

    #[cfg(tokio_unstable)]
    /// worker 执行过的 poll 次数。
    pub(crate) poll_count: MetricAtomicU64,

    #[cfg(tokio_unstable)]
    /// 单次任务 poll 耗时的 EWMA，单位纳秒。
    pub(crate) mean_poll_time: MetricAtomicU64,

    #[cfg(tokio_unstable)]
    /// 本地调度进该 worker 的任务数。
    pub(crate) local_schedule_count: MetricAtomicU64,

    #[cfg(tokio_unstable)]
    /// 为腾空间而从本地队列溢出到全局队列的次数。
    pub(crate) overflow_count: MetricAtomicU64,

    #[cfg(tokio_unstable)]
    /// 若存在，则保存 poll 时间直方图。
    pub(super) poll_count_histogram: Option<Histogram>,
}

impl WorkerMetrics {
    pub(crate) fn new() -> WorkerMetrics {
        WorkerMetrics::default()
    }

    pub(crate) fn set_queue_depth(&self, len: usize) {
        // 队列深度是高频变化指标，Relaxed 足以满足统计语义。
        self.queue_depth.store(len, Relaxed);
    }

    pub(crate) fn set_thread_id(&self, thread_id: ThreadId) {
        // 线程 ID 设置频率很低，用互斥锁保存即可。
        *self.thread_id.lock().unwrap() = Some(thread_id);
    }

    cfg_metrics_variant! {
        stable: {
            pub(crate) fn from_config(_: &Config) -> WorkerMetrics {
                // stable 模式下不额外构建 histogram。
                WorkerMetrics::new()
            }
        },
        unstable: {
            pub(crate) fn from_config(config: &Config) -> WorkerMetrics {
                let mut worker_metrics = WorkerMetrics::new();
                // 若启用了 poll histogram，就在 worker 初始化时把底层 histogram 也建好。
                worker_metrics.poll_count_histogram = config
                    .metrics_poll_count_histogram
                    .as_ref()
                    .map(|histogram_builder| histogram_builder.build());
                worker_metrics
            }
        }
    }

    cfg_unstable_metrics! {
        /// 读取当前本地队列深度。
        pub(crate) fn queue_depth(&self) -> usize {
            self.queue_depth.load(Relaxed)
        }

        /// 读取记录下来的 worker 线程 ID。
        pub(crate) fn thread_id(&self) -> Option<ThreadId> {
            *self.thread_id.lock().unwrap()
        }
    }
}
