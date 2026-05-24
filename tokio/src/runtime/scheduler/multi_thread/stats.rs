//! 多线程调度器每个 worker 的统计信息。
//!
//! `Stats` 有两层职责：
//!
//! 1. **对外汇报指标**
//!    - 通过 `MetricsBatch` 把统计数据汇总到用户可观察的 runtime metrics
//! 2. **服务内部调度自适应**
//!    - 例如根据任务 poll 时间的移动平均值，动态调优 `global_queue_interval`
//!
//! 因此它不是“纯监控对象”，而是调度策略的一部分。

use crate::runtime::{Config, MetricsBatch, WorkerMetrics};

use std::time::{Duration, Instant};

/// 每个 worker 持有的一组运行时统计信息。
///
/// 这里最重要的一点是：这些统计不只是“记录下来给人看”，
/// 还会反过来影响调度器行为。
pub(crate) struct Stats {
    /// 用于向 runtime 级指标系统汇报数据的批处理对象。
    ///
    /// 之所以不是每次事件都直接更新最终 metrics，而是先批量积攒，
    /// 是为了降低热路径上的统计开销。
    batch: MetricsBatch,

    /// 最近一次“开始连续处理一批 scheduled tasks”的起始时间。
    ///
    /// 用它配合 `tasks_polled_in_batch`，可以估算这一批任务里
    /// 单次 poll 的平均耗时。
    ///
    /// 这里和 `MetricsBatch` 中有一定信息重复；
    /// 这是当前实现上的折中，主要为了让调度自适应逻辑直接拿到需要的数据。
    processing_scheduled_tasks_started_at: Instant,

    /// 当前这一批 scheduled tasks 中已经 poll 了多少次任务。
    ///
    /// 注意它统计的是“poll 次数”，而不是“唯一任务数”。
    /// 同一个任务若在一批处理中被多次 poll，也会累计多次。
    tasks_polled_in_batch: usize,

    /// 单次任务 poll 耗时的指数滑动平均（EWMA）。
    ///
    /// 单位是纳秒，但存成 `f64`，因为 EWMA 计算本身天然更适合浮点。
    ///
    /// 这是 `Stats` 最关键的调优信号之一：
    ///
    /// - 若平均 poll 很快，调度器可以更频繁检查全局队列
    /// - 若平均 poll 很慢，则可以适当拉长全局队列检查间隔，减少同步成本
    task_poll_time_ewma: f64,
}

/// EWMA 中单次观测值的基础权重。
///
/// 数值是经验参数，不是严格推导结果。
const TASK_POLL_TIME_EWMA_ALPHA: f64 = 0.1;

/// 期望的“一个全局队列间隔”所覆盖的总 poll 时间预算。
///
/// 调度器会尝试让：
///
/// - “连续执行若干本地任务”
/// - “回头检查一次全局队列”
///
/// 之间的时间尺度，接近这个目标值。
const TARGET_GLOBAL_QUEUE_INTERVAL: f64 = Duration::from_micros(200).as_nanos() as f64;

/// 全局队列检查间隔允许增长到的最大任务数。
const MAX_TASKS_POLLED_PER_GLOBAL_QUEUE_INTERVAL: u32 = 127;

/// 历史上的默认全局队列间隔。
///
/// 现在它仍被拿来作为 EWMA 初始值反推的参考基准。
const TARGET_TASKS_POLLED_PER_GLOBAL_QUEUE_INTERVAL: u32 = 61;

impl Stats {
    pub(crate) fn new(worker_metrics: &WorkerMetrics) -> Stats {
        // 初始 EWMA 不是从 0 开始，而是从“我们希望看到的典型 poll 耗时”开始。
        //
        // 这样调度器在冷启动时不会因为没有历史数据而做出极端选择。
        let task_poll_time_ewma =
            TARGET_GLOBAL_QUEUE_INTERVAL / TARGET_TASKS_POLLED_PER_GLOBAL_QUEUE_INTERVAL as f64;

        Stats {
            batch: MetricsBatch::new(worker_metrics),
            processing_scheduled_tasks_started_at: Instant::now(),
            tasks_polled_in_batch: 0,
            task_poll_time_ewma,
        }
    }

    pub(crate) fn tuned_global_queue_interval(&self, config: &Config) -> u32 {
        // 若用户显式配置了间隔，就尊重用户配置，不做自适应。
        if let Some(configured) = config.global_queue_interval {
            return configured;
        }

        // 核心思路：
        //   目标时间预算 / 平均单次 poll 时间 = 一个间隔里大概可以 poll 多少个任务
        //
        // 若平均 poll 更慢，分母更大，得到的间隔值就更小；
        // 若平均 poll 更快，间隔值就可以更大。
        let tasks_per_interval = (TARGET_GLOBAL_QUEUE_INTERVAL / self.task_poll_time_ewma) as u32;

        // 自适应时不允许掉到 1。
        //
        // 因为值为 1 几乎意味着每次都优先检查全局队列，
        // 会显著放大全局同步路径的成本。
        tasks_per_interval.clamp(2, MAX_TASKS_POLLED_PER_GLOBAL_QUEUE_INTERVAL)
    }

    pub(crate) fn submit(&mut self, to: &WorkerMetrics) {
        // 把这一批累计的统计提交给对外 metrics。
        self.batch.submit(to, self.task_poll_time_ewma as u64);
    }

    pub(crate) fn about_to_park(&mut self) {
        self.batch.about_to_park();
    }

    pub(crate) fn unparked(&mut self) {
        self.batch.unparked();
    }

    pub(crate) fn inc_local_schedule_count(&mut self) {
        self.batch.inc_local_schedule_count();
    }

    pub(crate) fn start_processing_scheduled_tasks(&mut self) {
        self.batch.start_processing_scheduled_tasks();

        // 开始新的一批“连续调度本地任务”统计窗口。
        self.processing_scheduled_tasks_started_at = Instant::now();
        self.tasks_polled_in_batch = 0;
    }

    pub(crate) fn end_processing_scheduled_tasks(&mut self) {
        self.batch.end_processing_scheduled_tasks();

        // 一批 scheduled tasks 处理完之后，再统一更新一次 EWMA。
        if self.tasks_polled_in_batch > 0 {
            let now = Instant::now();

            // 若这里的时间转换溢出，说明系统运行状态已经远超正常预期，
            // 此时“统计轻微不准”并不是主要问题。
            let elapsed = (now - self.processing_scheduled_tasks_started_at).as_nanos() as f64;
            let num_polls = self.tasks_polled_in_batch as f64;

            // 先算出这一批里的平均单次 poll 时长。
            let mean_poll_duration = elapsed / num_polls;

            // 批次里 poll 次数越多，这一批观测值对 EWMA 的影响应越大。
            // 因此这里不是直接用固定 alpha，而是按 poll 数做一次加权。
            let weighted_alpha = 1.0 - (1.0 - TASK_POLL_TIME_EWMA_ALPHA).powf(num_polls);

            // 最终把这批观测值并入历史 EWMA。
            self.task_poll_time_ewma = weighted_alpha * mean_poll_duration
                + (1.0 - weighted_alpha) * self.task_poll_time_ewma;
        }
    }

    pub(crate) fn start_poll(&mut self) {
        self.batch.start_poll();

        // 这里按 poll 次数计数，而不是按“不同任务”计数。
        self.tasks_polled_in_batch += 1;
    }

    pub(crate) fn end_poll(&mut self) {
        self.batch.end_poll();
    }

    pub(crate) fn incr_steal_count(&mut self, by: u16) {
        self.batch.incr_steal_count(by);
    }

    pub(crate) fn incr_steal_operations(&mut self) {
        self.batch.incr_steal_operations();
    }

    pub(crate) fn incr_overflow_count(&mut self) {
        self.batch.incr_overflow_count();
    }
}
