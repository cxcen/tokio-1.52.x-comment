//! worker 热路径上的指标批处理缓存。
//!
//! `MetricsBatch` 的核心目标，是让 worker 在线程热路径里记录指标时，
//! 尽量先更新普通字段，而不是每次都直接写共享原子。
//!
//! 常见流程是：
//!
//! 1. worker 在运行过程中不断更新 `MetricsBatch`
//! 2. 到合适时机再调用 `submit()`
//! 3. 把一整批累计值刷回 `WorkerMetrics`
//!
//! 这样做的收益是：
//!
//! - 减少原子写入次数
//! - 降低缓存行争用
//! - 把 metrics 对调度热路径的影响降到更低

use crate::runtime::metrics::WorkerMetrics;

cfg_unstable_metrics! {
    use crate::runtime::metrics::HistogramBatch;
}

use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

pub(crate) struct MetricsBatch {
    /// 累计忙碌时长，单位纳秒。
    busy_duration_total: u64,

    /// 最近一次开始处理一批任务的时间点。
    processing_scheduled_tasks_started_at: Option<Instant>,

    /// worker 进入 park 的次数。
    park_count: u64,

    /// worker 的 park/unpark 总次数。
    park_unpark_count: u64,

    #[cfg(tokio_unstable)]
    /// worker 被唤醒后没有做任何工作又重新 park 的次数。
    noop_count: u64,

    #[cfg(tokio_unstable)]
    /// worker 窃取到的任务总数。
    steal_count: u64,

    #[cfg(tokio_unstable)]
    /// worker 发起窃取操作的次数。
    steal_operations: u64,

    #[cfg(tokio_unstable)]
    /// worker 执行过的 poll 总次数。
    poll_count: u64,

    #[cfg(tokio_unstable)]
    /// 上一次进入 park 时的 `poll_count` 快照。
    ///
    /// 用它来判断这次苏醒到再次 park 之间是否真正完成过工作。
    poll_count_on_last_park: u64,

    #[cfg(tokio_unstable)]
    /// 本地调度到该 worker 的任务数。
    local_schedule_count: u64,

    #[cfg(tokio_unstable)]
    /// 本地队列为腾空间而溢出到全局队列的次数。
    overflow_count: u64,

    #[cfg(tokio_unstable)]
    /// 若存在，则记录 poll 时间分布。
    poll_timer: Option<PollTimer>,
}

cfg_unstable_metrics! {
    struct PollTimer {
        /// poll 时间直方图的 batch 视图。
        poll_counts: HistogramBatch,

        /// 最近一次开始 poll 某个任务的时刻。
        poll_started_at: Instant,
    }
}

impl MetricsBatch {
    pub(crate) fn new(worker_metrics: &WorkerMetrics) -> MetricsBatch {
        let maybe_now = now();
        Self::new_unstable(worker_metrics, maybe_now)
    }

    cfg_metrics_variant! {
        stable: {
            #[inline(always)]
            fn new_unstable(_worker_metrics: &WorkerMetrics, maybe_now: Option<Instant>) -> MetricsBatch {
                // stable 模式下只保留基础统计字段。
                MetricsBatch {
                    busy_duration_total: 0,
                    processing_scheduled_tasks_started_at: maybe_now,
                    park_count: 0,
                    park_unpark_count: 0,
                }
            }
        },
        unstable: {
            #[inline(always)]
            fn new_unstable(worker_metrics: &WorkerMetrics, maybe_now: Option<Instant>) -> MetricsBatch {
                // unstable 模式下，若 worker 配置了 poll histogram，
                // 这里会先建立一个 batch 级 histogram 缓存。
                let poll_timer = maybe_now.and_then(|now| {
                    worker_metrics
                        .poll_count_histogram
                        .as_ref()
                        .map(|worker_poll_counts| PollTimer {
                            poll_counts: HistogramBatch::from_histogram(worker_poll_counts),
                            poll_started_at: now,
                        })
                });
                MetricsBatch {
                    park_count: 0,
                    park_unpark_count: 0,
                    noop_count: 0,
                    steal_count: 0,
                    steal_operations: 0,
                    poll_count: 0,
                    poll_count_on_last_park: 0,
                    local_schedule_count: 0,
                    overflow_count: 0,
                    busy_duration_total: 0,
                    processing_scheduled_tasks_started_at: maybe_now,
                    poll_timer,
                }
            }
        }
    }

    pub(crate) fn submit(&mut self, worker: &WorkerMetrics, mean_poll_time: u64) {
        // 忙碌时长属于基础指标，无论 stable/unstable 都要刷回共享存储。
        worker
            .busy_duration_total
            .store(self.busy_duration_total, Relaxed);

        self.submit_unstable(worker, mean_poll_time);
    }

    cfg_metrics_variant! {
        stable: {
            #[inline(always)]
            fn submit_unstable(&mut self, worker: &WorkerMetrics, _mean_poll_time: u64) {
                // stable 模式只提交最基础的 park 相关指标。
                worker.park_count.store(self.park_count, Relaxed);
                worker
                    .park_unpark_count
                    .store(self.park_unpark_count, Relaxed);
            }
        },
        unstable: {
            #[inline(always)]
            fn submit_unstable(&mut self, worker: &WorkerMetrics, mean_poll_time: u64) {
                // unstable 模式会把调度细节和 histogram 一并提交。
                worker.mean_poll_time.store(mean_poll_time, Relaxed);
                worker.park_count.store(self.park_count, Relaxed);
                worker
                    .park_unpark_count
                    .store(self.park_unpark_count, Relaxed);
                worker.noop_count.store(self.noop_count, Relaxed);
                worker.steal_count.store(self.steal_count, Relaxed);
                worker
                    .steal_operations
                    .store(self.steal_operations, Relaxed);
                worker.poll_count.store(self.poll_count, Relaxed);

                worker
                    .local_schedule_count
                    .store(self.local_schedule_count, Relaxed);
                worker.overflow_count.store(self.overflow_count, Relaxed);

                if let Some(poll_timer) = &self.poll_timer {
                    // histogram 也通过 batch 提交，避免每次 poll 都直接更新共享结构。
                    let dst = worker.poll_count_histogram.as_ref().unwrap();
                    poll_timer.poll_counts.submit(dst);
                }
            }
        }
    }

    cfg_metrics_variant! {
        stable: {
            /// The worker is about to park.
            pub(crate) fn about_to_park(&mut self) {
                // stable 模式只维护基本的 park/unpark 计数。
                self.park_count += 1;
                self.park_unpark_count += 1;
            }
        },
        unstable: {
            /// The worker is about to park.
            pub(crate) fn about_to_park(&mut self) {
                {
                    // 若从上次 park 到这次 park 之间 poll 次数没有增长，
                    // 说明这次唤醒后并没有真正做任何工作，可记为一次 noop。
                    self.park_count += 1;
                    self.park_unpark_count += 1;

                    if self.poll_count_on_last_park == self.poll_count {
                        self.noop_count += 1;
                    } else {
                        self.poll_count_on_last_park = self.poll_count;
                    }
                }
            }
        }
    }
    /// The worker was unparked.
    pub(crate) fn unparked(&mut self) {
        // park/unpark 共用一个总计数，后续可用奇偶性推导当前状态。
        self.park_unpark_count += 1;
    }

    /// Start processing a batch of tasks
    pub(crate) fn start_processing_scheduled_tasks(&mut self) {
        // 打开一个新的“忙碌区间”。
        self.processing_scheduled_tasks_started_at = now();
    }

    /// Stop processing a batch of tasks
    pub(crate) fn end_processing_scheduled_tasks(&mut self) {
        if let Some(processing_scheduled_tasks_started_at) =
            self.processing_scheduled_tasks_started_at
        {
            // 这一整段连续处理任务的时间都累加到 busy_duration_total。
            let busy_duration = processing_scheduled_tasks_started_at.elapsed();
            self.busy_duration_total += duration_as_u64(busy_duration);
        }
    }

    cfg_metrics_variant! {
        stable: {
            /// Start polling an individual task
            pub(crate) fn start_poll(&mut self) {}
        },
        unstable: {
            /// Start polling an individual task
            pub(crate) fn start_poll(&mut self) {
                // 统计语义按“poll 次数”计算，而不是按不同任务数计算。
                self.poll_count += 1;
                if let Some(poll_timer) = &mut self.poll_timer {
                    // 若启用了 poll histogram，则从这里开始记时。
                    poll_timer.poll_started_at = Instant::now();
                }
            }
        }
    }

    cfg_metrics_variant! {
        stable: {
            /// Stop polling an individual task
            pub(crate) fn end_poll(&mut self) {}
        },
        unstable: {
            /// Stop polling an individual task
            pub(crate) fn end_poll(&mut self) {
                if let Some(poll_timer) = &mut self.poll_timer {
                    // 把本次 poll 的耗时记入 batch histogram。
                    let elapsed = duration_as_u64(poll_timer.poll_started_at.elapsed());
                    poll_timer.poll_counts.measure(elapsed, 1);
                }
            }
        }
    }

    cfg_metrics_variant! {
        stable: {
            pub(crate) fn inc_local_schedule_count(&mut self) {}
        },
        unstable: {
            pub(crate) fn inc_local_schedule_count(&mut self) {
                self.local_schedule_count += 1;
            }
        }
    }
}

cfg_rt_multi_thread! {
    impl MetricsBatch {
        cfg_metrics_variant! {
            stable: {
                pub(crate) fn incr_steal_count(&mut self, _by: u16) {}
            },
            unstable: {
                pub(crate) fn incr_steal_count(&mut self, by: u16) {
                    // 一次 steal 可能拿走多个任务，因此这里按数量累加。
                    self.steal_count += by as u64;
                }
            }
        }

        cfg_metrics_variant! {
            stable: {
                pub(crate) fn incr_steal_operations(&mut self) {}
            },
            unstable: {
                pub(crate) fn incr_steal_operations(&mut self) {
                    // 与 steal_count 区别：这里记录的是 steal 动作次数。
                    self.steal_operations += 1;
                }
            }
        }

        cfg_metrics_variant! {
            stable: {
                pub(crate) fn incr_overflow_count(&mut self) {}
            },
            unstable: {
                pub(crate) fn incr_overflow_count(&mut self) {
                    // 本地队列满导致向全局队列溢出的次数。
                    self.overflow_count += 1;
                }
            }
        }
    }
}

pub(crate) fn duration_as_u64(dur: Duration) -> u64 {
    // 统一把 Duration 压成纳秒级 u64。
    // 极端情况下若超范围，则饱和到 u64::MAX。
    u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX)
}

/// 为 `wasm32-unknown-unknown` 屏蔽不支持的时间指标。
///
/// 详见 <https://github.com/tokio-rs/tokio/issues/7319>
fn now() -> Option<Instant> {
    if cfg!(all(
        target_arch = "wasm32",
        target_os = "unknown",
        target_vendor = "unknown"
    )) {
        None
    } else {
        Some(Instant::now())
    }
}
