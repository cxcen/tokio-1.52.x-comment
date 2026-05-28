use super::Handle;
use crate::runtime::WorkerMetrics;

// # multi-thread runtime metrics 转发层
//
// 这些方法把 `RuntimeMetrics` 需要的查询转发到 multi-thread 调度器共享状态。
// 这里不维护独立统计值，只负责选择正确的数据来源，例如：
//
// - worker 数量与 worker 指标来自 `shared.worker_metrics`。
// - 活跃任务数量来自 `OwnedTasks`。
// - 全局队列深度来自注入队列。
// - blocking 线程指标来自 blocking pool。

cfg_unstable_metrics! {
    use crate::runtime::SchedulerMetrics;
}

impl Handle {
    /// 返回 multi-thread runtime 的 worker 数量。
    pub(crate) fn num_workers(&self) -> usize {
        self.shared.worker_metrics.len()
    }

    /// 返回当前仍由运行时拥有的任务数量。
    pub(crate) fn num_alive_tasks(&self) -> usize {
        self.shared.owned.num_alive_tasks()
    }

    /// 返回全局注入队列中的任务数量。
    pub(crate) fn injection_queue_depth(&self) -> usize {
        self.shared.injection_queue_depth()
    }

    /// 返回指定 worker 的底层指标存储。
    pub(crate) fn worker_metrics(&self, worker: usize) -> &WorkerMetrics {
        &self.shared.worker_metrics[worker]
    }

    cfg_unstable_metrics! {
        cfg_64bit_metrics! {
            /// 返回历史累计 spawn 的任务数量。
            pub(crate) fn spawned_tasks_count(&self) -> u64 {
                self.shared.owned.spawned_tasks_count()
            }
        }

        /// 返回当前 blocking pool 中除 multi-thread worker 以外的线程数量。
        pub(crate) fn num_blocking_threads(&self) -> usize {
            // multi-thread worker 当前也通过 `spawn_blocking` 启动，因此需要从
            // blocking pool 总线程数中减去 worker 数量。
            self.blocking_spawner
                .num_threads()
                .saturating_sub(self.num_workers())
        }

        /// 返回当前空闲的 blocking 线程数量。
        pub(crate) fn num_idle_blocking_threads(&self) -> usize {
            self.blocking_spawner.num_idle_threads()
        }

        /// 返回 scheduler 级别的指标存储。
        pub(crate) fn scheduler_metrics(&self) -> &SchedulerMetrics {
            &self.shared.scheduler_metrics
        }

        /// 返回指定 worker 的本地队列深度。
        pub(crate) fn worker_local_queue_depth(&self, worker: usize) -> usize {
            self.shared.worker_local_queue_depth(worker)
        }

        /// 返回 blocking pool 等待队列深度。
        pub(crate) fn blocking_queue_depth(&self) -> usize {
            self.blocking_spawner.queue_depth()
        }
    }
}
