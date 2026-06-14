use crate::runtime::Handle;
use std::time::Duration;

cfg_64bit_metrics! {
    use std::sync::atomic::Ordering::Relaxed;
}

cfg_unstable_metrics! {
    use std::ops::Range;
    use std::thread::ThreadId;
}

/// 运行时指标句柄。
///
/// 这是用户读取运行时指标时最常接触到的入口类型。
///
/// 它内部是引用计数的，因此可以自由克隆；
/// 通常通过 [`Runtime::metrics`] 获取。
///
/// [`Runtime::metrics`]: crate::runtime::Runtime::metrics()
#[derive(Clone, Debug)]
pub struct RuntimeMetrics {
    handle: Handle,
}

impl RuntimeMetrics {
    pub(crate) fn new(handle: Handle) -> RuntimeMetrics {
        RuntimeMetrics { handle }
    }

    /// 返回运行时使用的 worker 线程数量。
    ///
    /// 对多线程运行时来说，这个值通常对应 `runtime::Builder::worker_threads`
    /// 的最终配置结果；对 `current_thread` 运行时来说，这个值永远是 `1`。
    ///
    /// 这个指标回答的是“调度器当前理论上有多少执行 worker”，
    /// 不是“当前总共创建了多少线程”，因此不包含 blocking pool。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::runtime::Handle;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let metrics = Handle::current().metrics();
    ///
    /// let n = metrics.num_workers();
    /// println!("Runtime is using {} workers", n);
    /// # }
    /// ```
    pub fn num_workers(&self) -> usize {
        self.handle.inner.num_workers()
    }

    /// 返回当前运行时中“仍然存活”的任务数量。
    ///
    /// 这个计数在以下时机变化：
    ///
    /// - 任务 spawn 时增加
    /// - 任务退出时减少
    ///
    /// 需要注意，这不是一个强一致快照。
    /// 尤其在多线程运行时里，由于不同线程上的任务创建、退出和指标读取之间存在并发，
    /// 你可能会观察到：
    ///
    /// - 实际上任务都跑完了，但指标还没来得及反映
    /// - 或者指标刚更新，而你观察到的任务状态仍在变化
    ///
    /// 因此它更适合作为趋势观察值，而不是严格同步语义。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::runtime::Handle;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let metrics = Handle::current().metrics();
    ///
    /// let n = metrics.num_alive_tasks();
    /// println!("Runtime has {} alive tasks", n);
    /// # }
    /// ```
    pub fn num_alive_tasks(&self) -> usize {
        self.handle.inner.num_alive_tasks()
    }

    /// 返回当前位于运行时全局队列中的任务数量。
    ///
    /// 进入全局队列的典型任务包括：
    ///
    /// - 从非运行时线程 spawn 或 wake 的任务
    /// - 本地队列 overflow 后被转移出来的任务
    ///
    /// 这个值表示的是“此刻尚未被某个 worker 领取走的全局任务数”，
    /// 因此会随着任务注入与 worker 领取不断上下波动。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::runtime::Handle;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let metrics = Handle::current().metrics();
    ///
    /// let n = metrics.global_queue_depth();
    /// println!("{} tasks currently pending in the runtime's global queue", n);
    /// # }
    /// ```
    pub fn global_queue_depth(&self) -> usize {
        self.handle.inner.injection_queue_depth()
    }

    cfg_64bit_metrics! {
        /// 返回指定 worker 累计“忙碌执行工作”的总时长。
        ///
        /// 这个计时器在运行时创建时从零开始，只增不减。
        ///
        /// 它反映的是：
        ///
        /// - 该 worker 有多少时间在真正处理任务
        /// - 而不是处于 park / idle / 等待状态
        ///
        /// 如果某个 worker 的 busy duration 增长很快，通常说明它负载较高；
        /// 这也意味着它回到 driver 检查外部事件的频率可能更低。
        ///
        /// # 参数
        ///
        /// `worker` 是 worker 索引，范围必须在 `0..num_workers()` 内。
        /// 在同一个 runtime 生命周期里，这个索引会稳定对应同一个 worker。
        ///
        /// # Panic 条件
        ///
        /// 若 `worker >= num_workers()`，则 panic。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::Handle;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let metrics = Handle::current().metrics();
        ///
        /// let n = metrics.worker_total_busy_duration(0);
        /// println!("worker 0 was busy for a total of {:?}", n);
        /// # }
        /// ```
        pub fn worker_total_busy_duration(&self, worker: usize) -> Duration {
            let nanos = self
                .handle
                .inner
                .worker_metrics(worker)
                .busy_duration_total
                .load(Relaxed);
            Duration::from_nanos(nanos)
        }

        /// 返回指定 worker 累计进入 park 的次数。
        ///
        /// 每次 worker 线程在没有更多可立即执行的工作后进入休眠等待，
        /// 这个计数都会加一。
        ///
        /// 这通常意味着：
        ///
        /// - 当前 worker 已经把手头可执行工作处理完
        /// - 正转入 idle / 等待外部事件阶段
        ///
        /// 该计数也是单调递增的，不会减少或重置。
        ///
        /// # 参数
        ///
        /// `worker` 是要查询的 worker 索引，必须在 `0..num_workers()` 内。
        ///
        /// # Panic 条件
        ///
        /// 若 `worker` 非法，则 panic。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::Handle;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let metrics = Handle::current().metrics();
        ///
        /// let n = metrics.worker_park_count(0);
        /// println!("worker 0 parked {} times", n);
        /// # }
        /// ```
        pub fn worker_park_count(&self, worker: usize) -> u64 {
            self.handle
                .inner
                .worker_metrics(worker)
                .park_count
                .load(Relaxed)
        }

        /// 返回指定 worker 的 park/unpark 总计次数。
        ///
        /// 语义是：
        ///
        /// - park 一次，加一
        /// - 之后被 unpark，再加一
        ///
        /// 因此这个计数的奇偶性本身就携带状态信息：
        ///
        /// - 奇数：当前 worker 处于 parked 状态
        /// - 偶数：当前 worker 处于 active 状态
        ///
        /// 它同样只增不减。
        ///
        /// # 参数
        ///
        /// `worker` 是要查询的 worker 索引，必须合法。
        ///
        /// # Panic 条件
        ///
        /// 若 `worker` 非法，则 panic。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::Handle;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let metrics = Handle::current().metrics();
        /// let n = metrics.worker_park_unpark_count(0);
        ///
        /// println!("worker 0 parked and unparked {} times", n);
        ///
        /// if n % 2 == 0 {
        ///     println!("worker 0 is active");
        /// } else {
        ///     println!("worker 0 is parked");
        /// }
        /// # }
        /// ```
        pub fn worker_park_unpark_count(&self, worker: usize) -> u64 {
            self.handle
                .inner
                .worker_metrics(worker)
                .park_unpark_count
                .load(Relaxed)
        }
    }

    cfg_unstable_metrics! {

        /// 返回 runtime 生成的额外线程数量。
        ///
        /// worker 数量通过在 `runtime::Builder` 上配置 `max_blocking_threads` 设置。
        ///
        /// # 示例
        ///
        /// ```
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::runtime::Handle;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let _ = tokio::task::spawn_blocking(move || {
        ///     // 代表计算密集型工作或同步 API 调用。
        ///     1 + 1
        /// }).await;
        /// let metrics = Handle::current().metrics();
        ///
        /// let n = metrics.num_blocking_threads();
        /// println!("Runtime has created {} threads", n);
        /// # }
        /// # }
        /// ```
        pub fn num_blocking_threads(&self) -> usize {
            self.handle.inner.num_blocking_threads()
        }

        #[deprecated = "Renamed to num_alive_tasks"]
        /// 已重命名为 [`RuntimeMetrics::num_alive_tasks`]。
        pub fn active_tasks_count(&self) -> usize {
            self.num_alive_tasks()
        }

        /// 返回 runtime 为 `spawn_blocking` 调用生成的空闲线程数量。
        ///
        /// # 示例
        ///
        /// ```
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::runtime::Handle;
        ///
        /// #[tokio::main]
        /// async fn main() {
        ///     let _ = tokio::task::spawn_blocking(move || {
        ///         // 代表计算密集型工作或同步 API 调用。
        ///         1 + 1
        ///     }).await;
        ///     let metrics = Handle::current().metrics();
        ///
        ///     let n = metrics.num_idle_blocking_threads();
        ///     println!("Runtime has {} idle blocking thread pool threads", n);
        /// }
        /// # }
        /// ```
        pub fn num_idle_blocking_threads(&self) -> usize {
            self.handle.inner.num_idle_blocking_threads()
        }

        /// 返回给定 worker 线程的线程 ID。
        ///
        /// 如果 worker 线程尚未完成启动，返回值为 `None`。
        ///
        /// 如果需要线程的其他信息，例如 native id，可以在 [`on_thread_start`] 中收集，
        /// 并使用 thread id 进行关联。
        ///
        /// [`on_thread_start`]: crate::runtime::Builder::on_thread_start
        ///
        /// # 参数
        ///
        /// `worker` 是要查询的 worker 索引。给定值必须位于 0 到 `num_workers()` 之间。
        /// 该索引唯一标识一个 worker，并会在 runtime 实例整个生命周期内持续标识该 worker。
        ///
        /// # Panics
        ///
        /// 当 `worker` 表示非法 worker，也就是大于或等于 `num_workers()` 时，该方法会 panic。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::Handle;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let metrics = Handle::current().metrics();
        ///
        /// let id = metrics.worker_thread_id(0);
        /// println!("worker 0 has id {:?}", id);
        /// # }
        /// ```
        pub fn worker_thread_id(&self, worker: usize) -> Option<ThreadId> {
            self.handle
                .inner
                .worker_metrics(worker)
                .thread_id()
        }

        /// 已重命名为 [`RuntimeMetrics::global_queue_depth`]。
        #[deprecated = "Renamed to global_queue_depth"]
        #[doc(hidden)]
        pub fn injection_queue_depth(&self) -> usize {
            self.handle.inner.injection_queue_depth()
        }

        /// 返回当前调度在给定 worker 本地队列中的任务数量。
        ///
        /// 从 runtime 线程内部 spawn 或 notify 的任务会使用该 worker 的本地队列调度。
        /// 该指标返回 worker 本地队列中 pending 任务的**当前**数量。因此，随着新任务被调度和处理，
        /// 返回值可能增加或减少。
        ///
        /// # 参数
        ///
        /// `worker` 是要查询的 worker 索引。给定值必须位于 0 到 `num_workers()` 之间。
        /// 该索引唯一标识一个 worker，并会在 runtime 实例整个生命周期内持续标识该 worker。
        ///
        /// # Panics
        ///
        /// 当 `worker` 表示非法 worker，也就是大于或等于 `num_workers()` 时，该方法会 panic。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::Handle;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let metrics = Handle::current().metrics();
        ///
        /// let n = metrics.worker_local_queue_depth(0);
        /// println!("{} tasks currently pending in worker 0's local queue", n);
        /// # }
        /// ```
        pub fn worker_local_queue_depth(&self, worker: usize) -> usize {
            self.handle.inner.worker_local_queue_depth(worker)
        }

        /// 如果 runtime 正在跟踪任务 poll 时间分布，则返回 `true`。
        ///
        /// 默认不 instrument 任务 poll 时间，因为这样做需要每次任务 poll 调用两次
        /// [`Instant::now()`]。构建 runtime 时调用 [`enable_metrics_poll_time_histogram()`]
        /// 可启用该功能。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::{self, Handle};
        ///
        /// fn main() {
        ///     runtime::Builder::new_current_thread()
        ///         .enable_metrics_poll_time_histogram()
        ///         .build()
        ///         .unwrap()
        ///         .block_on(async {
        ///             let metrics = Handle::current().metrics();
        ///             let enabled = metrics.poll_time_histogram_enabled();
        ///
        ///             println!("Tracking task poll time distribution: {:?}", enabled);
        ///         });
        /// }
        /// ```
        ///
        /// [`enable_metrics_poll_time_histogram()`]: crate::runtime::Builder::enable_metrics_poll_time_histogram
        /// [`Instant::now()`]: std::time::Instant::now
        pub fn poll_time_histogram_enabled(&self) -> bool {
            self.handle
                .inner
                .worker_metrics(0)
                .poll_count_histogram
                .is_some()
        }

        #[deprecated(note = "Renamed to `poll_time_histogram_enabled`")]
        #[doc(hidden)]
        pub fn poll_count_histogram_enabled(&self) -> bool {
            self.poll_time_histogram_enabled()
        }

        /// 返回用于跟踪任务 poll 时间分布的 histogram bucket 数量。
        ///
        /// 构建 runtime 时调用 [`metrics_poll_time_histogram_configuration()`] 可配置该值。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::{self, Handle};
        ///
        /// fn main() {
        ///     runtime::Builder::new_current_thread()
        ///         .enable_metrics_poll_time_histogram()
        ///         .build()
        ///         .unwrap()
        ///         .block_on(async {
        ///             let metrics = Handle::current().metrics();
        ///             let buckets = metrics.poll_time_histogram_num_buckets();
        ///
        ///             println!("Histogram buckets: {:?}", buckets);
        ///         });
        /// }
        /// ```
        ///
        /// [`metrics_poll_time_histogram_configuration()`]:
        ///     crate::runtime::Builder::metrics_poll_time_histogram_configuration
        pub fn poll_time_histogram_num_buckets(&self) -> usize {
            self.handle
                .inner
                .worker_metrics(0)
                .poll_count_histogram
                .as_ref()
                .map(|histogram| histogram.num_buckets())
                .unwrap_or_default()
        }

        /// 已弃用。请改用 [`poll_time_histogram_num_buckets()`]。
        ///
        /// [`poll_time_histogram_num_buckets()`]: Self::poll_time_histogram_num_buckets
        #[doc(hidden)]
        #[deprecated(note = "renamed to `poll_time_histogram_num_buckets`.")]
        pub fn poll_count_histogram_num_buckets(&self) -> usize {
            self.poll_time_histogram_num_buckets()
        }

        /// 返回给定 bucket 跟踪的任务 poll 时间范围。
        ///
        /// 构建 runtime 时调用 [`metrics_poll_time_histogram_configuration()`] 可配置该值。
        ///
        /// # Panics
        ///
        /// 如果 `bucket` 表示非法 bucket 索引，也就是大于或等于
        /// `poll_time_histogram_num_buckets()`，该方法会 panic。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::{self, Handle};
        ///
        /// fn main() {
        ///     runtime::Builder::new_current_thread()
        ///         .enable_metrics_poll_time_histogram()
        ///         .build()
        ///         .unwrap()
        ///         .block_on(async {
        ///             let metrics = Handle::current().metrics();
        ///             let buckets = metrics.poll_time_histogram_num_buckets();
        ///
        ///             for i in 0..buckets {
        ///                 let range = metrics.poll_time_histogram_bucket_range(i);
        ///                 println!("Histogram bucket {} range: {:?}", i, range);
        ///             }
        ///         });
        /// }
        /// ```
        ///
        /// [`metrics_poll_time_histogram_configuration()`]:
        ///     crate::runtime::Builder::metrics_poll_time_histogram_configuration
        #[track_caller]
        pub fn poll_time_histogram_bucket_range(&self, bucket: usize) -> Range<Duration> {
            self.handle
                .inner
                .worker_metrics(0)
                .poll_count_histogram
                .as_ref()
                .map(|histogram| {
                    let range = histogram.bucket_range(bucket);
                    std::ops::Range {
                        start: Duration::from_nanos(range.start),
                        end: Duration::from_nanos(range.end),
                    }
                })
                .unwrap_or_default()
        }

        /// 已弃用。请改用 [`poll_time_histogram_bucket_range()`]。
        ///
        /// [`poll_time_histogram_bucket_range()`]: Self::poll_time_histogram_bucket_range
        #[track_caller]
        #[doc(hidden)]
        #[deprecated(note = "renamed to `poll_time_histogram_bucket_range`")]
        pub fn poll_count_histogram_bucket_range(&self, bucket: usize) -> Range<Duration> {
            self.poll_time_histogram_bucket_range(bucket)
        }

        /// 返回当前通过 `spawn_blocking` 生成并调度在 blocking 线程池中的任务数量。
        ///
        /// 该指标返回 blocking 线程池中 pending 任务的**当前**数量。因此，随着新任务被调度和处理，
        /// 返回值可能增加或减少。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::Handle;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let metrics = Handle::current().metrics();
        ///
        /// let n = metrics.blocking_queue_depth();
        /// println!("{} tasks currently pending in the blocking thread pool", n);
        /// # }
        /// ```
        pub fn blocking_queue_depth(&self) -> usize {
            self.handle.inner.blocking_queue_depth()
        }
    }

    feature! {
        #![all(
            tokio_unstable,
            target_has_atomic = "64"
        )]
        /// 返回该 runtime 创建以来生成的任务数量。
        ///
        /// 该计数在 runtime 创建时从零开始，每次生成任务时加一。
        ///
        /// 该计数器单调递增，永不递减或重置为零。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::Handle;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let metrics = Handle::current().metrics();
        ///
        /// let n = metrics.spawned_tasks_count();
        /// println!("Runtime has had {} tasks spawned", n);
        /// # }
        /// ```
        pub fn spawned_tasks_count(&self) -> u64 {
            self.handle.inner.spawned_tasks_count()
        }

        /// 返回从 runtime **外部**调度的任务数量。
        ///
        /// remote schedule count 在 runtime 创建时从零开始，每当任务从 runtime **外部**
        /// 被唤醒时加一。这通常意味着任务从非 runtime 线程生成或通知，并且必须使用 Runtime 的
        /// injection queue 入队；这种路径通常较慢。
        ///
        /// 该计数器单调递增，永不递减或重置为零。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::Handle;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let metrics = Handle::current().metrics();
        ///
        /// let n = metrics.remote_schedule_count();
        /// println!("{} tasks were scheduled from outside the runtime", n);
        /// # }
        /// ```
        pub fn remote_schedule_count(&self) -> u64 {
            self.handle
                .inner
                .scheduler_metrics()
                .remote_schedule_count
                .load(Relaxed)
        }

        /// 返回任务耗尽 task budget 后被迫让出回调度器的次数。
        ///
        /// 该计数在 runtime 创建时从零开始，每当任务因耗尽 budget 而让出时加一。
        ///
        /// 该计数器单调递增，永不递减或重置为零。
        pub fn budget_forced_yield_count(&self) -> u64 {
            self.handle
                .inner
                .scheduler_metrics()
                .budget_forced_yield_count
                .load(Relaxed)
        }

        /// 返回给定 worker 线程 unpark 后未执行任何工作就再次 park 的次数。
        ///
        /// worker no-op count 在 runtime 创建时从零开始。每当 worker unpark 线程后发现没有新工作、
        /// 随即重新休眠时，该计数加一。这表示一次 false-positive wake up。
        ///
        /// 该计数器单调递增，永不递减或重置为零。
        ///
        /// # 参数
        ///
        /// `worker` 是要查询的 worker 索引。给定值必须位于 0 到 `num_workers()` 之间。
        /// 该索引唯一标识一个 worker，并会在 runtime 实例整个生命周期内持续标识该 worker。
        ///
        /// # Panics
        ///
        /// 当 `worker` 表示非法 worker，也就是大于或等于 `num_workers()` 时，该方法会 panic。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::Handle;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let metrics = Handle::current().metrics();
        ///
        /// let n = metrics.worker_noop_count(0);
        /// println!("worker 0 had {} no-op unparks", n);
        /// # }
        /// ```
        pub fn worker_noop_count(&self, worker: usize) -> u64 {
            self.handle
                .inner
                .worker_metrics(worker)
                .noop_count
                .load(Relaxed)
        }

        /// 返回给定 worker 线程从另一个 worker 线程窃取的任务数量。
        ///
        /// 该指标只适用于**多线程** runtime；使用 current-thread runtime 时始终返回 `0`。
        ///
        /// worker steal count 在 runtime 创建时从零开始。每当 worker 处理完自身 scheduled queue，
        /// 并成功从另一个 worker 窃取 `N` 个额外 pending 任务时，该计数增加 `N`。
        ///
        /// 该计数器单调递增，永不递减或重置为零。
        ///
        /// # 参数
        ///
        /// `worker` 是要查询的 worker 索引。给定值必须位于 0 到 `num_workers()` 之间。
        /// 该索引唯一标识一个 worker，并会在 runtime 实例整个生命周期内持续标识该 worker。
        ///
        /// # Panics
        ///
        /// 当 `worker` 表示非法 worker，也就是大于或等于 `num_workers()` 时，该方法会 panic。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::Handle;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let metrics = Handle::current().metrics();
        ///
        /// let n = metrics.worker_steal_count(0);
        /// println!("worker 0 has stolen {} tasks", n);
        /// # }
        /// ```
        pub fn worker_steal_count(&self, worker: usize) -> u64 {
            self.handle
                .inner
                .worker_metrics(worker)
                .steal_count
                .load(Relaxed)
        }

        /// 返回给定 worker 线程从另一个 worker 线程窃取任务的次数。
        ///
        /// 该指标只适用于**多线程** runtime；使用 current-thread runtime 时始终返回 `0`。
        ///
        /// worker steal count 在 runtime 创建时从零开始。每当 worker 处理完自身 scheduled queue，
        /// 并成功从另一个 worker 窃取更多 pending 任务时，该计数加一。
        ///
        /// 该计数器单调递增，永不递减或重置为零。
        ///
        /// # 参数
        ///
        /// `worker` 是要查询的 worker 索引。给定值必须位于 0 到 `num_workers()` 之间。
        /// 该索引唯一标识一个 worker，并会在 runtime 实例整个生命周期内持续标识该 worker。
        ///
        /// # Panics
        ///
        /// 当 `worker` 表示非法 worker，也就是大于或等于 `num_workers()` 时，该方法会 panic。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::Handle;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let metrics = Handle::current().metrics();
        ///
        /// let n = metrics.worker_steal_operations(0);
        /// println!("worker 0 has stolen tasks {} times", n);
        /// # }
        /// ```
        pub fn worker_steal_operations(&self, worker: usize) -> u64 {
            self.handle
                .inner
                .worker_metrics(worker)
                .steal_operations
                .load(Relaxed)
        }

        /// 返回给定 worker 线程已 poll 的任务数量。
        ///
        /// worker poll count 在 runtime 创建时从零开始。每当 worker poll 一个已调度任务时加一。
        ///
        /// 该计数器单调递增，永不递减或重置为零。
        ///
        /// # 参数
        ///
        /// `worker` 是要查询的 worker 索引。给定值必须位于 0 到 `num_workers()` 之间。
        /// 该索引唯一标识一个 worker，并会在 runtime 实例整个生命周期内持续标识该 worker。
        ///
        /// # Panics
        ///
        /// 当 `worker` 表示非法 worker，也就是大于或等于 `num_workers()` 时，该方法会 panic。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::Handle;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let metrics = Handle::current().metrics();
        ///
        /// let n = metrics.worker_poll_count(0);
        /// println!("worker 0 has polled {} tasks", n);
        /// # }
        /// ```
        pub fn worker_poll_count(&self, worker: usize) -> u64 {
            self.handle
                .inner
                .worker_metrics(worker)
                .poll_count
                .load(Relaxed)
        }

        /// 返回从 runtime **内部**调度到给定 worker 本地队列上的任务数量。
        ///
        /// local schedule count 在 runtime 创建时从零开始。每当给定 worker 上的任务从 runtime
        /// **内部**被唤醒时加一。这通常意味着任务从 runtime 线程内部生成或通知，并会进入
        /// worker-local queue。
        ///
        /// 该计数器单调递增，永不递减或重置为零。
        ///
        /// # 参数
        ///
        /// `worker` 是要查询的 worker 索引。给定值必须位于 0 到 `num_workers()` 之间。
        /// 该索引唯一标识一个 worker，并会在 runtime 实例整个生命周期内持续标识该 worker。
        ///
        /// # Panics
        ///
        /// 当 `worker` 表示非法 worker，也就是大于或等于 `num_workers()` 时，该方法会 panic。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::Handle;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let metrics = Handle::current().metrics();
        ///
        /// let n = metrics.worker_local_schedule_count(0);
        /// println!("{} tasks were scheduled on the worker's local queue", n);
        /// # }
        /// ```
        pub fn worker_local_schedule_count(&self, worker: usize) -> u64 {
            self.handle
                .inner
                .worker_metrics(worker)
                .local_schedule_count
                .load(Relaxed)
        }

        /// 返回给定 worker 线程填满其本地队列的次数。
        ///
        /// 该指标只适用于**多线程**调度器。
        ///
        /// worker overflow count 在 runtime 创建时从零开始。每当 worker 尝试在本地调度任务，
        /// 但本地队列已满时，该计数加一。发生这种情况时，本地队列的一半会移动到 injection queue。
        ///
        /// 该计数器单调递增，永不递减或重置为零。
        ///
        /// # 参数
        ///
        /// `worker` 是要查询的 worker 索引。给定值必须位于 0 到 `num_workers()` 之间。
        /// 该索引唯一标识一个 worker，并会在 runtime 实例整个生命周期内持续标识该 worker。
        ///
        /// # Panics
        ///
        /// 当 `worker` 表示非法 worker，也就是大于或等于 `num_workers()` 时，该方法会 panic。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::Handle;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let metrics = Handle::current().metrics();
        ///
        /// let n = metrics.worker_overflow_count(0);
        /// println!("worker 0 has overflowed its queue {} times", n);
        /// # }
        /// ```
        pub fn worker_overflow_count(&self, worker: usize) -> u64 {
            self.handle
                .inner
                .worker_metrics(worker)
                .overflow_count
                .load(Relaxed)
        }

        /// 返回给定 worker poll 任务且 poll duration 落在给定 bucket 范围内的次数。
        ///
        /// 每个 worker 都维护自己的 histogram，且每个 bucket 的计数在 runtime 创建时从零开始。
        /// 每当 worker poll 一个任务时，它会记录该任务 poll 耗时，并将对应 bucket 加一。
        ///
        /// 每个 bucket 都是单调递增计数器，永不递减或重置为零。
        ///
        /// # 参数
        ///
        /// `worker` 是要查询的 worker 索引。给定值必须位于 0 到 `num_workers()` 之间。
        /// 该索引唯一标识一个 worker，并会在 runtime 实例整个生命周期内持续标识该 worker。
        ///
        /// `bucket` 是要查询的 bucket 索引。bucket 作用域限定在 worker 内。调用
        /// [`poll_time_histogram_bucket_range()`] 可查询该 bucket 表示的范围。
        /// 每个 worker 都维护相同的 bucket 范围。
        ///
        /// # Panics
        ///
        /// 当 `worker` 表示非法 worker（即大于或等于 `num_workers()`），或 `bucket`
        /// 表示非法 bucket 时，该方法会 panic。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::{self, Handle};
        ///
        /// fn main() {
        ///     runtime::Builder::new_current_thread()
        ///         .enable_metrics_poll_time_histogram()
        ///         .build()
        ///         .unwrap()
        ///         .block_on(async {
        ///             let metrics = Handle::current().metrics();
        ///             let buckets = metrics.poll_time_histogram_num_buckets();
        ///
        ///             for worker in 0..metrics.num_workers() {
        ///                 for i in 0..buckets {
        ///                     let count = metrics.poll_time_histogram_bucket_count(worker, i);
        ///                     println!("Poll count {}", count);
        ///                 }
        ///             }
        ///         });
        /// }
        /// ```
        ///
        /// [`poll_time_histogram_bucket_range()`]: crate::runtime::RuntimeMetrics::poll_time_histogram_bucket_range
        #[track_caller]
        pub fn poll_time_histogram_bucket_count(&self, worker: usize, bucket: usize) -> u64 {
            self.handle
                .inner
                .worker_metrics(worker)
                .poll_count_histogram
                .as_ref()
                .map(|histogram| histogram.get(bucket))
                .unwrap_or_default()
        }

        #[doc(hidden)]
        #[deprecated(note = "use `poll_time_histogram_bucket_count` instead")]
        pub fn poll_count_histogram_bucket_count(&self, worker: usize, bucket: usize) -> u64 {
            self.poll_time_histogram_bucket_count(worker, bucket)
        }

        /// 返回任务 poll 的平均耗时，单位为纳秒。
        ///
        /// 这是指数加权移动平均值。目前该指标只由多线程 runtime 提供。
        ///
        /// # 参数
        ///
        /// `worker` 是要查询的 worker 索引。给定值必须位于 0 到 `num_workers()` 之间。
        /// 该索引唯一标识一个 worker，并会在 runtime 实例整个生命周期内持续标识该 worker。
        ///
        /// # Panics
        ///
        /// 当 `worker` 表示非法 worker，也就是大于或等于 `num_workers()` 时，该方法会 panic。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::runtime::Handle;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let metrics = Handle::current().metrics();
        ///
        /// let n = metrics.worker_mean_poll_time(0);
        /// println!("worker 0 has a mean poll time of {:?}", n);
        /// # }
        /// ```
        #[track_caller]
        pub fn worker_mean_poll_time(&self, worker: usize) -> Duration {
            let nanos = self
                .handle
                .inner
                .worker_metrics(worker)
                .mean_poll_time
                .load(Relaxed);
            Duration::from_nanos(nanos)
        }
    }

    feature! {
        #![all(
            tokio_unstable,
            target_has_atomic = "64",
            feature = "net"
        )]
            /// 返回已经注册到 runtime I/O driver 的文件描述符数量。
            ///
            /// # 示例
            ///
            /// ```
            /// use tokio::runtime::Handle;
            ///
            /// #[tokio::main]
            /// async fn main() {
            ///     let metrics = Handle::current().metrics();
            ///
            ///     let registered_fds = metrics.io_driver_fd_registered_count();
            ///     println!("{} fds have been registered with the runtime's I/O driver.", registered_fds);
            ///
            ///     let deregistered_fds = metrics.io_driver_fd_deregistered_count();
            ///
            ///     let current_fd_count = registered_fds - deregistered_fds;
            ///     println!("{} fds are currently registered by the runtime's I/O driver.", current_fd_count);
            /// }
            /// ```
            pub fn io_driver_fd_registered_count(&self) -> u64 {
                self.with_io_driver_metrics(|m| {
                    m.fd_registered_count.load(Relaxed)
                })
            }

            /// 返回已经从 runtime I/O driver 注销的文件描述符数量。
            ///
            /// # 示例
            ///
            /// ```
            /// use tokio::runtime::Handle;
            ///
            /// #[tokio::main]
            /// async fn main() {
            ///     let metrics = Handle::current().metrics();
            ///
            ///     let n = metrics.io_driver_fd_deregistered_count();
            ///     println!("{} fds have been deregistered by the runtime's I/O driver.", n);
            /// }
            /// ```
            pub fn io_driver_fd_deregistered_count(&self) -> u64 {
                self.with_io_driver_metrics(|m| {
                    m.fd_deregistered_count.load(Relaxed)
                })
            }

            /// 返回 runtime I/O driver 已处理的 ready event 数量。
            ///
            /// # 示例
            ///
            /// ```
            /// use tokio::runtime::Handle;
            ///
            /// #[tokio::main]
            /// async fn main() {
            ///     let metrics = Handle::current().metrics();
            ///
            ///     let n = metrics.io_driver_ready_count();
            ///     println!("{} ready events processed by the runtime's I/O driver.", n);
            /// }
            /// ```
            pub fn io_driver_ready_count(&self) -> u64 {
                self.with_io_driver_metrics(|m| m.ready_count.load(Relaxed))
            }

            fn with_io_driver_metrics<F>(&self, f: F) -> u64
            where
                F: Fn(&super::IoDriverMetrics) -> u64,
            {
                // TODO：确认这里是否应该返回 0；大多数 metrics 都始终递增，
                // 因此这会破坏该保证。
                self.handle
                    .inner
                    .driver()
                    .io
                    .as_ref()
                    .map(|h| f(&h.metrics))
                    .unwrap_or(0)
            }
    }
}
