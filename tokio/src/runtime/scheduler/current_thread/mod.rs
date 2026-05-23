use crate::loom::sync::atomic::AtomicBool;
use crate::loom::sync::Arc;
use crate::runtime::driver::{self, Driver};
use crate::runtime::scheduler::{self, Defer, Inject};
use crate::runtime::task::{
    self, JoinHandle, OwnedTasks, Schedule, SpawnLocation, Task, TaskHarnessScheduleHooks,
};
use crate::runtime::{
    blocking, context, Config, MetricsBatch, SchedulerMetrics, TaskHooks, TaskMeta, WorkerMetrics,
};
use crate::sync::notify::Notify;
use crate::util::atomic_cell::AtomicCell;
use crate::util::{waker_ref, RngSeedGenerator, Wake, WakerRef};

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::{poll_fn, Future};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Release};
use std::task::Poll::{Pending, Ready};
use std::task::Waker;
use std::thread::ThreadId;
use std::time::Duration;
use std::{fmt, thread};

/// 单线程调度器（current_thread）
///
/// 在调用 block_on 的线程上执行所有任务，不创建额外线程。
/// 适用于：
///   - 单线程环境（嵌入式、WASM）
///   - 需要 non-Send 任务的场景（LocalSet）
///   - 低延迟场景（无线程切换开销）
///
/// # 与多线程调度器的区别
///
/// - 没有工作窃取（单线程，无需竞争）
/// - 没有 LIFO 槽（使用 VecDeque，FIFO 顺序）
/// - 支持 non-Send 任务（通过 LocalOwnedTasks）
/// - block_on 驱动整个调度器（而非独立的 worker 线程）
///
/// # Core 转移机制
///
/// Core 存储在 AtomicCell 中，允许在线程间转移。
/// 当多个线程竞争 block_on 时，只有一个线程能获取 Core 并执行调度，
/// 其他线程通过 notify 等待 Core 可用或 Future 完成。
pub(crate) struct CurrentThread {
    /// 调度器核心数据（通过 AtomicCell 支持线程间转移）
    core: AtomicCell<Core>,

    /// 用于通知其他线程 Core 已可用（block_on 完成时触发）
    notify: Notify,
}

/// 单线程调度器句柄
pub(crate) struct Handle {
    /// 运行时名称（用于调试和指标）
    name: Option<String>,

    /// 跨线程共享的调度器状态（注入队列、任务列表等）
    shared: Shared,

    /// 资源驱动器句柄（I/O、时间）
    pub(crate) driver: driver::Handle,

    /// 阻塞线程池 spawner（用于 spawn_blocking）
    pub(crate) blocking_spawner: blocking::Spawner,

    /// 随机数生成器种子
    pub(crate) seed_generator: RngSeedGenerator,

    /// 用户提供的任务生命周期 hooks
    pub(crate) task_hooks: TaskHooks,

    /// 若为 LocalRuntime，记录拥有线程的 ID（防止跨线程访问）
    pub(crate) local_tid: Option<ThreadId>,
}

/// 调度器核心数据（执行调度所需的所有状态）。
///
/// 通过 AtomicCell 在线程间转移：
///   - block_on 调用时从 AtomicCell 取出
///   - block_on 返回时放回 AtomicCell
///   - block_in_place 时转移给新线程
struct Core {
    /// 本地任务队列（FIFO 顺序，VecDeque 支持高效的头部弹出）
    tasks: VecDeque<Notified>,

    /// 调度计数器，每次主循环迭代递增（用于定期检查全局队列）
    tick: u32,

    /// 资源驱动器（I/O、时间）。
    /// park 前取出，park 后放回（满足借用检查器要求）。
    driver: Option<Driver>,

    /// 运行时指标批次（定期提交到 WorkerMetrics）
    metrics: MetricsBatch,

    /// 检查全局注入队列的频率（每隔多少个 tick 检查一次）
    global_queue_interval: u32,

    /// 是否有未处理的 panic（配置了 shutdown_on_unhandled_panic 时使用）
    unhandled_panic: bool,
}

/// 跨线程共享的调度器状态
struct Shared {
    /// 全局注入队列（从非 worker 线程 spawn 的任务放入此队列）
    inject: Inject<Arc<Handle>>,

    /// 所有活跃任务的所有权集合（关闭时批量取消）
    owned: OwnedTasks<Arc<Handle>>,

    /// 标记 block_on 线程是否已被唤醒（防止重复唤醒）
    woken: AtomicBool,

    /// 调度器配置选项
    config: Config,

    /// 调度器级别的运行时指标
    scheduler_metrics: SchedulerMetrics,

    /// 单线程调度器只有一个 worker，因此只有一个 WorkerMetrics
    worker_metrics: WorkerMetrics,
}

/// 线程局部上下文（存储在 CONTEXT 线程局部变量中）
///
/// pub(crate) 以便存储在 runtime::context 中。
pub(crate) struct Context {
    /// 调度器句柄（用于 spawn 等操作）
    handle: Arc<Handle>,

    /// 调度器核心（持有此字段的线程可以执行调度）。
    /// RefCell 允许在不可变引用下修改（单线程，无并发）。
    core: RefCell<Option<Box<Core>>>,

    /// 延迟唤醒队列（yield_now 产生的 Waker）
    pub(crate) defer: Defer,
}

/// 已通知任务句柄类型别名
type Notified = task::Notified<Arc<Handle>>;

/// 本地任务队列初始容量
const INITIAL_CAPACITY: usize = 64;

/// 默认全局队列检查间隔（每 31 个 tick 检查一次全局注入队列）。
/// 临时常量，后续会与多线程调度器统一调优逻辑。
const DEFAULT_GLOBAL_QUEUE_INTERVAL: u32 = 31;

impl CurrentThread {
    /// 创建单线程调度器，返回 (CurrentThread, Arc<Handle>) 对。
    pub(crate) fn new(
        driver: Driver,
        driver_handle: driver::Handle,
        blocking_spawner: blocking::Spawner,
        seed_generator: RngSeedGenerator,
        config: Config,
        local_tid: Option<ThreadId>,
        name: Option<String>,
    ) -> (CurrentThread, Arc<Handle>) {
        let worker_metrics = WorkerMetrics::from_config(&config);
        worker_metrics.set_thread_id(thread::current().id());

        // Get the configured global queue interval, or use the default.
        let global_queue_interval = config
            .global_queue_interval
            .unwrap_or(DEFAULT_GLOBAL_QUEUE_INTERVAL);

        let handle = Arc::new(Handle {
            name,
            task_hooks: TaskHooks {
                task_spawn_callback: config.before_spawn.clone(),
                task_terminate_callback: config.after_termination.clone(),
                #[cfg(tokio_unstable)]
                before_poll_callback: config.before_poll.clone(),
                #[cfg(tokio_unstable)]
                after_poll_callback: config.after_poll.clone(),
            },
            shared: Shared {
                inject: Inject::new(),
                owned: OwnedTasks::new(1),
                woken: AtomicBool::new(false),
                config,
                scheduler_metrics: SchedulerMetrics::new(),
                worker_metrics,
            },
            driver: driver_handle,
            blocking_spawner,
            seed_generator,
            local_tid,
        });

        let core = AtomicCell::new(Some(Box::new(Core {
            tasks: VecDeque::with_capacity(INITIAL_CAPACITY),
            tick: 0,
            driver: Some(driver),
            metrics: MetricsBatch::new(&handle.shared.worker_metrics),
            global_queue_interval,
            unhandled_panic: false,
        })));

        let scheduler = CurrentThread {
            core,
            notify: Notify::new(),
        };

        (scheduler, handle)
    }

    /// 在当前线程上阻塞执行 Future，同时驱动所有 spawn 的任务。
    ///
    /// 这是单线程调度器的核心入口。
    ///
    /// 流程：
    ///   1. 进入运行时上下文（enter_runtime）
    ///   2. 尝试获取 Core（take_core）
    ///      - 成功：直接在当前线程上执行调度循环（core.block_on）
    ///      - 失败（Core 被其他线程持有）：
    ///        等待 notify 通知（Core 可用）或 Future 完成
    ///   3. 循环直到 Future 完成
    #[track_caller]
    pub(crate) fn block_on<F: Future>(&self, handle: &scheduler::Handle, future: F) -> F::Output {
        pin!(future);

        crate::runtime::context::enter_runtime(handle, false, |blocking| {
            let handle = handle.as_current_thread();

            // Attempt to steal the scheduler core and block_on the future if we can
            // there, otherwise, lets select on a notification that the core is
            // available or the future is complete.
            loop {
                if let Some(core) = self.take_core(handle) {
                    handle
                        .shared
                        .worker_metrics
                        .set_thread_id(thread::current().id());
                    return core.block_on(future);
                } else {
                    let notified = self.notify.notified();
                    pin!(notified);

                    if let Some(out) = blocking
                        .block_on(poll_fn(|cx| {
                            if notified.as_mut().poll(cx).is_ready() {
                                return Ready(None);
                            }

                            if let Ready(out) = future.as_mut().poll(cx) {
                                return Ready(Some(out));
                            }

                            Pending
                        }))
                        .expect("Failed to `Enter::block_on`")
                    {
                        return out;
                    }
                }
            }
        })
    }

    fn take_core(&self, handle: &Arc<Handle>) -> Option<CoreGuard<'_>> {
        let core = self.core.take()?;

        Some(CoreGuard {
            context: scheduler::Context::CurrentThread(Context {
                handle: handle.clone(),
                core: RefCell::new(Some(core)),
                defer: Defer::new(),
            }),
            scheduler: self,
        })
    }

    pub(crate) fn shutdown(&mut self, handle: &scheduler::Handle) {
        let handle = handle.as_current_thread();

        // Avoid a double panic if we are currently panicking and
        // the lock may be poisoned.

        let core = match self.take_core(handle) {
            Some(core) => core,
            None if std::thread::panicking() => return,
            None => panic!("Oh no! We never placed the Core back, this is a bug!"),
        };

        // Check that the thread-local is not being destroyed
        let tls_available = context::with_current(|_| ()).is_ok();

        if tls_available {
            core.enter(|core, _context| {
                let core = shutdown2(core, handle);
                (core, ())
            });
        } else {
            // Shutdown without setting the context. `tokio::spawn` calls will
            // fail, but those will fail either way because the thread-local is
            // not available anymore.
            let context = core.context.expect_current_thread();
            let core = context.core.borrow_mut().take().unwrap();

            let core = shutdown2(core, handle);
            *context.core.borrow_mut() = Some(core);
        }
    }
}

fn shutdown2(mut core: Box<Core>, handle: &Handle) -> Box<Core> {
    // Drain the OwnedTasks collection. This call also closes the
    // collection, ensuring that no tasks are ever pushed after this
    // call returns.
    handle.shared.owned.close_and_shutdown_all(0);

    // Drain local queue
    // We already shut down every task, so we just need to drop the task.
    while let Some(task) = core.next_local_task(handle) {
        drop(task);
    }

    // Close the injection queue
    handle.shared.inject.close();

    // Drain remote queue
    while let Some(task) = handle.shared.inject.pop() {
        drop(task);
    }

    assert!(handle.shared.owned.is_empty());

    // Submit metrics
    core.submit_metrics(handle);

    // Shutdown the resource drivers
    if let Some(driver) = core.driver.as_mut() {
        driver.shutdown(&handle.driver);
    }

    core
}

impl fmt::Debug for CurrentThread {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("CurrentThread").finish()
    }
}

// ===== impl Core =====

impl Core {
    /// 递增 tick 计数器（回绕安全）
    fn tick(&mut self) {
        self.tick = self.tick.wrapping_add(1);
    }

    /// 获取下一个待执行的任务。
    ///
    /// 策略：每隔 global_queue_interval 个 tick 优先检查全局注入队列，
    /// 防止全局队列中的任务长时间得不到执行（饥饿）。
    /// 其他时候优先从本地队列取（FIFO 顺序）。
    fn next_task(&mut self, handle: &Handle) -> Option<Notified> {
        if self.tick % self.global_queue_interval == 0 {
            // 定期优先检查全局队列（防止饥饿）
            handle
                .next_remote_task()
                .or_else(|| self.next_local_task(handle))
        } else {
            // 优先本地队列，本地为空时检查全局队列
            self.next_local_task(handle)
                .or_else(|| handle.next_remote_task())
        }
    }

    /// 从本地队列头部弹出一个任务（FIFO 顺序）
    fn next_local_task(&mut self, handle: &Handle) -> Option<Notified> {
        let ret = self.tasks.pop_front();
        handle
            .shared
            .worker_metrics
            .set_queue_depth(self.tasks.len());
        ret
    }

    /// 将任务推入本地队列尾部
    fn push_task(&mut self, handle: &Handle, task: Notified) {
        self.tasks.push_back(task);
        self.metrics.inc_local_schedule_count();
        handle
            .shared
            .worker_metrics
            .set_queue_depth(self.tasks.len());
    }

    /// 提交本批次的运行时指标
    fn submit_metrics(&mut self, handle: &Handle) {
        self.metrics.submit(&handle.shared.worker_metrics, 0);
    }
}

#[cfg(feature = "taskdump")]
fn wake_deferred_tasks_and_free(context: &Context) {
    let wakers = context.defer.take_deferred();
    for waker in wakers {
        waker.wake();
    }
}

// ===== impl Context =====

impl Context {
    /// 在线程局部上下文中执行任务（将 core 存入上下文，执行 f，取回 core）。
    ///
    /// 任务执行期间 core 存储在 RefCell 中，允许任务内部访问调度器
    /// （如 spawn 新任务、yield_now 等）。
    /// 执行完成后取回 core，继续调度循环。
    fn run_task<R>(&self, mut core: Box<Core>, f: impl FnOnce() -> R) -> (Box<Core>, R) {
        core.metrics.start_poll();
        let mut ret = self.enter(core, || crate::task::coop::budget(f));
        ret.0.metrics.end_poll();
        ret
    }

    /// 休眠当前线程，等待 I/O 事件、定时器事件或新任务通知。
    ///
    /// 步骤：
    ///   1. 从 core 取出 driver（park 期间 driver 不在 core 中）
    ///   2. 执行 before_park hook（若已配置）
    ///   3. 若无待处理工作，真正休眠（park_internal）
    ///   4. 执行 after_unpark hook（若已配置）
    ///   5. 将 driver 放回 core
    fn park(&self, mut core: Box<Core>, handle: &Handle) -> Box<Core> {
        let mut driver = core.driver.take().expect("driver missing");

        if let Some(f) = &handle.shared.config.before_park {
            let (c, ()) = self.enter(core, || f());
            core = c;
        }

        // If `before_park` spawns a task (or otherwise schedules work for us), then we should not
        // park the thread.
        if !self.has_pending_work(&core) {
            // Park until the thread is signaled
            core.metrics.about_to_park();
            core.submit_metrics(handle);

            core = self.park_internal(core, handle, &mut driver, None);

            core.metrics.unparked();
            core.submit_metrics(handle);
        }

        if let Some(f) = &handle.shared.config.after_unpark {
            let (c, ()) = self.enter(core, || f());
            core = c;
        }

        core.driver = Some(driver);
        core
    }

    /// 零超时 park：让 I/O 驱动器运行一次但不真正休眠（用于维护 tick）
    fn park_yield(&self, mut core: Box<Core>, handle: &Handle) -> Box<Core> {
        let mut driver = core.driver.take().expect("driver missing");

        core.submit_metrics(handle);

        core = self.park_internal(core, handle, &mut driver, Some(Duration::from_millis(0)));

        core.driver = Some(driver);
        core
    }

    /// 检查是否有待处理的工作（本地队列、延迟队列、或已被唤醒）
    fn has_pending_work(&self, core: &Core) -> bool {
        !core.tasks.is_empty() || !self.defer.is_empty() || self.handle.shared.woken.load(Acquire)
    }

    /// park 的内部实现：将 core 存入上下文，调用驱动器 park，唤醒延迟任务。
    fn park_internal(
        &self,
        core: Box<Core>,
        handle: &Handle,
        driver: &mut Driver,
        duration: Option<Duration>,
    ) -> Box<Core> {
        let (core, ()) = self.enter(core, || {
            match duration {
                Some(dur) => driver.park_timeout(&handle.driver, dur),
                None => driver.park(&handle.driver),
            }
            self.defer.wake();
        });

        core
    }

    /// 将 core 存入线程局部上下文，执行 f，取回 core。
    ///
    /// 这是单线程调度器的核心原语：
    ///   - 任务执行期间 core 存储在 RefCell 中
    ///   - 任务内部可以通过上下文访问调度器（spawn、yield_now 等）
    ///   - f 执行完成后取回 core，继续调度循环
    fn enter<R>(&self, core: Box<Core>, f: impl FnOnce() -> R) -> (Box<Core>, R) {
        // 将 core 存入线程局部上下文（更高层有 drop-guard 保证取回）
        *self.core.borrow_mut() = Some(core);

        // 执行闭包（任务 poll、park 等操作）
        let ret = f();

        // 取回 core（若 core 为 None，说明有 bug）
        let core = self.core.borrow_mut().take().expect("core missing");
        (core, ret)
    }

    /// 将 Waker 加入延迟队列（yield_now 使用）
    pub(crate) fn defer(&self, waker: &Waker) {
        self.defer.defer(waker);
    }
}

// ===== impl Handle =====

impl Handle {
    /// 将 Send Future 作为新任务 spawn 到单线程调度器。
    ///
    /// 流程与多线程调度器相同：
    ///   1. OwnedTasks::bind 分配任务内存，绑定到 OwnedTasks
    ///   2. task_hooks.spawn 触发 spawn hook
    ///   3. schedule(notified) 将任务提交到运行队列
    #[track_caller]
    pub(crate) fn spawn<F>(
        me: &Arc<Self>,
        future: F,
        id: crate::runtime::task::Id,
        spawned_at: SpawnLocation,
    ) -> JoinHandle<F::Output>
    where
        F: crate::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let (handle, notified) = me.shared.owned.bind(future, me.clone(), id, spawned_at);

        me.task_hooks.spawn(&TaskMeta {
            id,
            spawned_at,
            _phantom: Default::default(),
        });

        if let Some(notified) = notified {
            me.schedule(notified);
        }

        handle
    }

    /// Spawn a task which isn't safe to send across thread boundaries onto the runtime.
    ///
    /// # Safety
    ///
    /// This should only be used when this is a `LocalRuntime` or in another case where the runtime
    /// provably cannot be driven from or moved to different threads from the one on which the task
    /// is spawned.
    #[track_caller]
    pub(crate) unsafe fn spawn_local<F>(
        me: &Arc<Self>,
        future: F,
        id: crate::runtime::task::Id,
        spawned_at: SpawnLocation,
    ) -> JoinHandle<F::Output>
    where
        F: crate::future::Future + 'static,
        F::Output: 'static,
    {
        // Safety: the caller guarantees that this is only called on a `LocalRuntime`.
        let (handle, notified) = unsafe {
            me.shared
                .owned
                .bind_local(future, me.clone(), id, spawned_at)
        };

        me.task_hooks.spawn(&TaskMeta {
            id,
            spawned_at,
            _phantom: Default::default(),
        });

        if let Some(notified) = notified {
            me.schedule(notified);
        }

        handle
    }

    /// Capture a snapshot of this runtime's state.
    #[cfg(all(
        tokio_unstable,
        feature = "taskdump",
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86", target_arch = "x86_64")
    ))]
    pub(crate) fn dump(&self) -> crate::runtime::Dump {
        use crate::runtime::dump;
        use task::trace::trace_current_thread;

        let mut traces = vec![];

        // todo: how to make this work outside of a runtime context?
        context::with_scheduler(|maybe_context| {
            // drain the local queue
            let context = if let Some(context) = maybe_context {
                context.expect_current_thread()
            } else {
                return;
            };
            let mut maybe_core = context.core.borrow_mut();
            let core = if let Some(core) = maybe_core.as_mut() {
                core
            } else {
                return;
            };
            let local = &mut core.tasks;

            if self.shared.inject.is_closed() {
                return;
            }

            traces = trace_current_thread(&self.shared.owned, local, &self.shared.inject)
                .into_iter()
                .map(|(id, trace)| dump::Task::new(id, trace))
                .collect();

            // Avoid double borrow panic
            drop(maybe_core);

            // Taking a taskdump could wakes every task, but we probably don't want
            // the `yield_now` vector to be that large under normal circumstances.
            // Therefore, we free its allocation.
            wake_deferred_tasks_and_free(context);
        });

        dump::Dump::new(traces)
    }

    /// 从全局注入队列取一个任务
    fn next_remote_task(&self) -> Option<Notified> {
        self.shared.inject.pop()
    }

    /// 创建 block_on 用的 Waker（基于 Arc<Handle> 的 Wake 实现）。
    ///
    /// 进入 block_on 时先将 woken 设为 true，确保外层 Future 在首次循环时被 poll。
    fn waker_ref(me: &Arc<Self>) -> WakerRef<'_> {
        // 进入 block_on 时设置 woken=true，确保外层 Future 首次被 poll
        me.shared.woken.store(true, Release);
        waker_ref(me)
    }

    /// 重置 woken 标志并返回原值（用于判断是否需要 poll 外层 Future）
    pub(crate) fn reset_woken(&self) -> bool {
        self.shared.woken.swap(false, AcqRel)
    }

    pub(crate) fn num_alive_tasks(&self) -> usize {
        self.shared.owned.num_alive_tasks()
    }

    pub(crate) fn injection_queue_depth(&self) -> usize {
        self.shared.inject.len()
    }

    pub(crate) fn worker_metrics(&self, worker: usize) -> &WorkerMetrics {
        assert_eq!(0, worker);
        &self.shared.worker_metrics
    }
}

cfg_unstable_metrics! {
    impl Handle {
        pub(crate) fn scheduler_metrics(&self) -> &SchedulerMetrics {
            &self.shared.scheduler_metrics
        }

        pub(crate) fn worker_local_queue_depth(&self, worker: usize) -> usize {
            self.worker_metrics(worker).queue_depth()
        }

        pub(crate) fn num_blocking_threads(&self) -> usize {
            self.blocking_spawner.num_threads()
        }

        pub(crate) fn num_idle_blocking_threads(&self) -> usize {
            self.blocking_spawner.num_idle_threads()
        }

        pub(crate) fn blocking_queue_depth(&self) -> usize {
            self.blocking_spawner.queue_depth()
        }

        cfg_64bit_metrics! {
            pub(crate) fn spawned_tasks_count(&self) -> u64 {
                self.shared.owned.spawned_tasks_count()
            }
        }
    }
}

use std::num::NonZeroU64;

impl Handle {
    pub(crate) fn owned_id(&self) -> NonZeroU64 {
        self.shared.owned.id
    }

    pub(crate) fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("current_thread::Handle { ... }").finish()
    }
}

/// 实现 task::Schedule trait，使 Arc<Handle> 可以作为任务的调度器。
///
/// 与多线程调度器的区别：
///   - schedule 时先检查是否在当前调度器的上下文中
///   - 若在上下文中：直接推入本地队列（无锁，高效）
///   - 若不在上下文中：推入全局注入队列并唤醒驱动器
impl Schedule for Arc<Handle> {
    /// 任务完成后从 OwnedTasks 中移除
    fn release(&self, task: &Task<Self>) -> Option<Task<Self>> {
        self.shared.owned.remove(task)
    }

    /// 将任务提交到运行队列（Waker::wake 的最终目标）。
    ///
    /// 调度策略：
    ///   - 若当前线程在此调度器的上下文中（持有 Core）：
    ///     直接推入本地队列（push_task），无需锁
    ///   - 否则（从其他线程或 block_in_place 中调度）：
    ///     推入全局注入队列（inject.push），并通过 driver.unpark 唤醒驱动器
    fn schedule(&self, task: task::Notified<Self>) {
        use scheduler::Context::CurrentThread;

        context::with_scheduler(|maybe_cx| match maybe_cx {
            Some(CurrentThread(cx)) if Arc::ptr_eq(self, &cx.handle) => {
                let mut core = cx.core.borrow_mut();

                // 若 core 为 None，说明运行时正在关闭，无需调度
                if let Some(core) = core.as_mut() {
                    core.push_task(self, task);
                }
            }
            _ => {
                // 从运行时外部调度（跨线程或 block_in_place）
                self.shared.scheduler_metrics.inc_remote_schedule_count();

                // 推入全局注入队列
                self.shared.inject.push(task);
                // 唤醒驱动器（使 park 中的线程返回并处理新任务）
                self.driver.unpark();
            }
        });
    }

    fn hooks(&self) -> TaskHarnessScheduleHooks {
        TaskHarnessScheduleHooks {
            task_terminate_callback: self.task_hooks.task_terminate_callback.clone(),
        }
    }

    cfg_unstable! {
        fn unhandled_panic(&self) {
            use crate::runtime::UnhandledPanic;

            match self.shared.config.unhandled_panic {
                UnhandledPanic::Ignore => {
                    // Do nothing
                }
                UnhandledPanic::ShutdownRuntime => {
                    use scheduler::Context::CurrentThread;

                    // This hook is only called from within the runtime, so
                    // `context::with_scheduler` should match with `&self`, i.e.
                    // there is no opportunity for a nested scheduler to be
                    // called.
                    context::with_scheduler(|maybe_cx| match maybe_cx {
                        Some(CurrentThread(cx)) if Arc::ptr_eq(self, &cx.handle) => {
                            let mut core = cx.core.borrow_mut();

                            // If `None`, the runtime is shutting down, so there is no need to signal shutdown
                            if let Some(core) = core.as_mut() {
                                core.unhandled_panic = true;
                                self.shared.owned.close_and_shutdown_all(0);
                            }
                        }
                        _ => unreachable!("runtime core not set in CURRENT thread-local"),
                    })
                }
            }
        }
    }
}

/// 实现 Wake trait，使 Arc<Handle> 可以作为 block_on 外层 Future 的 Waker。
///
/// 当外层 Future 的依赖（如 I/O、定时器）就绪时，通过此 Waker 唤醒 block_on 循环。
/// 唤醒机制：设置 woken=true，若不在当前调度器上下文中则通过 driver.unpark 唤醒线程。
impl Wake for Handle {
    fn wake(arc_self: Arc<Self>) {
        Wake::wake_by_ref(&arc_self);
    }

    /// 借用型唤醒：设置 woken 标志，若需要则唤醒驱动器。
    ///
    /// 若已经在当前调度器的上下文中（block_on 循环正在运行），
    /// 无需额外唤醒（循环会在下次迭代时检查 woken 标志）。
    /// 否则通过 driver.unpark 唤醒正在 park 的线程。
    fn wake_by_ref(arc_self: &Arc<Self>) {
        let already_woken = arc_self.shared.woken.swap(true, Release);

        if !already_woken {
            use scheduler::Context::CurrentThread;

            // 若已在当前调度器上下文中，无需唤醒（循环会自然检测到 woken=true）
            context::with_scheduler(|maybe_cx| match maybe_cx {
                Some(CurrentThread(cx)) if Arc::ptr_eq(arc_self, &cx.handle) => {}
                _ => {
                    // 不在当前上下文中，通过 driver.unpark 唤醒线程
                    arc_self.driver.unpark();
                }
            });
        }
    }
}

// ===== CoreGuard =====

/// Core 守卫：确保 Core 始终被放回 CurrentThread，即使 Future panic 也不例外。
///
/// 通过 RAII 模式管理 Core 的生命周期：
///   - 创建时从 CurrentThread 取出 Core
///   - drop 时将 Core 放回 CurrentThread（通过 notify 通知其他等待线程）
struct CoreGuard<'a> {
    /// 调度器上下文（包含 Handle 和 Core 的 RefCell）
    context: scheduler::Context,
    /// 对 CurrentThread 的引用（drop 时放回 Core）
    scheduler: &'a CurrentThread,
}

impl CoreGuard<'_> {
    /// 单线程调度器的主循环（block_on 的核心实现）。
    ///
    /// 循环逻辑：
    ///   1. 若外层 Future 被唤醒（woken=true），poll 外层 Future
    ///      - 若完成（Ready），返回结果
    ///   2. 在 event_interval 内循环执行本地任务：
    ///      - 若有未处理 panic（unhandled_panic=true），退出
    ///      - 取下一个任务并执行（run_task）
    ///      - 若无任务：
    ///        - 有延迟工作（defer 队列）：零超时 park（park_yield）
    ///        - 无任务：真正休眠（park）
    ///   3. 循环直到外层 Future 完成或 panic
    #[track_caller]
    fn block_on<F: Future>(self, future: F) -> F::Output {
        let ret = self.enter(|mut core, context| {
            let waker = Handle::waker_ref(&context.handle);
            let mut cx = std::task::Context::from_waker(&waker);

            pin!(future);

            core.metrics.start_processing_scheduled_tasks();

            'outer: loop {
                let handle = &context.handle;

                if handle.reset_woken() {
                    let (c, res) = context.enter(core, || {
                        crate::task::coop::budget(|| future.as_mut().poll(&mut cx))
                    });

                    core = c;

                    if let Ready(v) = res {
                        return (core, Some(v));
                    }
                }

                for _ in 0..handle.shared.config.event_interval {
                    // Make sure we didn't hit an unhandled_panic
                    if core.unhandled_panic {
                        return (core, None);
                    }

                    core.tick();

                    let entry = core.next_task(handle);

                    let task = match entry {
                        Some(entry) => entry,
                        None => {
                            core.metrics.end_processing_scheduled_tasks();

                            core = if context.has_pending_work(&core) {
                                context.park_yield(core, handle)
                            } else {
                                context.park(core, handle)
                            };

                            core.metrics.start_processing_scheduled_tasks();

                            // Try polling the `block_on` future next
                            continue 'outer;
                        }
                    };

                    let task = context.handle.shared.owned.assert_owner(task);

                    #[cfg(tokio_unstable)]
                    let task_meta = task.task_meta();

                    let (c, ()) = context.run_task(core, || {
                        #[cfg(tokio_unstable)]
                        context.handle.task_hooks.poll_start_callback(&task_meta);

                        task.run();

                        #[cfg(tokio_unstable)]
                        context.handle.task_hooks.poll_stop_callback(&task_meta);
                    });

                    core = c;
                }

                core.metrics.end_processing_scheduled_tasks();

                // Yield to the driver, this drives the timer and pulls any
                // pending I/O events.
                core = context.park_yield(core, handle);

                core.metrics.start_processing_scheduled_tasks();
            }
        });

        match ret {
            Some(ret) => ret,
            None => {
                // `block_on` panicked.
                panic!("a spawned task panicked and the runtime is configured to shut down on unhandled panic");
            }
        }
    }

    /// Enters the scheduler context. This sets the queue and other necessary
    /// scheduler state in the thread-local.
    fn enter<F, R>(self, f: F) -> R
    where
        F: FnOnce(Box<Core>, &Context) -> (Box<Core>, R),
    {
        let context = self.context.expect_current_thread();

        // Remove `core` from `context` to pass into the closure.
        let core = context.core.borrow_mut().take().expect("core missing");

        // Call the closure and place `core` back
        let (core, ret) = context::set_scheduler(&self.context, || f(core, context));

        *context.core.borrow_mut() = Some(core);

        ret
    }
}

impl Drop for CoreGuard<'_> {
    fn drop(&mut self) {
        let context = self.context.expect_current_thread();

        if let Some(core) = context.core.borrow_mut().take() {
            // Replace old scheduler back into the state to allow
            // other threads to pick it up and drive it.
            self.scheduler.core.set(core);

            // Wake up other possible threads that could steal the driver.
            self.scheduler.notify.notify_one();
        }
    }
}
