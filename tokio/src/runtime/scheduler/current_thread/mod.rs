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
/// 在调用 `block_on` 的线程上执行所有任务，不为普通异步任务创建额外 worker 线程。
/// 适用于：
///   - 单线程环境（嵌入式、WASM）
///   - 需要在本地 runtime 上运行 `!Send` 任务的场景
///   - 希望调度行为绑定到当前线程的场景
///
/// # 与多线程调度器的区别
///
/// - 没有工作窃取（只有一个拥有 `Core` 的调度线程）
/// - 没有 LIFO 槽（本地队列使用 `VecDeque`，按 FIFO 顺序取任务）
/// - 在 local runtime 安全边界内支持 `!Send` 任务
/// - `block_on` 驱动整个调度器（而不是由后台 worker 线程持续运行）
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
    /// 运行时名称（用于调试输出和 taskdump 等诊断能力）
    name: Option<String>,

    /// 跨线程共享的调度器状态（注入队列、任务列表等）
    shared: Shared,

    /// 资源驱动器句柄（I/O、时间）
    pub(crate) driver: driver::Handle,

    /// 阻塞线程池 spawner（用于 spawn_blocking）
    pub(crate) blocking_spawner: blocking::Spawner,

    /// 随机数生成器种子；传给运行时上下文，供需要随机化的调度路径使用。
    pub(crate) seed_generator: RngSeedGenerator,

    /// 用户提供的任务生命周期 hooks。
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
    /// 本地任务队列。
    ///
    /// 当前持有 `Core` 的线程独占访问它，所以入队/出队不需要锁。普通本地唤醒会
    /// `push_back`，调度循环从 `pop_front` 取任务，形成 FIFO 顺序。
    tasks: VecDeque<Notified>,

    /// 调度计数器，每次主循环迭代递增（用于定期检查全局队列）
    tick: u32,

    /// 资源驱动器（I/O、时间）。
    ///
    /// `park` 前临时取出，`park` 后放回。这样 `Context` 可以在把 `Core` 暴露给
    /// runtime TLS 的同时独占调用 driver，避免在同一个 `Core` 上形成重叠可变借用。
    driver: Option<Driver>,

    /// 运行时指标批次。
    ///
    /// 调度循环先在本地累计 poll、park、队列等指标，再批量提交到唯一的
    /// [`WorkerMetrics`]，减少热路径上的共享状态写入。
    metrics: MetricsBatch,

    /// 检查全局注入队列的频率（每隔多少个 tick 检查一次）
    global_queue_interval: u32,

    /// 是否有未处理的 panic。
    ///
    /// 当配置了 `UnhandledPanic::ShutdownRuntime` 时，任务 harness 会设置这个标志。
    /// 主循环观察到它后停止继续调度，并在外层转换成 runtime shutdown panic。
    unhandled_panic: bool,
}

/// 跨线程共享的调度器状态
struct Shared {
    /// 全局注入队列。
    ///
    /// 从 runtime 外部、其他线程，或当前没有持有 `Core` 的上下文调度任务时，任务会先
    /// 进入这里，再由拥有 `Core` 的 `block_on` 线程拉取。
    inject: Inject<Arc<Handle>>,

    /// 所有活跃任务的所有权集合；关闭时先关闭集合并批量取消剩余任务。
    owned: OwnedTasks<Arc<Handle>>,

    /// 标记 `block_on` 外层 future 是否需要再次 poll。
    ///
    /// 这个标志同时用于合并重复唤醒：从 `false` 切到 `true` 的线程负责 unpark driver，
    /// 已经为 `true` 时无需重复通知。
    woken: AtomicBool,

    /// 调度器配置选项
    config: Config,

    /// 调度器级别的运行时指标，记录远程调度等不属于单个本地队列的事件。
    scheduler_metrics: SchedulerMetrics,

    /// 单线程调度器只有一个逻辑 worker，因此只有一个 [`WorkerMetrics`] 槽位。
    worker_metrics: WorkerMetrics,
}

/// 线程局部上下文（存储在 CONTEXT 线程局部变量中）
///
/// pub(crate) 以便存储在 runtime::context 中。
pub(crate) struct Context {
    /// 调度器句柄（用于 spawn 等操作）
    handle: Arc<Handle>,

    /// 调度器核心（持有此字段的线程可以执行调度）。
    ///
    /// `RefCell<Option<_>>` 是运行时 TLS 中的临时存放点：poll 任务或调用 hook 时，
    /// 代码可以通过当前 scheduler 上下文访问 `Core`，结束后再由调用方取回。
    core: RefCell<Option<Box<Core>>>,

    /// 延迟唤醒队列，主要承接 `yield_now` 这类“本轮稍后再唤醒”的 waker。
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

        // 优先使用用户配置的全局队列检查间隔；未配置时使用单线程调度器默认值。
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

            // 每次循环都尝试取得 `Core` 的独占所有权。取得后当前线程负责驱动整个
            // scheduler；若已被另一个线程持有，则在“Core 可用通知”和“外层 future
            // 自己完成”之间等待。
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

        // 成功取出 `Core` 后，把它包装进线程局部 scheduler context。`CoreGuard`
        // 的 Drop 会负责放回 `AtomicCell`，保证 panic 时也不会永久丢失 driver。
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

        let core = match self.take_core(handle) {
            Some(core) => core,
            // 若正在 unwind，避免因为无法取回 Core 再触发第二次 panic。
            None if std::thread::panicking() => return,
            None => panic!("Oh no! We never placed the Core back, this is a bug!"),
        };

        // runtime 可能在线程局部变量析构期间被 drop；此时不能再设置 scheduler TLS。
        let tls_available = context::with_current(|_| ()).is_ok();

        if tls_available {
            core.enter(|core, _context| {
                let core = shutdown2(core, handle);
                (core, ())
            });
        } else {
            // TLS 已不可用时，只能直接取出 `Core` 做关闭清理。这个阶段即使用户代码
            // 尝试 `tokio::spawn` 也会失败，因为 runtime 上下文本身已经不能进入。
            let context = core.context.expect_current_thread();
            let core = context.core.borrow_mut().take().unwrap();

            let core = shutdown2(core, handle);
            *context.core.borrow_mut() = Some(core);
        }
    }
}

fn shutdown2(mut core: Box<Core>, handle: &Handle) -> Box<Core> {
    // 先关闭并取消 OwnedTasks。关闭集合后不会再有新任务成功绑定进来。
    handle.shared.owned.close_and_shutdown_all(0);

    // 本地队列里只剩已被取消/关闭的任务句柄，直接 drop 即可。
    while let Some(task) = core.next_local_task(handle) {
        drop(task);
    }

    // 关闭全局注入队列，阻止后续远程调度继续推入任务。
    handle.shared.inject.close();

    // 清空已经进入全局注入队列的任务句柄。
    while let Some(task) = handle.shared.inject.pop() {
        drop(task);
    }

    assert!(handle.shared.owned.is_empty());

    // 在 driver 关闭前提交最后一批本地指标。
    core.submit_metrics(handle);

    // 最后关闭 I/O 与 time driver。此时任务已经全部取消，不会再产生新的 driver 操作。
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

        // `before_park` hook 可能 spawn 任务或触发新的唤醒；这种情况下本轮不能真正休眠。
        if !self.has_pending_work(&core) {
            // 没有待处理工作时，才进入 driver park 等待 I/O、timer 或远程调度唤醒。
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

    /// 零超时 park：让驱动器运行一次但不真正休眠。
    ///
    /// 主循环每处理一批任务后会让 driver 有机会拉取 I/O 事件、推进 timer，
    /// 避免纯任务负载长期占住线程导致 driver 饥饿。
    fn park_yield(&self, mut core: Box<Core>, handle: &Handle) -> Box<Core> {
        let mut driver = core.driver.take().expect("driver missing");

        core.submit_metrics(handle);

        core = self.park_internal(core, handle, &mut driver, Some(Duration::from_millis(0)));

        core.driver = Some(driver);
        core
    }

    /// 检查是否有待处理工作。
    ///
    /// 包括本地队列任务、延迟 waker，或外层 `block_on` future 已被唤醒。
    fn has_pending_work(&self, core: &Core) -> bool {
        !core.tasks.is_empty() || !self.defer.is_empty() || self.handle.shared.woken.load(Acquire)
    }

    /// park 的内部实现。
    ///
    /// `driver.park*` 在 scheduler 上下文中运行，因此 driver 内部若触发任务唤醒，
    /// 可以通过当前 `Context` 直接进入本地队列。driver 返回后再唤醒 defer 队列，
    /// 让 `yield_now` 推迟到本轮 driver 处理之后恢复。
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

    /// 将 `Core` 放入当前 scheduler 上下文，执行 `f` 后再取回。
    ///
    /// 这是单线程调度器的核心原语：
    ///   - 任务执行期间 core 存储在 RefCell 中
    ///   - 任务内部可以通过上下文访问调度器（spawn、yield_now 等）
    ///   - f 执行完成后取回 core，继续调度循环
    fn enter<R>(&self, core: Box<Core>, f: impl FnOnce() -> R) -> (Box<Core>, R) {
        // 将 `Core` 暂存到当前 `Context`，让 `f` 内部的 spawn/yield/wake 路径能访问它。
        *self.core.borrow_mut() = Some(core);

        let ret = f();

        // `Core` 必须被原样放回。若这里取不到，说明某条路径破坏了调度器所有权协议。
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

    /// 把不能跨线程移动的 future spawn 到当前 runtime。
    ///
    /// # Safety
    ///
    /// 只能在 `LocalRuntime`，或调用方能证明 runtime 不会从创建该任务的线程之外被驱动
    /// / 移动时使用。否则 `!Send` future 可能在错误线程上被 poll。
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
        // Safety: 调用方保证该 `!Send` future 不会被跨线程驱动。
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

    /// 捕获当前 runtime 的任务快照。
    ///
    /// taskdump 需要同时观察本地队列、全局注入队列和 owned 集合。这里只在当前
    /// runtime 上下文可用时读取 `Core`，避免从外部凭空窃取 driver。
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

        // TODO: 目前 taskdump 只能在 runtime 上下文中采集；后续需要设计外部采集方式。
        context::with_scheduler(|maybe_context| {
            // 只能在当前调度器上下文中拿到本地队列。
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

            // 后面要处理 defer 队列，先释放对 `core` 的可变借用，避免 RefCell 重入 panic。
            drop(maybe_core);

            // taskdump 可能唤醒所有延迟任务；这会让 `yield_now` 的临时 vector 突然变大。
            // 这里唤醒并释放它的分配，避免诊断路径长期放大正常运行时的内存占用。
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

    /// 返回全局注入队列长度，用于 runtime metrics。
    pub(crate) fn injection_queue_depth(&self) -> usize {
        self.shared.inject.len()
    }

    /// 返回指定 worker 的指标槽位。
    ///
    /// current-thread 只有一个逻辑 worker，因此合法索引只能是 0。
    pub(crate) fn worker_metrics(&self, worker: usize) -> &WorkerMetrics {
        assert_eq!(0, worker);
        &self.shared.worker_metrics
    }
}

cfg_unstable_metrics! {
    impl Handle {
        /// 返回 scheduler 级指标对象。
        pub(crate) fn scheduler_metrics(&self) -> &SchedulerMetrics {
            &self.shared.scheduler_metrics
        }

        /// 返回本地队列深度。
        ///
        /// current-thread 只有一个 worker，索引校验由 `worker_metrics` 负责。
        pub(crate) fn worker_local_queue_depth(&self, worker: usize) -> usize {
            self.worker_metrics(worker).queue_depth()
        }

        /// 返回阻塞线程池当前线程数。
        pub(crate) fn num_blocking_threads(&self) -> usize {
            self.blocking_spawner.num_threads()
        }

        /// 返回阻塞线程池中的空闲线程数。
        pub(crate) fn num_idle_blocking_threads(&self) -> usize {
            self.blocking_spawner.num_idle_threads()
        }

        /// 返回等待阻塞线程池执行的任务数。
        pub(crate) fn blocking_queue_depth(&self) -> usize {
            self.blocking_spawner.queue_depth()
        }

        cfg_64bit_metrics! {
            /// 返回该 runtime 已 spawn 的任务总数。
            pub(crate) fn spawned_tasks_count(&self) -> u64 {
                self.shared.owned.spawned_tasks_count()
            }
        }
    }
}

use std::num::NonZeroU64;

impl Handle {
    /// 返回 owned task 集合的唯一 id，用于判断任务是否属于同一个 runtime。
    pub(crate) fn owned_id(&self) -> NonZeroU64 {
        self.shared.owned.id
    }

    /// 返回运行时名称。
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

                // 若 `Core` 当前不在 TLS 中，说明运行时正在关闭或处于不可调度阶段；
                // 此时任务已经不会再被正常轮询，直接丢弃本次调度请求。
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
        /// 任务 harness 在未处理 panic 时回调这里。
        ///
        /// `Ignore` 保持默认行为；`ShutdownRuntime` 会关闭 owned 集合并设置
        /// `core.unhandled_panic`，让主循环尽快停止继续 poll 其他任务。
        fn unhandled_panic(&self) {
            use crate::runtime::UnhandledPanic;

            match self.shared.config.unhandled_panic {
                UnhandledPanic::Ignore => {
                    // 默认策略下，panic 只影响对应任务的 JoinHandle。
                }
                UnhandledPanic::ShutdownRuntime => {
                    use scheduler::Context::CurrentThread;

                    // 这个 hook 只会从当前 runtime 的任务 poll 路径进入，因此 scheduler
                    // TLS 必须指向同一个 `Handle`。若不匹配，说明调用链已经破坏运行时上下文。
                    context::with_scheduler(|maybe_cx| match maybe_cx {
                        Some(CurrentThread(cx)) if Arc::ptr_eq(self, &cx.handle) => {
                            let mut core = cx.core.borrow_mut();

                            // `None` 表示 runtime 已经在关闭中，无需重复发起关闭信号。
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

            // 若已在当前调度器上下文中，无需额外 unpark；当前循环会自然检测到
            // `woken = true` 并重新 poll 外层 future。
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
                    // 如果某个任务触发了“未处理 panic 关闭 runtime”策略，立即退出调度循环。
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

                            // 没有立即可运行任务时，回到外层循环优先检查 `block_on` future。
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

                // 处理完一批任务后让出给 driver 一次。零超时 park 会推进 timer 并拉取
                // 已就绪 I/O，但不会在线程上真正阻塞。
                core = context.park_yield(core, handle);

                core.metrics.start_processing_scheduled_tasks();
            }
        });

        match ret {
            Some(ret) => ret,
            None => {
                // 某个 spawned task panic，且 runtime 配置为立刻关闭。
                panic!("a spawned task panicked and the runtime is configured to shut down on unhandled panic");
            }
        }
    }

    /// 进入 scheduler 上下文并执行闭包。
    ///
    /// 该方法把 `Core` 从 `Context` 中取出交给闭包，闭包返回后再放回。外层通过
    /// `context::set_scheduler` 设置 runtime TLS，使闭包内部的任务 poll、hook、
    /// driver park 都能看到正确的 current-thread scheduler。
    fn enter<F, R>(self, f: F) -> R
    where
        F: FnOnce(Box<Core>, &Context) -> (Box<Core>, R),
    {
        let context = self.context.expect_current_thread();

        // 从 `Context` 取出 `Core`，把独占所有权交给闭包。
        let core = context.core.borrow_mut().take().expect("core missing");

        // 设置 scheduler TLS 后执行闭包，闭包必须把 `Core` 交还回来。
        let (core, ret) = context::set_scheduler(&self.context, || f(core, context));

        *context.core.borrow_mut() = Some(core);

        ret
    }
}

impl Drop for CoreGuard<'_> {
    fn drop(&mut self) {
        let context = self.context.expect_current_thread();

        if let Some(core) = context.core.borrow_mut().take() {
            // 把 `Core` 放回 `CurrentThread` 的共享槽位，让其他正在 `block_on` 的线程
            // 有机会取得 driver 并继续驱动 runtime。
            self.scheduler.core.set(core);

            // 通知可能正在等待 `Core` 可用的其他线程。
            self.scheduler.notify.notify_one();
        }
    }
}
