//! 阻塞线程池（BlockingPool）
//!
//! 为 `spawn_blocking` 提供专用线程池，将阻塞操作从异步 worker 中隔离出去。
//!
//! # 架构
//!
//! ```text
//! BlockingPool
//!   └── Spawner (Arc<Inner>)
//!         ├── shared: Mutex<Shared>   ← 任务队列、线程状态
//!         ├── condvar: Condvar        ← 唤醒空闲线程
//!         └── metrics: SpawnerMetrics ← 线程数、队列深度等指标
//! ```
//!
//! # 线程生命周期
//!
//! 1. 首次提交任务时，若无空闲线程且未达上限，创建新线程
//! 2. 线程执行完任务后进入空闲状态，等待新任务（condvar.wait_timeout）
//! 3. 空闲超过 keep_alive（默认 10s）后，线程自动退出
//! 4. 运行时关闭时，所有线程被通知退出
//!
//! # 任务类型
//!
//! - NonMandatory：普通阻塞任务，关闭时可以被丢弃
//! - Mandatory：必须执行的任务（如文件系统操作），关闭时仍会执行
//!
//! # 关闭语义
//!
//! shutdown 会先关闭队列并唤醒所有空闲线程。已经开始运行的阻塞任务不会被强制中断；
//! 尚在队列里的普通任务会被取消，mandatory 任务仍会被取出执行。`shutdown_timeout`
//! 只限制等待 worker 退出的时间，不改变已经运行中的操作。

use crate::loom::sync::{Arc, Condvar, Mutex};
use crate::loom::thread;
use crate::runtime::blocking::schedule::BlockingSchedule;
use crate::runtime::blocking::{shutdown, BlockingTask};
use crate::runtime::builder::ThreadNameFn;
use crate::runtime::task::{self, JoinHandle};
use crate::runtime::{Builder, Callback, Handle, BOX_FUTURE_THRESHOLD};
use crate::util::metric_atomics::MetricAtomicUsize;
use crate::util::trace::{blocking_task, SpawnMeta};

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::io;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// 阻塞线程池的拥有者。
///
/// `Runtime` 持有这个类型，用它创建 [`Spawner`] 并在 runtime 关闭时等待阻塞线程退出。
pub(crate) struct BlockingPool {
    /// 任务提交器；内部通过 `Arc<Inner>` 共享线程池状态，可以被 runtime handle 克隆使用。
    spawner: Spawner,

    /// 关闭信号接收端；当所有 worker 持有的 sender 都 drop 后，它会被唤醒。
    shutdown_rx: shutdown::Receiver,
}

/// 阻塞任务提交器。
///
/// 所有 `spawn_blocking` 调用最终都会进入这里，把任务放入共享队列并决定唤醒空闲线程
/// 还是创建新线程。
#[derive(Clone)]
pub(crate) struct Spawner {
    inner: Arc<Inner>,
}

/// 阻塞线程池指标。
///
/// 这些指标是观测用计数器，不参与线程池正确性判断；线程池状态机仍以 `Shared`
/// 锁内状态和 condvar 协议为准，因此这里使用宽松的 metric atomics。
#[derive(Default)]
pub(crate) struct SpawnerMetrics {
    /// 当前存活 worker 线程数。
    num_threads: MetricAtomicUsize,

    /// 当前处于空闲等待状态的 worker 线程数。
    num_idle_threads: MetricAtomicUsize,

    /// 当前队列深度，也就是尚未被 worker 取走的任务数。
    queue_depth: MetricAtomicUsize,
}

impl SpawnerMetrics {
    fn num_threads(&self) -> usize {
        self.num_threads.load(Ordering::Relaxed)
    }

    fn num_idle_threads(&self) -> usize {
        self.num_idle_threads.load(Ordering::Relaxed)
    }

    cfg_unstable_metrics! {
        fn queue_depth(&self) -> usize {
            self.queue_depth.load(Ordering::Relaxed)
        }
    }

    fn inc_num_threads(&self) {
        self.num_threads.increment();
    }

    fn dec_num_threads(&self) {
        self.num_threads.decrement();
    }

    fn inc_num_idle_threads(&self) {
        self.num_idle_threads.increment();
    }

    fn dec_num_idle_threads(&self) -> usize {
        self.num_idle_threads.decrement()
    }

    fn inc_queue_depth(&self) {
        self.queue_depth.increment();
    }

    fn dec_queue_depth(&self) {
        self.queue_depth.decrement();
    }
}

/// 线程池内部共享状态。
///
/// `Inner` 通过 `Arc` 被所有 [`Spawner`] 和 worker 线程共享。需要互斥访问的状态放在
/// [`Shared`] 中，线程创建配置和指标则保存在锁外。
struct Inner {
    /// 需要互斥保护的状态：任务队列、shutdown 标志、worker 句柄和唤醒计数。
    shared: Mutex<Shared>,

    /// 条件变量，用于在新任务到来或 shutdown 时唤醒空闲 worker。
    condvar: Condvar,

    /// 线程名称生成函数（每个线程调用一次）
    thread_name: ThreadNameFn,

    /// 线程栈大小（None 表示使用系统默认值）
    stack_size: Option<usize>,

    /// 线程启动后的回调（after_start hook）
    after_start: Option<Callback>,

    /// 线程退出前的回调（before_stop hook）
    before_stop: Option<Callback>,

    /// 线程数量上限（超过此值不再创建新线程）
    thread_cap: usize,

    /// 空闲线程的存活时间（超时后线程自动退出，默认 10s）
    keep_alive: Duration,

    /// 线程池指标；读取不需要拿 `shared` 锁。
    metrics: SpawnerMetrics,
}

/// 由 `Inner::shared` 互斥锁保护的状态。
struct Shared {
    /// 待执行的阻塞任务队列（FIFO）
    queue: VecDeque<Task>,

    /// 待处理的唤醒通知计数。
    ///
    /// condvar 可能产生虚假唤醒，因此 `notify_one` 本身不足以说明有任务可取。
    /// `spawn_task` 唤醒空闲线程时递增此计数；worker 醒来后只有看到非零值才认为
    /// 这是真实唤醒，并递减后进入 BUSY 状态。
    num_notify: u32,

    /// 线程池是否正在关闭。
    shutdown: bool,

    /// 关闭信号发送端。
    ///
    /// 每个 worker 创建时会克隆一份 sender；shutdown 时这里置空，worker 退出时 drop
    /// 自己持有的 sender，最后一个 sender drop 后唤醒 `shutdown_rx`。
    shutdown_tx: Option<shutdown::Sender>,

    /// 最后一个超时退出的线程的 JoinHandle。
    /// 用于避免 Valgrind 误报：每个超时线程 join 前一个超时线程，
    /// 确保线程资源被正确回收。
    last_exiting_thread: Option<thread::JoinHandle<()>>,

    /// 所有活跃线程的 `JoinHandle`（线程 ID -> JoinHandle）。
    /// 关闭时由调用 shutdown 的线程负责 join 所有线程。
    worker_threads: HashMap<usize, thread::JoinHandle<()>>,

    /// 线程 ID 计数器；loom 测试中也用它保证 join 顺序可重复。
    worker_thread_index: usize,
}

/// 阻塞队列中的任务条目。
pub(crate) struct Task {
    /// 任务句柄。
    ///
    /// 阻塞任务不进入 runtime 的 `OwnedTasks` 集合，而是作为 `UnownedTask` 由阻塞队列
    /// 和对应 `JoinHandle` 管理生命周期。
    task: task::UnownedTask<BlockingSchedule>,

    /// 任务优先级；shutdown 时根据它决定取消还是继续执行。
    mandatory: Mandatory,
}

/// shutdown 阶段的任务处理策略。
#[derive(PartialEq, Eq)]
pub(crate) enum Mandatory {
    /// 必须执行（如文件系统操作），关闭时仍会运行
    #[cfg_attr(not(feature = "fs"), allow(dead_code))]
    Mandatory,
    /// 普通任务，关闭时可以被丢弃
    NonMandatory,
}

pub(crate) enum SpawnError {
    /// 线程池正在关闭，任务没有被调度。
    ShuttingDown,

    /// 没有可用 worker 能取走任务，并且 OS 拒绝创建新线程。
    NoThreads(io::Error),
}

impl From<SpawnError> for io::Error {
    fn from(e: SpawnError) -> Self {
        match e {
            SpawnError::ShuttingDown => {
                io::Error::new(io::ErrorKind::Other, "blocking pool shutting down")
            }
            SpawnError::NoThreads(e) => e,
        }
    }
}

impl Task {
    /// 创建一个阻塞队列任务条目。
    pub(crate) fn new(task: task::UnownedTask<BlockingSchedule>, mandatory: Mandatory) -> Task {
        Task { task, mandatory }
    }

    /// 在线程池 worker 上运行任务。
    fn run(self) {
        self.task.run();
    }

    /// shutdown 阶段处理队列中尚未开始的任务。
    ///
    /// 普通 `spawn_blocking` 任务会被取消；mandatory 任务通常对应运行时内部必须完成的
    /// blocking 操作，因此即使 runtime 已经进入关闭阶段，也会继续执行一次。
    fn shutdown_or_run_if_mandatory(self) {
        match self.mandatory {
            Mandatory::NonMandatory => self.task.shutdown(),
            Mandatory::Mandatory => self.task.run(),
        }
    }
}

/// 空闲线程存活时间（默认 10 秒）
const KEEP_ALIVE: Duration = Duration::from_secs(10);

/// 在专用阻塞线程上执行闭包（NonMandatory 优先级）。
///
/// 这是 `tokio::task::spawn_blocking` 的底层实现。
/// 若闭包大小超过 BOX_FUTURE_THRESHOLD，自动装箱以避免栈上大对象移动。
#[track_caller]
#[cfg_attr(target_os = "wasi", allow(dead_code))]
pub(crate) fn spawn_blocking<F, R>(func: F) -> JoinHandle<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let rt = Handle::current();
    rt.spawn_blocking(func)
}

cfg_fs! {
    #[cfg_attr(any(
        all(loom, not(test)), // the function is covered by loom tests
        test
    ), allow(dead_code))]
    /// 在阻塞线程池中执行必须完成的阻塞操作。
    ///
    /// 这种任务在 shutdown 后清空队列时仍会运行；但如果提交时线程池已经开始关闭，
    /// 则不会再入队，并返回 `None`。
    pub(crate) fn spawn_mandatory_blocking<F, R>(func: F) -> Option<JoinHandle<R>>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let rt = Handle::current();
        rt.inner.blocking_spawner().spawn_mandatory_blocking(&rt, func)
    }
}

// ===== impl BlockingPool =====

impl BlockingPool {
    /// 创建阻塞线程池。
    ///
    /// 此时不会立即创建 worker 线程；线程按需创建，直到达到 `thread_cap`。
    pub(crate) fn new(builder: &Builder, thread_cap: usize) -> BlockingPool {
        let (shutdown_tx, shutdown_rx) = shutdown::channel();
        let keep_alive = builder.keep_alive.unwrap_or(KEEP_ALIVE);

        BlockingPool {
            spawner: Spawner {
                inner: Arc::new(Inner {
                    shared: Mutex::new(Shared {
                        queue: VecDeque::new(),
                        num_notify: 0,
                        shutdown: false,
                        shutdown_tx: Some(shutdown_tx),
                        last_exiting_thread: None,
                        worker_threads: HashMap::new(),
                        worker_thread_index: 0,
                    }),
                    condvar: Condvar::new(),
                    thread_name: builder.thread_name.clone(),
                    stack_size: builder.thread_stack_size,
                    after_start: builder.after_start.clone(),
                    before_stop: builder.before_stop.clone(),
                    thread_cap,
                    keep_alive,
                    metrics: SpawnerMetrics::default(),
                }),
            },
            shutdown_rx,
        }
    }

    /// 返回可克隆的阻塞任务提交器。
    pub(crate) fn spawner(&self) -> &Spawner {
        &self.spawner
    }

    /// 关闭阻塞线程池并等待 worker 退出。
    ///
    /// 该函数允许被显式 shutdown 和 `Drop` 重复调用。首次调用会设置 shutdown 标志、
    /// 丢弃池内 sender、唤醒所有空闲 worker，并把 worker join handle 从共享状态中
    /// 移交给当前线程。若 `timeout` 到期，函数返回时可能仍有已经开始运行的阻塞任务。
    pub(crate) fn shutdown(&mut self, timeout: Option<Duration>) {
        let mut shared = self.spawner.inner.shared.lock();

        // 显式 shutdown 后 `Drop` 仍会再次调用这里；shutdown 标志保证关闭流程只执行一次。
        if shared.shutdown {
            return;
        }

        // 关闭队列并释放池内 sender。worker 自己持有的 sender 会在各自线程退出时 drop；
        // 最后一个 sender drop 后，`shutdown_rx` 才会完成。
        shared.shutdown = true;
        shared.shutdown_tx = None;
        self.spawner.inner.condvar.notify_all();

        // 当前线程接管所有 join handle。这样 worker 退出路径只负责更新计数和丢 sender，
        // 不会在 shared 锁内 join 其他 worker。
        let last_exited_thread = std::mem::take(&mut shared.last_exiting_thread);
        let workers = std::mem::take(&mut shared.worker_threads);

        drop(shared);

        if self.shutdown_rx.wait(timeout) {
            let _ = last_exited_thread.map(thread::JoinHandle::join);

            // Loom 要求执行顺序可重复；HashMap 遍历顺序带随机种子，因此 join 前按 ID 排序。
            #[cfg(loom)]
            let workers: Vec<(usize, thread::JoinHandle<()>)> = {
                let mut workers: Vec<_> = workers.into_iter().collect();
                workers.sort_by_key(|(id, _)| *id);
                workers
            };

            for (_id, handle) in workers {
                let _ = handle.join();
            }
        }
    }
}

impl Drop for BlockingPool {
    fn drop(&mut self) {
        self.shutdown(None);
    }
}

impl fmt::Debug for BlockingPool {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("BlockingPool").finish()
    }
}

// ===== impl Spawner =====

impl Spawner {
    /// 提交阻塞任务（NonMandatory 优先级）。
    ///
    /// 若闭包大小超过 BOX_FUTURE_THRESHOLD，自动装箱减少栈开销。
    /// 若线程池正在关闭，返回一个永远不会完成的 JoinHandle（兼容旧行为）。
    #[track_caller]
    pub(crate) fn spawn_blocking<F, R>(&self, rt: &Handle, func: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let fn_size = std::mem::size_of::<F>();
        let (join_handle, spawn_result) = if fn_size > BOX_FUTURE_THRESHOLD {
            self.spawn_blocking_inner(
                Box::new(func),
                Mandatory::NonMandatory,
                SpawnMeta::new_unnamed(fn_size),
                rt,
            )
        } else {
            self.spawn_blocking_inner(
                func,
                Mandatory::NonMandatory,
                SpawnMeta::new_unnamed(fn_size),
                rt,
            )
        };

        match spawn_result {
            Ok(()) => join_handle,
            // 兼容旧行为：关闭中提交普通阻塞任务时不 panic，而是返回一个永远不会完成的 handle。
            Err(SpawnError::ShuttingDown) => join_handle,
            Err(SpawnError::NoThreads(e)) => {
                panic!("OS can't spawn worker thread: {e}")
            }
        }
    }

    cfg_fs! {
        #[track_caller]
        #[cfg_attr(any(
            all(loom, not(test)), // the function is covered by loom tests
            test
        ), allow(dead_code))]
        pub(crate) fn spawn_mandatory_blocking<F, R>(&self, rt: &Handle, func: F) -> Option<JoinHandle<R>>
        where
            F: FnOnce() -> R + Send + 'static,
            R: Send + 'static,
        {
            let fn_size = std::mem::size_of::<F>();
            let (join_handle, spawn_result) = if fn_size > BOX_FUTURE_THRESHOLD {
                self.spawn_blocking_inner(
                    Box::new(func),
                    Mandatory::Mandatory,
                    SpawnMeta::new_unnamed(fn_size),
                    rt,
                )
            } else {
                self.spawn_blocking_inner(
                    func,
                    Mandatory::Mandatory,
                    SpawnMeta::new_unnamed(fn_size),
                    rt,
                )
            };

            if spawn_result.is_ok() {
                Some(join_handle)
            } else {
                None
            }
        }
    }

    /// 提交阻塞任务的内部实现。
    ///
    /// 步骤：
    ///   1. 分配任务 ID，将闭包包装为 BlockingTask（Future）
    ///   2. 创建 UnownedTask（持有两个引用计数）和 JoinHandle
    ///   3. 调用 spawn_task 将任务推入队列并唤醒/创建线程
    ///
    /// `JoinHandle` 会始终返回给调用方；即使调度失败，调用方也能通过返回的 handle
    /// 观察到兼容旧行为的结果。
    #[track_caller]
    pub(crate) fn spawn_blocking_inner<F, R>(
        &self,
        func: F,
        is_mandatory: Mandatory,
        spawn_meta: SpawnMeta<'_>,
        rt: &Handle,
    ) -> (JoinHandle<R>, Result<(), SpawnError>)
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let id = task::Id::next();
        let fut =
            blocking_task::<F, BlockingTask<F>>(BlockingTask::new(func), spawn_meta, id.as_u64());

        // 阻塞任务不归 runtime 的 owned task 集合管理，因此这里创建 unowned task。
        // `BlockingSchedule` 只负责完成回调和 test-util 时钟恢复，不负责重新调度。
        let (task, handle) = task::unowned(
            fut,
            BlockingSchedule::new(rt),
            id,
            task::SpawnLocation::capture(),
        );

        let spawned = self.spawn_task(Task::new(task, is_mandatory), rt);
        (handle, spawned)
    }

    /// 将任务推入队列，并在必要时唤醒或创建线程。
    ///
    /// 调度策略：
    ///   - 若线程池已关闭：立即取消任务，返回 ShuttingDown 错误
    ///   - 若有空闲线程：递减空闲计数，通过 condvar 唤醒一个线程
    ///   - 若无空闲线程且未达上限：创建新线程
    ///   - 若无空闲线程且已达上限：任务留在队列，等待忙碌线程完成当前任务后取走
    fn spawn_task(&self, task: Task, rt: &Handle) -> Result<(), SpawnError> {
        let mut shared = self.inner.shared.lock();

        if shared.shutdown {
            // 任务是在 runtime 开始 shutdown 之后才提交的，即使是 mandatory 也不能再入队；
            // 直接 shutdown 该 task，让 JoinHandle 进入相应完成状态。
            task.task.shutdown();

            // 无需入队；shutdown 阶段不会再有 worker 为新任务负责。
            return Err(SpawnError::ShuttingDown);
        }

        shared.queue.push_back(task);
        self.inner.metrics.inc_queue_depth();

        if self.inner.metrics.num_idle_threads() == 0 {
            // 当前没有空闲线程能立即取任务。

            if self.inner.metrics.num_threads() == self.inner.thread_cap {
                // 已达线程上限，任务留在队列中，等待忙碌 worker 完成当前任务后继续取。
            } else {
                assert!(shared.shutdown_tx.is_some());
                let shutdown_tx = shared.shutdown_tx.clone();

                if let Some(shutdown_tx) = shutdown_tx {
                    let id = shared.worker_thread_index;

                    match self.spawn_thread(shutdown_tx, rt, id) {
                        Ok(handle) => {
                            self.inner.metrics.inc_num_threads();
                            shared.worker_thread_index += 1;
                            shared.worker_threads.insert(id, handle);
                        }
                        Err(ref e)
                            if is_temporary_os_thread_error(e)
                                && self.inner.metrics.num_threads() > 0 =>
                        {
                            // OS 临时拒绝创建新线程，但池中已有 worker。任务保留在队列中，
                            // 后续会被现有忙碌 worker 取走。
                        }
                        Err(e) => {
                            // OS 拒绝创建线程，且当前没有任何 worker 能最终取走刚入队的任务。
                            return Err(SpawnError::NoThreads(e));
                        }
                    }
                }
            }
        } else {
            // 唤醒一个空闲 worker。先把 metric 中的 idle 计数扣掉，并用 `num_notify`
            // 记录一次真实通知；worker 醒来后消费该计数，避免把虚假唤醒当成新任务。
            self.inner.metrics.dec_num_idle_threads();
            shared.num_notify += 1;
            self.inner.condvar.notify_one();
        }

        Ok(())
    }

    fn spawn_thread(
        &self,
        shutdown_tx: shutdown::Sender,
        rt: &Handle,
        id: usize,
    ) -> io::Result<thread::JoinHandle<()>> {
        let mut builder = thread::Builder::new().name((self.inner.thread_name)());

        if let Some(stack_size) = self.inner.stack_size {
            builder = builder.stack_size(stack_size);
        }

        let rt = rt.clone();

        builder.spawn(move || {
            // worker 线程进入 runtime 上下文后运行阻塞池主循环。`shutdown_tx` 被移动进线程，
            // 线程退出时 drop，用于通知 `BlockingPool::shutdown`。
            let _enter = rt.enter();
            rt.inner.blocking_spawner().inner.run(id);
            drop(shutdown_tx);
        })
    }
}

cfg_unstable_metrics! {
    impl Spawner {
        pub(crate) fn num_threads(&self) -> usize {
            self.inner.metrics.num_threads()
        }

        pub(crate) fn num_idle_threads(&self) -> usize {
            self.inner.metrics.num_idle_threads()
        }

        pub(crate) fn queue_depth(&self) -> usize {
            self.inner.metrics.queue_depth()
        }
    }
}

/// 判断 OS 创建线程失败是否属于临时资源不足。
///
/// `WouldBlock` 通常表示系统暂时无法创建线程；若池中已有 worker，可以让任务留在队列里
/// 等现有 worker 后续处理。
#[inline]
fn is_temporary_os_thread_error(error: &io::Error) -> bool {
    matches!(error.kind(), io::ErrorKind::WouldBlock)
}

impl Inner {
    /// 阻塞线程的主循环。
    ///
    /// 状态机：BUSY（执行任务）↔ IDLE（等待任务）
    ///
    /// BUSY 阶段：
    ///   - 从队列取任务并执行，直到队列为空
    ///
    /// IDLE 阶段：
    ///   - 通过 condvar.wait_timeout 等待新任务或超时
    ///   - 收到真实唤醒（num_notify > 0）：回到 BUSY 状态
    ///   - 超时（keep_alive 到期）：线程退出
    ///   - 收到关闭信号：执行清理并退出
    fn run(&self, worker_thread_id: usize) {
        if let Some(f) = &self.after_start {
            f();
        }

        let mut shared = self.shared.lock();
        let mut join_on_thread = None;
        // 当前线程是否已经计入 `num_idle_threads`。线程退出时要根据这个标志决定是否扣减，
        // 防止真实唤醒路径和超时/关闭路径重复维护 idle 计数。
        let mut is_counted_idle;

        'main: loop {
            // BUSY
            while let Some(task) = shared.queue.pop_front() {
                self.metrics.dec_queue_depth();
                // 运行用户闭包期间不能持有 shared 锁，否则其他 spawn/shutdown 会被阻塞。
                drop(shared);
                task.run();

                shared = self.shared.lock();
            }

            // IDLE
            self.metrics.inc_num_idle_threads();
            // 标记当前线程已经计入 `num_idle_threads`。
            is_counted_idle = true;

            while !shared.shutdown {
                let lock_result = self.condvar.wait_timeout(shared, self.keep_alive).unwrap();

                shared = lock_result.0;
                let timeout_result = lock_result.1;

                if shared.num_notify != 0 {
                    // 收到真实通知：消费一份通知计数并回到 BUSY 状态。
                    shared.num_notify -= 1;
                    // `Spawner::spawn_task` 在发送真实通知前已经扣减了 idle metric，
                    // 因此这里不能在退出时再次扣减。
                    is_counted_idle = false;
                    break;
                }

                // 即使 condvar 返回 timed out，也要先检查 shutdown；若 shutdown 已开始，
                // 当前线程必须走 shutdown 清理，而不是按 keep_alive 超时自行退出。
                if !shared.shutdown && timeout_result.timed_out() {
                    // keep_alive 超时退出。当前线程从 worker_threads 移除自己的 JoinHandle，
                    // 并在释放锁后 join 上一个同样超时退出的线程，避免线程资源长期堆积。
                    // shutdown 路径不做这件事，因为调用 shutdown 的线程会接管所有 join。
                    let my_handle = shared.worker_threads.remove(&worker_thread_id);
                    join_on_thread = std::mem::replace(&mut shared.last_exiting_thread, my_handle);

                    break 'main;
                }

                // 虚假唤醒：没有通知计数，也没有 shutdown/timeout，继续等待。
            }

            if shared.shutdown {
                // shutdown 阶段清空队列。普通任务取消，mandatory 任务继续执行。
                while let Some(task) = shared.queue.pop_front() {
                    self.metrics.dec_queue_depth();
                    drop(shared);

                    task.shutdown_or_run_if_mandatory();

                    shared = self.shared.lock();
                }

                break;
            }
        }

        // 线程退出：更新线程数和 idle 计数。
        self.metrics.dec_num_threads();

        if is_counted_idle {
            // `num_idle_threads` 必须精确维护；若这里下溢，说明唤醒/退出路径重复扣减。
            let prev_idle = self.metrics.dec_num_idle_threads();
            assert_ne!(
                prev_idle, 0,
                "`num_idle_threads` underflowed on thread exit"
            );
        }

        if shared.shutdown && self.metrics.num_threads() == 0 {
            // 最后一个 worker 退出时再发一次通知，保持 condvar 等待路径能观察到 shutdown
            // 后的最终状态；真正的 shutdown 完成信号由 sender drop 触发。
            self.condvar.notify_one();
        }

        drop(shared);

        if let Some(f) = &self.before_stop {
            f();
        }

        if let Some(handle) = join_on_thread {
            let _ = handle.join();
        }
    }
}

impl fmt::Debug for Spawner {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("blocking::Spawner").finish()
    }
}
