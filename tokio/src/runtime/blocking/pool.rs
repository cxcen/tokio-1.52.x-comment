//! 阻塞线程池（BlockingPool）
//!
//! 为 `spawn_blocking` 提供专用的线程池，将阻塞操作从异步运行时线程中隔离出去。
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

/// 阻塞线程池（对外接口）
pub(crate) struct BlockingPool {
    /// 任务提交器（可克隆，跨线程共享）
    spawner: Spawner,
    /// 关闭信号接收端（等待所有线程退出）
    shutdown_rx: shutdown::Receiver,
}

/// 阻塞任务提交器（可克隆，通过 Arc<Inner> 共享状态）
#[derive(Clone)]
pub(crate) struct Spawner {
    inner: Arc<Inner>,
}

/// 线程池指标（原子计数器，无锁读取）
#[derive(Default)]
pub(crate) struct SpawnerMetrics {
    /// 当前活跃线程数
    num_threads: MetricAtomicUsize,
    /// 当前空闲线程数
    num_idle_threads: MetricAtomicUsize,
    /// 当前队列深度（待执行任务数）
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

/// 线程池内部共享状态（通过 Arc 在所有 Spawner 之间共享）
struct Inner {
    /// 需要互斥保护的状态（任务队列、线程句柄等）
    shared: Mutex<Shared>,

    /// 条件变量：用于唤醒空闲线程（有新任务时调用 notify_one）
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

    /// 线程池指标（无锁读取）
    metrics: SpawnerMetrics,
}

/// 由互斥锁保护的共享状态
struct Shared {
    /// 待执行的阻塞任务队列（FIFO）
    queue: VecDeque<Task>,

    /// 待处理的唤醒通知计数。
    /// 线程库可能产生虚假唤醒，此计数器用于区分真实唤醒和虚假唤醒。
    /// spawn_task 时递增，线程被真实唤醒时递减。
    num_notify: u32,

    /// 线程池是否正在关闭
    shutdown: bool,

    /// 关闭信号发送端（drop 时触发关闭）
    shutdown_tx: Option<shutdown::Sender>,

    /// 最后一个超时退出的线程的 JoinHandle。
    /// 用于避免 Valgrind 误报：每个超时线程 join 前一个超时线程，
    /// 确保线程资源被正确回收。
    last_exiting_thread: Option<thread::JoinHandle<()>>,

    /// 所有活跃线程的 JoinHandle（线程 ID → JoinHandle）。
    /// 关闭时由调用 shutdown 的线程负责 join 所有线程。
    worker_threads: HashMap<usize, thread::JoinHandle<()>>,

    /// 线程 ID 计数器（用于 loom 测试中保证一致的遍历顺序）
    worker_thread_index: usize,
}

/// 阻塞任务包装器（包含任务句柄和优先级）
pub(crate) struct Task {
    /// 任务句柄（UnownedTask，持有两个引用计数）
    task: task::UnownedTask<BlockingSchedule>,
    /// 任务优先级：Mandatory 表示关闭时仍需执行，NonMandatory 表示可以丢弃
    mandatory: Mandatory,
}

/// 任务优先级
#[derive(PartialEq, Eq)]
pub(crate) enum Mandatory {
    /// 必须执行（如文件系统操作），关闭时仍会运行
    #[cfg_attr(not(feature = "fs"), allow(dead_code))]
    Mandatory,
    /// 普通任务，关闭时可以被丢弃
    NonMandatory,
}

pub(crate) enum SpawnError {
    /// Pool is shutting down and the task was not scheduled
    ShuttingDown,
    /// There are no worker threads available to take the task
    /// and the OS failed to spawn a new one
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
    pub(crate) fn new(task: task::UnownedTask<BlockingSchedule>, mandatory: Mandatory) -> Task {
        Task { task, mandatory }
    }

    fn run(self) {
        self.task.run();
    }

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
    /// Runs the provided function on an executor dedicated to blocking
    /// operations. Tasks will be scheduled as mandatory, meaning they are
    /// guaranteed to run unless a shutdown is already taking place. In case a
    /// shutdown is already taking place, `None` will be returned.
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

    pub(crate) fn spawner(&self) -> &Spawner {
        &self.spawner
    }

    pub(crate) fn shutdown(&mut self, timeout: Option<Duration>) {
        let mut shared = self.spawner.inner.shared.lock();

        // The function can be called multiple times. First, by explicitly
        // calling `shutdown` then by the drop handler calling `shutdown`. This
        // prevents shutting down twice.
        if shared.shutdown {
            return;
        }

        shared.shutdown = true;
        shared.shutdown_tx = None;
        self.spawner.inner.condvar.notify_all();

        let last_exited_thread = std::mem::take(&mut shared.last_exiting_thread);
        let workers = std::mem::take(&mut shared.worker_threads);

        drop(shared);

        if self.shutdown_rx.wait(timeout) {
            let _ = last_exited_thread.map(thread::JoinHandle::join);

            // Loom requires that execution be deterministic, so sort by thread ID before joining.
            // (HashMaps use a randomly-seeded hash function, so the order is nondeterministic)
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
            // Compat: do not panic here, return the join_handle even though it will never resolve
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

    /// 提交阻塞任务的内部实现（被 spawn_blocking 和 spawn_mandatory_blocking 共用）。
    ///
    /// 步骤：
    ///   1. 分配任务 ID，将闭包包装为 BlockingTask（Future）
    ///   2. 创建 UnownedTask（持有两个引用计数）和 JoinHandle
    ///   3. 调用 spawn_task 将任务推入队列并唤醒/创建线程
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
            // Shutdown the task: it's fine to shutdown this task (even if
            // mandatory) because it was scheduled after the shutdown of the
            // runtime began.
            task.task.shutdown();

            // no need to even push this task; it would never get picked up
            return Err(SpawnError::ShuttingDown);
        }

        shared.queue.push_back(task);
        self.inner.metrics.inc_queue_depth();

        if self.inner.metrics.num_idle_threads() == 0 {
            // No threads are able to process the task.

            if self.inner.metrics.num_threads() == self.inner.thread_cap {
                // At max number of threads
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
                            // OS temporarily failed to spawn a new thread.
                            // The task will be picked up eventually by a currently
                            // busy thread.
                        }
                        Err(e) => {
                            // The OS refused to spawn the thread and there is no thread
                            // to pick up the task that has just been pushed to the queue.
                            return Err(SpawnError::NoThreads(e));
                        }
                    }
                }
            }
        } else {
            // Notify an idle worker thread. The notification counter
            // is used to count the needed amount of notifications
            // exactly. Thread libraries may generate spurious
            // wakeups, this counter is used to keep us in a
            // consistent state.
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
            // Only the reference should be moved into the closure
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

// Tells whether the error when spawning a thread is temporary.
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
        // is this thread currently counted in `num_idle_threads`?
        let mut is_counted_idle;

        'main: loop {
            // BUSY
            while let Some(task) = shared.queue.pop_front() {
                self.metrics.dec_queue_depth();
                drop(shared);
                task.run();

                shared = self.shared.lock();
            }

            // IDLE
            self.metrics.inc_num_idle_threads();
            // mark this thread as currently counted in `num_idle_threads`.
            is_counted_idle = true;

            while !shared.shutdown {
                let lock_result = self.condvar.wait_timeout(shared, self.keep_alive).unwrap();

                shared = lock_result.0;
                let timeout_result = lock_result.1;

                if shared.num_notify != 0 {
                    // We have received a legitimate wakeup,
                    // acknowledge it by decrementing the counter
                    // and transition to the BUSY state.
                    shared.num_notify -= 1;
                    // since this is a legitimate wakeup,
                    // the `Spawner::spawn_task` has already decremented `num_idle_threads`.
                    is_counted_idle = false;
                    break;
                }

                // Even if the condvar "timed out", if the pool is entering the
                // shutdown phase, we want to perform the cleanup logic.
                if !shared.shutdown && timeout_result.timed_out() {
                    // We'll join the prior timed-out thread's JoinHandle after dropping the lock.
                    // This isn't done when shutting down, because the thread calling shutdown will
                    // handle joining everything.
                    let my_handle = shared.worker_threads.remove(&worker_thread_id);
                    join_on_thread = std::mem::replace(&mut shared.last_exiting_thread, my_handle);

                    break 'main;
                }

                // Spurious wakeup detected, go back to sleep.
            }

            if shared.shutdown {
                // Drain the queue
                while let Some(task) = shared.queue.pop_front() {
                    self.metrics.dec_queue_depth();
                    drop(shared);

                    task.shutdown_or_run_if_mandatory();

                    shared = self.shared.lock();
                }

                break;
            }
        }

        // Thread exit
        self.metrics.dec_num_threads();

        // Is this thread currently counted in `num_idle_threads`?
        if is_counted_idle {
            // `num_idle_threads` should now be tracked exactly, panic
            // with a descriptive message if it is not the
            // case.
            let prev_idle = self.metrics.dec_num_idle_threads();
            assert_ne!(
                prev_idle, 0,
                "`num_idle_threads` underflowed on thread exit"
            );
        }

        if shared.shutdown && self.metrics.num_threads() == 0 {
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
