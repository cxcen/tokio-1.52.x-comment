use futures_util::future::{AbortHandle, Abortable};
use std::fmt;
use std::fmt::{Debug, Formatter};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::runtime::Builder;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::sync::oneshot;
use tokio::task::{spawn_local, JoinHandle, LocalSet};

/// 指向本地任务池的可克隆句柄，用于派生 `!Send` 的任务。
///
/// 内部为池中**每个工作线程**各维护一个 [`tokio::task::LocalSet`]（运行在该线程独立的
/// current-thread 运行时上）。因此，你也可以在交给各 `spawn_*` 方法的 future 内部使用
/// [`tokio::task::spawn_local`]——它会在同一个工作线程上执行。
///
/// 由于任务被“钉”在某个工作线程上、不会跨线程迁移，future 本身无需是 `Send`；但负责**构造**
/// 该 future 的 [`FnOnce`] 闭包仍需 `Send`，因为它要被发送到目标工作线程后才在那里被调用。
///
/// [`tokio::task::LocalSet`]: tokio::task::LocalSet
/// [`tokio::task::spawn_local`]: tokio::task::spawn_local
///
/// # Examples
///
/// ```
/// # #[cfg(not(target_family = "wasm"))]
/// # {
/// use std::rc::Rc;
/// use tokio::task;
/// use tokio_util::task::LocalPoolHandle;
///
/// #[tokio::main(flavor = "current_thread")]
/// async fn main() {
///     let pool = LocalPoolHandle::new(5);
///
///     let output = pool.spawn_pinned(|| {
///         // `data` is !Send + !Sync
///         let data = Rc::new("local data");
///         let data_clone = data.clone();
///
///         async move {
///             task::spawn_local(async move {
///                 println!("{}", data_clone);
///             });
///
///             data.to_string()
///         }
///     }).await.unwrap();
///     println!("output: {}", output);
/// }
/// # }
/// ```
///
#[derive(Clone)]
pub struct LocalPoolHandle {
    pool: Arc<LocalPool>,
}

impl LocalPoolHandle {
    /// 新建一个用于处理 `!Send` 任务的线程池。通过
    /// [`LocalPoolHandle::spawn_pinned`] 把任务派生到该池上。
    ///
    /// # Panics
    ///
    /// 当 `pool_size` 小于 1 时 panic。
    #[track_caller]
    pub fn new(pool_size: usize) -> LocalPoolHandle {
        assert!(pool_size > 0);

        let workers = (0..pool_size)
            .map(|_| LocalWorkerHandle::new_worker())
            .collect();

        let pool = Arc::new(LocalPool { workers });

        LocalPoolHandle { pool }
    }

    /// 返回池中工作线程的数量。
    #[inline]
    pub fn num_threads(&self) -> usize {
        self.pool.workers.len()
    }

    /// 返回每个工作线程上已调度的任务数。返回 `Vec` 的下标与工作线程的下标一一对应。
    pub fn get_task_loads_for_each_worker(&self) -> Vec<usize> {
        self.pool
            .workers
            .iter()
            .map(|worker| worker.task_count.load(Ordering::SeqCst))
            .collect::<Vec<_>>()
    }

    /// 把任务派生到某个工作线程上并将其“钉住”，使其无法迁移到其他线程。注意：future 本身
    /// 不要求 [`Send`]，但创建它的 [`FnOnce`] 闭包要求 `Send`（因为闭包要被发送到目标线程
    /// 后再执行）。
    ///
    /// 选择的是当前任务数最少的工作线程；若要指定具体线程，使用
    /// [`spawn_pinned_by_idx`](Self::spawn_pinned_by_idx)。
    ///
    /// # Examples
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use std::rc::Rc;
    /// use tokio_util::task::LocalPoolHandle;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     // Create the local pool
    ///     let pool = LocalPoolHandle::new(1);
    ///
    ///     // Spawn a !Send future onto the pool and await it
    ///     let output = pool
    ///         .spawn_pinned(|| {
    ///             // Rc is !Send + !Sync
    ///             let local_data = Rc::new("test");
    ///
    ///             // This future holds an Rc, so it is !Send
    ///             async move { local_data.to_string() }
    ///         })
    ///         .await
    ///         .unwrap();
    ///
    ///     assert_eq!(output, "test");
    /// }
    /// # }
    /// ```
    pub fn spawn_pinned<F, Fut>(&self, create_task: F) -> JoinHandle<Fut::Output>
    where
        F: FnOnce() -> Fut,
        F: Send + 'static,
        Fut: Future + 'static,
        Fut::Output: Send + 'static,
    {
        self.pool
            .spawn_pinned(create_task, WorkerChoice::LeastBurdened)
    }

    /// 与 `spawn_pinned` 的唯一区别在于：本方法可指定具体的工作线程，而 `spawn_pinned`
    /// 会自动选择当前任务数最少的工作线程。
    ///
    /// 工作线程按下标选择。下标从 0 开始，最大值为 `num_threads() - 1`。
    ///
    /// # Panics
    ///
    /// 当 `idx` 越界时 panic。
    ///
    /// # Examples
    ///
    /// 本方法可用于在池中**每个**工作线程上各派生一个任务：
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio_util::task::LocalPoolHandle;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     const NUM_WORKERS: usize = 3;
    ///     let pool = LocalPoolHandle::new(NUM_WORKERS);
    ///     let handles = (0..pool.num_threads())
    ///         .map(|worker_idx| {
    ///             pool.spawn_pinned_by_idx(
    ///                 || {
    ///                     async {
    ///                         "test"
    ///                     }
    ///                 },
    ///                 worker_idx,
    ///             )
    ///         })
    ///         .collect::<Vec<_>>();
    ///
    ///     for handle in handles {
    ///         handle.await.unwrap();
    ///     }
    /// }
    /// # }
    /// ```
    ///
    #[track_caller]
    pub fn spawn_pinned_by_idx<F, Fut>(&self, create_task: F, idx: usize) -> JoinHandle<Fut::Output>
    where
        F: FnOnce() -> Fut,
        F: Send + 'static,
        Fut: Future + 'static,
        Fut::Output: Send + 'static,
    {
        self.pool
            .spawn_pinned(create_task, WorkerChoice::ByIdx(idx))
    }
}

impl Debug for LocalPoolHandle {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("LocalPoolHandle")
    }
}

enum WorkerChoice {
    LeastBurdened,
    ByIdx(usize),
}

struct LocalPool {
    workers: Box<[LocalWorkerHandle]>,
}

impl LocalPool {
    /// 把一个 `?Send` 的 future 派生到某个工作线程上。
    ///
    /// 整体流程跨越了三层执行环境，需特别留意所有权的传递：
    ///
    /// 1. 选定工作线程（并据 `worker_choice` 递增其任务计数，由 `job_guard` 负责在结束时
    ///    回落）。
    /// 2. 在该工作线程的运行时上派生一个“代理 future”，使本方法能**立即**返回一个 join
    ///    handle，而不必等待真正的 `spawn_local` 完成。
    /// 3. 代理 future 把“构造并 `spawn_local` 目标 future”的闭包通过 channel 发送给该线程上
    ///    运行 `LocalSet` 的任务，再经 oneshot 取回目标任务的 join handle，最后 `.await` 它
    ///    并把结果（或 panic）转发出去。
    #[track_caller]
    fn spawn_pinned<F, Fut>(
        &self,
        create_task: F,
        worker_choice: WorkerChoice,
    ) -> JoinHandle<Fut::Output>
    where
        F: FnOnce() -> Fut,
        F: Send + 'static,
        Fut: Future + 'static,
        Fut::Output: Send + 'static,
    {
        let (sender, receiver) = oneshot::channel();
        let (worker, job_guard) = match worker_choice {
            WorkerChoice::LeastBurdened => self.find_and_incr_least_burdened_worker(),
            WorkerChoice::ByIdx(idx) => self.find_worker_by_idx(idx),
        };
        let worker_spawner = worker.spawner.clone();

        // 在工作线程的运行时上派生一个 future，以便能立即返回 join handle。
        worker.runtime_handle.spawn(async move {
            // 把任务计数守卫 move 进本任务，使计数在本任务结束时才回落。
            let _job_guard = job_guard;

            // 借助 Abortable/AbortHandle 传播“取消”：当本代理任务被中止（其 future 被 drop）
            // 时，`_abort_guard` 的析构会调用 abort，从而连带中止真正的目标任务。
            let (abort_handle, abort_registration) = AbortHandle::new_pair();
            let _abort_guard = AbortGuard(abort_handle);

            // 在这个 future 内部还不能直接 `spawn_local`，因为此处并不在 `LocalSet` 的上下文
            // 里。于是把 `create_task` 打包成一个闭包，发送给 `LocalSet` 任务去执行。
            let spawn_task = Box::new(move || {
                // 进入 `LocalSet` 上下文后才能调用 `spawn_local`。
                let join_handle =
                    spawn_local(
                        async move { Abortable::new(create_task(), abort_registration).await },
                    );

                // 把 join handle 经 oneshot 送回派生方。若发送失败，说明父任务（接收端）已被
                // 取消，于是同样中止这个刚派生的本地任务。
                if let Err(join_handle) = sender.send(join_handle) {
                    join_handle.abort()
                }
            });

            // 把上述闭包发送给 `LocalSet` 任务。
            if let Err(e) = worker_spawner.send(spawn_task) {
                // 发送失败：以 panic 形式经由本任务的 join handle 向外传播错误。
                panic!("Failed to send job to worker: {e}");
            }

            // 等待目标任务的 join handle 回传。
            let join_handle = match receiver.await {
                Ok(handle) => handle,
                Err(e) => {
                    // 闭包已成功发出，却没能取回 join handle……推断工作线程出了问题、任务并未
                    // 被真正派生。以 panic 形式经由本任务的 join handle 向外传播错误。
                    panic!("Worker failed to send join handle: {e}");
                }
            };

            // 等待目标任务完成。
            let join_result = join_handle.await;

            match join_result {
                Ok(Ok(output)) => output,
                Ok(Err(_)) => {
                    // 目标任务被 `Abortable` 中止。但这只会在“本代理任务自身被中止”时发生，
                    // 而那种情况下本任务早已不再运行，不可能走到这里——故此分支不可达。
                    unreachable!(
                        "Reaching this branch means this task was previously \
                         aborted but it continued running anyways"
                    )
                }
                Err(e) => {
                    if e.is_panic() {
                        // 目标任务 panic：还原其 panic，保留原始负载。
                        std::panic::resume_unwind(e.into_panic());
                    } else if e.is_cancelled() {
                        // join handle 不应被其他任何人持有，因此“被取消”是意料之外的。把它
                        // 作为 panic 经由本任务的 join handle 转发出去。
                        panic!("spawn_pinned task was canceled: {e}");
                    } else {
                        // 既非 panic 也非取消的未知错误。同样作为 panic 经由本任务的 join
                        // handle 转发出去。
                        panic!("spawn_pinned task failed: {e}");
                    }
                }
            }
        })
    }

    /// 找出任务数最少的工作线程，递增其任务计数，并返回其句柄。调用方必须确实在该工作线程上
    /// 派生一个任务，以保证任务计数与实际负载一致。
    ///
    /// 同时返回一个任务计数守卫（`JobCountGuard`），用于在任务结束时把计数减回去。
    fn find_and_incr_least_burdened_worker(&self) -> (&LocalWorkerHandle, JobCountGuard) {
        loop {
            let (worker, task_count) = self
                .workers
                .iter()
                .map(|worker| (worker, worker.task_count.load(Ordering::SeqCst)))
                .min_by_key(|&(_, count)| count)
                .expect("There must be more than one worker");

            // 用 CAS 确认自选定该工作线程以来其任务计数未被其他线程改动；若已改动则重新搜索。
            // 成功分支用 SeqCst，失败分支用 Relaxed（失败时无需建立同步，下一轮会重读）。
            if worker
                .task_count
                .compare_exchange(
                    task_count,
                    task_count + 1,
                    Ordering::SeqCst,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                return (worker, JobCountGuard(Arc::clone(&worker.task_count)));
            }
        }
    }

    #[track_caller]
    fn find_worker_by_idx(&self, idx: usize) -> (&LocalWorkerHandle, JobCountGuard) {
        let worker = &self.workers[idx];
        worker.task_count.fetch_add(1, Ordering::SeqCst);

        (worker, JobCountGuard(Arc::clone(&worker.task_count)))
    }
}

/// 在任务结束（即本守卫被 drop）时自动把对应工作线程的任务计数减一。
struct JobCountGuard(Arc<AtomicUsize>);

impl Drop for JobCountGuard {
    fn drop(&mut self) {
        // 任务计数减一。SeqCst 与递增侧保持一致的全序，便于 `find_and_incr_*` 的 CAS 观测。
        let previous_value = self.0.fetch_sub(1, Ordering::SeqCst);
        debug_assert!(previous_value >= 1);
    }
}

/// 在被 drop 时对其持有的 handle 调用 abort，用于把“代理任务被取消”传播为“目标任务被中止”。
struct AbortGuard(AbortHandle);

impl Drop for AbortGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

type PinnedFutureSpawner = Box<dyn FnOnce() + Send + 'static>;

struct LocalWorkerHandle {
    runtime_handle: tokio::runtime::Handle,
    spawner: UnboundedSender<PinnedFutureSpawner>,
    task_count: Arc<AtomicUsize>,
}

impl LocalWorkerHandle {
    /// 新建一个用于执行钉住任务（pinned task）的工作线程。
    ///
    /// 它在一条独立的 OS 线程上启动一个 current-thread 运行时，并把该运行时的 `Handle` 留在
    /// 主进程侧，从而可以从外部向这条线程派生任务。
    fn new_worker() -> LocalWorkerHandle {
        let (sender, receiver) = unbounded_channel();
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("Failed to start a pinned worker thread runtime");
        let runtime_handle = runtime.handle().clone();
        let task_count = Arc::new(AtomicUsize::new(0));
        let task_count_clone = Arc::clone(&task_count);

        std::thread::spawn(|| Self::run(runtime, receiver, task_count_clone));

        LocalWorkerHandle {
            runtime_handle,
            spawner: sender,
            task_count,
        }
    }

    fn run(
        runtime: tokio::runtime::Runtime,
        mut task_receiver: UnboundedReceiver<PinnedFutureSpawner>,
        task_count: Arc<AtomicUsize>,
    ) {
        let local_set = LocalSet::new();
        // 在 `LocalSet` 上下文中阻塞运行：不断接收派生闭包并执行（每个闭包内部会
        // `spawn_local` 真正的目标 future）。当所有 `spawner` 发送端都被丢弃、channel 关闭
        // 后，循环结束。
        local_set.block_on(&runtime, async {
            while let Some(spawn_task) = task_receiver.recv().await {
                // 执行闭包，即调用 spawn_local(future)。
                (spawn_task)();
            }
        });

        // 此时运行时上可能仍存在这样的任务：其对应的 `LocalSet` 任务（即 `spawn_pinned` 派生
        // 的那个代理任务）已经完成，但它的输出还没来得及被上报。这里给这些任务一个完成的机会。
        //
        // 由于运行时任务退出时会递减 task_count，读取这个计数即可判断在 `block_on` 期间是否
        // 有此类任务完成。
        //
        // 注意：在本循环期间，`LocalSet` 上的任务不会完成——因为它们存放在 `LocalSet` 里，而
        // 我们此刻并未驱动它。
        let mut previous_task_count = task_count.load(Ordering::SeqCst);
        loop {
            // 这次调用也会驱动运行时上派生的任务。
            runtime.block_on(tokio::task::yield_now());
            let new_task_count = task_count.load(Ordering::SeqCst);
            if new_task_count == previous_task_count {
                break;
            } else {
                previous_task_count = new_task_count;
            }
        }

        // 至此，运行时上已不可能再有“对应 `LocalSet` 任务已完成”的任务。先 drop `LocalSet`、
        // 再 drop 运行时，使得当且仅当某个运行时任务仍挂在 `LocalSet` 上时它才会被取消。
        //
        // 必须**先** drop `LocalSet` 任务：这样任何等待运行时 JoinHandle 的人都会在
        // `LocalSet` 任务的析构完成之后才观察到“被取消”错误（保证析构先于错误上报）。
        drop(local_set);
        drop(runtime);
    }
}
