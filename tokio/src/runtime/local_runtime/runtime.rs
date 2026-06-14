#![allow(irrefutable_let_patterns)]

//! `LocalRuntime` 实现。
//!
//! # 调度模型
//!
//! `LocalRuntime` 当前只包装 `current_thread` scheduler。它不能跨线程移动，
//! 因而可以在 runtime 所在线程内安全运行 `!Send` future，并让
//! `spawn_local` 不依赖额外的 `LocalSet`。

use crate::runtime::blocking::BlockingPool;
use crate::runtime::scheduler::CurrentThread;
use crate::runtime::{context, Builder, EnterGuard, Handle, BOX_FUTURE_THRESHOLD};
use crate::task::JoinHandle;

use crate::util::trace::SpawnMeta;
use std::future::Future;
use std::marker::PhantomData;
use std::mem;
use std::time::Duration;

/// Tokio 本地 runtime。
///
/// 该 runtime 可以在不使用 `LocalSet` 的情况下驱动非 `Send + Sync` 的 task，
/// 因而无需 `LocalSet` context 也支持 `spawn_local`。
///
/// 该 runtime 不能在线程之间移动，也不能从不同线程驱动。
///
/// 该 runtime 与 `LocalSet` 不兼容。不要尝试在 `LocalRuntime` 内驱动 `LocalSet`。
///
/// 目前该 runtime 支持一种 flavor，其内部与 `current_thread` 相同，除了上面提到的
/// `spawn_local` 相关差异。
///
/// 关于如何使用 runtime 的更通用信息，见 [module] 文档。
///
/// [runtime]: crate::runtime::Runtime
/// [module]: crate::runtime
#[derive(Debug)]
pub struct LocalRuntime {
    /// 本地 task 调度器。
    ///
    /// 当前只有 `CurrentThread` 变体；保留 enum 形状是为了隔离公开类型和内部
    /// scheduler 表示。
    scheduler: LocalRuntimeScheduler,

    /// runtime handle，同时持有 driver handle。
    ///
    /// `Handle` 可以 clone 并跨线程发送，因此通过它只能 spawn `Send` task；
    /// `!Send` task 必须走 `LocalRuntime::spawn_local` 或本地 runtime 上下文。
    handle: Handle,

    /// blocking pool handle，用于 shutdown 时通知阻塞线程池。
    blocking_pool: BlockingPool,

    /// 让 `LocalRuntime` 成为 `!Send + !Sync` 的 marker。
    ///
    /// 本地 runtime 的 scheduler 与 `!Send` task 都绑定创建它的线程，因此 runtime
    /// 本体不能跨线程移动或共享。
    _phantom: PhantomData<*mut u8>,
}

/// `LocalRuntime` 的内部 scheduler。
///
/// 目前固定为 `current_thread` scheduler；所有 task 都在调用 `block_on` 的线程上
/// 被驱动。
#[derive(Debug)]
pub(crate) enum LocalRuntimeScheduler {
    /// 在当前线程执行所有 task。
    CurrentThread(CurrentThread),
}

impl LocalRuntime {
    /// 从 builder 已构造好的组件组装 `LocalRuntime`。
    ///
    /// 该函数只保存 scheduler、handle 和 blocking pool；线程绑定语义由
    /// `_phantom` 和 current-thread scheduler 共同表达。
    pub(crate) fn from_parts(
        scheduler: LocalRuntimeScheduler,
        handle: Handle,
        blocking_pool: BlockingPool,
    ) -> LocalRuntime {
        LocalRuntime {
            scheduler,
            handle,
            blocking_pool,
            _phantom: Default::default(),
        }
    }

    /// 使用默认配置值创建新的本地 runtime 实例。
    ///
    /// 这会初始化 scheduler、I/O driver 和 time driver。
    ///
    /// 如果需要更复杂的配置，可以使用 [runtime builder]。
    ///
    /// 更多细节见 [module level][mod] 文档。
    ///
    /// # 示例
    ///
    /// 使用默认配置值创建新的 `LocalRuntime`。
    ///
    /// ```
    /// use tokio::runtime::LocalRuntime;
    ///
    /// let rt = LocalRuntime::new()
    ///     .unwrap();
    ///
    /// // 使用 runtime...
    /// ```
    ///
    /// [mod]: crate::runtime
    /// [runtime builder]: crate::runtime::Builder
    pub fn new() -> std::io::Result<LocalRuntime> {
        Builder::new_current_thread()
            .enable_all()
            .build_local(Default::default())
    }

    /// 返回 runtime spawner 的 handle。
    ///
    /// 返回的 handle 可用于 spawn 在此 runtime 上运行的 task，并且可以 clone 后移动到其他线程。
    ///
    /// 由于 handle 可以发送到其他线程，因此它只能用于 spawn `Send` task。
    ///
    /// 在指向 `LocalRuntime` 的 handle 上调用 [`Handle::block_on`] 容易出错。
    /// 更多信息见 [`Handle::block_on`] 的文档。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::runtime::LocalRuntime;
    ///
    /// let rt = LocalRuntime::new()
    ///     .unwrap();
    ///
    /// let handle = rt.handle();
    ///
    /// // 使用 handle...
    /// ```
    pub fn handle(&self) -> &Handle {
        &self.handle
    }

    /// 在 runtime 上 spawn 一个 task。
    ///
    /// 这类似于标准 [`Runtime`] 上的 [`spawn`] 方法，但即使 task 不是线程安全的也能工作。
    ///
    /// [`spawn`]: crate::runtime::Runtime::spawn
    /// [`Runtime`]: crate::runtime::Runtime
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::runtime::LocalRuntime;
    ///
    /// # fn dox() {
    /// // 创建 runtime。
    /// let rt = LocalRuntime::new().unwrap();
    ///
    /// // 将 future spawn 到 runtime 上。
    /// rt.spawn_local(async {
    ///     println!("now running on a worker thread");
    /// });
    /// # }
    /// ```
    #[track_caller]
    pub fn spawn_local<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        let fut_size = std::mem::size_of::<F>();
        let meta = SpawnMeta::new_unnamed(fut_size);

        // Safety: `LocalRuntime` 本体是 `!Send + !Sync`，只能在创建它的线程上使用。
        // 因此通过这里进入 `spawn_local_named` 的 `!Send` future 不会被迁移到其它
        // worker 线程。
        unsafe {
            if std::mem::size_of::<F>() > BOX_FUTURE_THRESHOLD {
                self.handle.spawn_local_named(Box::pin(future), meta)
            } else {
                self.handle.spawn_local_named(future, meta)
            }
        }
    }

    /// 在专用 blocking 线程池中的线程上运行给定函数。
    ///
    /// 该函数_会_在另一个线程上运行。
    ///
    /// 更多信息见 [非本地 runtime 中的文档][Runtime]。
    ///
    /// [Runtime]: crate::runtime::Runtime::spawn_blocking
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::runtime::LocalRuntime;
    ///
    /// # fn dox() {
    /// // 创建 runtime。
    /// let rt = LocalRuntime::new().unwrap();
    ///
    /// // 将 blocking 函数 spawn 到 runtime 上。
    /// rt.spawn_blocking(|| {
    ///     println!("now running on a worker thread");
    /// });
    /// # }
    /// ```
    #[track_caller]
    pub fn spawn_blocking<F, R>(&self, func: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.handle.spawn_blocking(func)
    }

    /// 在 Tokio runtime 上运行 future 直到完成。这是 runtime 的入口点。
    ///
    /// 更多信息见 [Runtime 上等价方法][Runtime] 的文档。
    ///
    /// [Runtime]: crate::runtime::Runtime::block_on
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::runtime::LocalRuntime;
    ///
    /// // 创建 runtime。
    /// let rt  = LocalRuntime::new().unwrap();
    ///
    /// // 执行 future，并阻塞当前线程直到完成。
    /// rt.block_on(async {
    ///     println!("hello");
    /// });
    /// ```
    #[track_caller]
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        let fut_size = mem::size_of::<F>();
        let meta = SpawnMeta::new_unnamed(fut_size);

        if std::mem::size_of::<F>() > BOX_FUTURE_THRESHOLD {
            self.block_on_inner(Box::pin(future), meta)
        } else {
            self.block_on_inner(future, meta)
        }
    }

    #[track_caller]
    fn block_on_inner<F: Future>(&self, future: F, _meta: SpawnMeta<'_>) -> F::Output {
        #[cfg(all(
            tokio_unstable,
            feature = "taskdump",
            feature = "rt",
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86", target_arch = "x86_64")
        ))]
        // taskdump 需要把根 future 包进 trace root，避免 dump 时捕获到 runtime
        // 入口以上的栈帧。
        let future = crate::runtime::task::trace::Trace::root(future);

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        // tracing feature 下，`block_on` 本身也作为一个可观测 task 入口记录元数据。
        let future = crate::util::trace::task(
            future,
            "block_on",
            _meta,
            crate::runtime::task::Id::next().as_u64(),
        );

        let _enter = self.enter();

        if let LocalRuntimeScheduler::CurrentThread(exec) = &self.scheduler {
            // `LocalRuntime` 复用 current-thread scheduler，由当前线程持续 drive
            // driver 与本地 task 直到传入 future 完成。
            exec.block_on(&self.handle.inner, future)
        } else {
            unreachable!("LocalRuntime only supports current_thread")
        }
    }

    /// 进入 runtime context。
    ///
    /// 这允许构造创建时必须有可用 executor 的类型，例如 [`Sleep`] 或 [`TcpStream`]。
    /// 它也允许调用 [`tokio::spawn`] 等方法。
    ///
    /// 如果这是指向 [`LocalRuntime`] 的 handle，并且该函数在创建 runtime 的同一线程上调用，
    /// 那么也可以调用 [`tokio::task::spawn_local`]。
    ///
    /// [`Sleep`]: struct@crate::time::Sleep
    /// [`TcpStream`]: struct@crate::net::TcpStream
    /// [`tokio::spawn`]: fn@crate::spawn
    /// [`LocalRuntime`]: struct@crate::runtime::LocalRuntime
    /// [`tokio::task::spawn_local`]: fn@crate::task::spawn_local
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::runtime::LocalRuntime;
    /// use tokio::task::JoinHandle;
    ///
    /// fn function_that_spawns(msg: String) -> JoinHandle<()> {
    ///     // 如果下面没有使用 `rt.enter`，这里会 panic。
    ///     tokio::spawn(async move {
    ///         println!("{}", msg);
    ///     })
    /// }
    ///
    /// fn main() {
    ///     let rt = LocalRuntime::new().unwrap();
    ///
    ///     let s = "Hello World!".to_string();
    ///
    ///     // 通过进入 context，把 `tokio::spawn` 绑定到这个 executor。
    ///     let _guard = rt.enter();
    ///     let handle = function_that_spawns(s);
    ///
    ///     // 在结束测试前等待 task 完成。
    ///     rt.block_on(handle).unwrap();
    /// }
    /// ```
    pub fn enter(&self) -> EnterGuard<'_> {
        self.handle.enter()
    }

    /// 关闭 runtime，并最多等待 `duration` 让所有已 spawn 的工作停止。
    ///
    /// 注意，如果超时，可能被留下的只有 `spawn_blocking` task。
    ///
    /// 更多细节见 [struct level 文档](LocalRuntime#shutdown)。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::runtime::LocalRuntime;
    /// use tokio::task;
    ///
    /// use std::thread;
    /// use std::time::Duration;
    ///
    /// fn main() {
    ///    let runtime = LocalRuntime::new().unwrap();
    ///
    ///    runtime.block_on(async move {
    ///        task::spawn_blocking(move || {
    ///            thread::sleep(Duration::from_secs(10_000));
    ///        });
    ///    });
    ///
    ///    runtime.shutdown_timeout(Duration::from_millis(100));
    /// }
    /// # }
    /// ```
    pub fn shutdown_timeout(mut self, duration: Duration) {
        // 唤醒 runtime 并关闭调度器；随后等待 blocking pool 直到超时。
        self.handle.inner.shutdown();
        self.blocking_pool.shutdown(Some(duration));
    }

    /// 关闭 runtime，但不等待任何已 spawn 的工作停止。
    ///
    /// 如果想在另一个 runtime 内 drop 某个 runtime，这会很有用。通常，drop runtime 会无限期
    /// 阻塞，直到已 spawn 的 blocking task 完成；这在异步 context 内通常是不允许的。
    /// 调用 `shutdown_background()` 后，就可以在这种 context 中 drop runtime。
    ///
    /// 但请注意，由于不会等待任何 blocking task 完成，这可能导致资源泄漏：blocking task 会一直运行
    /// 直到返回。其他 task 不会泄漏。
    ///
    /// 更多细节见 [struct level 文档](LocalRuntime#shutdown)。
    ///
    /// 此函数等价于调用 `shutdown_timeout(Duration::from_nanos(0))`。
    ///
    /// ```
    /// use tokio::runtime::LocalRuntime;
    ///
    /// fn main() {
    ///    let runtime = LocalRuntime::new().unwrap();
    ///
    ///    runtime.block_on(async move {
    ///        let inner_runtime = LocalRuntime::new().unwrap();
    ///        // ...
    ///        inner_runtime.shutdown_background();
    ///    });
    /// }
    /// ```
    pub fn shutdown_background(self) {
        self.shutdown_timeout(Duration::from_nanos(0));
    }

    /// 返回一个视图，用于获取 runtime 运行状况的信息。
    pub fn metrics(&self) -> crate::runtime::RuntimeMetrics {
        self.handle.metrics()
    }
}

impl Drop for LocalRuntime {
    fn drop(&mut self) {
        if let LocalRuntimeScheduler::CurrentThread(current_thread) = &mut self.scheduler {
            // 在 runtime context 内 drop current-thread task，保证 task 的析构路径仍能
            // 访问正确的 driver/handle TLS。
            let _guard = context::try_set_current(&self.handle.inner);
            current_thread.shutdown(&self.handle.inner);
        } else {
            unreachable!("LocalRuntime only supports current-thread")
        }
    }
}

impl std::panic::UnwindSafe for LocalRuntime {}

impl std::panic::RefUnwindSafe for LocalRuntime {}
