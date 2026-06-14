// 运行时句柄（Handle）— 对外暴露的运行时访问接口
//
// Handle 是用户代码与 Tokio 运行时交互的主要入口：
//   - 通过 Handle::current() 获取当前线程的运行时句柄
//   - 通过 handle.spawn() 在运行时上 spawn 任务
//   - 通过 handle.enter() 进入运行时上下文（允许创建 Sleep、TcpStream 等）
//   - 通过 handle.block_on() 在当前线程上阻塞执行 Future
//
// # 内部结构
//
// Handle 内部持有 scheduler::Handle（枚举，区分单线程和多线程调度器）。
// 通过 scheduler::Handle 的方法分发到具体的调度器实现。
//
// # 引用计数
//
// Handle 内部是引用计数的（Arc），可以自由克隆。
// 克隆 Handle 不会创建新的运行时，只是增加引用计数。

use crate::runtime;
use crate::runtime::{context, scheduler, RuntimeFlavor, RuntimeMetrics};

/// 运行时句柄（对外公开的运行时访问接口）。
///
/// 内部引用计数，可以自由克隆。
/// 通过 [`Runtime::handle`] 方法获取。
///
/// [`Runtime::handle`]: crate::runtime::Runtime::handle()
#[derive(Debug, Clone)]
// 当 `rt` feature 未启用时，此类型仍然定义，但不包含在公开 API 中。
pub struct Handle {
    /// 内部调度器句柄（区分单线程和多线程调度器）
    pub(crate) inner: scheduler::Handle,
}

use crate::runtime::task::JoinHandle;
use crate::runtime::BOX_FUTURE_THRESHOLD;
use crate::util::error::{CONTEXT_MISSING_ERROR, THREAD_LOCAL_DESTROYED_ERROR};
use crate::util::trace::SpawnMeta;

use std::future::Future;
use std::marker::PhantomData;
use std::{error, fmt, mem};

/// 运行时上下文 guard（RAII 模式）。
///
/// 由 [`Runtime::enter`] 和 [`Handle::enter`] 返回，
/// drop 时自动退出运行时上下文。
///
/// [`Runtime::enter`]: fn@crate::runtime::Runtime::enter
#[derive(Debug)]
#[must_use = "Creating and dropping a guard does nothing"]
pub struct EnterGuard<'a> {
    /// 调度器 Handle 守卫（drop 时恢复之前的 Handle）
    _guard: context::SetCurrentGuard,
    /// 生命周期标记：绑定到 Handle 的生命周期，防止 Handle 在守卫之前被 drop
    _handle_lifetime: PhantomData<&'a Handle>,
}

impl Handle {
    /// 进入 runtime 上下文。
    ///
    /// 这允许你构造那些创建时必须有可用 executor 的类型，例如 [`Sleep`] 或 [`TcpStream`]。
    /// 它也允许你调用 [`tokio::spawn`] 和 [`Handle::current`] 等方法而不发生 panic。
    ///
    /// # Panics
    ///
    /// 多次调用 `Handle::enter` 时，返回的 guard **必须**按获取顺序的逆序 drop。
    /// 不这样做会导致 panic，并可能造成内存泄漏。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::runtime::Runtime;
    ///
    /// let rt = Runtime::new().unwrap();
    ///
    /// let _guard = rt.enter();
    /// tokio::spawn(async {
    ///     println!("Hello world!");
    /// });
    /// # }
    /// ```
    ///
    /// **不要**执行下面的操作；这个场景会导致 panic，并可能造成内存泄漏。
    ///
    /// ```should_panic,ignore-wasm
    /// use tokio::runtime::Runtime;
    ///
    /// let rt1 = Runtime::new().unwrap();
    /// let rt2 = Runtime::new().unwrap();
    ///
    /// let enter1 = rt1.enter();
    /// let enter2 = rt2.enter();
    ///
    /// drop(enter1);
    /// drop(enter2);
    /// ```
    ///
    /// [`Sleep`]: struct@crate::time::Sleep
    /// [`TcpStream`]: struct@crate::net::TcpStream
    /// [`tokio::spawn`]: fn@crate::spawn
    pub fn enter(&self) -> EnterGuard<'_> {
        EnterGuard {
            _guard: match context::try_set_current(&self.inner) {
                Some(guard) => guard,
                None => panic!("{}", crate::util::error::THREAD_LOCAL_DESTROYED_ERROR),
            },
            _handle_lifetime: PhantomData,
        }
    }

    /// 返回当前正在运行的 `Runtime` 的 `Handle` 视图。
    ///
    /// # Panics
    ///
    /// 如果在 Tokio runtime 上下文之外调用，该函数会 panic。这意味着必须在**由 runtime 运行的**
    /// 某个线程上调用，或从带有活动 `EnterGuard` 的线程调用。例如，从 `std::thread::spawn`
    /// 创建的线程内部调用时，如果该线程没有活动 `EnterGuard`，就会 panic。
    ///
    /// # 示例
    ///
    /// 这可用于从运行在某个 runtime 上的 async block 或函数中获取外围 runtime 的 handle。
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// # use std::thread;
    /// # use tokio::runtime::Runtime;
    /// # fn dox() {
    /// # let rt = Runtime::new().unwrap();
    /// # rt.spawn(async {
    /// use tokio::runtime::Handle;
    ///
    /// // 位于 async block 或函数内部。
    /// let handle = Handle::current();
    /// handle.spawn(async {
    ///     println!("now running in the existing Runtime");
    /// });
    ///
    /// # let handle =
    /// thread::spawn(move || {
    ///     // 注意，handle 在该线程外部创建，然后被移动进来。
    ///     handle.spawn(async { /* ... */ });
    ///     // 下一行会导致 panic，因为尚未进入 runtime 并创建 EnterGuard。
    ///     // let handle2 = Handle::current(); // panic
    ///     // 因此这里通过 Handle::enter() 创建一个 guard。
    ///     let _guard = handle.enter();
    ///     // 现在可以调用 Handle::current()。
    ///     let handle2 = Handle::current();
    /// });
    /// # handle.join().unwrap();
    /// # });
    /// # }
    /// # }
    /// ```
    #[track_caller]
    pub fn current() -> Self {
        Handle {
            inner: scheduler::Handle::current(),
        }
    }

    /// 返回当前正在运行的 Runtime 的 Handle 视图。
    ///
    /// 如果没有启动 Runtime，则返回错误。
    ///
    /// 与 `current` 不同，该方法永不 panic。
    pub fn try_current() -> Result<Self, TryCurrentError> {
        context::with_current(|inner| Handle {
            inner: inner.clone(),
        })
    }

    /// 将 future 生成到 Tokio runtime 上。
    ///
    /// 这会把给定 future 生成到 runtime 的 executor 上，通常是一个线程池。随后由该线程池负责
    /// poll future，直到它完成。
    ///
    /// 调用 `spawn` 后，提供的 future 会立即在后台开始运行，即使你没有 await 返回的 `JoinHandle`
    ///（前提是 runtime [正在运行][running-runtime]）。
    ///
    /// 更多细节见[模块级文档][mod]。
    ///
    /// [mod]: index.html
    /// [running-runtime]: index.html#driving-the-runtime
    ///
    /// # 示例
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::runtime::Runtime;
    ///
    /// # fn dox() {
    /// // 创建 runtime。
    /// let rt = Runtime::new().unwrap();
    /// // 从该 runtime 获取 handle。
    /// let handle = rt.handle();
    ///
    /// // 使用 handle 把 future 生成到 runtime 上。
    /// handle.spawn(async {
    ///     println!("now running on a worker thread");
    /// });
    /// # }
    /// # }
    /// ```
    #[track_caller]
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let fut_size = mem::size_of::<F>();
        if fut_size > BOX_FUTURE_THRESHOLD {
            self.spawn_named(Box::pin(future), SpawnMeta::new_unnamed(fut_size))
        } else {
            self.spawn_named(future, SpawnMeta::new_unnamed(fut_size))
        }
    }

    /// 在专用于阻塞操作的 executor 上运行提供的函数。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::runtime::Runtime;
    ///
    /// # fn dox() {
    /// // 创建 runtime。
    /// let rt = Runtime::new().unwrap();
    /// // 从该 runtime 获取 handle。
    /// let handle = rt.handle();
    ///
    /// // 使用 handle 把阻塞函数生成到 runtime 上。
    /// handle.spawn_blocking(|| {
    ///     println!("now running on a worker thread");
    /// });
    /// # }
    /// # }
    /// ```
    #[track_caller]
    pub fn spawn_blocking<F, R>(&self, func: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.inner.blocking_spawner().spawn_blocking(self, func)
    }

    /// 在该 `Handle` 关联的 `Runtime` 上运行 future 直到完成。
    ///
    /// 这会在当前线程上运行给定 future，阻塞直到其完成，并产出解析后的结果。
    /// 该 future 内部生成的任何任务或定时器都会在 runtime 上执行。
    ///
    /// 在 `current_thread` runtime 上使用该方法时，只有 [`Runtime::block_on`] 方法能驱动
    /// IO 和 timer driver，`Handle::block_on` 不能驱动它们。这意味着在 `current_thread`
    /// runtime 上使用该方法时，任何依赖 IO 或 timer 的内容都无法工作，除非另一个线程正在同一个
    /// runtime 上调用 [`Runtime::block_on`]。
    ///
    /// # 如果 runtime 已关闭
    ///
    /// 如果 `Handle` 关联的 `Runtime` 已经关闭（通过 [`Runtime::shutdown_background`]、
    /// [`Runtime::shutdown_timeout`]，或被 drop），再使用 `Handle::block_on` 时可能返回错误或
    /// panic。具体来说，IO 资源会返回错误，timer 会 panic。与 runtime 无关的 future 会正常运行。
    ///
    /// # Panics
    ///
    /// 满足以下任一条件时，该函数会 panic：
    /// - 提供的 future panic。
    /// - 从异步上下文中调用，例如在 [`Runtime::block_on`]、`Handle::block_on` 内部，
    ///   或在带 [`tokio::main`] 注解的函数中调用。
    /// - 在已关闭的 runtime 上执行 timer future。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::runtime::Runtime;
    ///
    /// // 创建 runtime。
    /// let rt  = Runtime::new().unwrap();
    ///
    /// // 从该 runtime 获取 handle。
    /// let handle = rt.handle();
    ///
    /// // 执行 future，阻塞当前线程直到完成。
    /// handle.block_on(async {
    ///     println!("hello");
    /// });
    /// # }
    /// ```
    ///
    /// 或使用 `Handle::current`：
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::runtime::Handle;
    ///
    /// #[tokio::main]
    /// async fn main () {
    ///     let handle = Handle::current();
    ///     std::thread::spawn(move || {
    ///         // 使用 Handle::block_on 在新线程中运行异步代码。
    ///         handle.block_on(async {
    ///             println!("hello");
    ///         });
    ///     });
    /// }
    /// # }
    /// ```
    ///
    /// `Handle::block_on` 可以与 [`task::block_in_place`] 组合，用于重新进入多线程调度器
    /// runtime 的异步上下文：
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::task;
    /// use tokio::runtime::Handle;
    ///
    /// # async fn docs() {
    /// task::block_in_place(move || {
    ///     Handle::current().block_on(async move {
    ///         // 执行一些异步操作。
    ///     });
    /// });
    /// # }
    /// # }
    /// ```
    ///
    /// [`JoinError`]: struct@crate::task::JoinError
    /// [`JoinHandle`]: struct@crate::task::JoinHandle
    /// [`Runtime::block_on`]: fn@crate::runtime::Runtime::block_on
    /// [`Runtime::shutdown_background`]: fn@crate::runtime::Runtime::shutdown_background
    /// [`Runtime::shutdown_timeout`]: fn@crate::runtime::Runtime::shutdown_timeout
    /// [`spawn_blocking`]: crate::task::spawn_blocking
    /// [`tokio::fs`]: crate::fs
    /// [`tokio::net`]: crate::net
    /// [`tokio::time`]: crate::time
    /// [`tokio::main`]: ../attr.main.html
    /// [`task::block_in_place`]: crate::task::block_in_place
    #[track_caller]
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        let fut_size = mem::size_of::<F>();
        if fut_size > BOX_FUTURE_THRESHOLD {
            self.block_on_inner(Box::pin(future), SpawnMeta::new_unnamed(fut_size))
        } else {
            self.block_on_inner(future, SpawnMeta::new_unnamed(fut_size))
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
        let future = super::task::trace::Trace::root(future);

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let future =
            crate::util::trace::task(future, "block_on", _meta, super::task::Id::next().as_u64());

        // 进入 runtime 上下文。这会设置当前 driver handle，并防止阻塞已有 runtime。
        context::enter_runtime(&self.inner, true, |blocking| {
            blocking.block_on(future).expect("failed to park thread")
        })
    }

    #[track_caller]
    pub(crate) fn spawn_named<F>(&self, future: F, meta: SpawnMeta<'_>) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let id = crate::runtime::task::Id::next();
        #[cfg(all(
            tokio_unstable,
            feature = "taskdump",
            feature = "rt",
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86", target_arch = "x86_64")
        ))]
        let future = super::task::trace::Trace::root(future);
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let future = crate::util::trace::task(future, "task", meta, id.as_u64());
        self.inner.spawn(future, id, meta.spawned_at)
    }

    #[track_caller]
    #[allow(dead_code)]
    /// # Safety
    ///
    /// 只有在已验证 runtime 由当前线程拥有时，才可以在 `LocalRuntime` 中调用该方法。
    pub(crate) unsafe fn spawn_local_named<F>(
        &self,
        future: F,
        meta: SpawnMeta<'_>,
    ) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        let id = crate::runtime::task::Id::next();
        #[cfg(all(
            tokio_unstable,
            feature = "taskdump",
            feature = "rt",
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86", target_arch = "x86_64")
        ))]
        let future = super::task::trace::Trace::root(future);
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let future = crate::util::trace::task(future, "task", meta, id.as_u64());
        unsafe { self.inner.spawn_local(future, id, meta.spawned_at) }
    }

    /// 返回当前 `Runtime` 的 flavor。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::runtime::{Handle, RuntimeFlavor};
    ///
    /// #[tokio::main(flavor = "current_thread")]
    /// async fn main() {
    ///   assert_eq!(RuntimeFlavor::CurrentThread, Handle::current().runtime_flavor());
    /// }
    /// ```
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::runtime::{Handle, RuntimeFlavor};
    ///
    /// #[tokio::main(flavor = "multi_thread", worker_threads = 4)]
    /// async fn main() {
    ///   assert_eq!(RuntimeFlavor::MultiThread, Handle::current().runtime_flavor());
    /// }
    /// # }
    /// ```
    pub fn runtime_flavor(&self) -> RuntimeFlavor {
        match self.inner {
            scheduler::Handle::CurrentThread(_) => RuntimeFlavor::CurrentThread,
            #[cfg(feature = "rt-multi-thread")]
            scheduler::Handle::MultiThread(_) => RuntimeFlavor::MultiThread,
        }
    }

    /// 返回当前 `Runtime` 的 [`Id`]。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::runtime::Handle;
    ///
    /// #[tokio::main(flavor = "current_thread")]
    /// async fn main() {
    ///   println!("Current runtime id: {}", Handle::current().id());
    /// }
    /// ```
    ///
    /// [`Id`]: struct@crate::runtime::Id
    pub fn id(&self) -> runtime::Id {
        let owned_id = match &self.inner {
            scheduler::Handle::CurrentThread(handle) => handle.owned_id(),
            #[cfg(feature = "rt-multi-thread")]
            scheduler::Handle::MultiThread(handle) => handle.owned_id(),
        };
        runtime::Id::new(owned_id)
    }

    /// 返回当前 `Runtime` 的名称。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::runtime::Handle;
    ///
    /// #[tokio::main(flavor = "current_thread", name = "my-runtime")]
    /// async fn main() {
    ///   println!("Current runtime name: {}", Handle::current().name().unwrap());
    /// }
    /// ```
    ///
    pub fn name(&self) -> Option<&str> {
        match &self.inner {
            scheduler::Handle::CurrentThread(handle) => handle.name(),
            #[cfg(feature = "rt-multi-thread")]
            scheduler::Handle::MultiThread(handle) => handle.name(),
        }
    }

    /// 返回一个可查看 runtime 运行表现信息的视图。
    pub fn metrics(&self) -> RuntimeMetrics {
        RuntimeMetrics::new(self.clone())
    }
}

impl std::panic::UnwindSafe for Handle {}

impl std::panic::RefUnwindSafe for Handle {}

cfg_taskdump! {
    impl Handle {
        /// 捕获 runtime 状态的快照。
        ///
        /// 如果只想捕获单个 future 状态的快照，可以使用 [`Trace::capture`][crate::runtime::dump::Trace]。
        ///
        /// 该功能是实验性的，并且带有若干要求和限制。
        ///
        /// # 示例
        ///
        /// 这可用于获取 runtime 中每个任务的调用 trace。对 `Handle::dump` 的调用通常应包在
        /// [timeout][crate::time::timeout] 中，避免 dump 操作把单个被阻塞的 runtime 线程升级为
        /// 整个 runtime 被阻塞。
        ///
        /// ```
        /// # use tokio::runtime::Runtime;
        /// # fn dox() {
        /// # let rt = Runtime::new().unwrap();
        /// # rt.spawn(async {
        /// use tokio::runtime::Handle;
        /// use tokio::time::{timeout, Duration};
        ///
        /// // 位于 async block 或函数内部。
        /// let handle = Handle::current();
        /// if let Ok(dump) = timeout(Duration::from_secs(2), handle.dump()).await {
        ///     for (i, task) in dump.tasks().iter().enumerate() {
        ///         let trace = task.trace();
        ///         println!("TASK {i}:");
        ///         println!("{trace}\n");
        ///     }
        /// }
        /// # });
        /// # }
        /// ```
        ///
        /// 这会生成非常详细的任务 trace，例如：
        ///
        /// ```plain
        /// TASK 0:
        /// ╼ dump::main::{{closure}}::a::{{closure}} at /tokio/examples/dump.rs:18:20
        /// └╼ dump::main::{{closure}}::b::{{closure}} at /tokio/examples/dump.rs:23:20
        ///    └╼ dump::main::{{closure}}::c::{{closure}} at /tokio/examples/dump.rs:28:24
        ///       └╼ tokio::sync::barrier::Barrier::wait::{{closure}} at /tokio/tokio/src/sync/barrier.rs:129:10
        ///          └╼ <tokio::util::trace::InstrumentedAsyncOp<F> as core::future::future::Future>::poll at /tokio/tokio/src/util/trace.rs:77:46
        ///             └╼ tokio::sync::barrier::Barrier::wait_internal::{{closure}} at /tokio/tokio/src/sync/barrier.rs:183:36
        ///                └╼ tokio::sync::watch::Receiver<T>::changed::{{closure}} at /tokio/tokio/src/sync/watch.rs:604:55
        ///                   └╼ tokio::sync::watch::changed_impl::{{closure}} at /tokio/tokio/src/sync/watch.rs:755:18
        ///                      └╼ <tokio::sync::notify::Notified as core::future::future::Future>::poll at /tokio/tokio/src/sync/notify.rs:1103:9
        ///                         └╼ tokio::sync::notify::Notified::poll_notified at /tokio/tokio/src/sync/notify.rs:996:32
        /// ```
        ///
        /// # 要求
        ///
        /// ## 必须提供调试信息
        ///
        /// 要生成任务 trace，应用**不能**使用 `split debuginfo` 编译。在 Linux 上，将
        /// `debuginfo` 包含在应用二进制文件中是默认且正确的行为。可以在 `Cargo.toml` 中添加
        /// 以下指令进一步确保这一点：
        ///
        /// ```toml
        /// [profile.*]
        /// split-debuginfo = "off"
        /// ```
        ///
        /// ## Unstable features
        ///
        /// 该功能是 **unstable** 的，需要同时设置 `--cfg tokio_unstable` 和 cargo feature
        /// `taskdump`。
        ///
        /// 可以在调用 `cargo` 前设置 `RUSTFLAGS` 环境变量，例如：
        /// ```bash
        /// RUSTFLAGS="--cfg tokio_unstable" cargo run --example dump
        /// ```
        ///
        /// 或者在 `.cargo/config.toml` 中[配置][cargo-config] `rustflags`：
        /// ```text
        /// [build]
        /// rustflags = ["--cfg", "tokio_unstable"]
        /// ```
        ///
        /// [cargo-config]:
        ///     https://doc.rust-lang.org/cargo/reference/config.html
        ///
        /// ## 平台要求
        ///
        /// Task dump 支持 Linux 上的 `aarch64`、`x86` 和 `x86_64`。
        ///
        /// ## Current-thread runtime 要求
        ///
        /// 在 `current_thread` runtime 上，只能从被 dump 的 runtime 上下文*内部*请求 task dump。
        /// 例如，不要在另一个 runtime 上 await `Handle::dump()`。
        ///
        /// # 限制
        ///
        /// ## 性能
        ///
        /// 虽然启用 `taskdump` feature 几乎不会带来额外 runtime 开销，但实际调用
        /// `Handle::dump` 的成本很高。runtime 必须同步并暂停 worker，然后以特殊 tracing
        /// 模式重新 poll 每个任务。应避免频繁请求 dump。
        ///
        /// ## 本地 executor
        ///
        /// 由本地 executor 管理的任务（例如 `FuturesUnordered` 和
        /// [`LocalSet`][crate::task::LocalSet]）可能不会出现在 task dump 中。
        ///
        /// ## worker 被阻塞时可能无法终止
        ///
        /// 如果另一个 runtime worker 被阻塞超过 250ms，`Handle::dump` 产生的 future 可能永远不会产生
        /// `Ready`。在 shutdown 期间请求 dump，或另一个 runtime worker 无限循环、同步死锁时，
        /// 可能发生这种情况。因此，task dump 通常应配合显式 [timeout][crate::time::timeout] 使用。
        pub async fn dump(&self) -> crate::runtime::Dump {
            match &self.inner {
                scheduler::Handle::CurrentThread(handle) => handle.dump(),
                #[cfg(all(feature = "rt-multi-thread", not(target_os = "wasi")))]
                scheduler::Handle::MultiThread(handle) => {
                    // 在独立线程中执行 trace，避免 trace 本身出现在 taskdump 中。
                    let handle = handle.clone();
                    spawn_thread(async {
                        let handle = handle;
                        handle.dump().await
                    }).await
                },
            }
        }

        /// 如果当前任务正在为 dump 执行 tracing，则返回 `true`；否则返回 false。
        /// 该函数公开仅用于集成测试，不要依赖它。
        #[doc(hidden)]
        pub fn is_tracing() -> bool {
            super::task::trace::Context::is_tracing()
        }
    }

    cfg_rt_multi_thread! {
        /// 生成一个新线程，并异步等待其结果。
        async fn spawn_thread<F>(f: F) -> <F as Future>::Output
        where
            F: Future + Send + 'static,
            <F as Future>::Output: Send + 'static
        {
            let (tx, rx) = crate::sync::oneshot::channel();
            crate::loom::thread::spawn(|| {
                let rt = crate::runtime::Builder::new_current_thread().build().unwrap();
                rt.block_on(async {
                    let _ = tx.send(f.await);
                });
            });
            rx.await.unwrap()
        }
    }
}

/// 没有启动 Runtime 时，`try_current` 返回的错误。
#[derive(Debug)]
pub struct TryCurrentError {
    kind: TryCurrentErrorKind,
}

impl TryCurrentError {
    pub(crate) fn new_no_context() -> Self {
        Self {
            kind: TryCurrentErrorKind::NoContext,
        }
    }

    pub(crate) fn new_thread_local_destroyed() -> Self {
        Self {
            kind: TryCurrentErrorKind::ThreadLocalDestroyed,
        }
    }

    /// 如果调用失败是因为 Tokio 上下文中当前没有 runtime，则返回 true。
    pub fn is_missing_context(&self) -> bool {
        matches!(self.kind, TryCurrentErrorKind::NoContext)
    }

    /// 如果调用失败是因为 Tokio 上下文 thread-local 已被销毁，则返回 true。
    /// 这通常只会发生在其他 thread-local 的析构函数中。
    pub fn is_thread_local_destroyed(&self) -> bool {
        matches!(self.kind, TryCurrentErrorKind::ThreadLocalDestroyed)
    }
}

enum TryCurrentErrorKind {
    NoContext,
    ThreadLocalDestroyed,
}

impl fmt::Debug for TryCurrentErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TryCurrentErrorKind::NoContext => f.write_str("NoContext"),
            TryCurrentErrorKind::ThreadLocalDestroyed => f.write_str("ThreadLocalDestroyed"),
        }
    }
}

impl fmt::Display for TryCurrentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use TryCurrentErrorKind as E;
        match self.kind {
            E::NoContext => f.write_str(CONTEXT_MISSING_ERROR),
            E::ThreadLocalDestroyed => f.write_str(THREAD_LOCAL_DESTROYED_ERROR),
        }
    }
}

impl error::Error for TryCurrentError {}
