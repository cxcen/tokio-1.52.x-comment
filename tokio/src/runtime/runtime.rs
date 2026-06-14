//! # Tokio 运行时对外总入口
//!
//! 这个文件把外部最常接触到的运行时能力收敛到一个类型里：
//!
//! - `Runtime` 本体：拥有调度器、驱动器句柄、阻塞线程池
//! - `RuntimeFlavor`：描述运行时是单线程还是多线程 flavor
//! - `Scheduler`：把统一的 Runtime API 分派到具体调度器实现
//! - `is_rt_shutdown_err`：识别“运行时已关闭”这一类 I/O 错误
//!
//! ## 关键调用链
//!
//! 1. `Runtime::new`
//!    - `Builder::new_multi_thread().enable_all().build()`
//! 2. `Runtime::spawn`
//!    - `Handle::spawn_named`
//!    - `scheduler::Handle` 根据 flavor 路由到具体调度器
//! 3. `Runtime::block_on`
//!    - `block_on_inner`
//!    - `enter()` 建立线程局部运行时上下文
//!    - `Scheduler::{CurrentThread, MultiThread}::block_on`
//! 4. `Runtime::drop / shutdown_timeout`
//!    - `scheduler shutdown`
//!    - `blocking pool shutdown`
//!
//! ## 所有权结构
//!
//! `Runtime` 自身拥有：
//!
//! - `scheduler`：真正执行任务的调度器
//! - `handle`：对外暴露的共享访问句柄
//! - `blocking_pool`：处理阻塞任务的线程池
//!
//! `Handle` 可以克隆、跨线程传递；`Runtime` 本体则负责最终 shutdown。

use super::BOX_FUTURE_THRESHOLD;
use crate::runtime::blocking::BlockingPool;
use crate::runtime::scheduler::CurrentThread;
use crate::runtime::{context, EnterGuard, Handle};
use crate::task::JoinHandle;
use crate::util::error::RUNTIME_SHUTTING_DOWN_ERROR;
use crate::util::trace::SpawnMeta;

use std::future::Future;
use std::io;
use std::mem;
use std::time::Duration;

cfg_rt_multi_thread! {
    use crate::runtime::Builder;
    use crate::runtime::scheduler::MultiThread;
}

/// Tokio 运行时本体。
///
/// `Runtime` 把运行异步程序所需的几类基础设施封装到一个对象里：
///
/// - **I/O 驱动器**：负责轮询 I/O 事件并唤醒相关任务
/// - **任务调度器**：负责接收、排队、执行 Future 任务
/// - **定时器驱动器**：负责 `sleep`、`interval`、`timeout` 这类时间相关能力
/// - **阻塞线程池**：负责执行不适合放在异步 worker 上运行的阻塞任务
///
/// 大多数用户不会直接手工构造 `Runtime`，而是使用 [`#[tokio::main]`][main]
/// 宏属性，让 Tokio 在入口函数外层自动创建运行时。只有在需要精细控制
/// worker 数量、I/O/time driver、钩子函数等配置时，才需要直接使用 [`new`]
/// 或 [`Builder`]。
///
/// 更多背景可参考 [模块级文档][mod]。
///
/// # 关闭语义
///
/// 关闭运行时有三种方式：
///
/// 1. 直接 drop `Runtime`
/// 2. 调用 [`shutdown_background`]
/// 3. 调用 [`shutdown_timeout`]
///
/// 这里需要区分两类任务：
///
/// - 通过 [`Runtime::spawn`] 派生的异步任务：
///   它们会持续运行到下一次让出执行权（yield）为止，然后在关闭过程中被丢弃。
///   这意味着它们**不保证**一定完整运行到结束；如果某个任务在完成前一直不让出，
///   它也**可能**恰好在关闭前执行完。
/// - 通过 [`Runtime::spawn_blocking`] 派生的阻塞任务：
///   它们会在阻塞线程池中继续运行，直到闭包自然返回。
///
/// 默认情况下，发起关闭的线程会阻塞等待所有工作停止；`Drop` 实现采用的就是
/// “无限等待”语义。因此如果某些阻塞任务长时间不返回，drop 运行时的线程也会一直等下去。
///
/// 如果不希望无限等待，可以改用 [`shutdown_background`] 或 [`shutdown_timeout`]。
/// 一旦超时，尚未结束的工作线程和任务会被“泄漏”出去，当前调用线程立刻解除阻塞；
/// 这些工作本身并不会被强制杀掉，而是继续执行，直到它们自己满足停止条件。
///
/// 一旦 `Runtime` 已经被销毁，所有绑定在它上的 I/O 资源都会失效；
/// 继续调用它们的方法通常会得到错误。
///
/// # 共享访问
///
/// 共享访问一个运行时主要有三种方式：
///
/// - 使用 <code>[Arc]\<Runtime></code>
/// - 使用 [`Handle`]
/// - 通过 `enter()` 进入运行时上下文
///
/// `Arc<Runtime>` 与 `Handle` 都可以跨线程克隆，并允许在其他线程或任务中：
///
/// - spawn 新任务
/// - 进入运行时上下文
/// - 访问部分运行时能力
///
/// 但二者有一个关键区别：
///
/// - `Arc<Runtime>` 会增加运行时对象本体的强引用计数，因此会阻止运行时被销毁
/// - [`Handle`] 只是共享访问入口，不拥有 `Runtime` 本体，不会阻止关闭
///
/// [`shutdown_background`] 和 [`shutdown_timeout`] 要求拿到 `Runtime` 的独占所有权。
/// 如果你手上持有的是 `Arc<Runtime>`，那通常意味着需要通过 [`Arc::try_unwrap`]
/// 把它还原成独占的 `Runtime`，前提是当前只剩最后一个强引用。
///
/// 运行时上下文由 [`Runtime::enter`] 或 [`Handle::enter`] 建立，
/// 底层依赖线程局部变量保存“当前线程所在的运行时”。
/// 一旦线程已经进入某个运行时上下文，诸如 [`tokio::spawn`] 之类依赖当前运行时
/// 的 API 就会自动绑定到该运行时上。
///
/// [timer]: crate::time
/// [mod]: index.html
/// [`new`]: method@Self::new
/// [`Builder`]: struct@Builder
/// [`Handle`]: struct@Handle
/// [main]: macro@crate::main
/// [`tokio::spawn`]: crate::spawn
/// [`Arc::try_unwrap`]: std::sync::Arc::try_unwrap
/// [Arc]: std::sync::Arc
/// [`shutdown_background`]: method@Runtime::shutdown_background
/// [`shutdown_timeout`]: method@Runtime::shutdown_timeout
#[derive(Debug)]
pub struct Runtime {
    /// ### 调度器本体：`Scheduler`
    ///
    /// 这是 `Runtime` 最核心的执行组件，负责：
    ///
    /// - 接收新任务
    /// - 驱动 `block_on`
    /// - 在 shutdown 时回收任务
    ///
    /// 类型层面用 `Scheduler` 枚举统一封装：
    ///
    /// - `CurrentThread(CurrentThread)`
    /// - `MultiThread(MultiThread)`
    ///
    /// 这样 `Runtime` 对外暴露的是统一接口，内部再按 flavor 分发。
    scheduler: Scheduler,

    /// ### 共享访问句柄：`Handle`
    ///
    /// 这是对外暴露能力最直接的入口。`Runtime` 上的大部分用户 API
    /// 最终都会转发到 `Handle`，例如：
    ///
    /// - `spawn`
    /// - `spawn_blocking`
    /// - `enter`
    /// - `metrics`
    ///
    /// `Handle` 内部还串着各类 driver handle，因此它不仅能调度任务，
    /// 也能让运行时上下文中的代码访问 I/O / time 资源。
    handle: Handle,

    /// ### 阻塞线程池控制句柄：`BlockingPool`
    ///
    /// 专门用于承接不能在异步 worker 上执行的同步/阻塞任务。
    ///
    /// 关键原因：
    ///
    /// - 异步 worker 线程要保持可调度，不应该长时间阻塞
    /// - 阻塞工作必须被隔离到独立线程池
    ///
    /// `Runtime` 在 shutdown 时要单独处理这个池子，因为它的生命周期
    /// 和异步调度器并不完全相同。
    blocking_pool: BlockingPool,
}

/// `Runtime` 的 flavor。
///
/// 这个枚举用于对外说明某个运行时当前采用的是哪一种调度模型，
/// 也是 [`Handle::runtime_flavor`](crate::runtime::Handle::runtime_flavor()) 的返回类型。
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RuntimeFlavor {
    /// 单线程 flavor。
    ///
    /// 所有异步任务都在当前线程上执行，不会额外创建 worker 线程。
    CurrentThread,
    /// 多线程 flavor。
    ///
    /// 任务可以在多个 worker 线程之间分布执行，并允许工作窃取。
    MultiThread,
}

/// 运行时内部使用的调度器枚举。
///
/// Tokio 在运行时层面对外暴露统一的 `Runtime` API，但底层实际可能绑定到：
///
/// - 当前线程调度器
/// - 多线程调度器
///
/// 因此这里用一个内部枚举把两种执行器包装起来，再在 `block_on`、`shutdown`
/// 等入口处做分派。
#[derive(Debug)]
pub(super) enum Scheduler {
    /// 当前线程调度器。
    ///
    /// 不创建 worker 线程，调用者线程自己驱动事件循环。
    CurrentThread(CurrentThread),

    /// 多线程调度器。
    ///
    /// 内部维护 worker 线程池和工作窃取队列。
    #[cfg(feature = "rt-multi-thread")]
    MultiThread(MultiThread),
}

impl Runtime {
    /// ## 用已构造好的各个子系统直接拼装 `Runtime`
    ///
    /// 这个函数主要给 Builder 路径使用。
    ///
    /// ### 参数
    ///
    /// - `scheduler`: 已初始化完成的调度器
    /// - `handle`: 指向该调度器/驱动器的共享句柄
    /// - `blocking_pool`: 已建立好的阻塞线程池控制柄
    ///
    /// ### 说明
    ///
    /// 这个函数只负责把已经创建好的子系统收口成最终对象，
    /// 不再进行额外初始化。
    pub(super) fn from_parts(
        scheduler: Scheduler,
        handle: Handle,
        blocking_pool: BlockingPool,
    ) -> Runtime {
        Runtime {
            scheduler,
            handle,
            blocking_pool,
        }
    }

    /// 用默认配置创建一个新的 `Runtime`。
    ///
    /// 这里默认得到的是：
    ///
    /// - 多线程调度器
    /// - 已启用的 I/O driver
    /// - 已启用的 time driver
    ///
    /// 大多数应用不需要手动调用这个函数，而会直接使用 [`#[tokio::main]`][main]。
    /// 当你需要更复杂的配置，比如：
    ///
    /// - 指定 worker 线程数
    /// - 关闭/开启 I/O 或时间驱动器
    /// - 设置线程名、线程栈大小
    /// - 安装 before/after hook
    ///
    /// 这时应改用 [runtime builder]。
    ///
    /// 更多背景可参考 [模块级文档][mod]。
    ///
    /// # 示例
    ///
    /// 使用默认配置创建一个运行时：
    ///
    /// ```
    /// use tokio::runtime::Runtime;
    ///
    /// let rt = Runtime::new()
    ///     .unwrap();
    ///
    /// // 使用这个运行时...
    /// ```
    ///
    /// [mod]: index.html
    /// [main]: ../attr.main.html
    /// [threaded scheduler]: index.html#threaded-scheduler
    /// [runtime builder]: crate::runtime::Builder
    #[cfg(feature = "rt-multi-thread")]
    #[cfg_attr(docsrs, doc(cfg(feature = "rt-multi-thread")))]
    pub fn new() -> std::io::Result<Runtime> {
        // 默认构造路径：
        // 1. 创建多线程 Builder
        // 2. 启用 I/O 与 time driver
        // 3. build 出最终 Runtime
        Builder::new_multi_thread().enable_all().build()
    }

    /// 返回运行时的共享句柄。
    ///
    /// 返回值是 `&Handle`，它可以继续被克隆，然后移动到其他线程中使用。
    /// 通过这个句柄，调用方可以：
    ///
    /// - 在该运行时上 spawn 新任务
    /// - 进入该运行时上下文
    /// - 读取运行时的部分元信息
    ///
    /// 需要注意，对 `current_thread` 运行时的 `Handle` 调用 [`Handle::block_on`]
    /// 容易踩语义坑，具体原因见 [`Handle::block_on`] 自身文档。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::runtime::Runtime;
    ///
    /// let rt = Runtime::new()
    ///     .unwrap();
    ///
    /// let handle = rt.handle();
    ///
    /// // 使用 handle...
    /// # }
    /// ```
    pub fn handle(&self) -> &Handle {
        // 返回共享借用，不转移 Runtime 的所有权。
        // 调用方拿到 Handle 后可以 clone 出更多句柄，但不会延长 Runtime 本体的生命周期控制权。
        &self.handle
    }

    /// 把一个 Future 提交到 Tokio 运行时执行。
    ///
    /// 这个方法会把传入的 Future 交给运行时执行器，通常也就是线程池调度器；
    /// 后续由调度器负责反复 poll 它，直到任务完成。
    ///
    /// 只要运行时处于[正在运行][running-runtime]状态，调用 `spawn` 之后，
    /// 这个 Future 就会立刻在后台开始参与调度，即使调用方从未 `.await`
    /// 返回的 `JoinHandle` 也是一样。
    ///
    /// 更多背景可参考 [模块级文档][mod]。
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
    /// // 创建运行时
    /// let rt = Runtime::new().unwrap();
    ///
    /// // 把一个 Future 提交到运行时
    /// rt.spawn(async {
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
        // `fut_size: usize`
        // - 表示 Future 类型 `F` 的静态大小
        // - 用于决定任务对象是“直接内联持有 Future”还是“先 box 再持有”
        let fut_size = mem::size_of::<F>();
        if fut_size > BOX_FUTURE_THRESHOLD {
            // 主流程：
            // 1. 先把大 Future pin 到堆上
            // 2. 构造 SpawnMeta，记录任务大小
            // 3. 交给 Handle，再由 Handle 路由到具体调度器
            //
            // 这样做的目的，是避免任务对象过大，降低队列搬运和缓存压力。
            self.handle
                .spawn_named(Box::pin(future), SpawnMeta::new_unnamed(fut_size))
        } else {
            // 小 Future 直接内联进入任务对象，省掉一次堆分配。
            self.handle
                .spawn_named(future, SpawnMeta::new_unnamed(fut_size))
        }
    }

    /// 在专门用于阻塞操作的执行器上运行一个闭包。
    ///
    /// 与 `spawn` 不同，这里提交的是同步闭包 `FnOnce() -> R`，
    /// 它不会进入异步任务调度器，而是被转交给阻塞线程池执行。
    ///
    /// 适用场景通常是：
    ///
    /// - CPU 密集但暂时没有异步化的计算
    /// - 会长时间阻塞线程的同步 I/O
    /// - 必须调用的遗留同步库
    ///
    /// # 示例
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::runtime::Runtime;
    ///
    /// # fn dox() {
    /// // 创建运行时
    /// let rt = Runtime::new().unwrap();
    ///
    /// // 把一个阻塞闭包提交到运行时
    /// rt.spawn_blocking(|| {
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
        // 主流程：
        // 1. 把闭包 `func: F` 交给 Handle
        // 2. Handle 再转交给 blocking pool
        // 3. 返回 `JoinHandle<R>` 供调用方等待结果
        //
        // 这里的关键不是“如何 poll”，而是“不要阻塞异步 worker”。
        self.handle.spawn_blocking(func)
    }

    /// 在 Tokio 运行时上阻塞执行一个 Future，直到它完成。
    ///
    /// 这是 `Runtime` 最典型的入口函数：调用者线程会同步阻塞，直到传入的根 Future
    /// 返回 `Ready`，并最终得到它的输出值。根 Future 内部再派生出来的任务、定时器、
    /// I/O 资源，都会绑定到当前运行时执行。
    ///
    /// # 关于“根 Future 不是 worker 任务”
    ///
    /// 这个方法接收的 Future 并不是作为普通 worker 任务塞进队列里的。
    /// 它更像“当前线程亲自等待的根入口”。通常期望是：
    ///
    /// - 根 Future 负责组织流程
    /// - 真正需要高并发调度的工作，由根 Future 再去 `spawn`
    ///
    /// 因此，如果在这个根 Future 里直接串行 `.await` 大量子 Future，
    /// 性能未必和那些被单独 `spawn` 到 worker 上的任务一样好。
    ///
    /// # 多线程调度器下的语义
    ///
    /// 在多线程调度器下，`block_on` 允许当前线程进入整个运行时的 I/O 与 timer
    /// 上下文中执行根 Future；与此同时，真正被 `spawn` 出去的任务仍可能在其他
    /// worker 线程上并发运行。
    ///
    /// 当 `block_on` 返回后，那些已经 `spawn` 出去的任务仍可继续运行，
    /// 因为多线程运行时本身还在。
    ///
    /// # 单线程调度器下的语义
    ///
    /// 在 `current_thread` 调度器下，`block_on` 可以被多个线程并发调用，
    /// 但第一个进入的调用方会拿到 I/O 与 timer driver 的所有权。
    /// 其他线程即使也调用了 `block_on`，也只能“挂靠”在当前拥有 driver 的线程上。
    ///
    /// 当第一个 `block_on` 返回后，driver 所有权会被释放；
    /// 之后其他线程才有机会“接管” driver，继续驱动自己的 Future。
    ///
    /// 同时，在单线程模式下，已经 `spawn` 的任务会在 `block_on` 返回时暂停；
    /// 下一次再调用 `block_on`，这些任务才会继续向前执行。
    ///
    /// # Panic 条件
    ///
    /// 以下情况会 panic：
    ///
    /// - 传入的 Future 自身发生 panic
    /// - 在异步执行上下文内部再次调用 `block_on`
    ///
    /// # 示例
    ///
    /// ```no_run
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::runtime::Runtime;
    ///
    /// // 创建运行时
    /// let rt  = Runtime::new().unwrap();
    ///
    /// // 在当前线程阻塞执行该 Future，直到完成
    /// rt.block_on(async {
    ///     println!("hello");
    /// });
    /// # }
    /// ```
    ///
    /// [handle]: fn@Handle::block_on
    #[track_caller]
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        // `fut_size: usize`
        // - 根 Future `F` 的静态大小
        // - 复用与 `spawn` 相同的“大对象装箱”策略
        let fut_size = mem::size_of::<F>();
        if fut_size > BOX_FUTURE_THRESHOLD {
            self.block_on_inner(Box::pin(future), SpawnMeta::new_unnamed(fut_size))
        } else {
            self.block_on_inner(future, SpawnMeta::new_unnamed(fut_size))
        }
    }

    /// ## `Runtime::block_on` 的内部实现
    ///
    /// 这个函数才是真正把“根 Future”挂进运行时上下文的地方。
    ///
    /// ### 参数
    ///
    /// - `future: F`
    ///   - 调用者传入、需要在当前线程上阻塞等待完成的根 Future
    /// - `_meta: SpawnMeta<'_>` 元信息
    ///   - tracing / task 元信息
    ///   - 常规构建下可能只是占位，但在观测功能开启时会参与埋点
    ///
    /// ### 主流程
    ///
    /// 1. 按 feature 需要给根 Future 包上一层 trace/tracing 包装
    /// 2. 调用 `enter()`，把当前线程标记为“正在进入该 Runtime”
    /// 3. 根据 `self.scheduler` 的具体 flavor 分派到对应调度器
    /// 4. 等待调度器把根 Future 驱动到 `Ready`
    ///
    /// ### 返回值
    ///
    /// 返回根 Future 的输出 `F::Output`。
    #[track_caller]
    fn block_on_inner<F: Future>(&self, future: F, _meta: SpawnMeta<'_>) -> F::Output {
        // 步骤 1：
        // 若启用了 taskdump，就把根 Future 变成一棵 trace 树的根节点。
        #[cfg(all(
            tokio_unstable,
            feature = "taskdump",
            feature = "rt",
            target_os = "linux",
            any(target_arch = "aarch64", target_arch = "x86", target_arch = "x86_64")
        ))]
        let future = super::task::trace::Trace::root(future);

        // 步骤 2：
        // 若启用了 tracing，就再包一层带任务元数据的 Future。
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let future = crate::util::trace::task(
            future,
            "block_on",
            _meta,
            crate::runtime::task::Id::next().as_u64(),
        );

        // 步骤 3：
        // 建立线程局部运行时上下文。没有这一步的话，当前线程里后续调用的：
        // - `tokio::spawn`
        // - `Handle::current`
        // - `Sleep` / `TcpStream` 等依赖上下文的类型构造
        // 都无法知道自己属于哪个 Runtime。
        let _enter = self.enter();

        // 步骤 4：
        // 按调度器 flavor 进入不同实现。
        //
        // - `CurrentThread`
        //   当前线程直接承担事件循环与任务驱动职责
        // - `MultiThread`
        //   当前线程只是 block_on 入口，但底层任务可能在 worker 池中并发执行
        match &self.scheduler {
            Scheduler::CurrentThread(exec) => exec.block_on(&self.handle.inner, future),
            #[cfg(feature = "rt-multi-thread")]
            Scheduler::MultiThread(exec) => exec.block_on(&self.handle.inner, future),
        }
    }

    /// 进入运行时上下文。
    ///
    /// 某些类型在创建时要求“当前线程必须已经绑定到一个运行时”，例如：
    ///
    /// - [`Sleep`]
    /// - [`TcpStream`]
    ///
    /// 此外，像 [`tokio::spawn`] 这类依赖“当前运行时”的 API，
    /// 也要求当前线程处在某个运行时上下文中。
    ///
    /// `enter()` 的作用就是在当前线程的线程局部存储里登记这个运行时，
    /// 并返回一个 `EnterGuard`；当守卫被 drop 时，会自动恢复进入前的上下文。
    ///
    /// [`Sleep`]: struct@crate::time::Sleep
    /// [`TcpStream`]: struct@crate::net::TcpStream
    /// [`tokio::spawn`]: fn@crate::spawn
    ///
    /// # 示例
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::runtime::Runtime;
    /// use tokio::task::JoinHandle;
    ///
    /// fn function_that_spawns(msg: String) -> JoinHandle<()> {
    ///     // 如果下面不先 `rt.enter()`，这里会 panic。
    ///     tokio::spawn(async move {
    ///         println!("{}", msg);
    ///     })
    /// }
    ///
    /// fn main() {
    ///     let rt = Runtime::new().unwrap();
    ///
    ///     let s = "Hello World!".to_string();
    ///
    ///     // 进入上下文后，这里的 `tokio::spawn` 才会绑定到当前执行器。
    ///     let _guard = rt.enter();
    ///     let handle = function_that_spawns(s);
    ///
    ///     // 等待任务完成，避免主流程提前结束。
    ///     rt.block_on(handle).unwrap();
    /// }
    /// # }
    /// ```
    pub fn enter(&self) -> EnterGuard<'_> {
        // `EnterGuard<'_>` 是一个 RAII 守卫：
        // - 创建时写入线程局部 current runtime
        // - drop 时恢复进入前的上下文
        self.handle.enter()
    }

    /// 关闭运行时，并且最多等待 `duration` 这么久，让所有已派生工作停下来。
    ///
    /// 这是一个“有上限等待”的关闭接口。
    ///
    /// - 调度器会先收到 shutdown 信号
    /// - 阻塞线程池随后进入等待关闭流程
    /// - 如果等待超时，尚未结束的阻塞任务及其线程会被泄漏
    ///
    /// 更完整的语义见 [`Runtime`] 类型级文档里的 shutdown 说明。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::runtime::Runtime;
    /// use tokio::task;
    ///
    /// use std::thread;
    /// use std::time::Duration;
    ///
    /// fn main() {
    ///    let runtime = Runtime::new().unwrap();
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
        // `duration: Duration`
        // - 控制阻塞线程池最多等待多久
        // - 只影响“等待时长”，不改变调度器先停、阻塞池后停的顺序

        // 步骤 1：
        // 先通知调度器停止，唤醒 worker，使其跳出主循环并进入 shutdown。
        self.handle.inner.shutdown();

        // 步骤 2：
        // 再处理阻塞线程池。
        //
        // - `Some(duration)` 表示最多等待这么久
        // - 如果超时仍未结束，相关线程/任务会继续运行并被泄漏
        // - 这是用“资源不完全回收”换“当前线程不被无限阻塞”
        self.blocking_pool.shutdown(Some(duration));
    }

    /// 在不等待已派生工作停止的前提下关闭运行时。
    ///
    /// 这个方法主要用于“你正处在另一个运行时里，却要把当前运行时丢掉”的场景。
    /// 正常直接 drop 一个运行时，可能会因为等待阻塞线程池里的任务而长时间卡住，
    /// 而异步上下文中通常不允许你这样无限阻塞自己。
    ///
    /// `shutdown_background()` 的策略是：
    ///
    /// - 发出关闭信号
    /// - 不等待阻塞任务真正结束
    /// - 让当前调用线程立即返回
    ///
    /// 代价是：那些还在跑的阻塞任务与线程可能继续存活一段时间，因此存在资源泄漏风险。
    ///
    /// 更完整的关闭语义见 [`Runtime`] 类型级文档。
    ///
    /// 这个函数等价于 `shutdown_timeout(Duration::from_nanos(0))`。
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::runtime::Runtime;
    ///
    /// fn main() {
    ///    let runtime = Runtime::new().unwrap();
    ///
    ///    runtime.block_on(async move {
    ///        let inner_runtime = Runtime::new().unwrap();
    ///        // ...
    ///        inner_runtime.shutdown_background();
    ///    });
    /// }
    /// # }
    /// ```
    pub fn shutdown_background(self) {
        // 等价于“最多等 0 时间”：
        // 让当前线程立刻返回，不等待阻塞线程池里的任务结束。
        self.shutdown_timeout(Duration::from_nanos(0));
    }

    /// 返回一个可用于查看运行时表现信息的视图。
    ///
    /// 这个视图通常暴露调度、任务、驱动器等方面的统计指标。
    pub fn metrics(&self) -> crate::runtime::RuntimeMetrics {
        // 指标数据本身存放在共享状态中，所以从 `Handle` 读取最自然：
        // 不需要 Runtime 本体独占，也不需要额外同步包装。
        self.handle.metrics()
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        match &mut self.scheduler {
            Scheduler::CurrentThread(current_thread) => {
                // 单线程版本里，任务收尾发生在当前线程。
                // 因此要先把当前线程重新放回运行时上下文，再执行 shutdown，
                // 否则任务析构期间若读取当前 runtime，会观察不到上下文。
                let _guard = context::try_set_current(&self.handle.inner);
                current_thread.shutdown(&self.handle.inner);
            }
            #[cfg(feature = "rt-multi-thread")]
            Scheduler::MultiThread(multi_thread) => {
                // 多线程版本里，任务大多由 worker 线程自己完成回收。
                // worker 原本就在运行时上下文中，所以这里不需要额外 enter。
                multi_thread.shutdown(&self.handle.inner);
            }
        }
    }
}

impl std::panic::UnwindSafe for Runtime {}

impl std::panic::RefUnwindSafe for Runtime {}

/// ## 检查某个 `Display` 输出是否与目标字符串完全相等
///
/// 这里不分配中间 `String`，而是实现一个临时 `fmt::Write`，
/// 在格式化过程中逐段消费 `s`，用于低开销比较错误消息文本。
fn display_eq(d: impl std::fmt::Display, s: &str) -> bool {
    use std::fmt::Write;

    /// 逐段比较格式化输出与目标字符串的辅助写入器。
    struct FormatEq<'r> {
        /// `remainder: &'r str` 剩余部分
        ///
        /// 表示目标字符串里“还没有匹配掉”的剩余后缀。
        remainder: &'r str,
        /// `unequal: bool`
        ///
        /// 一旦发现任意一个片段不匹配，就标记为 `true`。
        unequal: bool,
    }

    impl<'r> Write for FormatEq<'r> {
        fn write_str(&mut self, s: &str) -> std::fmt::Result {
            if !self.unequal {
                if let Some(new_remainder) = self.remainder.strip_prefix(s) {
                    // 当前片段匹配成功，继续消费后缀。
                    self.remainder = new_remainder;
                } else {
                    // 任意一个片段不匹配，整次比较直接判失败。
                    self.unequal = true;
                }
            }
            Ok(())
        }
    }

    let mut fmt_eq = FormatEq {
        remainder: s,
        unequal: false,
    };
    // 把 `d` 格式化写入我们自定义的 writer。
    let _ = write!(fmt_eq, "{d}");
    // 只有“所有片段都匹配”且“目标串被完全消费”时才算相等。
    fmt_eq.remainder.is_empty() && !fmt_eq.unequal
}

/// 判断某个 `io::Error` 是否是 Tokio 在运行时关闭过程中产生的错误。
///
/// 典型场景是：某个 I/O 资源原本绑定在某个运行时上，运行时被关闭后，
/// 继续对该资源执行操作会返回一个错误；这个辅助函数用于识别它是否属于
/// “运行时已关闭”这一类特定错误。
///
/// # 示例
///
/// ```
/// # #[cfg(not(target_family = "wasm"))]
/// # {
/// use tokio::runtime::Runtime;
/// use tokio::net::TcpListener;
///
/// fn main() {
///     let rt1 = Runtime::new().unwrap();
///     let rt2 = Runtime::new().unwrap();
///
///     let listener = rt1.block_on(async {
///         TcpListener::bind("127.0.0.1:0").await.unwrap()
///     });
///
///     drop(rt1);
///
///     rt2.block_on(async {
///         let res = listener.accept().await;
///         assert!(res.is_err());
///         assert!(tokio::runtime::is_rt_shutdown_err(res.as_ref().unwrap_err()));
///     });
/// }
/// # }
/// ```
pub fn is_rt_shutdown_err(err: &io::Error) -> bool {
    if let Some(inner) = err.get_ref() {
        // `inner`
        // - 类型上是 `&dyn Error`
        // - 表示 `io::Error` 内部包裹的真实错误对象
        //
        // 识别条件：
        // 1. `kind = Other`
        // 2. 内层错误没有继续包装 `source`
        // 3. `Display` 文本等于 Tokio 预定义的 shutdown 常量
        //
        // 这里不用 `to_string()`，而是通过 `display_eq` 做零分配比较。
        err.kind() == io::ErrorKind::Other
            && inner.source().is_none()
            && display_eq(inner, RUNTIME_SHUTTING_DOWN_ERROR)
    } else {
        false
    }
}
