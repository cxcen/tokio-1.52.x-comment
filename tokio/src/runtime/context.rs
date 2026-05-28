// 运行时线程上下文（Thread-Local Context）
//
// 每个线程通过线程局部变量 CONTEXT 存储与当前运行时相关的状态。
// 这是 Tokio 运行时与线程交互的核心机制。它不持有运行时本身的所有权，
// 只记录“这个线程此刻被哪个运行时/调度器借用”的短期上下文：
//
//   - current：当前可见的调度器 Handle（用于 spawn、访问驱动器等）
//   - scheduler：正在 poll 任务的 worker 内部上下文（Core、defer 队列等）
//   - current_task_id：当前正在执行的任务 ID（用于 tokio::task::id()）
//   - runtime：当前线程是否在运行时上下文中（EnterRuntime 状态）
//   - budget：协作式调度的剩余 budget（coop 机制）
//   - rng：线程局部随机数生成器
//
// `current` 与 `runtime` 是两个相关但不等价的概念：线程可以通过
// `Handle::enter` 只设置 current Handle，也可以在 `Runtime::block_on`
// 中同时标记 runtime entered。某些路径还会在运行时内部临时切换 current
// Handle，因此判断“是否正在驱动运行时”必须看 `runtime` 字段。
//
// # 关键函数
//
//   with_current(f)：获取当前调度器 Handle 并调用 f
//     → 用于 tokio::spawn、tokio::task::id() 等 API
//
//   with_scheduler(f)：获取调度器内部上下文并调用 f
//     → 用于 yield_now、defer 等需要访问 worker Core 的操作
//
//   defer(waker)：将 Waker 加入延迟队列（yield_now 使用）
//     → 若不在运行时上下文中，直接调用 wake_by_ref

use crate::loom::thread::AccessError;
use crate::task::coop;

use std::cell::Cell;

#[cfg(any(feature = "rt", feature = "macros"))]
use crate::util::rand::FastRand;

cfg_rt! {
    mod blocking;
    pub(crate) use blocking::{disallow_block_in_place, try_enter_blocking_region, BlockingRegionGuard};

    mod current;
    pub(crate) use current::{with_current, try_set_current, SetCurrentGuard};

    mod runtime;
    pub(crate) use runtime::{EnterRuntime, enter_runtime};

    mod scoped;
    use scoped::Scoped;

    use crate::runtime::{scheduler, task::Id};

    use std::task::Waker;

    cfg_taskdump! {
        use crate::runtime::task::trace;
    }
}

cfg_rt_multi_thread! {
    mod runtime_mt;
    pub(crate) use runtime_mt::{current_enter_context, exit_runtime};
}

/// 线程局部上下文（每个线程一份，存储运行时相关状态）
struct Context {
    /// 当前线程的唯一 ID（懒初始化，首次访问时分配）
    #[cfg(feature = "rt")]
    thread_id: Cell<Option<ThreadId>>,

    /// 当前可见的调度器 Handle（通过 enter_runtime 或 Handle::enter 设置）。
    ///
    /// 用于 tokio::spawn、访问 I/O 驱动器等需要调度器的操作。
    /// 支持嵌套（depth 计数器追踪嵌套层数），drop 时按栈顺序恢复上一个 Handle。
    #[cfg(feature = "rt")]
    current: current::HandleCell,

    /// 调度器内部上下文（worker 线程的 Core、defer 队列等）。
    ///
    /// 仅在 worker 线程执行任务期间有效，通过 Scoped 保存借用指针而不是拥有
    /// scheduler::Context。任务 poll 结束后会恢复为之前的指针或空指针。
    #[cfg(feature = "rt")]
    scheduler: Scoped<scheduler::Context>,

    /// 当前正在执行的任务 ID（用于 tokio::task::id() API）。
    ///
    /// 在 Core::poll 中通过 TaskIdGuard 设置和恢复（支持嵌套任务）。
    #[cfg(feature = "rt")]
    current_task_id: Cell<Option<Id>>,

    /// 当前线程是否在运行时上下文中（EnterRuntime 状态）。
    ///
    /// 注意：即使设置了 "entered"，current 中的 Handle 也可能不是当前执行的运行时，
    /// 因为可以在运行时内部设置其他运行时 Handle 为 current。
    /// 这个字段主要用于阻止嵌套 block_on，并携带 block_in_place 是否允许的策略位。
    #[cfg(feature = "rt")]
    runtime: Cell<EnterRuntime>,

    /// 线程局部随机数生成器（用于 tokio::select! 的随机分支选择等）。
    ///
    /// 进入运行时时会替换为由运行时种子派生的新状态，退出时恢复旧种子。
    #[cfg(any(feature = "rt", feature = "macros"))]
    rng: Cell<Option<FastRand>>,

    /// 协作式调度的剩余 budget（coop 机制）。
    ///
    /// 每次 poll 任务时设置初始 budget，每次 await 点消耗一个单位。
    /// budget 耗尽时，任务应主动让出 CPU（返回 Pending）。
    /// 初始值为 unconstrained（无限制），在 coop::budget 调用时设置有限值。
    budget: Cell<coop::Budget>,

    /// 任务追踪上下文（仅在 taskdump 功能启用时有效）
    #[cfg(all(
        tokio_unstable,
        feature = "taskdump",
        feature = "rt",
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86", target_arch = "x86_64")
    ))]
    trace: trace::Context,
}

// 线程局部 CONTEXT 实例（每个线程一份，const 初始化）。
tokio_thread_local! {
    static CONTEXT: Context = const {
        Context {
            #[cfg(feature = "rt")]
            thread_id: Cell::new(None),

            // 当前调度器 Handle（spawn、访问驱动器等使用）
            #[cfg(feature = "rt")]
            current: current::HandleCell::new(),

            // 调度器内部上下文（worker Core、defer 队列等）
            #[cfg(feature = "rt")]
            scheduler: Scoped::new(),

            #[cfg(feature = "rt")]
            current_task_id: Cell::new(None),

            // 当前线程是否在运行时上下文中
            #[cfg(feature = "rt")]
            runtime: Cell::new(EnterRuntime::NotEntered),

            #[cfg(any(feature = "rt", feature = "macros"))]
            rng: Cell::new(None),

            // 初始 budget 为无限制（在 coop::budget 调用时设置有限值）
            budget: Cell::new(coop::Budget::unconstrained()),

            #[cfg(all(
                tokio_unstable,
                feature = "taskdump",
                feature = "rt",
                target_os = "linux",
                any(
                    target_arch = "aarch64",
                    target_arch = "x86",
                    target_arch = "x86_64"
                )
            ))]
            trace: trace::Context::new(),
        }
    }
}

/// 获取线程局部随机数（用于 tokio::select! 等）。
///
/// FastRand 按需创建并放回 TLS；这样 `macros` 特性单独启用时也不需要运行时存在。
#[cfg(any(feature = "macros", all(feature = "sync", feature = "rt")))]
pub(crate) fn thread_rng_n(n: u32) -> u32 {
    CONTEXT.with(|ctx| {
        // FastRand 不是 Copy，取出后原地推进状态，再写回线程局部槽位。
        let mut rng = ctx.rng.get().unwrap_or_else(FastRand::new);
        let ret = rng.fastrand_n(n);
        ctx.rng.set(Some(rng));
        ret
    })
}

/// 访问当前线程的 coop budget（用于 coop::poll_proceed 等）。
///
/// 这里返回 AccessError，而不是静默兜底，因为 coop 调用点需要区分 TLS 已销毁的情况。
pub(crate) fn budget<R>(f: impl FnOnce(&Cell<coop::Budget>) -> R) -> Result<R, AccessError> {
    CONTEXT.try_with(|ctx| f(&ctx.budget))
}

cfg_rt! {
    use crate::runtime::ThreadId;

    /// 获取当前线程 ID（懒初始化，首次调用时分配）
    pub(crate) fn thread_id() -> Result<ThreadId, AccessError> {
        CONTEXT.try_with(|ctx| {
            match ctx.thread_id.get() {
                Some(id) => id,
                None => {
                    // ThreadId 是 Tokio 内部的轻量 ID，不等同于 std::thread::ThreadId。
                    // 只有真正被运行时逻辑读取时才分配，避免每个 TLS 初始化都递增全局计数。
                    let id = ThreadId::next();
                    ctx.thread_id.set(Some(id));
                    id
                }
            }
        })
    }

    /// 设置当前正在执行的任务 ID，返回之前的 ID（用于 TaskIdGuard）
    pub(crate) fn set_current_task_id(id: Option<Id>) -> Option<Id> {
        CONTEXT.try_with(|ctx| ctx.current_task_id.replace(id)).unwrap_or(None)
    }

    /// 获取当前正在执行的任务 ID（用于 tokio::task::id() API）
    pub(crate) fn current_task_id() -> Option<Id> {
        CONTEXT.try_with(|ctx| ctx.current_task_id.get()).unwrap_or(None)
    }

    /// 获取当前 worker 的索引（仅多线程调度器，用于指标）
    #[cfg(tokio_unstable)]
    pub(crate) fn worker_index() -> Option<usize> {
        with_scheduler(|ctx| ctx.and_then(|c| c.worker_index()))
    }

    /// 将 Waker 加入延迟队列（yield_now 使用）。
    ///
    /// 若不在运行时上下文中（scheduler 为 None），直接调用 wake_by_ref 立即唤醒。
    /// 这处理了 block_in_place 期间 core 被转移的情况。
    #[track_caller]
    pub(crate) fn defer(waker: &Waker) {
        with_scheduler(|maybe_scheduler| {
            if let Some(scheduler) = maybe_scheduler {
                scheduler.defer(waker);
            } else {
                // 没有 worker 上下文时不能写入本地 defer 队列。
                // 直接唤醒能保证 yield_now 等路径不会因为缺少 scheduler::Context 而丢失通知。
                waker.wake_by_ref();
            }
        });
    }

    /// 设置调度器内部上下文（在 worker 线程执行任务期间调用）
    pub(super) fn set_scheduler<R>(v: &scheduler::Context, f: impl FnOnce() -> R) -> R {
        CONTEXT.with(|c| c.scheduler.set(v, f))
    }

    /// 访问调度器内部上下文（需要在运行时上下文中）。
    ///
    /// 若当前线程不在运行时上下文中（runtime != Entered），传入 None。
    #[track_caller]
    pub(super) fn with_scheduler<R>(f: impl FnOnce(Option<&scheduler::Context>) -> R) -> R {
        // f 是 FnOnce；放进 Option 后，TLS 正常路径和 TLS 已销毁兜底路径可以共享同一个闭包。
        let mut f = Some(f);
        CONTEXT.try_with(|c| {
            let f = f.take().unwrap();
            if matches!(c.runtime.get(), EnterRuntime::Entered { .. }) {
                // 只有线程确实处于运行时 entered 状态时，Scoped 中的 scheduler 指针才有意义。
                c.scheduler.with(f)
            } else {
                f(None)
            }
        })
            .unwrap_or_else(|_| (f.take().unwrap())(None))
    }

    cfg_taskdump! {
        /// 访问任务追踪上下文（用于 taskdump 功能）
        ///
        /// # Safety
        ///
        /// 调用者必须确保追踪帧始终构成有效的链表。
        pub(crate) unsafe fn with_trace<R>(f: impl FnOnce(&trace::Context) -> R) -> Option<R> {
            CONTEXT.try_with(|c| f(&c.trace)).ok()
        }
    }
}
