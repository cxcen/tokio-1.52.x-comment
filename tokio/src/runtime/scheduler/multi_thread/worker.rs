//! 多线程调度器的 Worker（工作线程）实现
//!
//! # 架构概述
//!
//! 调度器初始化时创建固定数量的 worker。每个 worker 由一个线程驱动。
//! 每个 worker 拥有一个 "core"，包含本地运行队列和其他状态。
//!
//! 当调用 `block_in_place` 时，worker 的 "core" 被移交给新线程，
//! 使调度器在原始线程阻塞期间仍能继续运行。
//!
//! # 核心数据结构关系
//!
//! ```text
//! Worker (Arc, 每线程一个)
//!   ├── handle: Arc<Handle>  ← 所有 worker 共享
//!   ├── index: usize         ← 该 worker 在 remotes 数组中的索引
//!   └── core: AtomicCell<Core>  ← 可在线程间转移（block_in_place）
//!
//! Handle (Arc, 全局唯一)
//!   └── shared: Shared
//!         ├── remotes: [Remote]  ← 每个 worker 一个，含 steal 句柄和 unpark 句柄
//!         ├── inject: inject::Shared  ← 全局注入队列（跨线程提交任务）
//!         ├── idle: Idle         ← 空闲 worker 协调器
//!         ├── owned: OwnedTasks  ← 所有活跃任务的所有权列表
//!         └── synced: Mutex<Synced>  ← 需要互斥保护的状态
//!
//! Core (每 worker 一个，可转移)
//!   ├── lifo_slot: Option<Notified>  ← LIFO 优化槽（最近调度的任务优先执行）
//!   ├── run_queue: queue::Local      ← 本地工作窃取队列
//!   ├── tick: u32                    ← 用于定期检查全局队列
//!   └── park: Option<Parker>         ← 线程休眠/唤醒机制
//! ```
//!
//! # 任务调度流程
//!
//! 1. 本地调度（schedule_local）：
//!    - 若 LIFO 启用且非 yield：任务放入 lifo_slot（最高优先级）
//!    - 否则：任务放入本地运行队列尾部
//!    - 若队列满：溢出到全局注入队列
//!
//! 2. 远程调度（push_remote_task）：
//!    - 任务放入全局注入队列
//!    - 唤醒一个休眠的 worker
//!
//! 3. Worker 主循环（Context::run）：
//!    - 优先从 lifo_slot 取任务
//!    - 其次从本地队列取任务
//!    - 定期从全局注入队列批量取任务
//!    - 无任务时尝试从其他 worker 窃取
//!    - 仍无任务则休眠（park）
//!
//! # 关闭流程
//!
//! 1. 调用 Shared::close：关闭注入队列和 OwnedTasks，唤醒所有 worker 线程
//! 2. 每个 worker 在 Core::maintenance 中检测到注入队列已关闭，设置 is_shutdown=true
//! 3. 各 worker 并行调用 pre_shutdown：从 OwnedTasks 中取出并取消所有任务
//! 4. 各 worker 调用 shutdown_core，最后一个 worker 执行最终清理
//! 5. 清空各 core 的本地队列，再清空全局注入队列
//!
//! ## 关闭期间的 spawn
//!
//! 关闭期间 spawn 有两种情况：
//!   - spawner 看到 OwnedTasks 开放但注入队列已关闭：任务在步骤 3 中被清理
//!   - spawner 看到 OwnedTasks 已关闭：任务立即被取消
//!
//! 正确性要求注入队列和 OwnedTasks 都有关闭位：
//!   - 只有注入队列有关闭位：任务可能在运行时关闭后仍被绑定到 OwnedTasks
//!   - 只有 OwnedTasks 有关闭位：通知可能在步骤 6 后被推入注入队列，造成内存泄漏

use crate::loom::sync::{Arc, Mutex};
use crate::runtime;
use crate::runtime::scheduler::multi_thread::{
    idle, park, queue, Counters, Handle, Idle, Overflow, Parker, Stats, TraceStatus, Unparker,
};
use crate::runtime::scheduler::{inject, Defer, Lock};
use crate::runtime::task::OwnedTasks;
use crate::runtime::{
    blocking, driver, scheduler, task, Config, SchedulerMetrics, TimerFlavor, WorkerMetrics,
};
use crate::runtime::{context, TaskHooks};
use crate::task::coop;
use crate::util::atomic_cell::AtomicCell;
use crate::util::rand::{FastRand, RngSeedGenerator};

use std::cell::RefCell;
use std::task::Waker;
use std::thread;
use std::time::Duration;

mod metrics;

cfg_taskdump! {
    mod taskdump;
}

cfg_not_taskdump! {
    mod taskdump_mock;
}

#[cfg(all(tokio_unstable, feature = "time"))]
use crate::loom::sync::atomic::AtomicBool;

#[cfg(all(tokio_unstable, feature = "time"))]
use crate::runtime::time_alt;

#[cfg(all(tokio_unstable, feature = "time"))]
use crate::runtime::scheduler::util;

/// 调度器工作线程
///
/// 每个 worker 由一个 OS 线程驱动。worker 持有调度器句柄的引用和自己的 core。
/// core 可以通过 AtomicCell 在线程间转移（用于 block_in_place）。
pub(super) struct Worker {
    /// 调度器句柄（所有 worker 共享）
    handle: Arc<Handle>,

    /// 该 worker 在 Shared::remotes 数组中的索引（用于访问自己的 steal 句柄和 unpark 句柄）
    index: usize,

    /// worker 的核心数据（可在线程间转移）。
    /// block_in_place 时，当前线程将 core 放入此 AtomicCell，
    /// 新线程从中取出 core 继续运行。
    core: AtomicCell<Core>,
}

/// Worker 核心数据（每个 worker 一份，可在线程间转移）
struct Core {
    /// 调度计数器，每次主循环迭代递增。
    /// 用于定期触发维护操作（检查全局队列、提交统计等）。
    tick: u32,

    /// LIFO 优化槽：存储最近被调度的任务。
    ///
    /// worker 在检查本地运行队列之前，**优先**检查此槽位。
    /// 效果：最后被调度的任务最先执行（LIFO 顺序）。
    /// 优化目标：提升消息传递模式的局部性，降低延迟。
    ///
    /// 注意：连续使用 LIFO 槽超过 MAX_LIFO_POLLS_PER_TICK 次后会暂时禁用，
    /// 防止 ping-pong 模式下两个任务互相饥饿其他任务。
    lifo_slot: Option<Notified>,

    /// LIFO 槽是否启用。
    /// true：本地调度的任务放入 lifo_slot（LIFO 优先）
    /// false：任务放入 run_queue 尾部（FIFO 顺序）
    lifo_enabled: bool,

    /// 本地工作窃取队列（只有本 worker 可以推入，其他 worker 可以窃取）
    run_queue: queue::Local<Arc<Handle>>,

    /// 本地定时器上下文（仅在 tokio_unstable + time feature 下启用）
    #[cfg(all(tokio_unstable, feature = "time"))]
    time_context: time_alt::LocalContext,

    /// 该 worker 是否正在搜索任务（尝试从其他 worker 窃取）。
    /// 搜索状态下，worker 会遍历其他 worker 的队列尝试窃取任务。
    is_searching: bool,

    /// 调度器是否正在关闭（检测到注入队列已关闭后设置为 true）
    is_shutdown: bool,

    /// 调度器是否正在进行任务追踪（taskdump）
    is_traced: bool,

    /// 该 worker 上次 park 时是否持有 I/O 驱动器。
    /// 用于决定是否需要主动移交驱动器给其他 worker。
    had_driver: park::HadDriver,

    /// 若为 true，worker 在从持有 I/O/时间驱动器的 park 返回后，
    /// poll 第一个任务时应主动通知另一个 worker 来接管驱动器。
    enable_eager_driver_handoff: bool,

    /// 线程休眠/唤醒机制（Parker）。
    /// 存储在 Option 中，以便在 park 期间临时取出（满足借用检查器要求）。
    park: Option<Parker>,

    /// 该 worker 的运行时统计数据（任务数、窃取数等）
    stats: Stats,

    /// 检查全局队列的频率（每隔多少个 tick 检查一次）。
    /// 动态调整：根据全局队列长度和 worker 数量自动调优。
    global_queue_interval: u32,

    /// 快速随机数生成器（用于随机选择窃取目标，避免所有 worker 都从同一个目标窃取）
    rand: FastRand,
}

/// 所有 worker 共享的调度器状态
pub(crate) struct Shared {
    /// 每个 worker 的远程状态数组。
    /// 其他 worker 通过此数组与特定 worker 通信（窃取任务、唤醒线程）。
    remotes: Box<[Remote]>,

    /// 全局任务注入队列，用于：
    ///   1. 从非 worker 线程提交任务（如 tokio::spawn 在非运行时线程调用）
    ///   2. 本地队列满时的溢出（push_back_or_overflow）
    pub(super) inject: inject::Shared<Arc<Handle>>,

    /// 空闲 worker 协调器（追踪休眠 worker，决定是否需要唤醒）
    idle: Idle,

    /// 所有活跃任务的所有权集合（用于关闭时批量取消任务）
    pub(crate) owned: OwnedTasks<Arc<Handle>>,

    /// 需要互斥保护的同步状态（idle 的休眠列表、注入队列的同步状态等）
    pub(super) synced: Mutex<Synced>,

    /// 已观察到关闭信号的 core 列表。
    ///
    /// core **不**放回 worker，防止被 block_in_place 产生的新线程窃取。
    /// 最后一个提交 core 的线程负责执行最终清理。
    #[allow(clippy::vec_box)]
    shutdown_cores: Mutex<Vec<Box<Core>>>,

    /// 已观察到追踪信号的 core 数量（用于 taskdump 功能）
    pub(super) trace_status: TraceStatus,

    /// 调度器配置选项（事件间隔、LIFO 槽开关等）
    config: Config,

    /// 调度器级别的运行时指标（远程调度次数等）
    pub(super) scheduler_metrics: SchedulerMetrics,

    /// 每个 worker 的运行时指标（线程 ID、任务数等）
    pub(super) worker_metrics: Box<[WorkerMetrics]>,

    /// 仅用于触发 drop 时的代码（内部性能调查用）。
    /// 除非设置了 `tokio_internal_mt_counters` cfg flag，否则是空结构体，无 drop 实现。
    _counters: Counters,
}

/// 由调度器互斥锁保护的同步状态
pub(crate) struct Synced {
    /// Idle 协调器的同步状态（休眠 worker 列表）
    pub(super) idle: idle::Synced,

    /// 注入队列的同步状态（队列头尾指针、关闭标志）
    pub(crate) inject: inject::Synced,

    /// 待注册的定时器列表（当 Core 不在当前线程时，通过此列表跨线程注册定时器）
    #[cfg(all(tokio_unstable, feature = "time"))]
    inject_timers: Vec<time_alt::EntryHandle>,
}

/// 用于从其他线程与特定 worker 通信的远程状态
struct Remote {
    /// 从该 worker 的本地队列窃取任务的句柄（可被多个线程共享）
    pub(super) steal: queue::Steal<Arc<Handle>>,

    /// 唤醒该 worker 线程的句柄（调用 unpark 使休眠的线程醒来）
    unpark: Unparker,
}

/// Worker 线程的本地上下文（存储在线程局部变量中）
pub(crate) struct Context {
    /// 该线程对应的 Worker（Arc 引用）
    worker: Arc<Worker>,

    /// 该线程当前持有的 Core（RefCell 允许在不可变引用下修改）。
    /// block_in_place 时会将 core 取出并放入 worker.core，
    /// 新线程从 worker.core 取出 core 继续运行。
    core: RefCell<Option<Box<Core>>>,

    /// 资源驱动器（I/O/时间）poll 完成后需要唤醒的任务列表。
    /// 主要用于处理 yield_now 产生的延迟任务。
    pub(crate) defer: Defer,
}

/// 启动所有 worker 线程的句柄
pub(crate) struct Launch(Vec<Arc<Worker>>);

/// 运行任务可能消耗 core（block_in_place 时 core 被转移到新线程）。
/// Ok(core) 表示任务运行完成且 core 仍可用；
/// Err(()) 表示 core 已被转移，worker 应停止处理。
type RunResult = Result<Box<Core>, ()>;

/// 已通知的任务句柄类型别名
type Notified = task::Notified<Arc<Handle>>;

/// 每个 tick 内 LIFO 槽最多连续执行的次数。
///
/// 在 ping-pong 模式（任务 A 唤醒任务 B，任务 B 唤醒任务 A）中，
/// 若无限制地优先执行 LIFO 槽，这两个任务会互相饥饿其他任务。
/// 限制为 3 次后，LIFO 槽被禁用，任务回到普通队列，其他任务得以执行。
const MAX_LIFO_POLLS_PER_TICK: usize = 3;

#[allow(clippy::too_many_arguments)]
pub(super) fn create(
    size: usize,
    park: Parker,
    driver_handle: driver::Handle,
    blocking_spawner: blocking::Spawner,
    seed_generator: RngSeedGenerator,
    config: Config,
    timer_flavor: TimerFlavor,
    name: Option<String>,
) -> (Arc<Handle>, Launch) {
    // `cores`
    // - 先暂存每个 worker 对应的 `Core`
    // - 等共享 `Handle` 创建好之后，再把这些 core 逐个装进 `Worker`
    //
    // 之所以分两阶段，是因为 `Core` 和 `Worker` 最终都要引用共享 `Handle`，
    // 但 `Handle` 自己又依赖 remotes / metrics / config 等全局状态先构造完成。
    let mut cores = Vec::with_capacity(size);
    // `remotes`
    // - 每个 worker 一份远程通信入口
    // - 供其他线程窃取该 worker 的本地队列，并唤醒该 worker
    let mut remotes = Vec::with_capacity(size);
    // `worker_metrics`
    // - 每个 worker 对应一组指标对象
    // - 先建好，稍后统一放进 `Shared`
    let mut worker_metrics = Vec::with_capacity(size);

    // 步骤 1：先为每个 worker 创建“本地 core + 远程句柄 + 指标”。
    for _ in 0..size {
        let (steal, run_queue) = queue::local();

        let park = park.clone();
        let unpark = park.unpark();
        let metrics = WorkerMetrics::from_config(&config);
        let stats = Stats::new(&metrics);

        cores.push(Box::new(Core {
            tick: 0,
            lifo_slot: None,
            lifo_enabled: !config.disable_lifo_slot,
            run_queue,
            #[cfg(all(tokio_unstable, feature = "time"))]
            time_context: time_alt::LocalContext::new(),
            is_searching: false,
            is_shutdown: false,
            is_traced: false,
            enable_eager_driver_handoff: config.enable_eager_driver_handoff,
            had_driver: park::HadDriver::No,
            park: Some(park),
            global_queue_interval: stats.tuned_global_queue_interval(&config),
            stats,
            rand: FastRand::from_seed(config.seed_generator.next_seed()),
        }));

        remotes.push(Remote { steal, unpark });
        worker_metrics.push(metrics);
    }

    // 步骤 2：创建“全局共享”的 idle 协调器与注入队列。
    let (idle, idle_synced) = Idle::new(size);
    let (inject, inject_synced) = inject::Shared::new();

    // `handle`
    // - 是多线程调度器真正的共享中心
    // - worker、runtime、task 系统、remote schedule 路径都会引用它
    //
    // 它内部的 `Shared` 则承载了：
    // - remotes
    // - inject 全局注入队列
    // - idle 协调器
    // - owned 任务所有权集合
    // - metrics / config / shutdown 状态等
    let remotes_len = remotes.len();
    let handle = Arc::new(Handle {
        name,
        task_hooks: TaskHooks::from_config(&config),
        shared: Shared {
            remotes: remotes.into_boxed_slice(),
            inject,
            idle,
            owned: OwnedTasks::new(size),
            synced: Mutex::new(Synced {
                idle: idle_synced,
                inject: inject_synced,
                #[cfg(all(tokio_unstable, feature = "time"))]
                inject_timers: Vec::new(),
            }),
            shutdown_cores: Mutex::new(vec![]),
            trace_status: TraceStatus::new(remotes_len),
            config,
            scheduler_metrics: SchedulerMetrics::new(),
            worker_metrics: worker_metrics.into_boxed_slice(),
            _counters: Counters,
        },
        driver: driver_handle,
        blocking_spawner,
        seed_generator,
        timer_flavor,
        #[cfg(all(tokio_unstable, feature = "time"))]
        is_shutdown: AtomicBool::new(false),
    });

    // 步骤 3：基于前面暂存的 core，创建真正的 `Worker` 对象。
    //
    // 此时共享 `Handle` 已经存在，所以每个 Worker 都能安全持有：
    // - `handle: Arc<Handle>`
    // - `index`
    // - `core: AtomicCell<Option<Box<Core>>>`
    let mut launch = Launch(vec![]);

    for (index, core) in cores.drain(..).enumerate() {
        launch.0.push(Arc::new(Worker {
            handle: handle.clone(),
            index,
            core: AtomicCell::new(Some(core)),
        }));
    }

    (handle, launch)
}

#[track_caller]
pub(crate) fn block_in_place<F, R>(f: F) -> R
where
    F: FnOnce() -> R,
{
    // `block_in_place` 的本质不是“让当前 worker 线程直接阻塞”；
    // 而是：
    //
    // 1. 先把当前 worker 的 `core` 交出去
    // 2. 让另一个线程继续持有这个 core 跑调度循环
    // 3. 当前线程再安全地进入真正的阻塞区
    //
    // 这样才能保证：
    // - 调用方所在的逻辑可以阻塞
    // - 但整个多线程调度器不会因为某个 worker 卡住而少一个执行核心

    // 退出阻塞区后，尝试把 worker core 偷回当前线程。
    struct Reset {
        take_core: bool,
        budget: coop::Budget,
    }

    impl Drop for Reset {
        fn drop(&mut self) {
            with_current(|maybe_cx| {
                if let Some(cx) = maybe_cx {
                    if self.take_core {
                        let core = cx.worker.core.take();

                        if core.is_some() {
                            cx.worker.handle.shared.worker_metrics[cx.worker.index]
                                .set_thread_id(thread::current().id());
                        }

                        let mut cx_core = cx.core.borrow_mut();
                        assert!(cx_core.is_none());
                        *cx_core = core;
                    }

                    // Reset the task budget as we are re-entering the
                    // runtime.
                    coop::set(self.budget);
                }
            });
        }
    }

    let mut had_entered = false;
    let mut take_core = false;

    // `setup_result`
    // - 负责判断当前所处上下文是否允许 block_in_place
    // - 若允许，则完成“转移 core -> 拉起替身线程”的准备
    let setup_result = with_current(|maybe_cx| {
        match (
            crate::runtime::context::current_enter_context(),
            maybe_cx.is_some(),
        ) {
            (context::EnterRuntime::Entered { .. }, true) => {
                // We are on a thread pool runtime thread, so we just need to
                // set up blocking.
                had_entered = true;
            }
            (
                context::EnterRuntime::Entered {
                    allow_block_in_place,
                },
                false,
            ) => {
                // We are on an executor, but _not_ on the thread pool.  That is
                // _only_ okay if we are in a thread pool runtime's block_on
                // method:
                if allow_block_in_place {
                    had_entered = true;
                    return Ok(());
                } else {
                    // This probably means we are on the current_thread runtime or in a
                    // LocalSet, where it is _not_ okay to block.
                    return Err(
                        "can call blocking only when running on the multi-threaded runtime",
                    );
                }
            }
            (context::EnterRuntime::NotEntered, true) => {
                // This is a nested call to block_in_place (we already exited).
                // All the necessary setup has already been done.
                return Ok(());
            }
            (context::EnterRuntime::NotEntered, false) => {
                // We are outside of the tokio runtime, so blocking is fine.
                // We can also skip all of the thread pool blocking setup steps.
                return Ok(());
            }
        }

        let cx = maybe_cx.expect("no .is_some() == false cases above should lead here");

        // `defer` 里的延迟任务不跟着 `core` 存活，因此在转移 core 之前
        // 先把它们唤醒，避免当前线程阻塞后这些延迟任务被遗忘。
        cx.defer.wake();

        // 拿走当前线程持有的 core。
        // 若这里已经没有 core，说明当前线程本就没掌握调度核心，此时直接阻塞即可。
        let mut core = match cx.core.borrow_mut().take() {
            Some(core) => core,
            None => return Ok(()),
        };

        // `lifo_slot` 里的任务不能像 run_queue 那样被其他 worker 窃取。
        // 因此在移交 core 之前，要先把它挪回可窃取的 run_queue。
        //
        // 否则当阻塞线程很多、替身线程暂时起不来时，这个任务会被不必要地“卡”在 lifo_slot 里。
        if let Some(task) = core.lifo_slot.take() {
            core.run_queue
                .push_back_or_overflow(task, &*cx.worker.handle, &mut core.stats);
        }

        // We are taking the core from the context and sending it to another
        // thread.
        take_core = true;

        // The parker should be set here
        assert!(core.park.is_some());

        // 为了允许当前线程阻塞，必须把 core 交给其他线程继续执行。
        //
        // 第一步：先把 core 放回 `worker.core` 这个共享槽位。
        cx.worker.core.set(core);

        // 第二步：拉起一个 blocking 线程，让它接管这个 worker。
        //
        // 新线程会调用 `run(worker)`：
        // - 从 `worker.core` 取出刚才放进去的 core
        // - 继续跑 worker 主循环
        //
        // 当前阻塞区结束后，`Reset` 再尝试把 core 拿回。
        let worker = cx.worker.clone();
        runtime::spawn_blocking(move || run(worker));
        Ok(())
    });

    if let Err(panic_message) = setup_result {
        panic!("{}", panic_message);
    }

    if had_entered {
        // Unset the current task's budget. Blocking sections are not
        // constrained by task budgets.
        let _reset = Reset {
            take_core,
            budget: coop::stop(),
        };

        crate::runtime::context::exit_runtime(f)
    } else {
        f()
    }
}

impl Launch {
    pub(crate) fn launch(mut self) {
        // `Launch` 持有的是“尚未真正启动”的全部 worker。
        // 这里逐个把它们交给 blocking pool，以独立线程运行 `run(worker)`。
        for worker in self.0.drain(..) {
            runtime::spawn_blocking(move || run(worker));
        }
    }
}

fn run(worker: Arc<Worker>) {
    #[allow(dead_code)]
    struct AbortOnPanic;

    impl Drop for AbortOnPanic {
        fn drop(&mut self) {
            if std::thread::panicking() {
                eprintln!("worker thread panicking; aborting process");
                std::process::abort();
            }
        }
    }

    // debug 模式下，worker 线程 panic 时直接中止进程（测试中捕获 panic 很复杂）
    #[cfg(debug_assertions)]
    let _abort_on_panic = AbortOnPanic;

    // 尝试获取该 worker 当前对应的 core。
    //
    // 若失败，说明：
    // - 另一个线程已经拿到了这个 worker 的 core
    // - 当前这次 `run(worker)` 只是多余唤起
    //
    // 这在 `block_in_place` 抢占/接管场景下是正常的。
    let core = match worker.core.take() {
        Some(core) => core,
        None => return,
    };

    // 记录当前线程 ID（用于指标和调试）
    worker.handle.shared.worker_metrics[worker.index].set_thread_id(thread::current().id());

    let handle = scheduler::Handle::MultiThread(worker.handle.clone());

    // 把当前线程接入运行时上下文。
    //
    // 这样后续：
    // - 调度器线程局部上下文可见
    // - `tokio::spawn` / runtime 相关 API 可找到当前运行时
    // - 当前线程可以合法执行 worker 主循环
    crate::runtime::context::enter_runtime(&handle, true, |_| {
        // 在 TLS 里挂上当前 worker 的 `Context`。
        //
        // `Context` 是 worker 主循环运行期间的线程局部视图，里面包含：
        // - `worker`: 指向共享 Worker 的 Arc
        // - `core`: 当前线程正在持有的 Core
        // - `defer`: 本线程上暂存的延迟唤醒列表
        let cx = scheduler::Context::MultiThread(Context {
            worker,
            core: RefCell::new(None),
            defer: Defer::new(),
        });

        context::set_scheduler(&cx, || {
            let cx = cx.expect_multi_thread();

            // 真正执行 worker 主循环。
            //
            // 正常运行到关闭时会返回 `Err(())`；
            // 若某次任务执行过程中发生 `block_in_place`，则中途也可能通过
            // “core 被拿走”这条路径结束当前线程处理。
            assert!(cx.run(core).is_err());

            // 最后再把 defer 中残留的延迟任务唤醒一次。
            // 这主要是兜底处理 block_in_place 等路径里可能遗留的延迟任务。
            cx.defer.wake();
        });
    });
}

impl Context {
    /// Worker 主循环：不断取任务执行，直到调度器关闭。
    ///
    /// 任务获取优先级（从高到低）：
    ///   1. lifo_slot（最近调度的任务，LIFO 优化）
    ///   2. 本地运行队列（run_queue）
    ///   3. 全局注入队列（inject，定期检查）
    ///   4. 从其他 worker 窃取（steal_work）
    ///   5. 休眠等待（park）
    fn run(&self, mut core: Box<Core>) -> RunResult {
        // 重置 lifo_enabled（防止从 block_in_place 偷来的 core 状态不一致）
        self.reset_lifo_enabled(&mut core);

        // 开始统计任务处理时间
        core.stats.start_processing_scheduled_tasks();

        while !core.is_shutdown {
            self.assert_lifo_enabled_is_correct(&core);

            // 若正在追踪（taskdump），先处理追踪逻辑
            if core.is_traced {
                core = self.worker.handle.trace_core(core);
            }

            // 递增 tick 计数器（用于定期触发维护操作）
            core.tick();

            // 定期执行维护：检查 I/O 驱动器、更新统计等
            core = self.maintenance(core);

            // 尝试获取下一个任务（本地队列 + 定期检查全局队列）
            if let Some(task) = core.next_task(&self.worker) {
                core = self.run_task(task, core)?;
                continue;
            }

            // 本地队列已空，停止统计处理时间
            core.stats.end_processing_scheduled_tasks();

            // 尝试从其他 worker 窃取任务
            if let Some(task) = core.steal_work(&self.worker) {
                // 找到任务，重新开始统计处理时间
                core.stats.start_processing_scheduled_tasks();
                core = self.run_task(task, core)?;
            } else {
                // 没有任务可执行，进入休眠
                core = if !self.defer.is_empty() {
                    // 有延迟任务（yield_now 产生），使用零超时 park（让出 CPU 但不真正休眠）
                    self.park_yield(core)
                } else {
                    // 真正休眠，等待新任务或 I/O 事件
                    self.park(core)
                };
                core.stats.start_processing_scheduled_tasks();
            }
        }

        // 调度器关闭：处理定时器清理（仅 alternative timer 模式）
        #[cfg(all(tokio_unstable, feature = "time"))]
        {
            match self.worker.handle.timer_flavor {
                TimerFlavor::Traditional => {}
                TimerFlavor::Alternative => {
                    util::time_alt::shutdown_local_timers(
                        &mut core.time_context.wheel,
                        &mut core.time_context.canc_rx,
                        self.worker.handle.take_remote_timers(),
                        &self.worker.handle.driver,
                    );
                }
            }
        }

        // 关闭前清理：取消所有任务
        core.pre_shutdown(&self.worker);
        // 通知调度器此 core 已完成关闭
        self.worker.handle.shutdown_core(core);
        Err(())
    }

    /// 执行一个任务，并在任务返回后继续推进 worker 状态。
    ///
    /// 返回值类型是 `RunResult = Result<Box<Core>, ()>`：
    ///
    /// - `Ok(core)`
    ///   - 当前线程仍然持有 worker core
    ///   - 可以继续下一轮调度
    /// - `Err(())`
    ///   - core 已在任务执行期间被 `block_in_place` 等路径转移走
    ///   - 当前线程应停止继续推进该 worker
    ///
    /// 主流程：
    ///
    /// 1. 验证任务确实属于当前调度器
    /// 2. 若 worker 处于 searching 状态，则退出该状态
    /// 3. 必要时执行 eager driver handoff
    /// 4. 在 coop budget 内执行该任务
    /// 5. 任务返回后，若 lifo_slot 中还有任务，则继续以内联方式执行它们
    /// 6. 当 LIFO 连续次数过多或 budget 耗尽时，把任务放回 run_queue
    fn run_task(&self, task: Notified, mut core: Box<Core>) -> RunResult {
        #[cfg(tokio_unstable)]
        let task_meta = task.task_meta();

        // 验证任务属于当前调度器（防止跨调度器执行）
        let task = self.worker.handle.shared.owned.assert_owner(task);

        // 退出搜索状态（找到任务了，通知其他空闲 worker 也来找任务）
        let notified_parked_worker = core.transition_from_searching(&self.worker);

        // eager driver handoff：若此 worker 持有 I/O 驱动器，主动通知其他 worker 来接管
        // 这样 I/O 驱动器可以更快地被其他 worker 使用，减少 I/O 延迟
        if cfg!(tokio_unstable)
            && core.enable_eager_driver_handoff
            && core.had_driver == park::HadDriver::Yes
            && !notified_parked_worker
        {
            core.had_driver = park::HadDriver::No;
            self.worker.handle.notify_parked_local();
        }

        self.assert_lifo_enabled_is_correct(&core);

        // 开始统计 poll 时间
        core.stats.start_poll();

        // 将 core 放入上下文（任务执行期间可能需要访问 core，如 spawn 新任务）
        *self.core.borrow_mut() = Some(core);

        // 在 coop budget 内执行任务（防止单个任务长时间占用线程）
        coop::budget(|| {
            #[cfg(tokio_unstable)]
            self.worker
                .handle
                .task_hooks
                .poll_start_callback(&task_meta);

            task.run();

            #[cfg(tokio_unstable)]
            self.worker.handle.task_hooks.poll_stop_callback(&task_meta);

            let mut lifo_polls = 0;

            // LIFO 优化循环：只要 budget 充足且 lifo_slot 有任务，继续执行
            loop {
                // 检查 core 是否仍在上下文中（block_in_place 会将其取走）
                let mut core = match self.core.borrow_mut().take() {
                    Some(core) => core,
                    None => {
                        // core 已被转移到新线程，当前线程停止处理
                        // 注意：不能调用 reset_lifo_enabled，由接管 core 的线程处理
                        return Err(());
                    }
                };

                // 检查 lifo_slot 是否有任务
                let task = match core.lifo_slot.take() {
                    Some(task) => task,
                    None => {
                        // lifo_slot 为空，结束 LIFO 循环
                        self.reset_lifo_enabled(&mut core);
                        core.stats.end_poll();
                        return Ok(core);
                    }
                };

                if !coop::has_budget_remaining() {
                    // budget 耗尽，将 lifo_slot 的任务推回队列尾部
                    core.stats.end_poll();
                    core.run_queue.push_back_or_overflow(
                        task,
                        &*self.worker.handle,
                        &mut core.stats,
                    );
                    debug_assert!(core.lifo_enabled);
                    return Ok(core);
                }

                // 执行 lifo_slot 中的任务
                lifo_polls += 1;
                super::counters::inc_lifo_schedules();

                // 超过限制时禁用 LIFO 槽（防止 ping-pong 饥饿）
                if lifo_polls >= MAX_LIFO_POLLS_PER_TICK {
                    core.lifo_enabled = false;
                    super::counters::inc_lifo_capped();
                }

                // 将 core 放回上下文，执行 lifo_slot 中的任务
                *self.core.borrow_mut() = Some(core);
                let task = self.worker.handle.shared.owned.assert_owner(task);

                #[cfg(tokio_unstable)]
                let task_meta = task.task_meta();

                #[cfg(tokio_unstable)]
                self.worker
                    .handle
                    .task_hooks
                    .poll_start_callback(&task_meta);

                task.run();

                #[cfg(tokio_unstable)]
                self.worker.handle.task_hooks.poll_stop_callback(&task_meta);
            }
        })
    }

    /// 重置 lifo_enabled 为配置值（每次从 park 返回或接管 core 时调用）
    fn reset_lifo_enabled(&self, core: &mut Core) {
        core.lifo_enabled = !self.worker.handle.shared.config.disable_lifo_slot;
    }

    fn assert_lifo_enabled_is_correct(&self, core: &Core) {
        debug_assert_eq!(
            core.lifo_enabled,
            !self.worker.handle.shared.config.disable_lifo_slot
        );
    }

    /// 定期维护：每隔 event_interval 个 tick 执行一次。
    ///
    /// 主要工作：
    ///   - 以零超时调用 park（让 I/O 驱动器、定时器等有机会运行）
    ///   - 检查调度器是否已关闭
    ///   - 检查是否需要进行任务追踪
    fn maintenance(&self, mut core: Box<Core>) -> Box<Core> {
        if core.tick % self.worker.handle.shared.config.event_interval == 0 {
            super::counters::inc_num_maintenance();

            core.stats.end_processing_scheduled_tasks();

            // 零超时 park：让 I/O 驱动器、定时器等运行，但不真正休眠
            core = self.park_yield(core);

            // 执行定期维护（检查关闭信号、追踪信号等）
            core.maintenance(&self.worker);

            core.stats.start_processing_scheduled_tasks();
        }

        core
    }

    /// 休眠等待任务（真正的 park，可能长时间阻塞）。
    ///
    /// 在 park 前检查是否真的没有任务（防止虚假休眠）。
    /// park 期间，worker 会尝试获取 I/O/时间驱动器并处理事件。
    /// 被唤醒后，执行维护并检查是否应该继续休眠。
    fn park(&self, mut core: Box<Core>) -> Box<Core> {
        if let Some(f) = &self.worker.handle.shared.config.before_park {
            f();
        }

        // 尝试转换为 parked 状态（若有任务则不 park）
        if core.transition_to_parked(&self.worker) {
            while !core.is_shutdown && !core.is_traced {
                core.stats.about_to_park();
                core.stats
                    .submit(&self.worker.handle.shared.worker_metrics[self.worker.index]);

                // 真正休眠（阻塞直到被唤醒）
                core = self.park_internal(core, None);

                core.stats.unparked();

                // 被唤醒后执行维护
                core.maintenance(&self.worker);

                // 检查是否应该退出 park 循环（有任务或被显式唤醒）
                if core.transition_from_parked(&self.worker) {
                    break;
                }
            }
        }

        if let Some(f) = &self.worker.handle.shared.config.after_unpark {
            f();
        }
        core
    }

    /// 零超时 park（让出 CPU 但立即返回，用于驱动 I/O/定时器）
    fn park_yield(&self, core: Box<Core>) -> Box<Core> {
        self.park_internal(core, Some(Duration::from_millis(0)))
    }

    /// park 的内部实现（处理 parker 的取出/放回和驱动器交互）。
    ///
    /// 步骤：
    ///   1. 从 core 取出 parker
    ///   2. 将 core 存入上下文（park 期间任务可能被调度）
    ///   3. 调用 parker.park 或 park_timeout（阻塞或零超时）
    ///   4. 唤醒延迟任务（defer 队列）
    ///   5. 从上下文取回 core，将 parker 放回 core
    fn park_internal(&self, mut core: Box<Core>, duration: Option<Duration>) -> Box<Core> {
        self.assert_lifo_enabled_is_correct(&core);

        // 从 core 取出 parker（满足借用检查器要求）
        let mut park = core.park.take().expect("park missing");
        // 将 core 存入上下文（park 期间可能有任务被调度到此 worker）
        *self.core.borrow_mut() = Some(core);

        // 处理定时器（仅 alternative timer 模式）
        #[cfg(feature = "time")]
        let (duration, auto_advance_duration) = match self.worker.handle.timer_flavor {
            TimerFlavor::Traditional => (duration, None::<Duration>),
            #[cfg(tokio_unstable)]
            TimerFlavor::Alternative => {
                let MaintainLocalTimer {
                    park_duration: duration,
                    auto_advance_duration,
                } = self.maintain_local_timers_before_parking(duration);
                (duration, auto_advance_duration)
            }
        };

        // 执行 park（阻塞或零超时）
        let had_driver = if let Some(timeout) = duration {
            park.park_timeout(&self.worker.handle.driver, timeout)
        } else {
            park.park(&self.worker.handle.driver)
        };

        // 唤醒延迟任务（yield_now 产生的任务）
        self.defer.wake();

        // 处理定时器（仅 alternative timer 模式）
        #[cfg(feature = "time")]
        match self.worker.handle.timer_flavor {
            TimerFlavor::Traditional => {
                let _ = auto_advance_duration;
            }
            #[cfg(tokio_unstable)]
            TimerFlavor::Alternative => {
                self.maintain_local_timers_after_parking(auto_advance_duration);
            }
        }

        // 从上下文取回 core，将 parker 放回 core
        core = self.core.borrow_mut().take().expect("core missing");
        core.park = Some(park);
        core.had_driver = had_driver;

        // 若 core 有多个任务，通知其他 worker 来帮忙
        if core.should_notify_others() {
            self.worker.handle.notify_parked_local();
        }
        core
    }

    /// 将 waker 加入延迟队列（用于 block_in_place 期间的 yield_now）。
    ///
    /// 若当前线程没有 core（处于 block_in_place 中），直接唤醒 waker。
    pub(crate) fn defer(&self, waker: &Waker) {
        if self.core.borrow().is_none() {
            // 没有 core，不能使用延迟队列，直接唤醒
            waker.wake_by_ref();
        } else {
            self.defer.defer(waker);
        }
    }

    #[cfg(all(tokio_unstable, feature = "time"))]
    /// Maintain local timers before parking the resource driver.
    ///
    /// * Remove cancelled timers from the local timer wheel.
    /// * Register remote timers to the local timer wheel.
    /// * Adjust the park duration based on
    ///   * the next timer expiration time.
    ///   * whether auto-advancing is required (feature = "test-util").
    ///
    /// # Returns
    ///
    /// `(Box<Core>, park_duration, auto_advance_duration)`
    fn maintain_local_timers_before_parking(
        &self,
        park_duration: Option<Duration>,
    ) -> MaintainLocalTimer {
        let handle = &self.worker.handle;
        let mut wake_queue = time_alt::WakeQueue::new();

        let (should_yield, next_timer) = with_current(|maybe_cx| {
            let cx = maybe_cx.expect("function should be called when core is present");
            assert_eq!(
                Arc::as_ptr(&cx.worker.handle),
                Arc::as_ptr(&self.worker.handle),
                "function should be called on the exact same worker"
            );

            let mut maybe_core = cx.core.borrow_mut();
            let core = maybe_core.as_mut().expect("core missing");
            let time_cx = &mut core.time_context;

            util::time_alt::process_registration_queue(
                &mut time_cx.registration_queue,
                &mut time_cx.wheel,
                &time_cx.canc_tx,
                &mut wake_queue,
            );
            util::time_alt::insert_inject_timers(
                &mut time_cx.wheel,
                &time_cx.canc_tx,
                handle.take_remote_timers(),
                &mut wake_queue,
            );
            util::time_alt::remove_cancelled_timers(&mut time_cx.wheel, &mut time_cx.canc_rx);
            let should_yield = !wake_queue.is_empty();

            let next_timer = util::time_alt::next_expiration_time(&time_cx.wheel, &handle.driver);

            (should_yield, next_timer)
        });

        wake_queue.wake_all();

        if should_yield {
            MaintainLocalTimer {
                park_duration: Some(Duration::from_millis(0)),
                auto_advance_duration: None,
            }
        } else {
            // get the minimum duration
            let dur = util::time_alt::min_duration(park_duration, next_timer);
            if util::time_alt::pre_auto_advance(&handle.driver, dur) {
                MaintainLocalTimer {
                    park_duration: Some(Duration::ZERO),
                    auto_advance_duration: dur,
                }
            } else {
                MaintainLocalTimer {
                    park_duration: dur,
                    auto_advance_duration: None,
                }
            }
        }
    }

    #[cfg(all(tokio_unstable, feature = "time"))]
    /// Maintain local timers after unparking the resource driver.
    ///
    /// * Auto-advance time, if required (feature = "test-util").
    /// * Process expired timers.
    fn maintain_local_timers_after_parking(&self, auto_advance_duration: Option<Duration>) {
        let handle = &self.worker.handle;
        let mut wake_queue = time_alt::WakeQueue::new();

        with_current(|maybe_cx| {
            let cx = maybe_cx.expect("function should be called when core is present");
            assert_eq!(
                Arc::as_ptr(&cx.worker.handle),
                Arc::as_ptr(&self.worker.handle),
                "function should be called on the exact same worker"
            );

            let mut maybe_core = cx.core.borrow_mut();
            let core = maybe_core.as_mut().expect("core missing");
            let time_cx = &mut core.time_context;

            util::time_alt::post_auto_advance(&handle.driver, auto_advance_duration);
            util::time_alt::process_expired_timers(
                &mut time_cx.wheel,
                &handle.driver,
                &mut wake_queue,
            );
        });

        wake_queue.wake_all();
    }

    #[cfg(all(tokio_unstable, feature = "time"))]
    fn with_core<F, R>(&self, f: F) -> R
    where
        F: FnOnce(Option<&mut Core>) -> R,
    {
        match self.core.borrow_mut().as_mut() {
            Some(core) => f(Some(core)),
            None => f(None),
        }
    }

    #[cfg(all(tokio_unstable, feature = "time"))]
    pub(crate) fn with_time_temp_local_context<F, R>(&self, f: F) -> R
    where
        F: FnOnce(Option<time_alt::TempLocalContext<'_>>) -> R,
    {
        self.with_core(|maybe_core| match maybe_core {
            Some(core) if core.is_shutdown => f(Some(time_alt::TempLocalContext::new_shutdown())),
            Some(core) => f(Some(time_alt::TempLocalContext::new_running(
                &mut core.time_context,
            ))),
            None => f(None),
        })
    }

    #[cfg(tokio_unstable)]
    pub(crate) fn worker_index(&self) -> usize {
        self.worker.index
    }
}

impl Core {
    /// 递增 tick 计数器（回绕安全）
    fn tick(&mut self) {
        self.tick = self.tick.wrapping_add(1);
    }

    /// 获取下一个待执行的任务。
    ///
    /// 任务获取策略：
    ///   - 每隔 global_queue_interval 个 tick，优先检查全局注入队列（防止全局队列饥饿）
    ///   - 其他时候优先从本地队列取（lifo_slot → run_queue）
    ///   - 若本地队列为空且全局队列非空，批量从全局队列取任务填充本地队列
    fn next_task(&mut self, worker: &Worker) -> Option<Notified> {
        if self.tick % self.global_queue_interval == 0 {
            // 定期检查全局队列（防止全局队列中的任务长时间得不到执行）
            self.tune_global_queue_interval(worker);

            worker
                .handle
                .next_remote_task()
                .or_else(|| self.next_local_task())
        } else {
            let maybe_task = self.next_local_task();

            if maybe_task.is_some() {
                return maybe_task;
            }

            if worker.inject().is_empty() {
                return None;
            }

            // 本地队列为空但全局队列非空：批量取任务填充本地队列
            let cap = usize::min(
                // 确保取出的任务能放入本地队列的前半部分
                // （前半部分的任务不会被 push_overflow 推回全局队列）
                self.run_queue.remaining_slots(),
                self.run_queue.max_capacity() / 2,
            );

            // 按比例分配：每个 worker 取全局队列长度 / worker 数量 + 1 个任务
            // 避免一个 worker 取走所有任务，让其他 worker 也能获得工作
            let n = usize::min(
                worker.inject().len() / worker.handle.shared.remotes.len() + 1,
                cap,
            );

            // 至少取一个（第一个直接返回，不放入本地队列）
            let n = usize::max(1, n);

            let mut synced = worker.handle.shared.synced.lock();
            // Safety: 传入正确的 inject::Synced
            let mut tasks = unsafe { worker.inject().pop_n(&mut synced.inject, n) };

            // 第一个任务直接返回执行
            let ret = tasks.next();

            // 其余任务放入本地队列（供后续 tick 使用或被其他 worker 窃取）
            self.run_queue.push_back(tasks);

            ret
        }
    }

    /// 从本地队列取任务（优先 lifo_slot，其次 run_queue）
    fn next_local_task(&mut self) -> Option<Notified> {
        self.lifo_slot.take().or_else(|| self.run_queue.pop())
    }

    /// 尝试从其他 worker 窃取任务。
    ///
    /// 限制：若已有超过一半的 worker 在搜索，则不参与（避免过多竞争）。
    /// 策略：从随机位置开始遍历所有 worker，尝试窃取约一半的任务。
    /// 若所有 worker 都没有任务，再检查全局注入队列。
    fn steal_work(&mut self, worker: &Worker) -> Option<Notified> {
        if !self.transition_to_searching(worker) {
            return None; // 搜索者太多，不参与
        }

        let num = worker.handle.shared.remotes.len();
        // 从随机位置开始，避免所有 worker 都从同一个目标窃取
        let start = self.rand.fastrand_n(num as u32) as usize;

        for i in 0..num {
            let i = (start + i) % num;

            // 不从自己窃取
            if i == worker.index {
                continue;
            }

            let target = &worker.handle.shared.remotes[i];
            if let Some(task) = target
                .steal
                .steal_into(&mut self.run_queue, &mut self.stats)
            {
                return Some(task);
            }
        }

        // 所有 worker 都没有任务，检查全局注入队列
        worker.handle.next_remote_task()
    }

    /// 尝试进入搜索状态（若搜索者不超过 worker 总数的一半）
    fn transition_to_searching(&mut self, worker: &Worker) -> bool {
        if !self.is_searching {
            self.is_searching = worker.handle.shared.idle.transition_worker_to_searching();
        }

        self.is_searching
    }

    /// 退出搜索状态（找到任务后调用）。
    ///
    /// 返回 true 表示成功通知了一个休眠的 worker（因为找到了任务）。
    fn transition_from_searching(&mut self, worker: &Worker) -> bool {
        if !self.is_searching {
            return false;
        }

        self.is_searching = false;
        worker.handle.transition_worker_from_searching()
    }

    /// 本地队列（lifo_slot + run_queue）是否有任务
    fn has_tasks(&self) -> bool {
        self.lifo_slot.is_some() || self.run_queue.has_tasks()
    }

    /// 是否应该通知其他 worker 来帮忙（有多个任务但自己不在搜索状态）
    fn should_notify_others(&self) -> bool {
        if self.is_searching {
            return false;
        }
        // lifo_slot 中的任务 + run_queue 中的任务 > 1 时，通知其他 worker
        self.lifo_slot.is_some() as usize + self.run_queue.len() > 1
    }

    /// 尝试将 worker 转换为 parked 状态。
    ///
    /// 若有任务或正在追踪，则不 park（返回 false）。
    /// 若这是最后一个搜索中的 worker，需要做最终的任务检查（notify_if_work_pending）。
    /// 返回 true 表示成功进入 parked 状态。
    fn transition_to_parked(&mut self, worker: &Worker) -> bool {
        // 有任务或正在追踪时不 park
        if self.has_tasks() || self.is_traced {
            return false;
        }

        // 通知 Idle 协调器，此 worker 即将休眠
        let is_last_searcher = worker.handle.shared.idle.transition_worker_to_parked(
            &worker.handle.shared,
            worker.index,
            self.is_searching,
        );

        self.is_searching = false;

        if is_last_searcher {
            // 这是最后一个搜索中的 worker，需要检查是否有任务被遗漏
            worker.handle.notify_if_work_pending();
        }

        true
    }

    /// 从 parked 状态转换回运行状态。
    ///
    /// 返回 true 表示应该继续运行（有任务或被显式唤醒）。
    fn transition_from_parked(&mut self, worker: &Worker) -> bool {
        // 若有任务，无论是否被显式唤醒都应该运行
        if self.has_tasks() {
            // 若是被其他 worker 唤醒（而非 I/O 事件），进入搜索状态
            self.is_searching = !worker
                .handle
                .shared
                .idle
                .unpark_worker_by_id(&worker.handle.shared, worker.index);
            return true;
        }

        // 若仍在休眠列表中，说明没有被显式唤醒，继续休眠
        if worker
            .handle
            .shared
            .idle
            .is_parked(&worker.handle.shared, worker.index)
        {
            return false;
        }

        // 被显式唤醒（从休眠列表中移除），进入搜索状态
        self.is_searching = true;
        true
    }

    /// 定期维护：提交统计数据，检查关闭信号和追踪信号
    fn maintenance(&mut self, worker: &Worker) {
        self.stats
            .submit(&worker.handle.shared.worker_metrics[worker.index]);

        if !self.is_shutdown {
            // 检查注入队列是否已关闭（调度器关闭信号）
            let synced = worker.handle.shared.synced.lock();
            self.is_shutdown = worker.inject().is_closed(&synced.inject);
        }

        if !self.is_traced {
            // 检查是否需要进行任务追踪（taskdump）
            self.is_traced = worker.handle.shared.trace_status.trace_requested();
        }
    }

    /// 关闭前清理：取消所有任务（并行执行，每个 worker 处理一部分）。
    ///
    /// 从随机分片开始，遍历 OwnedTasks 并取消所有任务。
    /// 此步骤完成后，OwnedTasks 为空，不会有新任务被添加（已在步骤 1 关闭）。
    fn pre_shutdown(&mut self, worker: &Worker) {
        // 从随机分片开始，避免所有 worker 都从同一分片开始（减少竞争）
        let start = self
            .rand
            .fastrand_n(worker.handle.shared.owned.get_shard_size() as u32);
        worker
            .handle
            .shared
            .owned
            .close_and_shutdown_all(start as usize);

        self.stats
            .submit(&worker.handle.shared.worker_metrics[worker.index]);
    }

    /// 关闭 core：清空本地队列，关闭 parker
    fn shutdown(&mut self, handle: &Handle) {
        let mut park = self.park.take().expect("park missing");

        // 清空本地队列（丢弃所有剩余任务）
        while self.next_local_task().is_some() {}

        park.shutdown(&handle.driver);
    }

    /// 动态调整全局队列检查间隔（根据负载自动调优）
    fn tune_global_queue_interval(&mut self, worker: &Worker) {
        let next = self
            .stats
            .tuned_global_queue_interval(&worker.handle.shared.config);

        // 平滑抖动：只有差异超过 2 时才更新（避免频繁变化）
        if u32::abs_diff(self.global_queue_interval, next) > 2 {
            self.global_queue_interval = next;
        }
    }
}

impl Worker {
    /// Returns a reference to the scheduler's injection queue.
    fn inject(&self) -> &inject::Shared<Arc<Handle>> {
        &self.handle.shared.inject
    }
}

impl Handle {
    /// 调度任务（统一入口）：根据当前线程是否在此调度器的 worker 上，
    /// 选择本地调度或远程调度。
    ///
    /// - 若在当前调度器的 worker 线程上且持有 core：本地调度（schedule_local）
    /// - 否则：推入全局注入队列并唤醒一个休眠 worker（push_remote_task + notify）
    pub(super) fn schedule_task(&self, task: Notified, is_yield: bool) {
        with_current(|maybe_cx| {
            if let Some(cx) = maybe_cx {
                // 确认任务属于当前调度器
                if self.ptr_eq(&cx.worker.handle) {
                    // 只有“当前线程就是这个调度器的 worker，且手里真的持有 core”
                    // 时，才能走本地调度快路径。
                    //
                    // 若 core 已在 `block_in_place` 等路径中被转移走，
                    // 即使当前线程还是那个 worker 线程，也必须退回远程调度。
                    if let Some(core) = cx.core.borrow_mut().as_mut() {
                        self.schedule_local(core, task, is_yield);
                        return;
                    }
                }
            }

            // 不在本调度器 worker 上，或者当前线程虽是 worker 但已不持有 core，
            // 此时统一走远程调度路径。
            self.push_remote_task(task);
            self.notify_parked_remote();
        });
    }

    /// 调度可选任务（非 yield 模式），用于减少 LLVM 代码生成量
    pub(super) fn schedule_option_task_without_yield(&self, task: Option<Notified>) {
        if let Some(task) = task {
            self.schedule_task(task, false);
        }
    }

    /// 本地调度：将任务放入当前 worker 的本地队列。
    ///
    /// 调度策略：
    ///   - is_yield=true 或 LIFO 禁用：任务放入 run_queue 尾部（FIFO）
    ///   - 否则：任务放入 lifo_slot（LIFO 优先），原 lifo_slot 中的任务移入 run_queue
    ///
    /// 若有任务被推入队列且 parker 可用（非驱动器 park 期间），通知其他 worker。
    fn schedule_local(&self, core: &mut Core, task: Notified, is_yield: bool) {
        core.stats.inc_local_schedule_count();

        // `should_notify`
        // - 表示这次本地调度后，是否值得额外唤醒别的空闲 worker
        // - 并不是“只要有任务就一定通知”，因为某些任务只放进了本线程私有的 lifo_slot
        let should_notify = if is_yield || !core.lifo_enabled {
            // yield 或 LIFO 禁用：直接放入队列尾部
            core.run_queue
                .push_back_or_overflow(task, self, &mut core.stats);
            true
        } else {
            // LIFO 优化：
            // - 新任务进入 `lifo_slot`
            // - 原来占据 `lifo_slot` 的任务回落到 run_queue
            //
            // 这么做的目标是优先执行“刚刚被唤醒的最新任务”，
            // 以提升消息传递型 workload 的局部性与尾延迟。
            let prev = core.lifo_slot.take();
            let ret = prev.is_some(); // 若有原任务被移出，需要通知其他 worker

            if let Some(prev) = prev {
                core.run_queue
                    .push_back_or_overflow(prev, self, &mut core.stats);
            }

            core.lifo_slot = Some(task);

            ret
        };

        // `core.park.is_none()` 表示当前正处于某些 park/driver 协作阶段，
        // 此时不能立即使用 parker 状态，通知会推迟到后续合适时机。
        if should_notify && core.park.is_some() {
            self.notify_parked_local();
        }
    }

    /// 从全局注入队列取一个任务。
    ///
    /// 这是 worker 从“共享入口”领取远程任务的最基础操作。
    fn next_remote_task(&self) -> Option<Notified> {
        if self.shared.inject.is_empty() {
            return None;
        }

        let mut synced = self.shared.synced.lock();
        // Safety: 传入正确的 inject::Synced
        unsafe { self.shared.inject.pop(&mut synced.inject) }
    }

    /// 将任务推入全局注入队列。
    ///
    /// 这是远程调度路径的核心动作，适用于：
    ///
    /// - 非 worker 线程提交任务
    /// - worker 当前拿不到本地 core
    /// - 本地队列溢出后回退到全局入口
    fn push_remote_task(&self, task: Notified) {
        self.shared.scheduler_metrics.inc_remote_schedule_count();

        let mut synced = self.shared.synced.lock();
        // Safety: 传入正确的 inject::Synced
        unsafe {
            self.shared.inject.push(&mut synced.inject, task);
        }
    }

    /// 推入远程定时器（仅 alternative timer 模式）
    #[cfg(all(tokio_unstable, feature = "time"))]
    pub(crate) fn push_remote_timer(&self, hdl: time_alt::EntryHandle) {
        assert_eq!(self.timer_flavor, TimerFlavor::Alternative);
        {
            let mut synced = self.shared.synced.lock();
            synced.inject_timers.push(hdl);
        }
        self.notify_parked_remote();
    }

    /// 取出所有待注册的远程定时器（仅 alternative timer 模式）
    #[cfg(all(tokio_unstable, feature = "time"))]
    pub(crate) fn take_remote_timers(&self) -> Vec<time_alt::EntryHandle> {
        assert_eq!(self.timer_flavor, TimerFlavor::Alternative);
        // 允许竞争失败（另一个 worker 正在处理定时器）
        match self.shared.synced.try_lock() {
            Some(mut synced) => std::mem::take(&mut synced.inject_timers),
            None => Vec::new(),
        }
    }

    /// 关闭调度器的共享入口。
    ///
    /// 这里真正关闭的是全局注入队列；
    /// 关闭成功后，再广播唤醒所有 worker，让它们尽快观察到 shutdown 状态。
    pub(super) fn close(&self) {
        if self
            .shared
            .inject
            .close(&mut self.shared.synced.lock().inject)
        {
            self.notify_all();
        }
    }

    /// 从本地线程通知一个休眠的 worker。
    ///
    /// 这里的“本地”是指：当前调用者正运行在某个 worker 上，
    /// 因此它通常拥有更准确的局部视角，知道“我这里刚产生了可并行处理的工作”。
    ///
    /// 返回 `true` 表示确实找到了并唤醒了一个空闲 worker。
    fn notify_parked_local(&self) -> bool {
        super::counters::inc_num_inc_notify_local();

        if let Some(index) = self.shared.idle.worker_to_notify(&self.shared) {
            super::counters::inc_num_unparks_local();
            self.shared.remotes[index].unpark.unpark(&self.driver);
            true
        } else {
            false
        }
    }

    /// 从远程线程通知一个休眠的 worker。
    ///
    /// 典型场景：
    ///
    /// - 外部线程通过 `tokio::spawn` 提交了任务
    /// - 非本调度器 worker 的线程把任务注入了全局队列
    fn notify_parked_remote(&self) {
        if let Some(index) = self.shared.idle.worker_to_notify(&self.shared) {
            self.shared.remotes[index].unpark.unpark(&self.driver);
        }
    }

    /// 唤醒所有 worker（关闭时调用）
    pub(super) fn notify_all(&self) {
        for remote in &self.shared.remotes[..] {
            remote.unpark.unpark(&self.driver);
        }
    }

    /// 若系统里还存在待处理任务，则通知一个 worker。
    ///
    /// 这个方法常用于“最后一个 searching worker 刚退出搜索状态”之类场景，
    /// 用于避免系统中明明还有任务，但所有 worker 都睡着了。
    fn notify_if_work_pending(&self) {
        for remote in &self.shared.remotes[..] {
            if !remote.steal.is_empty() {
                self.notify_parked_local();
                return;
            }
        }

        if !self.shared.inject.is_empty() {
            self.notify_parked_local();
        }
    }

    /// worker 退出 searching 状态时调用。
    ///
    /// 若当前 worker 是“最后一个仍在 searching 的 worker”，
    /// 那么它一旦找到任务，就应该尽快把系统重新扩张开来，通知别的休眠 worker 一起工作。
    ///
    /// 返回 `true` 表示成功唤醒了一个休眠 worker。
    fn transition_worker_from_searching(&self) -> bool {
        if self.shared.idle.transition_worker_from_searching() {
            // 最后一个搜索者找到了任务，通知另一个 worker
            self.notify_parked_local()
        } else {
            false
        }
    }

    /// worker 完成关闭后调用，把自己的 `core` 提交到 `shutdown_cores`。
    ///
    /// 之所以要等所有 worker 都把 core 交上来，是因为：
    ///
    /// - 本地 run_queue / lifo_slot 都藏在各自的 core 里
    /// - 只有拿到全部 core，才能保证最终清理不漏任务
    ///
    /// 最后一个提交 core 的 worker 负责执行最终清理：
    ///
    /// - 清空所有 core 的本地队列
    /// - 清空全局注入队列
    fn shutdown_core(&self, core: Box<Core>) {
        let mut cores = self.shared.shutdown_cores.lock();
        cores.push(core);

        // 等待所有 worker 都提交了 core
        if cores.len() != self.shared.remotes.len() {
            return;
        }

        debug_assert!(self.shared.owned.is_empty());

        // 最后一个 worker：执行最终清理
        for mut core in cores.drain(..) {
            core.shutdown(self);
        }

        // 清空全局注入队列（所有任务已在 pre_shutdown 中取消，直接 drop）
        while let Some(task) = self.next_remote_task() {
            drop(task);
        }
    }

    /// 比较两个 Handle 是否指向同一个调度器实例（指针比较）
    fn ptr_eq(&self, other: &Handle) -> bool {
        std::ptr::eq(self, other)
    }
}

impl Overflow<Arc<Handle>> for Handle {
    fn push(&self, task: task::Notified<Arc<Handle>>) {
        self.push_remote_task(task);
    }

    fn push_batch<I>(&self, iter: I)
    where
        I: Iterator<Item = task::Notified<Arc<Handle>>>,
    {
        unsafe {
            self.shared.inject.push_batch(self, iter);
        }
    }
}

pub(crate) struct InjectGuard<'a> {
    lock: crate::loom::sync::MutexGuard<'a, Synced>,
}

impl<'a> AsMut<inject::Synced> for InjectGuard<'a> {
    fn as_mut(&mut self) -> &mut inject::Synced {
        &mut self.lock.inject
    }
}

impl<'a> Lock<inject::Synced> for &'a Handle {
    type Handle = InjectGuard<'a>;

    fn lock(self) -> Self::Handle {
        InjectGuard {
            lock: self.shared.synced.lock(),
        }
    }
}

#[cfg(all(tokio_unstable, feature = "time"))]
/// Returned by [`Context::maintain_local_timers_before_parking`].
struct MaintainLocalTimer {
    park_duration: Option<Duration>,
    auto_advance_duration: Option<Duration>,
}

#[track_caller]
fn with_current<R>(f: impl FnOnce(Option<&Context>) -> R) -> R {
    use scheduler::Context::MultiThread;

    context::with_scheduler(|ctx| match ctx {
        Some(MultiThread(ctx)) => f(Some(ctx)),
        _ => f(None),
    })
}
