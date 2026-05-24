//! 多线程运行时调度器总入口。
//!
//! 这一层本身代码不多，但它把多线程调度器拆成了几组关键部件：
//!
//! - `worker`：真正执行任务的 worker 线程与主循环
//! - `queue`：本地工作窃取队列
//! - `park`：worker 休眠/唤醒与 driver 持有逻辑
//! - `idle`：空闲 worker 协调
//! - `overflow`：本地队列溢出时的处理
//! - `stats` / `counters`：调度统计与内部观测
//! - `handle`：对外暴露给 runtime / task 系统的调度句柄
//!
//! 从调用链上看，多线程运行时的构造路径大致是：
//!
//! 1. `Builder::build_threaded_runtime`
//! 2. `MultiThread::new`
//! 3. `worker::create`
//! 4. 返回：
//!    - `MultiThread`：供 `Runtime` 持有的调度器外壳
//!    - `Arc<Handle>`：对外共享的调度器句柄
//!    - `Launch`：真正负责把 worker 线程拉起来的启动句柄
//!
//! 而运行阶段的核心入口主要是：
//!
//! - `block_on`：把当前线程作为运行时入口线程接入整个线程池
//! - `shutdown`：通过 `Handle` 通知所有 worker 进入关闭流程

mod counters;
use counters::Counters;

mod handle;
pub(crate) use handle::Handle;

mod overflow;
pub(crate) use overflow::Overflow;

mod idle;
use self::idle::Idle;

mod stats;
pub(crate) use stats::Stats;

mod park;
pub(crate) use park::{Parker, Unparker};

pub(crate) mod queue;

mod worker;
pub(crate) use worker::{Context, Launch, Shared};

cfg_taskdump! {
    mod trace;
    use trace::TraceStatus;

    pub(crate) use worker::Synced;
}

cfg_not_taskdump! {
    mod trace_mock;
    use trace_mock::TraceStatus;
}

pub(crate) use worker::block_in_place;

use crate::loom::sync::Arc;
use crate::runtime::{
    blocking,
    driver::{self, Driver},
    scheduler, Config, TimerFlavor,
};
use crate::util::RngSeedGenerator;

use std::fmt;
use std::future::Future;

/// Work-stealing based thread pool for executing futures.
pub(crate) struct MultiThread;

// ===== impl MultiThread =====

impl MultiThread {
    /// 创建多线程调度器。
    ///
    /// ### 参数含义
    ///
    /// - `size`
    ///   - worker 线程数量
    /// - `driver`
    ///   - I/O / time 驱动器本体，最终会交给 parker 体系管理
    /// - `driver_handle`
    ///   - driver 的共享句柄，供调度器其他部分访问
    /// - `blocking_spawner`
    ///   - 阻塞线程池的提交入口
    /// - `seed_generator`
    ///   - 多线程调度器内部再继续派生随机数的来源
    /// - `config`
    ///   - 调度器配置（event interval、hooks、metrics 等）
    /// - `timer_flavor`
    ///   - 定时器实现 flavor
    /// - `name`
    ///   - 运行时逻辑名称
    ///
    /// ### 返回值
    ///
    /// 返回一个三元组：
    ///
    /// - `MultiThread`
    ///   - 供 `Runtime` 持有的调度器壳对象
    /// - `Arc<Handle>`
    ///   - 对外共享的调度器句柄
    /// - `Launch`
    ///   - 延迟启动 worker 线程的句柄
    ///
    /// 这里特意把“创建结构”和“真正拉起线程”拆开，是为了让上层先把
    /// `Runtime` / `Handle` 等上下文准备完整，再开始启动 worker。
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        size: usize,
        driver: Driver,
        driver_handle: driver::Handle,
        blocking_spawner: blocking::Spawner,
        seed_generator: RngSeedGenerator,
        config: Config,
        timer_flavor: TimerFlavor,
        name: Option<String>,
    ) -> (MultiThread, Arc<Handle>, Launch) {
        // `Parker` 把底层 driver 包起来，负责：
        // - worker 休眠/唤醒
        // - 与 I/O / time driver 的协同
        let parker = Parker::new(driver);

        // 真实的 worker、共享状态与启动句柄都在 `worker::create` 里构造。
        let (handle, launch) = worker::create(
            size,
            parker,
            driver_handle,
            blocking_spawner,
            seed_generator,
            config,
            timer_flavor,
            name,
        );

        (MultiThread, handle, launch)
    }

    /// 在当前线程上阻塞等待一个 Future 完成。
    ///
    /// 需要区分两类工作：
    ///
    /// - 传进来的“根 Future”会在当前线程上作为 `block_on` 入口被驱动
    /// - 它内部再 `spawn` 出去的任务，则会交给整个 worker 线程池调度
    ///
    /// 这也是多线程运行时里 `block_on` 的典型语义：
    /// 当前线程负责“接入运行时并等待结果”，线程池负责“并发执行任务”。
    pub(crate) fn block_on<F>(&self, handle: &scheduler::Handle, future: F) -> F::Output
    where
        F: Future,
    {
        // `enter_runtime(..., true, ...)` 的作用是：
        // - 把当前线程标记为已进入该运行时
        // - 允许此线程执行运行时相关的阻塞等待逻辑
        crate::runtime::context::enter_runtime(handle, true, |blocking| {
            blocking.block_on(future).expect("failed to park thread")
        })
    }

    /// 关闭多线程调度器。
    ///
    /// `Runtime::drop` / `shutdown_*` 最终都会走到这里，
    /// 再继续委托给真正的多线程 `Handle` 执行关闭广播与回收。
    pub(crate) fn shutdown(&mut self, handle: &scheduler::Handle) {
        match handle {
            scheduler::Handle::MultiThread(handle) => handle.shutdown(),
            _ => panic!("expected MultiThread scheduler"),
        }
    }
}

impl fmt::Debug for MultiThread {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("MultiThread").finish()
    }
}
