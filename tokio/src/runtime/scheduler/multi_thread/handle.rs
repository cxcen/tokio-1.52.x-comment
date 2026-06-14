//! 多线程调度器句柄。
//!
//! `Handle` 是多线程调度器对外暴露的“统一入口”。
//! 只要代码需要和多线程调度器交互，最后大多会落到 `Handle`：
//!
//! - spawn 新任务
//! - 任务被 wake 后重新入队
//! - 关闭调度器
//! - 唤醒空闲 worker
//! - 访问 driver / blocking spawner / task hooks
//!
//! 从结构上看，`Handle` 本身不保存某个单独 worker 的本地状态；
//! 它持有的是“整个线程池共享的中心状态”：
//!
//! - `shared: worker::Shared`
//!   - remotes
//!   - inject 全局注入队列
//!   - owned 任务所有权集合
//!   - idle 空闲协调器
//!   - shutdown / metrics / config 等共享信息
//! - `driver`
//!   - I/O / time driver 的共享句柄
//! - `blocking_spawner`
//!   - 阻塞线程池提交入口
//! - `task_hooks`
//!   - 任务生命周期 hook
//!
//! 另外，`Arc<Handle>` 还实现了 `task::Schedule` trait。
//! 这意味着任务系统在执行：
//!
//! - `Waker::wake`
//! - `yield_now`
//! - 任务完成后的 `release`
//!
//! 时，都可以直接把 `Arc<Handle>` 当作调度器来使用。

use crate::future::Future;
use crate::loom::sync::Arc;
use crate::runtime::scheduler::multi_thread::worker;
use crate::runtime::task::{Notified, Task, TaskHarnessScheduleHooks};
use crate::runtime::{
    blocking, driver,
    task::{self, JoinHandle, SpawnLocation},
    TaskHooks, TaskMeta, TimerFlavor,
};
use crate::util::RngSeedGenerator;

use std::fmt;
use std::num::NonZeroU64;

mod metrics;

cfg_taskdump! {
    mod taskdump;
}

#[cfg(all(tokio_unstable, feature = "time"))]
use crate::loom::sync::atomic::{AtomicBool, Ordering::SeqCst};

/// 多线程调度器句柄
///
/// 通过 `Arc<Handle>` 在所有 worker 线程与外部调用者之间共享。
///
/// 可以把它理解成“线程池级别的调度控制平面”：
///
/// - worker 拿它来协调彼此
/// - 任务系统拿它来完成调度回调
/// - runtime 拿它来触发 shutdown / metrics / spawn_blocking
pub(crate) struct Handle {
    /// 运行时名称（用于调试和指标）
    pub(super) name: Option<String>,

    /// 所有 worker 共享的调度器状态。
    ///
    /// 这是 `Handle` 最重要的字段；几乎所有真正影响调度结果的数据结构都挂在这里：
    ///
    /// - 每个 worker 的 remote 句柄
    /// - 全局注入队列
    /// - OwnedTasks
    /// - Idle 协调器
    /// - shutdown_cores
    /// - scheduler / worker 指标
    pub(super) shared: worker::Shared,

    /// 资源驱动器句柄（I/O 驱动器、时间驱动器）。
    ///
    /// 这里保存的是共享 `driver::Handle`，不是 `Driver` 本体。
    /// `Driver` 本体在 `park` 模块里通过 `TryLock` 被某个 worker 暂时持有，
    /// 而其他路径通过这个句柄完成：
    ///
    /// - `unpark`
    /// - park 期间的协作
    /// - 关闭时的 driver shutdown
    pub(crate) driver: driver::Handle,

    /// 阻塞线程池 spawner（用于 spawn_blocking）
    pub(crate) blocking_spawner: blocking::Spawner,

    /// 随机种子生成器。
    ///
    /// 不是直接给某个任务用，而是用于继续派生子随机序列，
    /// 供 worker 或其他多线程调度子系统初始化随机状态。
    pub(crate) seed_generator: RngSeedGenerator,

    /// 用户提供的任务生命周期 hooks（spawn、poll_start、poll_stop、terminate）
    pub(crate) task_hooks: TaskHooks,

    /// 定时器实现类型（Traditional 或 Alternative）
    #[cfg_attr(not(feature = "time"), allow(dead_code))]
    pub(crate) timer_flavor: TimerFlavor,

    /// 运行时是否正在关闭（仅 alternative timer 模式使用）
    #[cfg(all(tokio_unstable, feature = "time"))]
    pub(crate) is_shutdown: AtomicBool,
}

impl Handle {
    /// 把一个新的 Future 作为任务提交到线程池。
    ///
    /// 这是多线程调度器中 `tokio::spawn` 路径的最终入口之一。
    /// 它本身只做一层薄封装，真正的绑定和调度逻辑在 `bind_new_task`。
    pub(crate) fn spawn<F>(
        me: &Arc<Self>,
        future: F,
        id: task::Id,
        spawned_at: SpawnLocation,
    ) -> JoinHandle<F::Output>
    where
        F: crate::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        Self::bind_new_task(me, future, id, spawned_at)
    }

    /// 检查运行时是否处于关闭状态。
    ///
    /// 目前只在 alternative timer 相关逻辑中需要这类显式查询。
    #[cfg(all(tokio_unstable, feature = "time"))]
    pub(crate) fn is_shutdown(&self) -> bool {
        self.is_shutdown
            .load(crate::loom::sync::atomic::Ordering::SeqCst)
    }

    /// 关闭调度器。
    ///
    /// 这里做两件事：
    ///
    /// 1. 调用 `close()`，关闭全局注入队列并广播唤醒所有 worker
    /// 2. 在 alternative timer 模式下，把 `is_shutdown` 置为 true
    ///
    /// 需要注意，真正的“任务取消 + 本地队列/全局队列收尾”不在这里直接完成，
    /// 而是在各 worker 观察到关闭状态后进入各自的 shutdown 流程。
    pub(crate) fn shutdown(&self) {
        self.close();
        #[cfg(all(tokio_unstable, feature = "time"))]
        self.is_shutdown.store(true, SeqCst);
    }

    /// 绑定新任务并立即安排其进入调度体系。
    ///
    /// 这是“新任务从 Future 变成调度器管理对象”的关键入口。
    ///
    /// 主流程：
    ///
    /// 1. `OwnedTasks::bind`
    ///    - 分配任务对象
    ///    - 把任务挂到 `OwnedTasks` 里，建立运行时所有权
    ///    - 返回：
    ///      - `JoinHandle`
    ///      - `Option<Notified>`
    /// 2. 触发用户注册的 spawn hook
    /// 3. 若拿到了 `Notified`，则把任务提交进调度队列
    ///
    /// 为什么 `Notified` 是 `Option`：
    ///
    /// - `Some(Notified)`：运行时仍接受新任务，这个任务需要真正调度
    /// - `None`：运行时已经关闭，任务在绑定阶段就被拒绝/取消
    #[track_caller]
    pub(super) fn bind_new_task<T>(
        me: &Arc<Self>,
        future: T,
        id: task::Id,
        spawned_at: SpawnLocation,
    ) -> JoinHandle<T::Output>
    where
        T: Future + Send + 'static,
        T::Output: Send + 'static,
    {
        // `handle`
        // - 返回给调用方的 `JoinHandle`
        //
        // `notified`
        // - 初始调度用的已通知任务句柄
        // - 若为 `None`，表示任务没有进入正常调度路径
        let (handle, notified) = me.shared.owned.bind(future, me.clone(), id, spawned_at);

        // spawn hook 放在这里而不是调度完成之后，
        // 是因为“任务已成功绑定到 runtime”本身就是一个可观测事件。
        me.task_hooks.spawn(&TaskMeta {
            id,
            spawned_at,
            _phantom: Default::default(),
        });

        // 新任务第一次进入运行队列时，按“非 yield 模式”调度。
        me.schedule_option_task_without_yield(notified);

        handle
    }
}

/// 实现 task::Schedule trait，使 Arc<Handle> 可以作为任务的调度器。
///
/// 任务系统要求调度器至少回答几个问题：
///
/// - 任务完成后如何 release
/// - 任务被 wake 后如何重新 schedule
/// - yield_now 时如何以“让出执行权”的方式重新排队
/// - 任务 harness 需要哪些 hooks
///
/// 在多线程运行时里，这些回答都集中落在 `Arc<Handle>` 上。
impl task::Schedule for Arc<Handle> {
    /// 任务完成后从 OwnedTasks 中移除（释放所有权引用）。
    ///
    /// 返回 Some(task) 表示成功移除（调用者需要减少引用计数）；
    /// 返回 None 表示任务不在列表中（已被移除）。
    fn release(&self, task: &Task<Self>) -> Option<Task<Self>> {
        self.shared.owned.remove(task)
    }

    /// 将任务重新提交到运行队列（普通 wake 路径）。
    ///
    /// 这是 Waker::wake 的最终调用目标：
    ///   wake_by_val/wake_by_ref → RawTask::wake_by_val/wake_by_ref（进入 raw task）
    ///     → state 转换 → RawTask::schedule → vtable::schedule
    ///       → Schedule::schedule（此方法）
    fn schedule(&self, task: Notified<Self>) {
        self.schedule_task(task, false);
    }

    /// 返回任务 harness 运行时需要使用的 hooks。
    fn hooks(&self) -> TaskHarnessScheduleHooks {
        TaskHarnessScheduleHooks {
            task_terminate_callback: self.task_hooks.task_terminate_callback.clone(),
        }
    }

    /// 将任务以 yield 模式重新提交。
    ///
    /// 与普通 `schedule` 的关键差异在于：
    ///
    /// - 普通 `schedule` 可以走 LIFO 快路径
    /// - `yield_now` 必须让出执行权，因此要避免插回最高优先级槽位
    fn yield_now(&self, task: Notified<Self>) {
        self.schedule_task(task, true);
    }
}

impl Handle {
    /// 返回 `OwnedTasks` 的唯一 ID。
    ///
    /// 这个 ID 主要用于：
    ///
    /// - 断言某个任务是否归当前调度器所有
    /// - 防止任务跨调度器误执行
    pub(crate) fn owned_id(&self) -> NonZeroU64 {
        self.shared.owned.id
    }

    /// 返回运行时逻辑名称。
    pub(crate) fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("multi_thread::Handle { ... }").finish()
    }
}
