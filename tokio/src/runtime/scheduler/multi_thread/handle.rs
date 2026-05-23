// 多线程调度器句柄（Handle）
//
// Handle 是多线程调度器对外暴露的核心接口，持有：
//   - 所有 worker 共享的 Shared 状态（运行队列、空闲协调器、任务列表）
//   - 资源驱动器句柄（I/O、时间）
//   - 阻塞线程池 spawner
//   - 任务生命周期 hooks
//
// 同时实现了 task::Schedule trait，使 Arc<Handle> 可以作为任务的调度器。
// 当任务的 Waker 被调用时，最终会通过 Schedule::schedule 将任务重新入队。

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
/// 通过 Arc<Handle> 在所有 worker 线程和外部调用者之间共享。
/// 实现了 task::Schedule trait，使其可以作为任务的调度器引用。
pub(crate) struct Handle {
    /// 运行时名称（用于调试和指标）
    pub(super) name: Option<String>,

    /// 所有 worker 共享的调度器状态（运行队列、空闲协调器、任务列表等）
    pub(super) shared: worker::Shared,

    /// 资源驱动器句柄（I/O 驱动器、时间驱动器）
    /// worker 线程通过此句柄 park 并等待 I/O/时间事件
    pub(crate) driver: driver::Handle,

    /// 阻塞线程池 spawner（用于 spawn_blocking）
    pub(crate) blocking_spawner: blocking::Spawner,

    /// 随机数生成器种子（用于初始化各 worker 的 FastRand）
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
    /// 将 Future 作为新任务 spawn 到线程池。
    ///
    /// 这是 tokio::spawn 调用链的终点，委托给 bind_new_task。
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

    /// 检查运行时是否正在关闭（仅 alternative timer 模式）
    #[cfg(all(tokio_unstable, feature = "time"))]
    pub(crate) fn is_shutdown(&self) -> bool {
        self.is_shutdown
            .load(crate::loom::sync::atomic::Ordering::SeqCst)
    }

    /// 关闭调度器：关闭注入队列并唤醒所有 worker
    pub(crate) fn shutdown(&self) {
        self.close();
        #[cfg(all(tokio_unstable, feature = "time"))]
        self.is_shutdown.store(true, SeqCst);
    }

    /// 绑定新任务并调度执行。
    ///
    /// 完整流程：
    ///   1. OwnedTasks::bind：分配任务内存（Cell<T,S>），绑定到 OwnedTasks 链表，
    ///      返回 (JoinHandle, Option<Notified>)
    ///      - 若 OwnedTasks 已关闭（运行时关闭中），返回 None，任务被立即取消
    ///   2. task_hooks.spawn：触发用户注册的 spawn hook
    ///   3. schedule_option_task_without_yield：将 Notified 提交到运行队列
    ///      - 若在 worker 线程上：放入本地队列（LIFO 槽或 run_queue）
    ///      - 否则：放入全局注入队列并唤醒一个休眠 worker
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
        // 分配任务内存，绑定到 OwnedTasks（若已关闭则立即取消）
        let (handle, notified) = me.shared.owned.bind(future, me.clone(), id, spawned_at);

        // 触发 spawn hook（用于监控、追踪等）
        me.task_hooks.spawn(&TaskMeta {
            id,
            spawned_at,
            _phantom: Default::default(),
        });

        // 将任务提交到运行队列（非 yield 模式）
        me.schedule_option_task_without_yield(notified);

        handle
    }
}

/// 实现 task::Schedule trait，使 Arc<Handle> 可以作为任务的调度器。
///
/// 任务的 Waker 被调用时，最终会通过此 trait 的 schedule 方法将任务重新入队。
impl task::Schedule for Arc<Handle> {
    /// 任务完成后从 OwnedTasks 中移除（释放所有权引用）。
    ///
    /// 返回 Some(task) 表示成功移除（调用者需要减少引用计数）；
    /// 返回 None 表示任务不在列表中（已被移除）。
    fn release(&self, task: &Task<Self>) -> Option<Task<Self>> {
        self.shared.owned.remove(task)
    }

    /// 将任务重新提交到运行队列（非 yield 模式）。
    ///
    /// 这是 Waker::wake 的最终调用目标：
    ///   wake_by_val/wake_by_ref → RawTask::wake_by_val/wake_by_ref
    ///     → state 转换 → RawTask::schedule → vtable::schedule
    ///       → Schedule::schedule（此方法）
    fn schedule(&self, task: Notified<Self>) {
        self.schedule_task(task, false);
    }

    /// 返回任务 harness 所需的 hooks（task_terminate_callback）
    fn hooks(&self) -> TaskHarnessScheduleHooks {
        TaskHarnessScheduleHooks {
            task_terminate_callback: self.task_hooks.task_terminate_callback.clone(),
        }
    }

    /// 将任务以 yield 模式重新提交（yield_now 时调用）。
    ///
    /// yield 模式下任务总是放入队列尾部（不使用 LIFO 槽），
    /// 确保其他任务有机会先执行。
    fn yield_now(&self, task: Notified<Self>) {
        self.schedule_task(task, true);
    }
}

impl Handle {
    /// 返回 OwnedTasks 的唯一 ID（用于验证任务归属）
    pub(crate) fn owned_id(&self) -> NonZeroU64 {
        self.shared.owned.id
    }

    /// 返回运行时名称
    pub(crate) fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("multi_thread::Handle { ... }").finish()
    }
}
