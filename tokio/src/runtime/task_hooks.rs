// 任务生命周期 Hooks（TaskHooks）
//
// 允许用户在任务的关键生命周期节点注册回调函数：
//   - task_spawn_callback：任务 spawn 时调用（before_spawn）
//   - task_terminate_callback：任务终止时调用（after_termination）
//   - before_poll_callback：任务 poll 开始前调用（tokio_unstable）
//   - after_poll_callback：任务 poll 结束后调用（tokio_unstable）
//
// # 使用场景
//
//   - 监控：统计任务数量、执行时间等指标
//   - 追踪：记录任务的创建和销毁事件
//   - 调试：在任务 poll 前后注入调试逻辑
//
// # 线程安全
//
// TaskCallback 是 Arc<dyn Fn(&TaskMeta<'_>) + Send + Sync + 'static>，
// 可以安全地在多个线程间共享。

use super::Config;
use std::marker::PhantomData;

impl TaskHooks {
    pub(crate) fn spawn(&self, meta: &TaskMeta<'_>) {
        if let Some(f) = self.task_spawn_callback.as_ref() {
            f(meta)
        }
    }

    #[allow(dead_code)]
    pub(crate) fn from_config(config: &Config) -> Self {
        Self {
            task_spawn_callback: config.before_spawn.clone(),
            task_terminate_callback: config.after_termination.clone(),
            #[cfg(tokio_unstable)]
            before_poll_callback: config.before_poll.clone(),
            #[cfg(tokio_unstable)]
            after_poll_callback: config.after_poll.clone(),
        }
    }

    #[cfg(tokio_unstable)]
    #[inline]
    pub(crate) fn poll_start_callback(&self, meta: &TaskMeta<'_>) {
        if let Some(poll_start) = &self.before_poll_callback {
            (poll_start)(meta);
        }
    }

    #[cfg(tokio_unstable)]
    #[inline]
    pub(crate) fn poll_stop_callback(&self, meta: &TaskMeta<'_>) {
        if let Some(poll_stop) = &self.after_poll_callback {
            (poll_stop)(meta);
        }
    }
}

/// 任务生命周期 hooks 集合（可克隆，通过 Arc 共享回调函数）
#[derive(Clone)]
pub(crate) struct TaskHooks {
    /// 任务 spawn 时的回调（before_spawn hook）
    pub(crate) task_spawn_callback: Option<TaskCallback>,
    /// 任务终止时的回调（after_termination hook）
    pub(crate) task_terminate_callback: Option<TaskCallback>,
    /// 任务 poll 开始前的回调（tokio_unstable）
    #[cfg(tokio_unstable)]
    pub(crate) before_poll_callback: Option<TaskCallback>,
    /// 任务 poll 结束后的回调（tokio_unstable）
    #[cfg(tokio_unstable)]
    pub(crate) after_poll_callback: Option<TaskCallback>,
}

/// Task metadata supplied to user-provided hooks for task events.
///
/// **Note**: This is an [unstable API][unstable]. The public API of this type
/// may break in 1.x releases. See [the documentation on unstable
/// features][unstable] for details.
///
/// [unstable]: crate#unstable-features
#[allow(missing_debug_implementations)]
#[cfg_attr(not(tokio_unstable), allow(unreachable_pub))]
pub struct TaskMeta<'a> {
    /// The opaque ID of the task.
    pub(crate) id: super::task::Id,
    /// The location where the task was spawned.
    #[cfg_attr(not(tokio_unstable), allow(unreachable_pub, dead_code))]
    pub(crate) spawned_at: crate::runtime::task::SpawnLocation,
    pub(crate) _phantom: PhantomData<&'a ()>,
}

impl<'a> TaskMeta<'a> {
    /// Return the opaque ID of the task.
    #[cfg_attr(not(tokio_unstable), allow(unreachable_pub, dead_code))]
    pub fn id(&self) -> super::task::Id {
        self.id
    }

    /// Return the source code location where the task was spawned.
    #[cfg(tokio_unstable)]
    pub fn spawned_at(&self) -> &'static std::panic::Location<'static> {
        self.spawned_at.0
    }
}

/// Runs on specific task-related events
pub(crate) type TaskCallback = std::sync::Arc<dyn Fn(&TaskMeta<'_>) + Send + Sync>;
