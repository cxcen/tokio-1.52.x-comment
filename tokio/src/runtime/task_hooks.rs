// # 任务生命周期 Hooks（`TaskHooks`）
//
// 允许用户在任务的关键生命周期节点注册回调函数：
//
// - `task_spawn_callback`：任务 spawn 时调用，对应 `before_spawn`
// - `task_terminate_callback`：任务终止时调用，对应 `after_termination`
// - `before_poll_callback`：任务 poll 开始前调用，仅 `tokio_unstable`
// - `after_poll_callback`：任务 poll 结束后调用，仅 `tokio_unstable`
//
// # 使用场景
//
// - 监控：统计任务数量、执行时间等指标
// - 追踪：记录任务的创建和销毁事件
// - 调试：在任务 poll 前后注入调试逻辑
//
// # 线程安全
//
// `TaskCallback` 是 `Arc<dyn Fn(&TaskMeta<'_>) + Send + Sync + 'static>`，
// 可以安全地在多个 worker 线程间共享。

use super::Config;
use std::marker::PhantomData;

impl TaskHooks {
    /// 运行 task spawn hook。
    ///
    /// hook 由 runtime builder 配置，调度器在生成 task 元数据后调用这里。
    pub(crate) fn spawn(&self, meta: &TaskMeta<'_>) {
        if let Some(f) = self.task_spawn_callback.as_ref() {
            f(meta)
        }
    }

    #[allow(dead_code)]
    /// 从 runtime `Config` 中克隆 hook。
    ///
    /// 回调本体都存放在 `Arc` 中，因此这里复制的是共享所有权，不复制闭包状态。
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
    /// 在 task poll 之前运行 `tokio_unstable` hook。
    pub(crate) fn poll_start_callback(&self, meta: &TaskMeta<'_>) {
        if let Some(poll_start) = &self.before_poll_callback {
            (poll_start)(meta);
        }
    }

    #[cfg(tokio_unstable)]
    #[inline]
    /// 在 task poll 之后运行 `tokio_unstable` hook。
    pub(crate) fn poll_stop_callback(&self, meta: &TaskMeta<'_>) {
        if let Some(poll_stop) = &self.after_poll_callback {
            (poll_stop)(meta);
        }
    }
}

/// 任务生命周期 hooks 集合。
///
/// 每个字段都是可选回调。`TaskHooks` 可克隆，因为具体闭包通过 `Arc` 共享。
#[derive(Clone)]
pub(crate) struct TaskHooks {
    /// 任务 spawn 时的回调，对应 `before_spawn` hook。
    pub(crate) task_spawn_callback: Option<TaskCallback>,

    /// 任务终止时的回调，对应 `after_termination` hook。
    pub(crate) task_terminate_callback: Option<TaskCallback>,

    /// 任务 poll 开始前的回调，仅在 `tokio_unstable` 下启用。
    #[cfg(tokio_unstable)]
    pub(crate) before_poll_callback: Option<TaskCallback>,

    /// 任务 poll 结束后的回调，仅在 `tokio_unstable` 下启用。
    #[cfg(tokio_unstable)]
    pub(crate) after_poll_callback: Option<TaskCallback>,
}

/// 提供给用户自定义 task hook 的元数据。
///
/// # 生命周期
///
/// `TaskMeta` 只在 hook 调用期间有效。它暴露 task id 和 spawn 位置，
/// 不允许 hook 持有 task 本体或影响调度器所有权。
///
/// **Note**: This is an [unstable API][unstable]. The public API of this type
/// may break in 1.x releases. See [the documentation on unstable
/// features][unstable] for details.
///
/// [unstable]: crate#unstable-features
#[allow(missing_debug_implementations)]
#[cfg_attr(not(tokio_unstable), allow(unreachable_pub))]
pub struct TaskMeta<'a> {
    /// task 的不透明 ID。
    pub(crate) id: super::task::Id,

    /// task 被 spawn 的源码位置。
    #[cfg_attr(not(tokio_unstable), allow(unreachable_pub, dead_code))]
    pub(crate) spawned_at: crate::runtime::task::SpawnLocation,

    /// 将公开类型绑定到 hook 调用生命周期，避免被误认为可长期保存。
    pub(crate) _phantom: PhantomData<&'a ()>,
}

impl<'a> TaskMeta<'a> {
    /// 返回 task 的不透明 ID。
    #[cfg_attr(not(tokio_unstable), allow(unreachable_pub, dead_code))]
    pub fn id(&self) -> super::task::Id {
        self.id
    }

    /// 返回 task 被 spawn 的源码位置。
    #[cfg(tokio_unstable)]
    pub fn spawned_at(&self) -> &'static std::panic::Location<'static> {
        self.spawned_at.0
    }
}

/// 在特定 task 生命周期事件上运行的回调类型。
pub(crate) type TaskCallback = std::sync::Arc<dyn Fn(&TaskMeta<'_>) + Send + Sync>;
