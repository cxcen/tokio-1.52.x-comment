// task/spawn.rs — tokio::spawn 的公开入口
//
// 完整的 spawn 调用链：
//
//   tokio::spawn(future)                                     ← 公开入口
//     └─ spawn_inner(future, meta)                           ← 内部入口
//           └─ context::with_current(|handle| handle.spawn(task, id, spawned_at)) ← 读取当前 Handle
//                 └─ Handle::bind_new_task(me, future, id, spawned_at) ← 绑定新任务
//                       ├─ OwnedTasks::bind(future, scheduler, id)   ← 分配任务内存，绑定到 OwnedTasks
//                       ├─ task_hooks.spawn(...)                      ← 触发 spawn hook
//                       └─ schedule_option_task_without_yield(notified) ← 将 Notified 提交到运行队列

use crate::runtime::BOX_FUTURE_THRESHOLD;
use crate::task::JoinHandle;
use crate::util::trace::SpawnMeta;

use std::future::Future;

cfg_rt! {
    /// 创建一个新的异步任务，返回 [`JoinHandle`]。
    ///
    /// 调用 `spawn` 后，任务立即在后台开始运行，无需 await 返回的 `JoinHandle`。
    ///
    /// # 大 Future 的自动装箱
    ///
    /// 若 Future 的大小超过 `BOX_FUTURE_THRESHOLD`（默认 2048 字节），
    /// 会自动将其装箱（`Box::pin`）再传入 `spawn_inner`，
    /// 避免在栈上移动大型 Future 带来的性能开销。
    ///
    /// # 保证
    ///
    /// - spawn 不会同步 poll 任务（持锁时 spawn 不会死锁）
    /// - 运行时关闭时，所有未完成的任务都会被 drop（无论其生命周期）
    ///
    /// # 何时 panic
    ///
    /// 在 Tokio 运行时上下文之外调用时 panic。
    #[track_caller]
    pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let fut_size = std::mem::size_of::<F>();
        if fut_size > BOX_FUTURE_THRESHOLD {
            // Future 太大，装箱后再 spawn，避免栈上大对象移动。
            spawn_inner(Box::pin(future), SpawnMeta::new_unnamed(fut_size))
        } else {
            spawn_inner(future, SpawnMeta::new_unnamed(fut_size))
        }
    }

    /// spawn 的内部实现（对外不可见）。
    ///
    /// 步骤：
    ///   1. 若启用 taskdump，用 Trace::root 包装 future（用于任务追踪）
    ///   2. 分配任务 ID（全局单调递增）
    ///   3. 用 trace::task 包装 future（用于 tracing 集成）
    ///   4. 通过当前运行时 Handle 的 spawn 方法绑定并调度任务
    #[track_caller]
    pub(super) fn spawn_inner<T>(future: T, meta: SpawnMeta<'_>) -> JoinHandle<T::Output>
    where
        T: Future + Send + 'static,
        T::Output: Send + 'static,
    {
        use crate::runtime::{context, task};

        // taskdump 支持：用 Trace::root 包装 future，使其可被追踪。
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
        let future = task::trace::Trace::root(future);

        // 分配全局唯一的任务 ID。
        let id = task::Id::next();
        // 用 tracing 包装 future，在 tracing feature 下记录 poll 事件。
        let task = crate::util::trace::task(future, "task", meta, id.as_u64());

        // 通过当前运行时 Handle 绑定并调度任务。
        // with_current 从线程局部变量获取当前运行时 Handle。
        match context::with_current(|handle| handle.spawn(task, id, meta.spawned_at)) {
            Ok(join_handle) => join_handle,
            Err(e) => panic!("{}", e),
        }
    }
}
