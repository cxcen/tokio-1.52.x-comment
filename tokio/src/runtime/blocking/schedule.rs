// 阻塞任务调度器（BlockingSchedule）
//
// spawn_blocking 任务使用此调度器，而非普通的 Arc<Handle>。
//
// # 设计特殊性
//
// 阻塞任务不是真正的 Future（它们是同步操作），因此调度语义不同：
//   - schedule：不应被调用（阻塞任务不会挂起，不需要重新调度）
//   - release：任务完成后的清理（test-util 模式下需要恢复时钟）
//
// # 内存管理技巧
//
// 为避免存储 Task 引用（阻塞任务不在 OwnedTasks 中），
// 使用 mem::forget 在 bind 时丢弃 Task，在 release 时重新构造。
// 这是一个有意为之的"泄漏"，通过 UnownedTask 的两个引用计数管理生命周期。

#[cfg(feature = "test-util")]
use crate::runtime::scheduler;
use crate::runtime::task::{self, Task, TaskHarnessScheduleHooks};
use crate::runtime::Handle;

/// 阻塞任务专用调度器。
///
/// 阻塞任务（spawn_blocking）不是真正的 Future，不会挂起，
/// 因此不需要实现真正的调度逻辑。
/// 此调度器主要用于：
///   1. 提供 task::Schedule trait 的实现（任务系统要求）
///   2. test-util 模式下管理时钟的自动推进
pub(crate) struct BlockingSchedule {
    /// test-util 模式下需要访问 Handle 来控制时钟
    #[cfg(feature = "test-util")]
    handle: Handle,
    /// 任务终止回调（从运行时 Handle 继承）
    hooks: TaskHarnessScheduleHooks,
}

impl BlockingSchedule {
    /// 创建阻塞任务调度器。
    ///
    /// test-util 模式下，阻塞任务执行期间禁止时钟自动推进，
    /// 防止时钟在阻塞操作期间意外前进。
    #[cfg_attr(not(feature = "test-util"), allow(unused_variables))]
    pub(crate) fn new(handle: &Handle) -> Self {
        #[cfg(feature = "test-util")]
        {
            match &handle.inner {
                scheduler::Handle::CurrentThread(handle) => {
                    // 禁止时钟自动推进（阻塞任务执行期间）
                    handle.driver.clock.inhibit_auto_advance();
                }
                #[cfg(feature = "rt-multi-thread")]
                scheduler::Handle::MultiThread(_) => {}
            }
        }
        BlockingSchedule {
            #[cfg(feature = "test-util")]
            handle: handle.clone(),
            hooks: TaskHarnessScheduleHooks {
                task_terminate_callback: handle.inner.hooks().task_terminate_callback.clone(),
            },
        }
    }
}

impl task::Schedule for BlockingSchedule {
    /// 阻塞任务完成后的清理。
    ///
    /// test-util 模式下恢复时钟自动推进并唤醒驱动器。
    /// 返回 None（阻塞任务不在 OwnedTasks 中，无需移除）。
    fn release(&self, _task: &Task<Self>) -> Option<Task<Self>> {
        #[cfg(feature = "test-util")]
        {
            match &self.handle.inner {
                scheduler::Handle::CurrentThread(handle) => {
                    // 恢复时钟自动推进
                    handle.driver.clock.allow_auto_advance();
                    handle.driver.unpark();
                }
                #[cfg(feature = "rt-multi-thread")]
                scheduler::Handle::MultiThread(_) => {}
            }
        }
        None
    }

    /// 阻塞任务不会挂起，因此 schedule 不应被调用。
    ///
    /// 若被调用，说明有 bug（阻塞任务不应产生 Waker 唤醒）。
    fn schedule(&self, _task: task::Notified<Self>) {
        unreachable!("blocking tasks are not scheduled");
    }

    fn hooks(&self) -> TaskHarnessScheduleHooks {
        self.hooks.clone()
    }
}
