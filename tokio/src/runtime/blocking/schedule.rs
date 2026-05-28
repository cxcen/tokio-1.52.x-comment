// 阻塞任务调度器（BlockingSchedule）
//
// `spawn_blocking` 任务使用此调度器，而非普通 scheduler `Handle`。
//
// # 设计特殊性
//
// 阻塞任务被包装成 Future 以复用 task harness，但它的 poll 会同步执行闭包并立即
// Ready，不会返回 Pending。因此调度语义不同：
//   - schedule：不应被调用，阻塞任务不会通过 waker 重新入队
//   - release：任务完成后的清理；test-util 模式下需要恢复 mock clock 自动推进
//
// # 内存管理技巧
//
// 阻塞任务不挂入 runtime 的 OwnedTasks 集合，而是通过 UnownedTask 与 JoinHandle
// 管理生命周期。BlockingSchedule 只提供 task harness 需要的 Schedule 接口。

#[cfg(feature = "test-util")]
use crate::runtime::scheduler;
use crate::runtime::task::{self, Task, TaskHarnessScheduleHooks};
use crate::runtime::Handle;

/// 阻塞任务专用调度器。
///
/// `spawn_blocking` 闭包会同步执行到完成，不会像普通 async task 一样挂起等待 waker。
/// 因此这个调度器不提供真正的重新调度能力，只承担 task harness 要求的收尾职责。
/// 此调度器主要用于：
///   1. 提供 task::Schedule trait 的实现（任务系统要求）
///   2. test-util 模式下管理时钟的自动推进
pub(crate) struct BlockingSchedule {
    /// test-util 模式下需要访问 runtime handle 来恢复 mock clock 自动推进。
    #[cfg(feature = "test-util")]
    handle: Handle,

    /// 任务终止回调，从 runtime scheduler handle 继承。
    hooks: TaskHarnessScheduleHooks,
}

impl BlockingSchedule {
    /// 创建阻塞任务调度器。
    ///
    /// test-util 模式下，阻塞任务执行期间禁止 current-thread mock clock 自动推进。
    ///
    /// 阻塞闭包可能长时间占用当前线程；若此时自动推进 mock clock，会让测试观察到
    /// 与真实阻塞行为不一致的时间流逝。
    #[cfg_attr(not(feature = "test-util"), allow(unused_variables))]
    pub(crate) fn new(handle: &Handle) -> Self {
        #[cfg(feature = "test-util")]
        {
            match &handle.inner {
                scheduler::Handle::CurrentThread(handle) => {
                    // 阻塞任务运行期间禁止 mock clock 自动推进。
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
    /// 返回 `None`，因为阻塞任务不在 `OwnedTasks` 中，无需从 owned list 移除。
    fn release(&self, _task: &Task<Self>) -> Option<Task<Self>> {
        #[cfg(feature = "test-util")]
        {
            match &self.handle.inner {
                scheduler::Handle::CurrentThread(handle) => {
                    // 允许 mock clock 继续自动推进，并唤醒 driver 重新检查时间状态。
                    handle.driver.clock.allow_auto_advance();
                    handle.driver.unpark();
                }
                #[cfg(feature = "rt-multi-thread")]
                scheduler::Handle::MultiThread(_) => {}
            }
        }
        None
    }

    /// 阻塞任务不会挂起，因此 `schedule` 不应被调用。
    ///
    /// 若被调用，说明 `BlockingTask` 返回了 `Pending` 或错误使用了 waker。
    fn schedule(&self, _task: task::Notified<Self>) {
        unreachable!("blocking tasks are not scheduled");
    }

    fn hooks(&self) -> TaskHarnessScheduleHooks {
        self.hooks.clone()
    }
}
