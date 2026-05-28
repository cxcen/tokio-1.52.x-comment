// 阻塞线程池模块（blocking）
//
// 为 `spawn_blocking` 提供专用线程池，将阻塞操作从异步运行时线程中隔离出去。
// 当 `blocking` feature 未启用时，这些 API 是空壳（shell），
// 通过条件编译隔离复杂性。

//! 封装 `Runtime` 集成阻塞线程池所需的内部 API。
//!
//! 启用 `blocking` feature 时，这里提供真正的阻塞线程池、任务包装器和关闭通道；
//! 未启用时，对外只保留最小 shell，避免其他 runtime 代码到处散落条件编译。

mod pool;
pub(crate) use pool::{spawn_blocking, BlockingPool, Spawner};

cfg_fs! {
    pub(crate) use pool::spawn_mandatory_blocking;
}

cfg_trace! {
    pub(crate) use pool::Mandatory;
}

mod schedule;
mod shutdown;
mod task;
pub(crate) use task::BlockingTask;

use crate::runtime::Builder;

/// 根据 runtime builder 配置创建阻塞线程池。
///
/// `thread_cap` 由 runtime 构造流程计算，表示阻塞线程池允许创建的最大线程数。
pub(crate) fn create_blocking_pool(builder: &Builder, thread_cap: usize) -> BlockingPool {
    BlockingPool::new(builder, thread_cap)
}
