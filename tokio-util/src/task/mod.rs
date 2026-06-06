//! 用于派生（spawn）任务的额外工具集。
//!
//! 该模块汇集了一组建立在 `tokio::task` 之上的高层任务管理原语：
//!
//! - [`LocalPoolHandle`]：固定线程的本地任务池，用于执行 `!Send` 的 future。
//! - [`TaskTracker`]：跟踪一组任务是否全部退出，常配合 `CancellationToken` 实现优雅关闭。
//! - [`AbortOnDrop`] / [`AbortOnDropHandle`]：在句柄被 drop 时自动中止对应任务的包装器。
//! - [`JoinQueue`]：按 FIFO（先派生先返回）顺序收割任务结果的队列。
//! - [`JoinMap`]：把任务与哈希键关联，可按键中止 / 查询任务（需 `join-map` feature）。
//!
//! 本模块仅在启用 `rt` feature 时可用。注意：启用 `join-map` feature 会自动连带启用
//! `rt` feature。

cfg_rt! {
    mod spawn_pinned;
    pub use spawn_pinned::LocalPoolHandle;

    pub mod task_tracker;
    #[doc(inline)]
    pub use task_tracker::TaskTracker;

    mod abort_on_drop;
    pub use abort_on_drop::{AbortOnDrop, AbortOnDropHandle};

    mod join_queue;
    pub use join_queue::JoinQueue;
}

#[cfg(feature = "join-map")]
mod join_map;
#[cfg(feature = "join-map")]
#[cfg_attr(docsrs, doc(cfg(feature = "join-map")))]
pub use join_map::{JoinMap, JoinMapKeys};
