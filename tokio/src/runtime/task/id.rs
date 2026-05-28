// # 任务 ID 模块
//
// 每个 spawn 的任务都有一个全局唯一的 ID（在所有当前运行的任务中唯一）。
// 任务 ID 可以在以下情况下复用：
//
// 1. 任务本身已退出。
// 2. 没有活跃的 `JoinHandle` / `AbortHandle` 关联此任务。
//
// # 特性
//
// - 非顺序：ID 不反映任务的 spawn 顺序。
// - 非零：使用 `NonZeroU64`，允许 `Option<Id>` 的空间优化。
// - 全局单调递增（但允许回绕）。
//
// # 获取方式
//
// - 在任务内部：`tokio::task::id()` 或 `tokio::task::try_id()`。
// - 在任务外部：`JoinHandle::id()`。

use crate::runtime::context;

use std::{fmt, num::NonZeroU64};

/// # 任务 ID
///
/// 相对于所有当前正在运行的任务，`Id` 唯一标识一个任务。
///
/// 只有同时满足以下条件后，某个任务 ID 才可能被另一个任务复用：
///
/// 1. 原任务本身已经退出。
/// 2. 没有与该任务关联的活跃 [`JoinHandle`]。
///
/// 以下情况会被视为存在活跃 [`JoinHandle`]：
///
/// - 调用者显式持有 [`JoinHandle`]、[`AbortHandle`] 或
///   `tokio_util::task::AbortOnDropHandle`。
/// - 任务正被 [`JoinSet`] 或 `tokio_util::task::JoinMap` 跟踪。
///
/// # Notes
///
/// - 任务 ID **不是**顺序编号，也不表示任务 spawn 顺序、任务所在运行时或任何其它信息。
/// - 当前运行任务的 ID 可以在任务内部通过 [`task::try_id()`](crate::task::try_id())
///   和 [`task::id()`](crate::task::id()) 获取；也可以在任务外部通过
///   [`JoinHandle::id()`](crate::task::JoinHandle::id()) 获取。
///
/// [`JoinHandle`]: crate::task::JoinHandle
/// [`AbortHandle`]: crate::task::AbortHandle
/// [`JoinSet`]: crate::task::JoinSet
#[cfg_attr(docsrs, doc(cfg(all(feature = "rt"))))]
#[derive(Clone, Copy, Debug, Hash, Eq, PartialEq, PartialOrd, Ord)]
pub struct Id(pub(crate) NonZeroU64);

/// 返回当前正在运行任务的 [`Id`]。
///
/// # Panics
///
/// 如果在任务外调用，此函数会 panic。需要注意，`block_on` 调用本身没有任务 ID，
/// 因此在 `block_on` 内部直接调用此函数也会 panic。
///
/// 若需要不会 panic 的版本，请使用 [`task::try_id()`](crate::runtime::task::try_id())。
///
/// [task ID]: crate::task::Id
#[track_caller]
pub fn id() -> Id {
    context::current_task_id().expect("Can't get a task id when not inside a task")
}

/// 返回当前正在运行任务的 [`Id`]；若在任务外调用，则返回 `None`。
///
/// 此函数类似 [`task::id()`](crate::runtime::task::id())，区别是在任务上下文外调用时
/// 返回 `None` 而不是 panic。
///
/// [task ID]: crate::task::Id
#[track_caller]
pub fn try_id() -> Option<Id> {
    context::current_task_id()
}

impl fmt::Display for Id {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl Id {
    pub(crate) fn next() -> Self {
        use crate::loom::sync::atomic::{AtomicU64, Ordering::Relaxed};

        #[cfg(all(test, loom))]
        crate::loom::lazy_static! {
            static ref NEXT_ID: AtomicU64 = AtomicU64::new(1);
        }

        #[cfg(not(all(test, loom)))]
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);

        loop {
            let id = NEXT_ID.fetch_add(1, Relaxed);
            if let Some(id) = NonZeroU64::new(id) {
                return Self(id);
            }
        }
    }

    pub(crate) fn as_u64(&self) -> u64 {
        self.0.get()
    }
}
