//! # 运行时唯一标识
//!
//! 这个类型是 Tokio 对“某个运行时实例”的轻量句柄标识。
//! 它不暴露具体分配策略，只保证在“当前仍存活的运行时集合”里唯一。
//!
//! ## 用途
//!
//! - `Handle::id()` 这类 API 向外暴露当前运行时身份
//! - 调试、日志、指标系统可据此区分不同 Runtime
//! - 不承诺单调递增，也不承诺能反映创建顺序

use std::fmt;
use std::num::NonZeroU64;

/// An opaque ID that uniquely identifies a runtime relative to all other currently
/// running runtimes.
///
/// # Notes
///
/// - Runtime IDs are unique relative to other *currently running* runtimes.
///   When a runtime completes, the same ID may be used for another runtime.
/// - Runtime IDs are *not* sequential, and do not indicate the order in which
///   runtimes are started or any other data.
/// - The runtime ID of the currently running task can be obtained from the
///   Handle.
///
/// # Examples
///
/// ```
/// # #[cfg(not(target_family = "wasm"))]
/// # {
/// use tokio::runtime::Handle;
///
/// #[tokio::main(flavor = "multi_thread", worker_threads = 4)]
/// async fn main() {
///   println!("Current runtime id: {}", Handle::current().id());
/// }
/// # }
/// ```
/// 运行时 ID 的实际存储。
///
/// 选择 `NonZeroU64` 有两个直接收益：
///
/// 1. 语义上排除 0 这个“未初始化”值
/// 2. 在某些包裹类型里可利用 niche 优化压缩布局
#[derive(Clone, Copy, Debug, Hash, Eq, PartialEq)]
pub struct Id(NonZeroU64);

impl Id {
    /// 基于一个非零整数构造运行时 ID。
    ///
    /// `impl Into<NonZeroU64>` 让调用方既可以直接传 `NonZeroU64`，
    /// 也可以传其他可转换的包装类型。
    pub(crate) fn new(integer: impl Into<NonZeroU64>) -> Self {
        Self(integer.into())
    }
}

impl fmt::Display for Id {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // 直接复用内部 `NonZeroU64` 的 Display 实现。
        self.0.fmt(f)
    }
}
