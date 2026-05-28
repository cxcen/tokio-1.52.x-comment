//! `LocalRuntime` 入口模块。
//!
//! # 边界
//!
//! `LocalRuntime` 对外暴露本地运行时类型和专属配置项；内部调度器目前复用
//! `current_thread` 实现，但额外允许在 runtime 自身上下文中 spawn `!Send` task。

mod runtime;

mod options;

pub use options::LocalOptions;
pub use runtime::LocalRuntime;
pub(super) use runtime::LocalRuntimeScheduler;
