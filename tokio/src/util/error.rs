// 部分 feature 组合不会使用这些常量。
#![cfg_attr(not(feature = "full"), allow(dead_code))]

/// 表示 Tokio context 尚未建立的错误字符串。
pub(crate) const CONTEXT_MISSING_ERROR: &str =
    "there is no reactor running, must be called from the context of a Tokio 1.x runtime";

/// 表示 Tokio context 正在关闭，无法再驱动 timer 的错误字符串。
pub(crate) const RUNTIME_SHUTTING_DOWN_ERROR: &str =
    "A Tokio 1.x context was found, but it is being shutdown.";

/// 表示 Tokio context 所在线程局部变量已被销毁，因此不可用的错误字符串。
///
/// 这通常只会发生在其它线程局部对象的析构过程中。
pub(crate) const THREAD_LOCAL_DESTROYED_ERROR: &str =
    "The Tokio context thread-local variable has been destroyed.";
