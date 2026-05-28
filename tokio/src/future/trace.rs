//! tracing feature 下的异步值适配 trait。
//!
//! Tokio 的部分内部 API 只需要知道异步值当前是否绑定了 tracing span，而不关心它是否
//! 具体来自 `tracing::instrument::Instrumented`。该 trait 把“异步值本体”和“可查询 span
//! ID”合并成一个边界，避免调用方直接依赖 tracing 类型。

use std::future::Future;

/// 带有可选 tracing span ID 的异步值。
///
/// `id` 返回 `None` 表示当前异步值没有关联 span，调用方应把它视为普通异步值。
pub(crate) trait InstrumentedFuture: Future {
    fn id(&self) -> Option<tracing::Id>;
}

impl<F: Future> InstrumentedFuture for tracing::instrument::Instrumented<F> {
    fn id(&self) -> Option<tracing::Id> {
        // `Instrumented` 的 span 可能被禁用；tracing 会用 `None` 表达这种情况。
        self.span().id()
    }
}
