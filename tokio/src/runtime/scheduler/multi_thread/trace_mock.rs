// # taskdump 关闭时的 trace 状态替身
//
// 未启用 `taskdump` feature 时，调度器仍需要能构造共享状态并在维护点检查
// `trace_requested`。mock 实现保持同样的最小接口，但永远表示“没有 trace 请求”。

pub(super) struct TraceStatus {}

impl TraceStatus {
    /// 构造 no-op trace 状态。
    pub(super) fn new(_: usize) -> Self {
        Self {}
    }

    /// 未启用 `taskdump` 时永远不触发 trace。
    pub(super) fn trace_requested(&self) -> bool {
        false
    }
}
