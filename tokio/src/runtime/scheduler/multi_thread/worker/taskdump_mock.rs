use super::{Core, Handle};

// # taskdump 关闭时的 worker trace 替身
//
// 未启用 `taskdump` feature 时，worker 维护流程仍会调用 `trace_core`。
// mock 实现保持相同接口，但直接归还 `Core`，不进入屏障、不窃取队列，也不生成 `Dump`。

impl Handle {
    /// no-op trace：直接返回传入的 `Core`。
    pub(super) fn trace_core(&self, core: Box<Core>) -> Box<Core> {
        core
    }
}
