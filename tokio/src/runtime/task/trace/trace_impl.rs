//! # 基于 `backtrace::trace` 与 collector 的 backtrace 实现
//!
//! 当前实现负责在 taskdump 采集期间捕获线性 backtrace，并把结果写入 `Trace`。
//! 未来可能会被拆分到独立的 `tokio-taskdump` crate。

use std::ptr;

use crate::runtime::task::trace::{trace_with, Trace, TraceMeta};

/// 使用默认的 `backtrace::trace` 实现进行采集。
#[inline(never)]
pub(super) fn capture<F, R>(f: F) -> (R, Trace)
where
    F: FnOnce() -> R,
{
    let mut trace = Trace::empty();

    let result = trace_with(f, |meta| trace_leaf(meta, &mut trace));

    (result, trace)
}

/// 通过 `backtrace::trace` 捕获一条 backtrace，并追加到 `trace`。
pub(crate) fn trace_leaf(meta: &TraceMeta, trace: &mut Trace) {
    let mut frames: Vec<backtrace::BacktraceFrame> = vec![];
    let mut above_leaf = false;

    if let Some(root_addr) = meta.root_addr {
        backtrace::trace(|frame| {
            let below_root = !ptr::eq(frame.symbol_address(), root_addr);

            if above_leaf && below_root {
                frames.push(frame.to_owned().into());
            }

            if ptr::eq(frame.symbol_address(), meta.trace_leaf_addr) {
                above_leaf = true;
            }

            below_root
        });
    }
    trace.push_backtrace(frames);
}
