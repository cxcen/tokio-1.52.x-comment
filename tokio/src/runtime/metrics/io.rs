#![cfg_attr(not(feature = "net"), allow(dead_code))]

//! I/O driver metrics.
//!
//! # 计数语义
//!
//! 这些计数只用于 runtime metrics 观测，不参与调度同步。因此更新统一使用
//! `Relaxed` 原子序。

use crate::util::metric_atomics::MetricAtomicU64;
use std::sync::atomic::Ordering::Relaxed;

#[derive(Default)]
pub(crate) struct IoDriverMetrics {
    /// 已注册到 I/O driver 的 fd 次数。
    pub(super) fd_registered_count: MetricAtomicU64,

    /// 已从 I/O driver 注销的 fd 次数。
    pub(super) fd_deregistered_count: MetricAtomicU64,

    /// driver 分发的 ready 事件总数。
    pub(super) ready_count: MetricAtomicU64,
}

impl IoDriverMetrics {
    /// 记录一次 fd 注册。
    pub(crate) fn incr_fd_count(&self) {
        self.fd_registered_count.add(1, Relaxed);
    }

    /// 记录一次 fd 注销。
    pub(crate) fn dec_fd_count(&self) {
        self.fd_deregistered_count.add(1, Relaxed);
    }

    /// 累加本轮 poll 分发的 ready 事件数。
    pub(crate) fn incr_ready_count_by(&self, amt: u64) {
        self.ready_count.add(amt, Relaxed);
    }
}
