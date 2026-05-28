//! I/O driver metrics 的轻量替身。
//!
//! 当启用 `net` 但未启用 `rt` 时，网络类型仍需要引用这些 metrics 类型，
//! 但完整的 runtime metrics 不会编译进来。因此这里提供 no-op 版本，
//! 而不是放到 `src/runtime/mock.rs` 中。

cfg_not_rt_and_metrics_and_net! {
    #[derive(Default)]
    pub(crate) struct IoDriverMetrics {}

    impl IoDriverMetrics {
        /// no-op：无 runtime 时不维护 fd 数量指标。
        pub(crate) fn incr_fd_count(&self) {}
        /// no-op：无 runtime 时不维护 fd 数量指标。
        pub(crate) fn dec_fd_count(&self) {}
        /// no-op：无 runtime 时不维护 ready event 数量指标。
        pub(crate) fn incr_ready_count_by(&self, _amt: u64) {}
    }
}

cfg_net! {
    cfg_rt! {
        cfg_unstable_metrics! {
            pub(crate) use crate::runtime::IoDriverMetrics;
        }
    }
}
