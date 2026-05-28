// # 调度器工具模块
//
// 这里放置只被 scheduler 内部使用的辅助实现。当前仅在
// `tokio_unstable + time + rt-multi-thread` 组合下暴露替代时间驱动的调度器集成逻辑。

#[cfg(all(tokio_unstable, feature = "time", feature = "rt-multi-thread"))]
pub(in crate::runtime) mod time_alt;
