// 调度器运行时配置（Config）
//
// 存储运行时构建时的配置选项，在调度器初始化后不可变。
// 通过 RuntimeBuilder 设置，传递给调度器的 Core/Shared 结构体。

#![cfg_attr(
    any(not(all(tokio_unstable, feature = "full")), target_family = "wasm"),
    allow(dead_code)
)]
use crate::runtime::{Callback, TaskCallback};
use crate::util::RngSeedGenerator;

pub(crate) struct Config {
    /// 多少个 tick 后从全局/远程队列拉取 task？
    pub(crate) global_queue_interval: Option<u32>,

    /// 多少个 tick 后让出给 driver 处理 timer 和 I/O 事件？
    pub(crate) event_interval: u32,

    /// worker park 自身前后的回调：这里是 park 前回调。
    pub(crate) before_park: Option<Callback>,

    /// worker unpark 自身后的回调。
    pub(crate) after_unpark: Option<Callback>,

    /// 在每个 task spawn 前运行。
    pub(crate) before_spawn: Option<TaskCallback>,

    /// 在每个 task terminated 后运行。
    pub(crate) after_termination: Option<TaskCallback>,

    /// 在每次 poll 前运行。
    #[cfg(tokio_unstable)]
    pub(crate) before_poll: Option<TaskCallback>,

    /// 在每次 poll 后运行。
    #[cfg(tokio_unstable)]
    pub(crate) after_poll: Option<TaskCallback>,

    /// 多线程 scheduler 包含一个每 worker 一个的 LIFO 槽，用于存储最近调度的 task。
    /// 这可以改善某些使用模式，尤其是 task 之间的消息传递。不过，该 LIFO 槽目前不可窃取。
    ///
    /// 最终，LIFO 槽**会**变为可窃取；但作为过渡方案，这个 unstable 选项允许用户禁用
    /// LIFO task。
    pub(crate) disable_lifo_slot: bool,

    /// 随机数生成器 seed，用于配置 runtime 以确定性方式运行。
    pub(crate) seed_generator: RngSeedGenerator,

    /// 如何构建 poll time histogram。
    pub(crate) metrics_poll_count_histogram: Option<crate::runtime::HistogramBuilder>,

    #[cfg(tokio_unstable)]
    /// 如何响应未处理的 task panic。
    pub(crate) unhandled_panic: crate::runtime::UnhandledPanic,

    /// 如果为 `true`，当 worker 线程从 poll I/O driver 转为 poll 自己的 task 时，
    /// 会唤醒一个空闲 worker（需要 `tokio_unstable`）。
    pub(crate) enable_eager_driver_handoff: bool,
}
