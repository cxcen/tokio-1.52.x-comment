// 本模块集中定义一组 `cfg_*!` 宏。每个宏接收若干个 item（函数、类型、`impl`、子模块等），
// 并为它们统一加上两类属性：
//
// * `#[cfg(feature = "...")]`——真正的条件编译开关，控制这些 item 是否被编译进 crate；
// * `#[cfg_attr(docsrs, doc(cfg(...)))]`——仅在 docs.rs 构建（`--cfg docsrs`）时生效，
//   让生成的文档页面标注「该 API 需要某 feature」的徽标，方便使用者知道要启用哪个 feature。
//
// 这样做的好处是把「某段代码属于哪个 feature」的声明收拢到调用点一次书写，避免在每个
// item 上重复抄写这两行属性，也降低了 feature 标注与文档徽标不一致的风险。

// 包裹 `codec` feature 下的 item（编解码框架 `Framed`/`Decoder`/`Encoder` 等）。
macro_rules! cfg_codec {
    ($($item:item)*) => {
        $(
            #[cfg(feature = "codec")]
            #[cfg_attr(docsrs, doc(cfg(feature = "codec")))]
            $item
        )*
    }
}

// 包裹 `compat` feature 下的 item（`tokio::io` 与 `futures-io` 的互转适配层）。
macro_rules! cfg_compat {
    ($($item:item)*) => {
        $(
            #[cfg(feature = "compat")]
            #[cfg_attr(docsrs, doc(cfg(feature = "compat")))]
            $item
        )*
    }
}

// 包裹同时需要 `net` 与 `codec` 两个 feature 的 item（如 `UdpFramed`、`Listener` 等
// 网络 + 编解码组合工具）。两个 feature 缺一不可。
macro_rules! cfg_net {
    ($($item:item)*) => {
        $(
            #[cfg(all(feature = "net", feature = "codec"))]
            #[cfg_attr(docsrs, doc(cfg(all(feature = "net", feature = "codec"))))]
            $item
        )*
    }
}

// 包裹 `io` feature 下的 item（`StreamReader`、`ReaderStream`、`SyncIoBridge` 等 I/O 工具）。
macro_rules! cfg_io {
    ($($item:item)*) => {
        $(
            #[cfg(feature = "io")]
            #[cfg_attr(docsrs, doc(cfg(feature = "io")))]
            $item
        )*
    }
}

// 注意：`cfg_io_util` 本身被包在 `cfg_io!` 里定义，意味着它只有在 `io` feature 开启时
// 才存在。被它包裹的 item 进一步要求 `io-util` feature——即 `io` 与 `io-util` 同时开启
// 才会编译。这种「宏中定义宏」的嵌套表达了 feature 间的依赖层级。
cfg_io! {
    macro_rules! cfg_io_util {
        ($($item:item)*) => {
            $(
                #[cfg(feature = "io-util")]
                #[cfg_attr(docsrs, doc(cfg(feature = "io-util")))]
                $item
            )*
        }
    }
}

// 包裹 `rt` feature 下的 item（依赖 Tokio 运行时的工具，如 `TokioContext`、`task` 模块）。
macro_rules! cfg_rt {
    ($($item:item)*) => {
        $(
            #[cfg(feature = "rt")]
            #[cfg_attr(docsrs, doc(cfg(feature = "rt")))]
            $item
        )*
    }
}

// 与 `cfg_rt!` 互补：包裹**未开启** `rt` feature 时才编译的 item。常用于为缺失运行时
// 的情况提供一个轻量替身实现（例如 `util::mod` 中的 `poll_proceed`）。这里无需 `doc(cfg)`
// 徽标，因为这些是 fallback 而非对外宣传的 feature 化 API。
macro_rules! cfg_not_rt {
    ($($item:item)*) => {
        $(
            #[cfg(not(feature = "rt"))]
            $item
        )*
    }
}

// 包裹 `time` feature 下的 item（`DelayQueue`，以及 `FutureExt::timeout`/`timeout_at` 等）。
macro_rules! cfg_time {
    ($($item:item)*) => {
        $(
            #[cfg(feature = "time")]
            #[cfg_attr(docsrs, doc(cfg(feature = "time")))]
            $item
        )*
    }
}
