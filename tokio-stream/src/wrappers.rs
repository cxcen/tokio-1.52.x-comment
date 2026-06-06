//! 为各类 Tokio 类型实现 `Stream` 的包装器。
//!
//! 本模块把 Tokio 中那些“能持续产出值”的类型（如 channel 接收端、定时器
//! `Interval`、信号、监听器、文件系统读目录等）适配成标准的 `Stream`，从而
//! 可以配合 [`StreamExt`](crate::StreamExt) 的组合器使用。各包装器都按对应
//! feature 进行门控，仅在相关 feature 启用时才编译并导出。

/// 包装器相关的错误类型。
pub mod errors {
    cfg_sync! {
        pub use crate::wrappers::broadcast::BroadcastStreamRecvError;
    }
}

// mpsc 有界/无界接收端的 Stream 包装器始终可用（不受 feature 门控）。
mod mpsc_bounded;
pub use mpsc_bounded::ReceiverStream;

mod mpsc_unbounded;
pub use mpsc_unbounded::UnboundedReceiverStream;

// `sync` feature：广播 channel 与 watch channel 的 Stream 包装器。
cfg_sync! {
    mod broadcast;
    pub use broadcast::BroadcastStream;

    mod watch;
    pub use watch::WatchStream;
}

// `signal` feature：操作系统信号的 Stream 包装器，按平台区分。
// Unix 下提供通用的 `SignalStream`；Windows 下提供 Ctrl-C 与 Ctrl-Break 两种
// 专用流。`loom` 测试构建下不编译这些依赖真实系统调用的实现。
cfg_signal! {
    #[cfg(all(unix, not(loom)))]
    mod signal_unix;
    #[cfg(all(unix, not(loom)))]
    pub use signal_unix::SignalStream;

    #[cfg(any(windows, docsrs))]
    mod signal_windows;
    #[cfg(any(windows, docsrs))]
    pub use signal_windows::{CtrlCStream, CtrlBreakStream};
}

// `time` feature：把周期性定时器 `Interval` 适配为 Stream。
cfg_time! {
    mod interval;
    pub use interval::IntervalStream;
}

// `net` feature：把 TCP/Unix 监听器的 `accept` 循环适配为产出连接的 Stream。
// 同样在 `loom` 构建下排除；Unix 域套接字监听器另需 `unix` 平台。
cfg_net! {
    #[cfg(not(loom))]
    mod tcp_listener;
    #[cfg(not(loom))]
    pub use tcp_listener::TcpListenerStream;

    #[cfg(all(unix, not(loom)))]
    mod unix_listener;
    #[cfg(all(unix, not(loom)))]
    pub use unix_listener::UnixListenerStream;
}

// `io-util` feature：`AsyncBufRead` 的按分隔/按行读取适配为 Stream。
cfg_io_util! {
    mod split;
    pub use split::SplitStream;

    mod lines;
    pub use lines::LinesStream;
}

// `fs` feature：把异步读目录适配为产出目录项的 Stream（`loom` 构建下排除）。
cfg_fs! {
    #[cfg(not(loom))]
    mod read_dir;
    #[cfg(not(loom))]
    pub use read_dir::ReadDirStream;
}
