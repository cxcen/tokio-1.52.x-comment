#![allow(
    clippy::cognitive_complexity,
    clippy::large_enum_variant,
    clippy::module_inception,
    clippy::needless_doctest_main
)]
#![warn(
    missing_debug_implementations,
    missing_docs,
    rust_2018_idioms,
    unreachable_pub
)]
#![deny(unused_must_use, unsafe_op_in_unsafe_fn)]
#![doc(test(
    no_crate_inject,
    attr(deny(warnings, rust_2018_idioms), allow(dead_code, unused_variables))
))]
// loom 是内部实现细节。
// 不要显示“仅在非 loom 下可用”的标签。
#![cfg_attr(docsrs, doc(auto_cfg(hide(loom))))]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, allow(unused_attributes))]
#![cfg_attr(loom, allow(dead_code, unreachable_pub))]
#![cfg_attr(windows, allow(rustdoc::broken_intra_doc_links))]

//! 用于编写可靠网络应用、同时不牺牲速度的运行时。
//!
//! Tokio 是一个事件驱动的非阻塞 I/O 平台，用于使用 Rust 编程语言编写异步应用。
//! 从高层看，它提供几个主要组件：
//!
//! * 用于[处理异步任务][tasks]的工具，包括[同步原语和 channel][sync]，
//!   以及[超时、休眠和间隔定时器][time]。
//! * 用于[执行异步 I/O][io] 的 API，包括 [TCP 和 UDP][net] socket、
//!   [文件系统][fs]操作，以及 [process] 和 [signal] 管理。
//! * 用于执行异步代码的[运行时][runtime]，包括任务调度器、由操作系统事件队列
//!   （`epoll`、`kqueue`、`IOCP` 等）支撑的 I/O driver，以及高性能定时器。
//!
//! 入门指南级别的文档可在 [website] 查看。
//!
//! [tasks]: #working-with-tasks
//! [sync]: crate::sync
//! [time]: crate::time
//! [io]: #asynchronous-io
//! [net]: crate::net
//! [fs]: crate::fs
//! [process]: crate::process
//! [signal]: crate::signal
//! [fs]: crate::fs
//! [runtime]: crate::runtime
//! [website]: https://tokio.rs/tokio/tutorial
//!
//! # Tokio 概览
//!
//! Tokio 由多个模块组成，提供在 Rust 中实现异步应用所需的一系列核心功能。
//! 本节会快速浏览 Tokio，并总结主要 API 及其用途。
//!
//! 最简单的入门方式是启用所有功能。可以通过启用 `full` feature flag 实现：
//!
//! ```toml
//! tokio = { version = "1", features = ["full"] }
//! ```
//!
//! ### 编写应用
//!
//! Tokio 很适合编写应用；在这种场景下，大多数用户通常不需要太担心应该选择哪些
//! feature。如果不确定，建议使用 `full`，避免构建应用时遇到缺少 API 的障碍。
//!
//! #### 示例
//!
//! 下面展示使用 Tokio 的最快入门配置。
//!
//! ```toml
//! tokio = { version = "1", features = ["full"] }
//! ```
//!
//! ### 编写库
//!
//! 作为库作者，目标应是在 Tokio 基础上提供尽可能轻量的 crate。为此，应只启用确实
//! 需要的 feature。这样用户引入你的 crate 时，无需同时启用不必要的 Tokio 功能。
//!
//! #### 示例
//!
//! 下面展示一个库只需要 `tokio::spawn` 和 `TcpStream` 时，可以如何引入 feature。
//!
//! ```toml
//! tokio = { version = "1", features = ["rt", "net"] }
//! ```
//!
//! ## 处理任务
//!
//! Rust 中的异步程序围绕一种轻量、非阻塞的执行单元展开，这种单元称为
//! [_任务_][tasks]。[`tokio::task`] 模块提供处理任务的重要工具：
//!
//! * [`spawn`] 函数和 [`JoinHandle`] 类型，分别用于在 Tokio runtime 上调度新任务，
//!   以及等待已生成任务的输出。
//! * 在异步任务上下文中[运行阻塞操作][blocking]的函数。
//!
//! 只有启用 `"rt"` feature flag 时，才会提供 [`tokio::task`] 模块。
//!
//! [tasks]: task/index.html#what-are-tasks
//! [`tokio::task`]: crate::task
//! [`spawn`]: crate::task::spawn()
//! [`JoinHandle`]: crate::task::JoinHandle
//! [blocking]: task/index.html#blocking-and-yielding
//!
//! [`tokio::sync`] 模块包含用于通信或共享数据的同步原语，包括：
//!
//! * channel（[`oneshot`]、[`mpsc`]、[`watch`] 和 [`broadcast`]），用于在任务之间发送值。
//! * 非阻塞 [`Mutex`]，用于控制对共享可变值的访问。
//! * 异步 [`Barrier`] 类型，用于让多个任务在开始某段计算前完成同步。
//!
//! 只有启用 `"sync"` feature flag 时，才会提供 `tokio::sync` 模块。
//!
//! [`tokio::sync`]: crate::sync
//! [`Mutex`]: crate::sync::Mutex
//! [`Barrier`]: crate::sync::Barrier
//! [`oneshot`]: crate::sync::oneshot
//! [`mpsc`]: crate::sync::mpsc
//! [`watch`]: crate::sync::watch
//! [`broadcast`]: crate::sync::broadcast
//!
//! [`tokio::time`] 模块提供跟踪时间和调度工作的工具，包括为任务设置
//! [timeout][timeout]、让工作在未来某个时间[休眠后执行][sleep]，
//! 或按[固定间隔][interval]重复执行操作的函数。
//!
//! 使用 `tokio::time` 需要启用 `"time"` feature flag。
//!
//! [`tokio::time`]: crate::time
//! [sleep]: crate::time::sleep()
//! [interval]: crate::time::interval()
//! [timeout]: crate::time::timeout()
//!
//! 最后，Tokio 提供用于执行异步任务的 _runtime_。大多数应用可以使用
//! [`#[tokio::main]`][main] 宏在 Tokio runtime 上运行代码。不过该宏只提供基础配置项。
//! 如果需要更强的配置和管理能力，可以使用 [`tokio::runtime`] 模块提供的 API。
//! 当 `#[tokio::main]` 宏无法提供所需功能时，应使用该模块。
//!
//! 使用 runtime 需要启用 `"rt"` 或 `"rt-multi-thread"` feature flag，分别用于启用
//! current-thread [单线程调度器][rt]和[多线程调度器][rt-multi-thread]。
//! 详情见 [`runtime` 模块文档][rt-features]。此外，`"macros"` feature flag 会启用
//! `#[tokio::main]` 和 `#[tokio::test]` 属性。
//!
//! [main]: attr.main.html
//! [`tokio::runtime`]: crate::runtime
//! [`Builder`]: crate::runtime::Builder
//! [`Runtime`]: crate::runtime::Runtime
//! [rt]: runtime/index.html#current-thread-scheduler
//! [rt-multi-thread]: runtime/index.html#multi-thread-scheduler
//! [rt-features]: runtime/index.html#runtime-scheduler
//!
//! ## CPU 密集型任务与阻塞代码
//!
//! Tokio 可以通过反复切换每个线程上当前运行的任务，在少量线程上并发运行大量任务。
//! 但这种切换只能发生在 `.await` 点，因此长时间不抵达 `.await` 的代码会阻止其他任务运行。
//! 为处理这种情况，Tokio 提供两类线程：core thread 和 blocking thread。
//!
//! core thread 是所有异步代码运行的位置，Tokio 默认会为每个 CPU core 生成一个。
//! 可以使用环境变量 `TOKIO_WORKER_THREADS` 覆盖默认值。
//!
//! blocking thread 会按需生成，可用于运行那些否则会阻止其他任务运行的阻塞代码。
//! 未使用的 blocking thread 会保留一段时间，具体时长可通过 [`thread_keep_alive`] 配置。
//! 由于 Tokio 无法像切换异步代码那样切换掉阻塞任务，blocking thread 数量上限很高。
//! 这些限制可以在 [`Builder`] 上配置。
//!
//! 要生成阻塞任务，应使用 [`spawn_blocking`] 函数。
//!
//! [`Builder`]: crate::runtime::Builder
//! [`spawn_blocking`]: crate::task::spawn_blocking()
//! [`thread_keep_alive`]: crate::runtime::Builder::thread_keep_alive()
//!
//! ```
//! # #[cfg(not(target_family = "wasm"))]
//! # {
//! #[tokio::main]
//! async fn main() {
//!     // 这里运行在 core thread 上。
//!
//!     let blocking_task = tokio::task::spawn_blocking(|| {
//!         // 这里运行在 blocking thread 上。
//!         // 在这里阻塞是可以的。
//!     });
//!
//!     // 可以像这样等待 blocking task：
//!     // 如果 blocking task panic，下面的 unwrap 会继续传播该 panic。
//!     blocking_task.await.unwrap();
//! }
//! # }
//! ```
//!
//! 如果代码是 CPU 密集型，并且希望限制用于运行它的线程数量，应使用一个专门处理
//! CPU 密集型任务的独立线程池。例如，可以考虑使用 [rayon] 库处理 CPU 密集型任务。
//! 也可以创建一个额外的 Tokio runtime 专门处理 CPU 密集型任务；如果这样做，
//! 需要确保这个额外 runtime _只_ 运行 CPU 密集型任务，因为 I/O 密集型任务在该
//! runtime 上表现会很差。
//!
//! 提示：如果使用 rayon，可以在 rayon 任务完成后，通过 [`oneshot`] channel 把结果发回 Tokio。
//!
//! [rayon]: https://docs.rs/rayon
//! [`oneshot`]: crate::sync::oneshot
//!
//! ## 异步 I/O
//!
//! 除了调度和运行任务外，Tokio 还提供执行异步输入输出所需的一切。
//!
//! [`tokio::io`] 模块提供 Tokio 的异步核心 I/O 原语：
//! [`AsyncRead`]、[`AsyncWrite`] 和 [`AsyncBufRead`] trait。此外，启用
//! `"io-util"` feature flag 时，该模块还会提供与这些 trait 配合使用的组合器和函数，
//! 作为 [`std::io`] 的异步对应物。
//!
//! Tokio 还包含执行各种 I/O 并异步与操作系统交互的 API，包括：
//!
//! * [`tokio::net`]，包含 [TCP]、[UDP] 和 [Unix Domain Sockets][UDS] 的非阻塞版本
//!   （由 `"net"` feature flag 启用）。
//! * [`tokio::fs`]，类似 [`std::fs`]，但用于异步执行文件系统 I/O
//!   （由 `"fs"` feature flag 启用）。
//! * [`tokio::signal`]，用于异步处理 Unix 和 Windows OS 信号
//!   （由 `"signal"` feature flag 启用）。
//! * [`tokio::process`]，用于生成和管理子进程（由 `"process"` feature flag 启用）。
//!
//! [`tokio::io`]: crate::io
//! [`AsyncRead`]: crate::io::AsyncRead
//! [`AsyncWrite`]: crate::io::AsyncWrite
//! [`AsyncBufRead`]: crate::io::AsyncBufRead
//! [`std::io`]: std::io
//! [`tokio::net`]: crate::net
//! [TCP]: crate::net::tcp
//! [UDP]: crate::net::UdpSocket
//! [UDS]: crate::net::unix
//! [`tokio::fs`]: crate::fs
//! [`std::fs`]: std::fs
//! [`tokio::signal`]: crate::signal
//! [`tokio::process`]: crate::process
//!
//! # 示例
//!
//! 一个简单的 TCP echo server：
//!
//! ```no_run
//! # #[cfg(not(target_family = "wasm"))]
//! # {
//! use tokio::net::TcpListener;
//! use tokio::io::{AsyncReadExt, AsyncWriteExt};
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let listener = TcpListener::bind("127.0.0.1:8080").await?;
//!
//!     loop {
//!         let (mut socket, _) = listener.accept().await?;
//!
//!         tokio::spawn(async move {
//!             let mut buf = [0; 1024];
//!
//!             // 在循环中从 socket 读取数据，并把数据写回。
//!             loop {
//!                 let n = match socket.read(&mut buf).await {
//!                     // socket 已关闭
//!                     Ok(0) => return,
//!                     Ok(n) => n,
//!                     Err(e) => {
//!                         eprintln!("failed to read from socket; err = {:?}", e);
//!                         return;
//!                     }
//!                 };
//!
//!                 // 把数据写回。
//!                 if let Err(e) = socket.write_all(&buf[0..n]).await {
//!                     eprintln!("failed to write to socket; err = {:?}", e);
//!                     return;
//!                 }
//!             }
//!         });
//!     }
//! }
//! # }
//! ```
//!
//! # Feature flags
//!
//! Tokio 使用一组 [feature flags] 减少需要编译的代码量。可以只启用特定功能。
//! 默认情况下，Tokio 不启用任何 feature，但允许按使用场景启用子集。下面列出可用的
//! feature flag。每个函数、结构体和 trait 上方也会列出使用该项所需的一个或多个
//! feature flag。如果刚开始使用 Tokio，建议使用 `full` feature flag，它会启用所有公开 API。
//! 但要注意，这也会引入许多你可能不需要的额外依赖。
//!
//! - `full`：启用下面列出的所有 feature，但不包括 `test-util` 和 unstable feature。
//! - `rt`：启用 `tokio::spawn`、current-thread 调度器，以及非调度器工具。
//! - `rt-multi-thread`：启用更重的多线程 work-stealing 调度器。
//! - `io-util`：启用基于 I/O 的 `Ext` trait。
//! - `io-std`：启用 `Stdout`、`Stdin` 和 `Stderr` 类型。
//! - `net`：启用 `tokio::net` 类型，例如 `TcpStream`、`UnixStream` 和 `UdpSocket`，
//!   以及 Unix-like 系统上的 `AsyncFd` 和 FreeBSD 上的 `PollAio`。
//! - `time`：启用 `tokio::time` 类型，并允许调度器启用内建定时器。
//! - `process`：启用 `tokio::process` 类型。
//! - `macros`：启用 `#[tokio::main]` 和 `#[tokio::test]` 宏。
//! - `sync`：启用所有 `tokio::sync` 类型。
//! - `signal`：启用所有 `tokio::signal` 类型。
//! - `fs`：启用 `tokio::fs` 类型。
//! - `test-util`：启用 Tokio runtime 基于测试的基础设施。
//! - `parking_lot`：作为潜在优化，在内部使用 [`parking_lot`] crate 的同步原语。
//!   此依赖也是在 `const` 上下文中构造某些原语所必需的。`MSRV` 可能会随使用的
//!   [`parking_lot`] 版本提高。
//!
//! _注意：`AsyncRead` 和 `AsyncWrite` trait 不需要任何 feature，始终可用。_
//!
//! ## Unstable features
//!
//! 有些 feature flag 只有在指定 `tokio_unstable` 标志时才可用：
//!
//! - `tracing`：启用 tracing event。
//! - `io-uring`：启用 `io-uring`（仅 Linux）。
//! - `taskdump`：启用 `taskdump`（仅 Linux）。
//!
//! 同样，此标志也会启用对 unstable API 的访问。
//!
//! 该标志会启用 **unstable** feature。这些 feature 的公开 API 可能在 1.x 版本中发生
//! 破坏性变化。要启用这些 feature，编译时必须向 `rustc` 传递
//! `--cfg tokio_unstable` 参数。由于 Cargo [尚未直接支持这类显式 opt-in][unstable features]，
//! 该参数用于显式选择可能破坏 semver 约定的功能。
//!
//! 可以在项目的 `.cargo/config.toml` 文件中指定它：
//!
//! ```toml
//! [build]
//! rustflags = ["--cfg", "tokio_unstable"]
//! ```
//!
//! <div class="warning">
//! <code>[build]</code> 小节<strong>不能</strong>放在 <code>Cargo.toml</code>
//! 文件中，而必须放在 Cargo 配置文件 <code>.cargo/config.toml</code> 中。
//! </div>
//!
//! 也可以通过环境变量指定它：
//!
//! ```sh
//! ## 许多 *nix shell：
//! export RUSTFLAGS="--cfg tokio_unstable"
//! cargo build
//! ```
//!
//! ```powershell
//! ## Windows PowerShell：
//! $Env:RUSTFLAGS="--cfg tokio_unstable"
//! cargo build
//! ```
//!
//! [unstable features]: https://internals.rust-lang.org/t/feature-request-unstable-opt-in-non-transitive-crate-features/16193#why-not-a-crate-feature-2
//! [feature flags]: https://doc.rust-lang.org/cargo/reference/manifest.html#the-features-section
//!
//! # 支持的平台
//!
//! Tokio 当前保证支持以下平台：
//!
//!  * Linux 平台
//!  * Windows 平台
//!  * Android 平台（API level 21）
//!  * macOS 平台
//!  * iOS 平台
//!  * FreeBSD 平台
//!
//! Tokio 未来会继续支持这些平台。不过后续版本可能改变某些要求，例如 Linux 上所需的最低
//! libc 版本、Android API level，或受支持的 FreeBSD 版本。
//!
//! 除上述平台外，Tokio 也期望能在 mio crate 支持的所有平台上工作。更完整的列表可在
//! [mio 文档][mio-supported]中查看。不过这些额外平台未来可能不再受支持。
//!
//! 注意，Wine 被视为不同于 Windows 的平台。有关 Wine 支持的更多信息，请查看 mio 文档。
//!
//! [mio-supported]: https://crates.io/crates/mio#platforms
//!
//! ## `WASM` 支持
//!
//! Tokio 对 `WASM` 平台有有限支持。未启用 `tokio_unstable` 标志时，支持以下 feature：
//!
//!  * `sync` 特性
//!  * `macros` 特性
//!  * `io-util` 特性
//!  * `rt` 特性
//!  * `time` 特性
//!
//! 启用任何其他 feature（包括 `full`）都会导致编译失败。
//!
//! `time` 模块只在支持定时器的 `WASM` 平台上可用（例如 wasm32-wasi）。如果在不支持
//! 定时器的 `WASM` 平台上使用定时函数，它们会 panic。
//!
//! 还要注意，如果 runtime 无限期空闲，它会立即 panic，而不是永远阻塞。
//! 在不支持时间的平台上，这意味着 runtime 不能以任何方式进入空闲状态。
//!
//! ## Unstable `WASM` 支持
//!
//! Tokio 还对一些额外的 `WASM` 功能提供 unstable 支持。这需要使用 `tokio_unstable` 标志。
//!
//! 使用该标志会在 wasm32-wasi 目标上启用 `tokio::net`。不过 networking 类型上的方法
//! 并非全部可用，因为 `WASI` 当前不支持从 `WASM` 内部创建新 socket。因此目前必须通过
//! `FromRawFd` trait 创建 socket。

// 测试 pointer width 是否兼容。这会断言例如 usize 至少为 32 bit，
// 这是 Tokio 当前许多组件依赖的前置条件。
//
// TODO：等 MSRV 可使用 const eval 后改进，让它更灵活。
#[cfg(not(any(target_pointer_width = "32", target_pointer_width = "64")))]
compile_error! {
    "Tokio requires the platform pointer width to be at least 32 bits"
}

#[cfg(all(
    not(tokio_unstable),
    target_family = "wasm",
    any(
        feature = "fs",
        feature = "io-std",
        feature = "net",
        feature = "process",
        feature = "rt-multi-thread",
        feature = "signal"
    )
))]
compile_error!("Only features sync,macros,io-util,rt,time are supported on wasm.");

#[cfg(all(not(tokio_unstable), feature = "io-uring"))]
compile_error!("The `io-uring` feature requires `--cfg tokio_unstable`.");

#[cfg(all(not(tokio_unstable), feature = "taskdump"))]
compile_error!("The `taskdump` feature requires `--cfg tokio_unstable`.");

#[cfg(all(
    feature = "taskdump",
    not(doc),
    not(all(
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86", target_arch = "x86_64")
    ))
))]
compile_error!(
    "The `taskdump` feature is only currently supported on \
linux, on `aarch64`, `x86` and `x86_64`."
);

// 包含宏使用的重新导出。
//
// 该模块不应作为公开 API 的一部分。一般来说，任何 `doc(hidden)` 代码都不是
// Tokio 公开且稳定的 API。
#[macro_use]
#[doc(hidden)]
pub mod macros;

cfg_fs! {
    pub mod fs;
}

mod future;

pub mod io;
pub mod net;

mod loom;

cfg_process! {
    pub mod process;
}

#[cfg(any(
    feature = "fs",
    feature = "io-std",
    feature = "net",
    all(windows, feature = "process"),
))]
mod blocking;

cfg_rt! {
    pub mod runtime;
}
cfg_not_rt! {
    pub(crate) mod runtime;
}

cfg_signal! {
    pub mod signal;
}

cfg_signal_internal! {
    #[cfg(not(feature = "signal"))]
    #[allow(dead_code)]
    #[allow(unreachable_pub)]
    pub(crate) mod signal;
}

cfg_sync! {
    pub mod sync;
}
cfg_not_sync! {
    mod sync;
}

// 当前 task 模块在 `rt` feature 外不暴露任何公开 API，因此只在文档中标记它。
// 这只影响文档，避免通过限制 task 模块可见性引入破坏性变更。
#[cfg_attr(docsrs, doc(cfg(feature = "rt")))]
pub mod task;
cfg_rt! {
    pub use task::spawn;
}

cfg_time! {
    pub mod time;
}

mod trace {
    cfg_taskdump! {
        pub(crate) use crate::runtime::task::trace::trace_leaf;
    }

    cfg_not_taskdump! {
        #[inline(always)]
        #[allow(dead_code)]
        pub(crate) fn trace_leaf(_: &mut std::task::Context<'_>) -> std::task::Poll<()> {
            std::task::Poll::Ready(())
        }
    }

    #[cfg_attr(not(feature = "sync"), allow(dead_code))]
    pub(crate) async fn async_trace_leaf() {
        std::future::poll_fn(trace_leaf).await
    }
}

mod util;

/// 由于 `Stream` trait 纳入 `std` 的时间晚于 Tokio 1.0 发布，Tokio 的大多数 stream
/// 工具已经移动到 [`tokio-stream`] crate。
///
/// # 为什么 Tokio 1.0 没有包含 `Stream`？
///
/// 最初我们计划在 Tokio 1.0 中提供稳定的 `Stream` 类型，但遗憾的是，[RFC] 未能及时合并，
/// `Stream` 也没能在 Tokio 1.0 发布前进入稳定编译器的 `std`。因此，团队决定把所有基于
/// `Stream` 的工具移动到 [`tokio-stream`] crate。虽然这并不理想，但一旦 `Stream` 进入标准库
/// 且 `MSRV` 周期结束，我们会为不同类型实现 stream 支持。
///
/// 虽然这看起来不太理想，但仍可以通过 `async/await` 和 `while let` 循环获得许多
/// `Stream` 支持。也可以使用 [`async-stream`] crate 从 `async fn` 创建 `impl Stream`。
///
/// [`tokio-stream`]: https://docs.rs/tokio-stream
/// [`async-stream`]: https://docs.rs/async-stream
/// [RFC]: https://github.com/rust-lang/rfcs/pull/2996
///
/// # 示例
///
/// 将 [`sync::mpsc::Receiver`] 转换为 `impl Stream`。
///
/// ```rust,no_run
/// use tokio::sync::mpsc;
///
/// let (tx, mut rx) = mpsc::channel::<usize>(16);
///
/// let stream = async_stream::stream! {
///     while let Some(item) = rx.recv().await {
///         yield item;
///     }
/// };
/// ```
pub mod stream {}

// 本地重新导出平台专用内容，以便在 docs.rs 上补入合适的文档。

#[cfg(all(docsrs, unix))]
pub mod doc;

#[cfg(any(feature = "net", feature = "fs"))]
#[cfg(all(docsrs, unix))]
#[allow(unused)]
pub(crate) use self::doc::os;

#[cfg(not(all(docsrs, unix)))]
#[allow(unused)]
pub(crate) use std::os;

cfg_macros! {
    /// `select!` 宏的实现细节。该宏**不应**作为公开 API 使用，并且允许变化。
    #[doc(hidden)]
    pub use tokio_macros::select_priv_declare_output_enum;

    /// `select!` 宏的实现细节。该宏**不应**作为公开 API 使用，并且允许变化。
    #[doc(hidden)]
    pub use tokio_macros::select_priv_clean_pattern;

    cfg_rt! {
        #[cfg(feature = "rt-multi-thread")]
        #[cfg_attr(docsrs, doc(cfg(feature = "macros")))]
        #[doc(inline)]
        pub use tokio_macros::main;

        #[cfg(feature = "rt-multi-thread")]
        #[cfg_attr(docsrs, doc(cfg(feature = "macros")))]
        #[doc(inline)]
        pub use tokio_macros::test;

        cfg_not_rt_multi_thread! {
            #[doc(inline)]
            pub use tokio_macros::main_rt as main;

            #[doc(inline)]
            pub use tokio_macros::test_rt as test;
        }
    }

    // 如果未启用 rt，则始终失败。
    cfg_not_rt! {
        #[doc(inline)]
        pub use tokio_macros::main_fail as main;

        #[doc(inline)]
        pub use tokio_macros::test_fail as test;
    }
}

// TODO: rm
#[cfg(feature = "io-util")]
#[cfg(test)]
fn is_unpin<T: Unpin>() {}

/// fuzz 测试（`fuzz_linked_list`）。
#[cfg(fuzzing)]
pub mod fuzz;
