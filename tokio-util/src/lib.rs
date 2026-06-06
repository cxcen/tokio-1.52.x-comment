#![allow(clippy::needless_doctest_main)]
#![warn(
    missing_debug_implementations,
    missing_docs,
    rust_2018_idioms,
    unreachable_pub
)]
#![doc(test(
    no_crate_inject,
    attr(deny(warnings, rust_2018_idioms), allow(dead_code, unused_variables))
))]
#![cfg_attr(docsrs, feature(doc_cfg))]

//! 与 Tokio 协同工作的各类实用工具。
//!
//! 本 crate **不**与核心的 [`tokio`] crate 锁步发版（版本号不一一对应）。不过 `tokio-util`
//! **仍会**遵循 Rust 的语义化版本规范，尤其是在破坏性变更方面。
//!
//! crate 内的各模块大多由 feature 开关控制，是否编译取决于启用了哪些 feature（见下方
//! 各 `cfg_*!` 包裹块）。

// `cfg` 模块提供前面所有 `cfg_*!` 宏；`#[macro_use]` 让它们在本 crate 全局可见。它必须
// 最先声明，后续模块才能使用这些宏。
#[macro_use]
mod cfg;

// loom 与 std::sync 的统一抽象（见 `loom` 模块）。
mod loom;

cfg_codec! {
    // `trace!` 宏；同样需要 `#[macro_use]` 以便 codec 模块内部使用。
    #[macro_use]
    mod tracing;

    pub mod codec;
}

cfg_net! {
    // UDP 帧化工具不支持 wasm32（无对应套接字），故额外排除该目标。
    #[cfg(not(target_arch = "wasm32"))]
    pub mod udp;
    pub mod net;
}

cfg_compat! {
    pub mod compat;
}

cfg_io! {
    pub mod io;
}

cfg_rt! {
    pub mod context;
}

#[cfg(feature = "rt")]
pub mod task;

cfg_time! {
    pub mod time;
}

// 以下模块无 feature 门槛，始终编译。
pub mod sync;

pub mod either;

// 重导出 `bytes` crate，方便使用者无需在自己的 Cargo.toml 里单独声明依赖即可使用其类型。
pub use bytes;

// 内部工具模块（`MaybeDangling`、`poll_read_buf`/`poll_write_buf` 等）。
mod util;

pub mod future;
