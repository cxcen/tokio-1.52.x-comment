#![cfg_attr(not(feature = "macros"), allow(unreachable_pub))]

//! Tokio 内部使用的异步值组合器和适配层。
//!
//! 该模块不承载用户直接依赖的大型公开 API，而是为 runtime、process、macro 等模块提供
//! 小型异步值工具：
//!
//! - `maybe_done` 保存异步值的完成结果，供 join 类组合器按需取走输出。
//! - `try_join` 为 process 输出收集路径同时等待子进程、stdout 和 stderr。
//! - `block_on` 在启用/未启用 runtime feature 时提供内部同步等待入口。
//! - `trace` 在 tracing feature 下统一暴露可读取 span ID 的 [`Future`] trait。
//!
//! [`Future`]: std::future::Future

#[cfg(any(feature = "macros", feature = "process"))]
pub(crate) mod maybe_done;

cfg_process! {
    mod try_join;
    pub(crate) use try_join::try_join3;
}

cfg_sync! {
    mod block_on;
    pub(crate) use block_on::block_on;
}

cfg_trace! {
    mod trace;
    #[allow(unused_imports)]
    pub(crate) use trace::InstrumentedFuture as Future;
}

cfg_not_trace! {
    cfg_rt! {
        pub(crate) use std::future::Future;
    }
}
