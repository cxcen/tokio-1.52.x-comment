// crate 内部的工具集合模块。这里集中放置不对外公开（或仅在特定 feature 下公开）的小工具，
// 并通过 feature 门控决定各项是否编译 / 重导出。
mod maybe_dangling;
#[cfg(any(feature = "io", feature = "codec"))]
mod poll_buf;

pub(crate) use maybe_dangling::MaybeDangling;
// `poll_read_buf` / `poll_write_buf` 仅在 `io` 或 `codec` feature 下需要。它们本是 `pub`
// 的便捷函数，但当只开启 `codec`（未开 `io`）时它们并不进入公开 API 路径，故用
// `allow(unreachable_pub)` 压制相应警告。
#[cfg(any(feature = "io", feature = "codec"))]
#[cfg_attr(not(feature = "io"), allow(unreachable_pub))]
pub use poll_buf::{poll_read_buf, poll_write_buf};

cfg_rt! {
    // 开启 `rt` 时，直接复用 Tokio 运行时内部的协作式调度让步原语 `poll_proceed`——它在
    // 任务连续轮询过久时主动返回 `Pending`，把执行权交还调度器，避免饿死其他任务。
    #[cfg_attr(not(feature = "io"), allow(unused))]
    pub(crate) use tokio::task::coop::poll_proceed;
}

cfg_not_rt! {
    // 未开启 `rt` 时没有 Tokio 调度器可供让步，于是提供一组**空操作替身**，让依赖
    // `poll_proceed` 的代码无需写 `cfg` 即可编译运行：`poll_proceed` 永远立即就绪，
    // 返回的 `RestoreOnPending` 的 `made_progress` 也什么都不做。
    #[cfg_attr(not(feature = "io"), allow(unused))]
    use std::task::{Context, Poll};

    #[cfg_attr(not(feature = "io"), allow(unused))]
    pub(crate) struct RestoreOnPending;

    #[cfg_attr(not(feature = "io"), allow(unused))]
    impl RestoreOnPending {
        pub(crate) fn made_progress(&self) {}
    }

    #[cfg_attr(not(feature = "io"), allow(unused))]
    pub(crate) fn poll_proceed(_cx: &mut Context<'_>) -> Poll<RestoreOnPending> {
        Poll::Ready(RestoreOnPending)
    }
}
