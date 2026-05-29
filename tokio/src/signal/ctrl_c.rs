#[cfg(unix)]
use super::unix::{self as os_impl};
#[cfg(windows)]
use super::windows::{self as os_impl};

use std::io;

/// 当进程收到 `"ctrl-c"` 通知时完成。
///
/// Unix 和 Windows 的底层信号机制差异很大，但都支持接收由 `"ctrl-c"` 触发的通知。该函数提供一个
/// 可移植入口，用于把这类进程级通知转换成可 `.await` 的异步事件。
///
/// 返回的 future 第一次被轮询时才会注册监听器。它会在初次调用 `Future::poll` 或 `.await` 之后收到的
/// 第一个 `ctrl-c` 上完成。
///
/// # 注意事项
///
/// 在 Unix 平台上，第一次为某个信号类型注册 `Signal` 时，会安装一个 OS 信号处理器，并在整个进程生命周期
/// 内替换该信号的默认平台行为。
///
/// 例如，Unix 系统默认会在终端产生 `"CTRL+C"` 对应信号时终止进程。但一旦创建了监听该信号的
/// `ctrl_c` 流，后续到达的信号会被转换成流事件，进程会继续运行。**即使这个 `Signal` 实例被丢弃，
/// 后续 `SIGINT` 仍会被 Tokio 捕获，默认平台行为不会被恢复**。
///
/// 因此，应用在监听特定信号后，需要自行确保后续关闭或恢复逻辑符合预期。
///
/// # 示例
///
/// ```rust,no_run
/// use tokio::signal;
///
/// #[tokio::main]
/// async fn main() {
///     println!("waiting for ctrl-c");
///
///     signal::ctrl_c().await.expect("failed to listen for event");
///
///     println!("received ctrl-c event");
/// }
/// ```
///
/// 在后台任务中监听：
///
/// ```rust,no_run
/// tokio::spawn(async move {
///     tokio::signal::ctrl_c().await.unwrap();
///     // 在这里执行自定义处理。
/// });
/// ```
pub async fn ctrl_c() -> io::Result<()> {
    os_impl::ctrl_c()?.recv().await;
    Ok(())
}
