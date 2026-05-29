//! Windows 平台专用的信号处理类型。
//!
//! 该模块只在 Windows 平台定义，用于接收 `"ctrl-c"`、`"ctrl-break"`、`"ctrl-logoff"`、
//! `"ctrl-shutdown"` 和 `"ctrl-close"` 通知。这些事件由 `SetConsoleCtrlHandler` 注册的控制台
//! handler 接收，并映射为对应的 `windows_sys` 事件类型。

#![cfg(any(windows, docsrs))]
#![cfg_attr(docsrs, doc(cfg(all(windows, feature = "signal"))))]

use crate::signal::RxFuture;
use std::io;
use std::task::{Context, Poll};

#[cfg(windows)]
#[path = "windows/sys.rs"]
mod imp;

// 在 Unix 机器上启用 `docsrs` 时，用 stub 模块生成 Windows API 文档。
#[cfg(not(windows))]
#[path = "windows/stub.rs"]
mod imp;

/// 创建一个监听器，接收发送到当前进程的 `"ctrl-c"` 通知。
///
/// # 示例
///
/// ```rust,no_run
/// use tokio::signal::windows::ctrl_c;
///
/// #[tokio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     // CTRL-C 事件监听器。
///     let mut signal = ctrl_c()?;
///
///     // 每次收到 CTRL-C 事件时打印。
///     for countdown in (0..3).rev() {
///         signal.recv().await;
///         println!("got CTRL-C. {} more to exit", countdown);
///     }
///
///     Ok(())
/// }
/// ```
pub fn ctrl_c() -> io::Result<CtrlC> {
    Ok(CtrlC {
        inner: self::imp::ctrl_c()?,
    })
}

/// 表示一个通过 `SetConsoleCtrlHandler` 接收当前进程 `"ctrl-c"` 通知的监听器。
///
/// 可以通过 [`CtrlCStream`] 把该事件监听器转换为 `Stream`。
///
/// [`CtrlCStream`]: https://docs.rs/tokio-stream/latest/tokio_stream/wrappers/struct.CtrlCStream.html
///
/// 发送到当前进程的一次通知会唤醒该事件的 *所有* 接收者。如果通知到达速度快于处理速度，它们会被
/// **合并**：连续收到两次通知时，某个监听器可能只观察到一次事件项。
#[must_use = "listeners do nothing unless polled"]
#[derive(Debug)]
pub struct CtrlC {
    inner: RxFuture,
}

impl CtrlC {
    /// 接收下一次信号通知事件。
    ///
    /// 虽然返回类型是 `Option<()>`，但实际不会返回 `None`。该返回类型已经成为公开 API 的一部分，
    /// 移除会造成破坏性变更。
    ///
    /// # 示例
    ///
    /// ```rust,no_run
    /// use tokio::signal::windows::ctrl_c;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn std::error::Error>> {
    ///     let mut signal = ctrl_c()?;
    ///
    ///     // 每次收到 CTRL-C 事件时打印。
    ///     for countdown in (0..3).rev() {
    ///         signal.recv().await;
    ///         println!("got CTRL-C. {} more to exit", countdown);
    ///     }
    ///
    ///     Ok(())
    /// }
    /// ```
    pub async fn recv(&mut self) -> Option<()> {
        self.inner.recv().await;
        Some(())
    }

    /// 在 `async` 上下文之外以手动 poll 的方式接收下一次信号通知事件。
    ///
    /// 虽然返回类型是 `Option<()>`，但实际不会返回 `None`。该返回类型已经成为公开 API 的一部分，
    /// 移除会造成破坏性变更。
    ///
    /// # 示例
    ///
    /// 从手写 `Future` 中 poll：
    ///
    /// ```rust,no_run
    /// use std::pin::Pin;
    /// use std::future::Future;
    /// use std::task::{Context, Poll};
    /// use tokio::signal::windows::CtrlC;
    ///
    /// struct MyFuture {
    ///     ctrl_c: CtrlC,
    /// }
    ///
    /// impl Future for MyFuture {
    ///     type Output = Option<()>;
    ///
    ///     fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    ///         println!("polling MyFuture");
    ///         self.ctrl_c.poll_recv(cx)
    ///     }
    /// }
    /// ```
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<()>> {
        self.inner.poll_recv(cx).map(Some)
    }
}

/// 表示一个通过 `SetConsoleCtrlHandler` 接收当前进程 `"ctrl-break"` 通知的监听器。
///
/// 可以通过 [`CtrlBreakStream`] 把该监听器转换为 `Stream`。
///
/// [`CtrlBreakStream`]: https://docs.rs/tokio-stream/latest/tokio_stream/wrappers/struct.CtrlBreakStream.html
///
/// 发送到当前进程的一次通知会唤醒该事件的 *所有* 接收者。如果通知到达速度快于处理速度，它们会被
/// **合并**：连续收到两次通知时，某个监听器可能只观察到一次事件项。
#[must_use = "listeners do nothing unless polled"]
#[derive(Debug)]
pub struct CtrlBreak {
    inner: RxFuture,
}

impl CtrlBreak {
    /// 接收下一次信号通知事件。
    ///
    /// 虽然返回类型是 `Option<()>`，但实际不会返回 `None`。该返回类型已经成为公开 API 的一部分，
    /// 移除会造成破坏性变更。
    ///
    /// # 示例
    ///
    /// ```rust,no_run
    /// use tokio::signal::windows::ctrl_break;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn std::error::Error>> {
    ///     // CTRL-BREAK 事件监听器。
    ///     let mut signal = ctrl_break()?;
    ///
    ///     // 每次收到 CTRL-BREAK 事件时打印。
    ///     loop {
    ///         signal.recv().await;
    ///         println!("got signal CTRL-BREAK");
    ///     }
    /// }
    /// ```
    pub async fn recv(&mut self) -> Option<()> {
        self.inner.recv().await;
        Some(())
    }

    /// 在 `async` 上下文之外以手动 poll 的方式接收下一次信号通知事件。
    ///
    /// 虽然返回类型是 `Option<()>`，但实际不会返回 `None`。该返回类型已经成为公开 API 的一部分，
    /// 移除会造成破坏性变更。
    ///
    /// # 示例
    ///
    /// 从手写 `Future` 中 poll：
    ///
    /// ```rust,no_run
    /// use std::pin::Pin;
    /// use std::future::Future;
    /// use std::task::{Context, Poll};
    /// use tokio::signal::windows::CtrlBreak;
    ///
    /// struct MyFuture {
    ///     ctrl_break: CtrlBreak,
    /// }
    ///
    /// impl Future for MyFuture {
    ///     type Output = Option<()>;
    ///
    ///     fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    ///         println!("polling MyFuture");
    ///         self.ctrl_break.poll_recv(cx)
    ///     }
    /// }
    /// ```
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<()>> {
        self.inner.poll_recv(cx).map(Some)
    }
}

/// 创建一个监听器，接收发送到当前进程的 `"ctrl-break"` 通知。
///
/// # 示例
///
/// ```rust,no_run
/// use tokio::signal::windows::ctrl_break;
///
/// #[tokio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     // CTRL-BREAK 事件监听器。
///     let mut signal = ctrl_break()?;
///
///     // 每次收到 CTRL-BREAK 事件时打印。
///     loop {
///         signal.recv().await;
///         println!("got signal CTRL-BREAK");
///     }
/// }
/// ```
pub fn ctrl_break() -> io::Result<CtrlBreak> {
    Ok(CtrlBreak {
        inner: self::imp::ctrl_break()?,
    })
}

/// 创建一个监听器，接收发送到当前进程的 `"ctrl-close"` 通知。
///
/// # 示例
///
/// ```rust,no_run
/// use tokio::signal::windows::ctrl_close;
///
/// #[tokio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     // CTRL-CLOSE 事件监听器。
///     let mut signal = ctrl_close()?;
///
///     // 每次收到 CTRL-CLOSE 事件时打印。
///     for countdown in (0..3).rev() {
///         signal.recv().await;
///         println!("got CTRL-CLOSE. {} more to exit", countdown);
///     }
///
///     Ok(())
/// }
/// ```
pub fn ctrl_close() -> io::Result<CtrlClose> {
    Ok(CtrlClose {
        inner: self::imp::ctrl_close()?,
    })
}

/// 表示一个通过 `SetConsoleCtrlHandler` 接收当前进程 `"ctrl-close"` 通知的监听器。
///
/// 发送到当前进程的一次通知会唤醒正在监听该事件的 *所有* 监听器。如果通知到达速度快于处理速度，
/// 它们会被 **合并**：连续收到两次通知时，某个监听器可能只观察到一次事件项。
#[must_use = "listeners do nothing unless polled"]
#[derive(Debug)]
pub struct CtrlClose {
    inner: RxFuture,
}

impl CtrlClose {
    /// 接收下一次信号通知事件。
    ///
    /// 虽然返回类型是 `Option<()>`，但实际不会返回 `None`。该返回类型已经成为公开 API 的一部分，
    /// 移除会造成破坏性变更。
    ///
    /// # 示例
    ///
    /// ```rust,no_run
    /// use tokio::signal::windows::ctrl_close;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn std::error::Error>> {
    ///     // CTRL-CLOSE 事件监听器。
    ///     let mut signal = ctrl_close()?;
    ///
    ///     // 每次收到 CTRL-CLOSE 事件时打印。
    ///     signal.recv().await;
    ///     println!("got CTRL-CLOSE. Cleaning up before exiting");
    ///
    ///     Ok(())
    /// }
    /// ```
    pub async fn recv(&mut self) -> Option<()> {
        self.inner.recv().await;
        Some(())
    }

    /// 在 `async` 上下文之外以手动 poll 的方式接收下一次信号通知事件。
    ///
    /// 虽然返回类型是 `Option<()>`，但实际不会返回 `None`。该返回类型已经成为公开 API 的一部分，
    /// 移除会造成破坏性变更。
    ///
    /// # 示例
    ///
    /// 从手写 `Future` 中 poll：
    ///
    /// ```rust,no_run
    /// use std::pin::Pin;
    /// use std::future::Future;
    /// use std::task::{Context, Poll};
    /// use tokio::signal::windows::CtrlClose;
    ///
    /// struct MyFuture {
    ///     ctrl_close: CtrlClose,
    /// }
    ///
    /// impl Future for MyFuture {
    ///     type Output = Option<()>;
    ///
    ///     fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    ///         println!("polling MyFuture");
    ///         self.ctrl_close.poll_recv(cx)
    ///     }
    /// }
    /// ```
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<()>> {
        self.inner.poll_recv(cx).map(Some)
    }
}

/// 创建一个监听器，接收发送到当前进程的 `"ctrl-shutdown"` 通知。
///
/// # 示例
///
/// ```rust,no_run
/// use tokio::signal::windows::ctrl_shutdown;
///
/// #[tokio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     // CTRL-SHUTDOWN 事件监听器。
///     let mut signal = ctrl_shutdown()?;
///
///     signal.recv().await;
///     println!("got CTRL-SHUTDOWN. Cleaning up before exiting");
///
///     Ok(())
/// }
/// ```
pub fn ctrl_shutdown() -> io::Result<CtrlShutdown> {
    Ok(CtrlShutdown {
        inner: self::imp::ctrl_shutdown()?,
    })
}

/// 表示一个通过 `SetConsoleCtrlHandler` 接收当前进程 `"ctrl-shutdown"` 通知的监听器。
///
/// 发送到当前进程的一次通知会唤醒正在监听该事件的 *所有* 监听器。如果通知到达速度快于处理速度，
/// 它们会被 **合并**：连续收到两次通知时，某个监听器可能只观察到一次事件项。
#[must_use = "listeners do nothing unless polled"]
#[derive(Debug)]
pub struct CtrlShutdown {
    inner: RxFuture,
}

impl CtrlShutdown {
    /// 接收下一次信号通知事件。
    ///
    /// 虽然返回类型是 `Option<()>`，但实际不会返回 `None`。该返回类型已经成为公开 API 的一部分，
    /// 移除会造成破坏性变更。
    ///
    /// # 示例
    ///
    /// ```rust,no_run
    /// use tokio::signal::windows::ctrl_shutdown;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn std::error::Error>> {
    ///     // CTRL-SHUTDOWN 事件监听器。
    ///     let mut signal = ctrl_shutdown()?;
    ///
    ///     // 每次收到 CTRL-SHUTDOWN 事件时打印。
    ///     signal.recv().await;
    ///     println!("got CTRL-SHUTDOWN. Cleaning up before exiting");
    ///
    ///     Ok(())
    /// }
    /// ```
    pub async fn recv(&mut self) -> Option<()> {
        self.inner.recv().await;
        Some(())
    }

    /// 在 `async` 上下文之外以手动 poll 的方式接收下一次信号通知事件。
    ///
    /// 虽然返回类型是 `Option<()>`，但实际不会返回 `None`。该返回类型已经成为公开 API 的一部分，
    /// 移除会造成破坏性变更。
    ///
    /// # 示例
    ///
    /// 从手写 `Future` 中 poll：
    ///
    /// ```rust,no_run
    /// use std::pin::Pin;
    /// use std::future::Future;
    /// use std::task::{Context, Poll};
    /// use tokio::signal::windows::CtrlShutdown;
    ///
    /// struct MyFuture {
    ///     ctrl_shutdown: CtrlShutdown,
    /// }
    ///
    /// impl Future for MyFuture {
    ///     type Output = Option<()>;
    ///
    ///     fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    ///         println!("polling MyFuture");
    ///         self.ctrl_shutdown.poll_recv(cx)
    ///     }
    /// }
    /// ```
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<()>> {
        self.inner.poll_recv(cx).map(Some)
    }
}

/// 创建一个监听器，接收发送到当前进程的 `"ctrl-logoff"` 通知。
///
/// # 示例
///
/// ```rust,no_run
/// use tokio::signal::windows::ctrl_logoff;
///
/// #[tokio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     // CTRL-LOGOFF 事件监听器。
///     let mut signal = ctrl_logoff()?;
///
///     signal.recv().await;
///     println!("got CTRL-LOGOFF. Cleaning up before exiting");
///
///     Ok(())
/// }
/// ```
pub fn ctrl_logoff() -> io::Result<CtrlLogoff> {
    Ok(CtrlLogoff {
        inner: self::imp::ctrl_logoff()?,
    })
}

/// 表示一个通过 `SetConsoleCtrlHandler` 接收当前进程 `"ctrl-logoff"` 通知的监听器。
///
/// 发送到当前进程的一次通知会唤醒正在监听该事件的 *所有* 监听器。如果通知到达速度快于处理速度，
/// 它们会被 **合并**：连续收到两次通知时，某个监听器可能只观察到一次事件项。
#[must_use = "listeners do nothing unless polled"]
#[derive(Debug)]
pub struct CtrlLogoff {
    inner: RxFuture,
}

impl CtrlLogoff {
    /// 接收下一次信号通知事件。
    ///
    /// 虽然返回类型是 `Option<()>`，但实际不会返回 `None`。该返回类型已经成为公开 API 的一部分，
    /// 移除会造成破坏性变更。
    ///
    /// # 示例
    ///
    /// ```rust,no_run
    /// use tokio::signal::windows::ctrl_logoff;
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn std::error::Error>> {
    ///     // CTRL-LOGOFF 事件监听器。
    ///     let mut signal = ctrl_logoff()?;
    ///
    ///     // 每次收到 CTRL-LOGOFF 事件时打印。
    ///     signal.recv().await;
    ///     println!("got CTRL-LOGOFF. Cleaning up before exiting");
    ///
    ///     Ok(())
    /// }
    /// ```
    pub async fn recv(&mut self) -> Option<()> {
        self.inner.recv().await;
        Some(())
    }

    /// 在 `async` 上下文之外以手动 poll 的方式接收下一次信号通知事件。
    ///
    /// 虽然返回类型是 `Option<()>`，但实际不会返回 `None`。该返回类型已经成为公开 API 的一部分，
    /// 移除会造成破坏性变更。
    ///
    /// # 示例
    ///
    /// 从手写 `Future` 中 poll：
    ///
    /// ```rust,no_run
    /// use std::pin::Pin;
    /// use std::future::Future;
    /// use std::task::{Context, Poll};
    /// use tokio::signal::windows::CtrlLogoff;
    ///
    /// struct MyFuture {
    ///     ctrl_logoff: CtrlLogoff,
    /// }
    ///
    /// impl Future for MyFuture {
    ///     type Output = Option<()>;
    ///
    ///     fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    ///         println!("polling MyFuture");
    ///         self.ctrl_logoff.poll_recv(cx)
    ///     }
    /// }
    /// ```
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<()>> {
        self.inner.poll_recv(cx).map(Some)
    }
}
