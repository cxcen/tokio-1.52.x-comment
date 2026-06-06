use crate::Stream;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::signal::windows::{CtrlBreak, CtrlC};

/// 将 [`CtrlC`] 适配为 [`Stream`] 的包装器。
///
/// 把 Windows 控制台 Ctrl-C 事件监听器封装成 `Stream`，每次收到 Ctrl-C 产出一个 `()`。
///
/// 这是 Windows 专属后端：监听的是控制台 `CTRL_C_EVENT`，而非 Unix 的 POSIX 信号。
/// 与 Unix 一样存在事件合并语义——两次 poll 之间多次 Ctrl-C 可能只产出一次。
///
/// [`CtrlC`]: struct@tokio::signal::windows::CtrlC
/// [`Stream`]: trait@crate::Stream
///
/// # Example
///
/// ```no_run
/// use tokio::signal::windows::ctrl_c;
/// use tokio_stream::{StreamExt, wrappers::CtrlCStream};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
/// let signals = ctrl_c()?;
/// let mut stream = CtrlCStream::new(signals);
/// while stream.next().await.is_some() {
///     println!("ctrl-c received");
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
#[cfg_attr(docsrs, doc(cfg(all(windows, feature = "signal"))))]
pub struct CtrlCStream {
    inner: CtrlC,
}

impl CtrlCStream {
    /// 创建一个 `CtrlCStream`。
    pub fn new(interval: CtrlC) -> Self {
        Self { inner: interval }
    }

    /// 取回内部的 `CtrlC`。
    pub fn into_inner(self) -> CtrlC {
        self.inner
    }
}

impl Stream for CtrlCStream {
    type Item = ();

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<()>> {
        self.inner.poll_recv(cx)
    }
}

impl AsRef<CtrlC> for CtrlCStream {
    fn as_ref(&self) -> &CtrlC {
        &self.inner
    }
}

impl AsMut<CtrlC> for CtrlCStream {
    fn as_mut(&mut self) -> &mut CtrlC {
        &mut self.inner
    }
}

/// 将 [`CtrlBreak`] 适配为 [`Stream`] 的包装器。
///
/// 与 [`CtrlCStream`] 同属 Windows 控制台后端，但监听的是 `CTRL_BREAK_EVENT`
/// （Ctrl-Break）而非 Ctrl-C。每次收到 Ctrl-Break 产出一个 `()`，同样存在事件合并语义。
///
/// # Example
///
/// ```no_run
/// use tokio::signal::windows::ctrl_break;
/// use tokio_stream::{StreamExt, wrappers::CtrlBreakStream};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
/// let signals = ctrl_break()?;
/// let mut stream = CtrlBreakStream::new(signals);
/// while stream.next().await.is_some() {
///     println!("ctrl-break received");
/// }
/// # Ok(())
/// # }
/// ```
///
/// [`CtrlBreak`]: struct@tokio::signal::windows::CtrlBreak
/// [`Stream`]: trait@crate::Stream
#[derive(Debug)]
#[cfg_attr(docsrs, doc(cfg(all(windows, feature = "signal"))))]
pub struct CtrlBreakStream {
    inner: CtrlBreak,
}

impl CtrlBreakStream {
    /// 创建一个 `CtrlBreakStream`。
    pub fn new(interval: CtrlBreak) -> Self {
        Self { inner: interval }
    }

    /// 取回内部的 `CtrlBreak`。
    pub fn into_inner(self) -> CtrlBreak {
        self.inner
    }
}

impl Stream for CtrlBreakStream {
    type Item = ();

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<()>> {
        self.inner.poll_recv(cx)
    }
}

impl AsRef<CtrlBreak> for CtrlBreakStream {
    fn as_ref(&self) -> &CtrlBreak {
        &self.inner
    }
}

impl AsMut<CtrlBreak> for CtrlBreakStream {
    fn as_mut(&mut self) -> &mut CtrlBreak {
        &mut self.inner
    }
}
