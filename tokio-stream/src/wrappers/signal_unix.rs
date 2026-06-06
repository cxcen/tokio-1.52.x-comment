use crate::Stream;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::signal::unix::Signal;

/// 将 [`Signal`]（Unix 信号监听器）适配为 [`Stream`] 的包装器。
///
/// 把 `Signal::recv().await` 封装成 `Stream`，每收到一次对应信号就产出一个 `()`。
///
/// # 语义要点
///
/// - `Item` 是 `()`：信号本身不携带数据，流只表达「信号到达」这一事件。
/// - **信号会合并**：底层基于自管道（self-pipe）+ 原子标志，若同一信号在两次 poll 之间
///   到达多次，可能只产出一次。因此不能用产出次数来精确计数信号触发次数。
/// - 流通常**不会自行结束**：只要监听器存活，就会持续等待信号。
/// - 这是 Unix 专属后端（`SignalKind` 对应 `SIGHUP`、`SIGTERM` 等 POSIX 信号），
///   与 Windows 下的 `CtrlCStream` / `CtrlBreakStream` 控制台事件模型不同。
///
/// # Example
///
/// ```no_run
/// use tokio::signal::unix::{signal, SignalKind};
/// use tokio_stream::{StreamExt, wrappers::SignalStream};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
/// let signals = signal(SignalKind::hangup())?;
/// let mut stream = SignalStream::new(signals);
/// while stream.next().await.is_some() {
///     println!("hangup signal received");
/// }
/// # Ok(())
/// # }
/// ```
/// [`Signal`]: struct@tokio::signal::unix::Signal
/// [`Stream`]: trait@crate::Stream
#[derive(Debug)]
#[cfg_attr(docsrs, doc(cfg(all(unix, feature = "signal"))))]
pub struct SignalStream {
    inner: Signal,
}

impl SignalStream {
    /// 创建一个 `SignalStream`。
    pub fn new(signal: Signal) -> Self {
        Self { inner: signal }
    }

    /// 取回内部的 `Signal`。
    pub fn into_inner(self) -> Signal {
        self.inner
    }
}

impl Stream for SignalStream {
    type Item = ();

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<()>> {
        self.inner.poll_recv(cx)
    }
}

impl AsRef<Signal> for SignalStream {
    fn as_ref(&self) -> &Signal {
        &self.inner
    }
}

impl AsMut<Signal> for SignalStream {
    fn as_mut(&mut self) -> &mut Signal {
        &mut self.inner
    }
}
