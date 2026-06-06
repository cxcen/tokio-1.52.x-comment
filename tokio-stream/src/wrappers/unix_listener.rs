use crate::Stream;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::net::{UnixListener, UnixStream};

/// 将 [`UnixListener`] 适配为 [`Stream`] 的包装器。
///
/// 把 Unix 域套接字监听器的「`accept().await` 循环」封装成 `Stream`，每次产出一个
/// 新接入的连接 `io::Result<UnixStream>`。语义与 `TcpListenerStream` 一致：
///
/// - 流**永不返回 `None`**，`while let Some(..)` 会持续运行。
/// - accept 出错时产出 `Some(Err(_))` 但**不终止**流，可继续接受后续连接。
/// - 丢弃了 `poll_accept` 返回的对端地址，只保留 `UnixStream`。
///
/// # Example
///
/// ```no_run
/// use tokio::net::UnixListener;
/// use tokio_stream::{StreamExt, wrappers::UnixListenerStream};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
/// let listener = UnixListener::bind("/tmp/sock")?;
/// let mut incoming = UnixListenerStream::new(listener);
///
/// while let Some(stream) = incoming.next().await {
///     let stream = stream?;
///     let peer_addr = stream.peer_addr()?;
///     println!("Accepted connection from: {peer_addr:?}");
/// }
/// # Ok(())
/// # }
/// ```
/// [`UnixListener`]: struct@tokio::net::UnixListener
/// [`Stream`]: trait@crate::Stream
#[derive(Debug)]
#[cfg_attr(docsrs, doc(cfg(all(unix, feature = "net"))))]
pub struct UnixListenerStream {
    inner: UnixListener,
}

impl UnixListenerStream {
    /// 创建一个 `UnixListenerStream`。
    pub fn new(listener: UnixListener) -> Self {
        Self { inner: listener }
    }

    /// 取回内部的 `UnixListener`。
    pub fn into_inner(self) -> UnixListener {
        self.inner
    }
}

impl Stream for UnixListenerStream {
    type Item = io::Result<UnixStream>;

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<UnixStream>>> {
        match self.inner.poll_accept(cx) {
            Poll::Ready(Ok((stream, _))) => Poll::Ready(Some(Ok(stream))),
            Poll::Ready(Err(err)) => Poll::Ready(Some(Err(err))),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl AsRef<UnixListener> for UnixListenerStream {
    fn as_ref(&self) -> &UnixListener {
        &self.inner
    }
}

impl AsMut<UnixListener> for UnixListenerStream {
    fn as_mut(&mut self) -> &mut UnixListener {
        &mut self.inner
    }
}
