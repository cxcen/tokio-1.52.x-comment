use crate::Stream;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::net::{TcpListener, TcpStream};

/// 将 [`TcpListener`] 适配为 [`Stream`] 的包装器。
///
/// 把「`accept().await` 循环」封装成 `Stream`：每次产出一个新接入的连接
/// `io::Result<TcpStream>`。这样就能用 `StreamExt` 的组合子统一处理多个监听器，
/// 例如把 IPv4 与 IPv6 两个监听器 `merge` 进同一个循环。
///
/// # 取值语义
///
/// - 此流**永不返回 `None`**：`poll_accept` 要么给出新连接 `Some(Ok(_))`，要么给出
///   错误 `Some(Err(_))`，要么 `Pending`。因此 `while let Some(..)` 循环会一直运行。
/// - 错误**不会**终止流：即便某次 accept 失败（如文件描述符耗尽），产出 `Some(Err(e))`
///   后仍可继续 poll 接受后续连接。是否退出由调用方自行决定。
/// - 每次接受连接时丢弃了对端地址（`poll_accept` 返回的元组第二项），只保留
///   `TcpStream`；如需地址可改用 `TcpStream::peer_addr`。
///
/// # Example
///
/// 在同一个循环里同时接受来自 IPv4 与 IPv6 监听器的连接：
///
/// ```no_run
/// # #[cfg(not(target_family = "wasm"))]
/// # {
/// use std::net::{Ipv4Addr, Ipv6Addr};
///
/// use tokio::net::TcpListener;
/// use tokio_stream::{StreamExt, wrappers::TcpListenerStream};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
/// let ipv4_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 8080)).await?;
/// let ipv6_listener = TcpListener::bind((Ipv6Addr::LOCALHOST, 8080)).await?;
/// let ipv4_connections = TcpListenerStream::new(ipv4_listener);
/// let ipv6_connections = TcpListenerStream::new(ipv6_listener);
///
/// let mut connections = ipv4_connections.merge(ipv6_connections);
/// while let Some(tcp_stream) = connections.next().await {
///     let stream = tcp_stream?;
///     let peer_addr = stream.peer_addr()?;
///     println!("accepted connection; peer address = {peer_addr}");
/// }
/// # Ok(())
/// # }
/// # }
/// ```
///
/// [`TcpListener`]: struct@tokio::net::TcpListener
/// [`Stream`]: trait@crate::Stream
#[derive(Debug)]
#[cfg_attr(docsrs, doc(cfg(feature = "net")))]
pub struct TcpListenerStream {
    inner: TcpListener,
}

impl TcpListenerStream {
    /// 创建一个 `TcpListenerStream`。
    pub fn new(listener: TcpListener) -> Self {
        Self { inner: listener }
    }

    /// 取回内部的 `TcpListener`。
    pub fn into_inner(self) -> TcpListener {
        self.inner
    }
}

impl Stream for TcpListenerStream {
    type Item = io::Result<TcpStream>;

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<TcpStream>>> {
        match self.inner.poll_accept(cx) {
            Poll::Ready(Ok((stream, _))) => Poll::Ready(Some(Ok(stream))),
            Poll::Ready(Err(err)) => Poll::Ready(Some(Err(err))),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl AsRef<TcpListener> for TcpListenerStream {
    fn as_ref(&self) -> &TcpListener {
        &self.inner
    }
}

impl AsMut<TcpListener> for TcpListenerStream {
    fn as_mut(&mut self) -> &mut TcpListener {
        &mut self.inner
    }
}
