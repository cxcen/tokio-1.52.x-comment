#![cfg(not(loom))]

//! 面向 Tokio 的 TCP / UDP / Unix 网络辅助工具。
//!
//! 核心是 [`Listener`] trait：它把 `TcpListener` 与 `UnixListener` 抽象成统一接口，从而
//! 可以编写「对监听器类型无关」的接受连接逻辑；再配合 [`Either`]，还能在运行时于两种监听
//! 器之间二选一。

use crate::either::Either;
use std::future::Future;
use std::io::Result;
use std::pin::Pin;
use std::task::{Context, Poll};

#[cfg(unix)]
pub mod unix;

/// 监听器抽象：统一 `TcpListener` 与 `UnixListener`。
///
/// 借助该 trait，调用方无需关心底层是 TCP 还是 Unix 域套接字，即可用相同代码接受连接。
pub trait Listener {
    /// 该监听器接受到的连接流（stream）类型。
    type Io: tokio::io::AsyncRead + tokio::io::AsyncWrite;
    /// 该监听器的套接字地址类型（TCP 为 [`std::net::SocketAddr`]，Unix 为对应的地址类型）。
    type Addr;

    /// 以 `poll` 形式尝试接受一个新进来的连接。
    fn poll_accept(&mut self, cx: &mut Context<'_>) -> Poll<Result<(Self::Io, Self::Addr)>>;

    /// 接受一个新进来的连接，返回一个可 `.await` 的 future（基于 `poll_accept` 实现）。
    fn accept(&mut self) -> ListenerAcceptFut<'_, Self>
    where
        Self: Sized,
    {
        ListenerAcceptFut { listener: self }
    }

    /// 返回该监听器绑定的本地地址。
    fn local_addr(&self) -> Result<Self::Addr>;
}

impl Listener for tokio::net::TcpListener {
    type Io = tokio::net::TcpStream;
    type Addr = std::net::SocketAddr;

    fn poll_accept(&mut self, cx: &mut Context<'_>) -> Poll<Result<(Self::Io, Self::Addr)>> {
        Self::poll_accept(self, cx)
    }

    fn local_addr(&self) -> Result<Self::Addr> {
        self.local_addr()
    }
}

/// 用于从某个 [`Listener`] 接受一个新连接的 future。
///
/// 它只是对监听器的一个可变借用做了封装，每次 `poll` 转发到 `Listener::poll_accept`。
#[derive(Debug)]
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct ListenerAcceptFut<'a, L> {
    listener: &'a mut L,
}

impl<'a, L> Future for ListenerAcceptFut<'a, L>
where
    L: Listener,
{
    type Output = Result<(L::Io, L::Addr)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.listener.poll_accept(cx)
    }
}

// 让 `Either<L, R>` 在 `L`、`R` 都是 `Listener` 时也能当作监听器使用：可在运行时根据条件
// 选择两种监听器之一（如 TCP 或 Unix），再以统一方式接受连接 / 查询本地地址。接受到的
// 连接与地址同样用 `Either` 包裹，保留具体来自哪一侧的信息。
impl<L, R> Either<L, R>
where
    L: Listener,
    R: Listener,
{
    /// 从当前持有的那一侧监听器接受一个新进来的连接。
    pub async fn accept(&mut self) -> Result<Either<(L::Io, L::Addr), (R::Io, R::Addr)>> {
        match self {
            Either::Left(listener) => {
                let (stream, addr) = listener.accept().await?;
                Ok(Either::Left((stream, addr)))
            }
            Either::Right(listener) => {
                let (stream, addr) = listener.accept().await?;
                Ok(Either::Right((stream, addr)))
            }
        }
    }

    /// 返回当前持有的那一侧监听器绑定的本地地址。
    pub fn local_addr(&self) -> Result<Either<L::Addr, R::Addr>> {
        match self {
            Either::Left(listener) => {
                let addr = listener.local_addr()?;
                Ok(Either::Left(addr))
            }
            Either::Right(listener) => {
                let addr = listener.local_addr()?;
                Ok(Either::Right(addr))
            }
        }
    }
}
