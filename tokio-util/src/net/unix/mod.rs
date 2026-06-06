//! Unix 域套接字相关辅助工具。
//!
//! 本模块为 [`tokio::net::UnixListener`] 实现 [`Listener`] trait，使其能与 `TcpListener`
//! 一样通过统一抽象接受连接。

use super::Listener;
use std::io::Result;
use std::task::{Context, Poll};

impl Listener for tokio::net::UnixListener {
    type Io = tokio::net::UnixStream;
    type Addr = tokio::net::unix::SocketAddr;

    fn poll_accept(&mut self, cx: &mut Context<'_>) -> Poll<Result<(Self::Io, Self::Addr)>> {
        Self::poll_accept(self, cx)
    }

    fn local_addr(&self) -> Result<Self::Addr> {
        self.local_addr()
    }
}
