#![cfg(not(loom))]

//! Tokio 的异步网络类型。
//!
//! 本模块提供与标准库网络类型相对应的异步封装，用于实现 TCP、UDP、Unix socket
//! 以及平台专属管道协议。Tokio 会把 socket 注册到运行时 I/O driver，通过 readiness
//! 事件驱动 `Future` 唤醒；因此传入 `from_std` 一类入口的 socket 必须已经是
//! nonblocking，否则会阻塞运行时线程并破坏调度公平性。
//!
//! # 组织结构
//!
//! * [`TcpListener`] 与 [`TcpStream`] 负责面向连接的 TCP 监听、连接和字节流 I/O。
//! * [`UdpSocket`] 负责无连接 datagram I/O，可通过 `connect` 限定默认远端。
//! * [`UnixListener`] 与 [`UnixStream`] 负责 Unix domain stream socket
//!   **（仅 Unix 可用）**。
//! * [`UnixDatagram`] 负责 Unix domain datagram socket **（仅 Unix 可用）**。
//! * [`tokio::net::unix::pipe`] 提供 FIFO pipe 的异步封装 **（仅 Unix 可用）**。
//! * [`tokio::net::windows::named_pipe`] 提供 Windows named pipe 支持
//!   **（仅 Windows 可用）**。
//!
//! # 扩展入口
//!
//! `tokio::net` 只封装 Tokio 明确支持的网络和管道资源。其它可以用文件描述符或句柄
//! 表达、并能设置为 nonblocking 的 I/O 资源，可以使用 [`AsyncFd`] 注册到同一个
//! readiness 机制中；这样能够复用运行时的唤醒与取消语义，而不需要为每种资源新增
//! 专门类型。
//!
//! [`TcpListener`]: TcpListener
//! [`TcpStream`]: TcpStream
//! [`UdpSocket`]: UdpSocket
//! [`UnixListener`]: UnixListener
//! [`UnixStream`]: UnixStream
//! [`UnixDatagram`]: UnixDatagram
//! [`tokio::net::unix::pipe`]: unix::pipe
//! [`tokio::net::windows::named_pipe`]: windows::named_pipe
//! [`AsyncFd`]: crate::io::unix::AsyncFd

mod addr;
cfg_not_wasip1! {
    #[cfg(feature = "net")]
    pub(crate) use addr::to_socket_addrs;
}
pub use addr::ToSocketAddrs;

cfg_net! {
    mod lookup_host;
    pub use lookup_host::lookup_host;

    pub mod tcp;
    pub use tcp::listener::TcpListener;
    pub use tcp::stream::TcpStream;
    cfg_not_wasip1! {
        pub use tcp::socket::TcpSocket;

        mod udp;
        #[doc(inline)]
        pub use udp::UdpSocket;
    }
}

cfg_net_unix! {
    pub mod unix;
    pub use unix::datagram::socket::UnixDatagram;
    pub use unix::listener::UnixListener;
    pub use unix::stream::UnixStream;
    pub use unix::socket::UnixSocket;
}

cfg_net_windows! {
    pub mod windows;
}
