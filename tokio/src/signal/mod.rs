//! Tokio 的异步信号处理支持。
//!
//! 信号处理本身包含全局处理器、平台默认行为和事件合并等微妙语义，使用时需要谨慎。Tokio 尽量采用
//! 通用的最佳实践把操作系统信号转换成异步通知，但应用仍应结合自身的关闭、重载和清理策略评估这些
//! 语义是否合适。
//!
//! 平台特定结构的文档中记录了该模块无法规避的基础限制，例如 Unix 信号处理器无法恢复默认行为、
//! Windows 控制事件可能影响整个进程等。
//!
//! # 示例
//!
//! 收到 `"ctrl-c"` 通知后打印消息。
//!
//! ```rust,no_run
//! use tokio::signal;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     signal::ctrl_c().await?;
//!     println!("ctrl-c received!");
//!     Ok(())
//! }
//! ```
//!
//! 在 Unix 上等待 `SIGHUP`。
//!
//! ```rust,no_run
//! # #[cfg(unix)] {
//! use tokio::signal::unix::{signal, SignalKind};
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // 无限接收 hangup 信号的流。
//!     let mut stream = signal(SignalKind::hangup())?;
//!
//!     // 每次收到 HUP 信号时打印。
//!     loop {
//!         stream.recv().await;
//!         println!("got signal HUP");
//!     }
//! }
//! # }
//! ```
use crate::sync::watch::Receiver;
use std::task::{Context, Poll};

#[cfg(feature = "signal")]
mod ctrl_c;
#[cfg(feature = "signal")]
pub use ctrl_c::ctrl_c;

#[cfg(unix)]
pub(crate) mod registry;

pub mod unix;
pub mod windows;

mod reusable_box;
use self::reusable_box::ReusableBoxFuture;

#[derive(Debug)]
struct RxFuture {
    inner: ReusableBoxFuture<Receiver<()>>,
}

async fn make_future(mut rx: Receiver<()>) -> Receiver<()> {
    rx.changed().await.expect("signal sender went away");
    rx
}

impl RxFuture {
    fn new(rx: Receiver<()>) -> Self {
        Self {
            inner: ReusableBoxFuture::new(make_future(rx)),
        }
    }

    async fn recv(&mut self) {
        use std::future::poll_fn;
        poll_fn(|cx| self.poll_recv(cx)).await
    }

    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.inner
            .poll(cx)
            .map(|rx| self.inner.set(make_future(rx)))
    }
}
