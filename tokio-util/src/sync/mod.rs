//! 同步原语。
//!
//! 本模块在 `tokio` 自带的同步原语之上，提供一些便于和 `Future`/`Stream`/`Sink`
//! 生态集成的包装类型：
//!
//! - [`CancellationToken`]：树形结构的取消令牌，支持父子级联取消；
//! - [`PollSender`]：把 `mpsc::Sender` 包装成可在 `poll` 上下文中使用的 [`Sink`]；
//! - [`PollSemaphore`]：把 `Semaphore` 包装成可在 `poll` 上下文中使用的信号量/[`Stream`]；
//! - [`ReusableBoxFuture`]：可原地复用堆分配的 `Pin<Box<dyn Future>>`，避免反复分配。
//!
//! [`Sink`]: futures_sink::Sink
//! [`Stream`]: futures_core::Stream

mod cancellation_token;
pub use cancellation_token::{
    guard::DropGuard, guard_ref::DropGuardRef, CancellationToken, WaitForCancellationFuture,
    WaitForCancellationFutureOwned,
};
pub(crate) use cancellation_token::{RunUntilCancelledFuture, RunUntilCancelledFutureOwned};

mod mpsc;
pub use mpsc::{PollSendError, PollSender};

mod poll_semaphore;
pub use poll_semaphore::PollSemaphore;

mod reusable_box;
pub use reusable_box::ReusableBoxFuture;

#[cfg(test)]
mod tests;
