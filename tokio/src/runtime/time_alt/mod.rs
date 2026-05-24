//! 多线程替代时间驱动实现。
//!
//! 这个模块是 `runtime::time` 的并行实现，主要服务于启用了对应实验能力的多线程
//! runtime。和传统实现相比，这里把“注册”“取消”“唤醒”几类流量拆成了独立队列，
//! 让 worker 线程可以在更少全局锁竞争下推进定时器。
//!
//! 模块分工大致如下：
//!
//! - `entry`：单个定时器条目的共享状态与原始句柄。
//! - `wheel`：分层时间轮，决定条目当前应该挂在什么地方。
//! - `registration_queue`：跨线程提交新注册请求。
//! - `cancellation_queue`：异步回收/取消已注册条目。
//! - `wake_queue`：暂存已经到期、等待统一唤醒的条目。
//! - `context`：把这些局部结构组织成 worker 可用的临时上下文。

pub(crate) mod context;
pub(super) use context::{LocalContext, TempLocalContext};

pub(crate) mod cancellation_queue;

mod entry;
pub(crate) use entry::Handle as EntryHandle;
use entry::{CancellationQueueEntry, RegistrationQueueEntry, WakeQueueEntry};
use entry::{Entry, EntryList};

mod registration_queue;
pub(crate) use registration_queue::RegistrationQueue;

mod timer;
pub(crate) use timer::Timer;

mod wheel;
pub(super) use wheel::Wheel;

mod wake_queue;
pub(crate) use wake_queue::WakeQueue;

#[cfg(test)]
mod tests;
