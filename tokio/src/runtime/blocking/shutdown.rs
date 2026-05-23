// 阻塞线程池关闭信号通道
//
// 使用 oneshot 通道实现"所有 Sender 都 drop 后通知 Receiver"的语义：
//   - 每个 worker 线程持有一个 Sender（通过 Arc 共享）
//   - 当所有 worker 线程退出（drop Sender）后，Receiver 收到通知
//   - BlockingPool::shutdown 通过 Receiver::wait 等待所有线程退出
//
// # 设计
//
// Sender 内部持有 Arc<oneshot::Sender<()>>。
// 当所有 Arc 引用都被 drop 时，oneshot::Sender 被 drop，
// 触发 oneshot::Receiver 收到 Err(RecvError)（发送端关闭）。
// Receiver::wait 将此 Err 解释为"所有线程已退出"。

//! A shutdown channel.
//!
//! Each worker holds the `Sender` half. When all the `Sender` halves are
//! dropped, the `Receiver` receives a notification.

use crate::loom::sync::Arc;
use crate::sync::oneshot;

use std::time::Duration;

/// 关闭信号发送端（可克隆，每个 worker 线程持有一个）。
///
/// 内部通过 Arc 共享 oneshot::Sender，当所有 Arc 引用都被 drop 时，
/// oneshot::Sender 被 drop，触发 Receiver 收到通知。
#[derive(Debug, Clone)]
pub(super) struct Sender {
    _tx: Arc<oneshot::Sender<()>>,
}

/// 关闭信号接收端（等待所有 Sender 都被 drop）
#[derive(Debug)]
pub(super) struct Receiver {
    rx: oneshot::Receiver<()>,
}

pub(super) fn channel() -> (Sender, Receiver) {
    let (tx, rx) = oneshot::channel();
    let tx = Sender { _tx: Arc::new(tx) };
    let rx = Receiver { rx };

    (tx, rx)
}

impl Receiver {
    /// 阻塞当前线程，直到所有 Sender 都被 drop（即所有 worker 线程退出）。
    ///
    /// 若 timeout 为 Some，最多等待 timeout 时间。
    /// 若 timeout 为 None，无限等待。
    ///
    /// 返回 true 表示收到关闭信号（所有线程已退出）；
    /// 返回 false 表示超时。
    ///
    /// # Panics
    ///
    /// 若在异步上下文中调用（不允许阻塞），panic 提示用户。
    pub(crate) fn wait(&mut self, timeout: Option<Duration>) -> bool {
        use crate::runtime::context::try_enter_blocking_region;

        if timeout == Some(Duration::from_nanos(0)) {
            return false;
        }

        let mut e = match try_enter_blocking_region() {
            Some(enter) => enter,
            _ => {
                if std::thread::panicking() {
                    // Don't panic in a panic
                    return false;
                } else {
                    panic!(
                        "Cannot drop a runtime in a context where blocking is not allowed. \
                        This happens when a runtime is dropped from within an asynchronous context."
                    );
                }
            }
        };

        // The oneshot completes with an Err
        //
        // If blocking fails to wait, this indicates a problem parking the
        // current thread (usually, shutting down a runtime stored in a
        // thread-local).
        if let Some(timeout) = timeout {
            e.block_on_timeout(&mut self.rx, timeout).is_ok()
        } else {
            let _ = e.block_on(&mut self.rx);
            true
        }
    }
}
