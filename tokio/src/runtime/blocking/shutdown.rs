// 阻塞线程池关闭信号通道
//
// 使用 oneshot 通道实现“所有 Sender 都 drop 后通知 Receiver”的语义：
//   - 每个 worker 线程持有一个 Sender（通过 Arc 共享）
//   - 当所有 worker 线程退出（drop Sender）后，Receiver 收到通知
//   - BlockingPool::shutdown 通过 Receiver::wait 等待所有线程退出
//
// # 设计
//
// Sender 内部持有 Arc<oneshot::Sender<()>>。
// 当所有 Arc 引用都被 drop 时，oneshot::Sender 被 drop，
// 触发 oneshot::Receiver 收到 Err(RecvError)（发送端关闭）。
// Receiver::wait 将此 Err 解释为“所有线程已退出”。

//! 阻塞线程池关闭通道。
//!
//! 每个 worker 都持有一份 [`Sender`]。当所有 sender 都被 drop 后，receiver 侧会完成，
//! `BlockingPool::shutdown` 借此等待 worker 线程全部退出。

use crate::loom::sync::Arc;
use crate::sync::oneshot;

use std::time::Duration;

/// 关闭信号发送端。
///
/// 它是一个只靠 drop 触发的发送端：内部通过 `Arc` 共享 `oneshot::Sender<()>`，
/// 当所有 `Arc` 引用都被 drop 时，oneshot sender 被 drop，receiver 侧返回错误。
#[derive(Debug, Clone)]
pub(super) struct Sender {
    _tx: Arc<oneshot::Sender<()>>,
}

/// 关闭信号接收端，用于等待所有 sender 都被 drop。
#[derive(Debug)]
pub(super) struct Receiver {
    rx: oneshot::Receiver<()>,
}

/// 创建关闭通道。
///
/// 返回的 sender 会被 `BlockingPool` 保存并克隆给每个 worker；receiver 只由 pool
/// shutdown 路径持有。
pub(super) fn channel() -> (Sender, Receiver) {
    let (tx, rx) = oneshot::channel();
    let tx = Sender { _tx: Arc::new(tx) };
    let rx = Receiver { rx };

    (tx, rx)
}

impl Receiver {
    /// 阻塞当前线程，直到所有 sender 都被 drop（即所有 worker 线程退出）。
    ///
    /// `timeout = Some(duration)` 时最多等待指定时间；`None` 表示一直等待。
    ///
    /// 返回 `true` 表示收到关闭信号；返回 `false` 表示超时或正在 panic 时不能安全等待。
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
                    // 避免在 unwinding 过程中再次 panic。
                    return false;
                } else {
                    panic!(
                        "Cannot drop a runtime in a context where blocking is not allowed. \
                        This happens when a runtime is dropped from within an asynchronous context."
                    );
                }
            }
        };

        // oneshot 这里预期以 Err 完成：所有 sender drop 后，接收端观察到发送端关闭。
        //
        // 如果无法进入 blocking wait，通常说明当前线程已经处于不允许阻塞的上下文，
        // 例如在线程局部 runtime 析构期间关闭 runtime。
        if let Some(timeout) = timeout {
            e.block_on_timeout(&mut self.rx, timeout).is_ok()
        } else {
            let _ = e.block_on(&mut self.rx);
            true
        }
    }
}
