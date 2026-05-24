use super::{cancellation_queue, RegistrationQueue, Wheel};

/// 替代时间驱动在 worker 本地持有的上下文。
///
/// 这里聚合了推进定时器所需的几块核心本地状态：
///
/// - `wheel`：真正保存已注册条目的分层时间轮。
/// - `registration_queue`：收集待注册条目。
/// - `canc_tx / canc_rx`：协调异步取消。
pub(crate) struct LocalContext {
    /// 当前 worker 本地的时间轮。
    pub(crate) wheel: Wheel,
    /// 等待注册到时间轮的条目队列。
    pub(crate) registration_queue: RegistrationQueue,
    /// 取消请求发送端，注册时会发给条目保存。
    pub(crate) canc_tx: cancellation_queue::Sender,
    /// 本地消费取消请求的接收端。
    pub(crate) canc_rx: cancellation_queue::Receiver,
}

impl LocalContext {
    pub(crate) fn new() -> Self {
        let (canc_tx, canc_rx) = cancellation_queue::new();
        Self {
            wheel: Wheel::new(),
            registration_queue: RegistrationQueue::new(),
            canc_tx,
            canc_rx,
        }
    }
}

pub(crate) enum TempLocalContext<'a> {
    /// runtime 正常运行中，可以继续向本地时间轮注册新条目。
    Running {
        /// 当前 worker 的本地注册队列。
        registration_queue: &'a mut RegistrationQueue,
        /// 当前时间轮已经推进到的 tick。
        elapsed: u64,
    },
    #[cfg(feature = "rt-multi-thread")]
    /// runtime 正在关闭，不再接受新的 timer 注册。
    Shutdown,
}

impl<'a> TempLocalContext<'a> {
    pub(crate) fn new_running(cx: &'a mut LocalContext) -> Self {
        TempLocalContext::Running {
            registration_queue: &mut cx.registration_queue,
            elapsed: cx.wheel.elapsed(),
        }
    }

    #[cfg(feature = "rt-multi-thread")]
    pub(crate) fn new_shutdown() -> Self {
        TempLocalContext::Shutdown
    }
}
