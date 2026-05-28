use crate::loom::sync::atomic::{AtomicBool, Ordering};
use crate::loom::sync::{Barrier, Mutex};
use crate::runtime::dump::Dump;
use crate::runtime::scheduler::multi_thread::Handle;
use crate::sync::notify::Notify;

/// # 多线程 taskdump 协调状态
///
/// `TraceStatus` 是所有 worker 共享的 trace 请求状态。一次 taskdump 需要让所有 worker
/// 在安全点会合，由 leader worker 收集队列和任务 backtrace，最后把 `Dump` 交还给
/// 发起请求的 `Handle::dump`。
pub(super) struct TraceStatus {
    /// 是否有 taskdump 请求正在等待 worker 处理。
    ///
    /// `start_trace_request` 用 CAS 从 `false` 切到 `true`，保证同一时间只有一个 dump。
    pub(super) trace_requested: AtomicBool,

    /// 所有 worker 开始 trace 前的会合屏障。
    pub(super) trace_start: Barrier,

    /// leader 完成 trace 后释放其它 worker 的屏障。
    pub(super) trace_end: Barrier,

    /// trace 结果可读取时通知发起 dump 的任务。
    pub(super) result_ready: Notify,

    /// leader worker 生成的 dump 结果。
    pub(super) trace_result: Mutex<Option<Dump>>,
}

impl TraceStatus {
    /// 创建 trace 协调状态。
    ///
    /// `remotes_len` 是需要参与屏障的 worker 数量。
    pub(super) fn new(remotes_len: usize) -> Self {
        Self {
            trace_requested: AtomicBool::new(false),
            trace_start: Barrier::new(remotes_len),
            trace_end: Barrier::new(remotes_len),
            result_ready: Notify::new(),
            trace_result: Mutex::new(None),
        }
    }

    /// 当前是否有 trace 请求。
    ///
    /// worker 在定期维护点读取该标志；`Relaxed` 足够，因为它只决定是否进入较重的
    /// taskdump 协议，具体会合由 `Barrier` 和 `Mutex` 同步。
    pub(super) fn trace_requested(&self) -> bool {
        self.trace_requested.load(Ordering::Relaxed)
    }

    /// 开始一次 taskdump 请求。
    ///
    /// 如果已有 dump 正在进行，当前请求会反复通知所有 worker 并让出执行权，直到前一次
    /// 请求结束并成功把 `trace_requested` 从 `false` 改为 `true`。
    pub(super) async fn start_trace_request(&self, handle: &Handle) {
        while self
            .trace_requested
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            handle.notify_all();
            crate::task::yield_now().await;
        }
    }

    /// 保存 leader worker 生成的 dump 结果，并唤醒等待者。
    pub(super) fn stash_result(&self, dump: Dump) {
        let _ = self.trace_result.lock().insert(dump);
        self.result_ready.notify_one();
    }

    /// 取走已生成的 dump 结果。
    pub(super) fn take_result(&self) -> Option<Dump> {
        self.trace_result.lock().take()
    }

    /// 结束当前 taskdump 请求，让后续 dump 请求可以继续。
    pub(super) async fn end_trace_request(&self, handle: &Handle) {
        while self
            .trace_requested
            .compare_exchange(true, false, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            handle.notify_all();
            crate::task::yield_now().await;
        }
    }
}
