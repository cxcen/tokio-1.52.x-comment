use super::Handle;

use crate::runtime::Dump;

impl Handle {
    /// 生成当前 multi-thread runtime 的 taskdump。
    ///
    /// 流程：
    ///
    /// 1. 通过 `TraceStatus::start_trace_request` 抢占全局 trace 请求位；已有 dump 进行中时等待。
    /// 2. 通知所有 worker，让它们在维护点进入 `trace_core`。
    /// 3. 等 leader worker 生成 `Dump` 并写入 `TraceStatus::trace_result`。
    /// 4. 清除 trace 请求位，让排队的下一次 dump 可以继续。
    pub(crate) async fn dump(&self) -> Dump {
        let trace_status = &self.shared.trace_status;

        // 如果已有 dump 正在进行，等待它结束后再开始本次请求。
        trace_status.start_trace_request(self).await;

        let result = loop {
            if let Some(result) = trace_status.take_result() {
                break result;
            } else {
                // 唤醒 worker 以推动它们进入维护点；随后等待 leader 写入结果。
                self.notify_all();
                trace_status.result_ready.notified().await;
            }
        };

        // 允许其它排队的 dump 请求继续。
        trace_status.end_trace_request(self).await;

        result
    }
}
