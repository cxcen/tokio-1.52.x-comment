use super::{Core, Handle, Shared};

use crate::loom::sync::Arc;
use crate::runtime::scheduler::multi_thread::Stats;
use crate::runtime::task::trace::trace_multi_thread;
use crate::runtime::{dump, WorkerMetrics};

use std::time::Duration;

impl Handle {
    /// worker 在维护点处理一次 taskdump trace 请求。
    ///
    /// 所有 worker 先在 `trace_start` 屏障会合。屏障 leader 负责真正收集任务：
    ///
    /// 1. 从所有 remote 本地队列窃取任务到临时 local 队列。
    /// 2. 在持有正确 `synced` 的前提下调用 `trace_multi_thread`。
    /// 3. 将 `(task id, trace)` 转成 `Dump` 并写入 `TraceStatus`。
    /// 4. 通过 `trace_end` 屏障释放其它 worker。
    ///
    /// 若 worker 已经 shutdown，或 250ms 内无法与其它 worker 会合，则跳过本次 trace。
    pub(super) fn trace_core(&self, mut core: Box<Core>) -> Box<Core> {
        core.is_traced = false;

        if core.is_shutdown {
            return core;
        }

        // 等待其它 worker 会合；超时则放弃本次 trace，避免 dump 永久卡住。
        let timeout = Duration::from_millis(250); // a _very_ generous timeout
        let barrier =
            if let Some(barrier) = self.shared.trace_status.trace_start.wait_timeout(timeout) {
                barrier
            } else {
                // 不尝试 trace；运行时继续正常调度。
                return core;
            };

        if !barrier.is_leader() {
            // 非 leader worker 等待 leader 完成 trace 后继续。
            self.shared.trace_status.trace_end.wait();
            return core;
        }

        // leader worker 负责真正收集任务 trace。

        let owned = &self.shared.owned;
        let mut local = self.shared.steal_all();
        let synced = &self.shared.synced;
        let injection = &self.shared.inject;

        // Safety: `trace_multi_thread` 使用的 `synced` 与 `injection` 创建时使用的是同一个。
        let traces = unsafe { trace_multi_thread(owned, &mut local, synced, injection) }
            .into_iter()
            .map(|(id, trace)| dump::Task::new(id, trace))
            .collect();

        let result = dump::Dump::new(traces);

        // 保存结果并唤醒等待 `Handle::dump` 的任务。
        self.shared.trace_status.stash_result(result);

        // 允许其它 worker 继续调度。
        self.shared.trace_status.trace_end.wait();

        core
    }
}

impl Shared {
    /// 从所有 remote 本地队列窃取任务，合并到一个临时 local 队列。
    ///
    /// taskdump 需要在一个线程内 `poll` 待 trace 任务，因此先把每个 worker 本地队列中的
    /// 任务搬到临时队列，再交给 `trace_multi_thread` 统一处理。
    pub(super) fn steal_all(&self) -> super::queue::Local<Arc<Handle>> {
        let (_steal, mut local) = super::queue::local();

        let worker_metrics = WorkerMetrics::new();
        let mut stats = Stats::new(&worker_metrics);

        for remote in self.remotes.iter() {
            let steal = &remote.steal;
            while !steal.is_empty() {
                if let Some(task) = steal.steal_into(&mut local, &mut stats) {
                    local.push_back([task].into_iter());
                }
            }
        }

        local
    }
}
