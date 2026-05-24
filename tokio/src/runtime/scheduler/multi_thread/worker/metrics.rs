//! `worker::Shared` 上与 metrics 直接相关的辅助访问器。
//!
//! 这些方法本身逻辑很薄，但它们定义了“多线程调度器共享状态”
//! 如何向上层 metrics API 暴露可读信息。

use super::Shared;

impl Shared {
    /// 返回全局注入队列的当前深度。
    ///
    /// 这个值反映的是：
    ///
    /// - 还有多少“尚未被任意 worker 领取”的远程任务
    /// - 跨线程调度与本地队列溢出压力是否正在堆积
    pub(crate) fn injection_queue_depth(&self) -> usize {
        self.inject.len()
    }
}

cfg_unstable_metrics! {
    impl Shared {
        /// 返回指定 worker 的本地队列深度。
        ///
        /// 这里通过 `remote.steal.len()` 观察该 worker 的可窃取本地队列长度，
        /// 因此它不包含：
        ///
        /// - `lifo_slot` 中那个最高优先级任务
        /// - 尚未对其他线程发布的本地瞬时状态
        ///
        /// 它更适合作为“对外近似观察值”，而不是严格精确的内部不变量。
        pub(crate) fn worker_local_queue_depth(&self, worker: usize) -> usize {
            self.remotes[worker].steal.len()
        }
    }
}
