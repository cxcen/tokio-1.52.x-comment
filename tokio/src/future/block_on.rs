//! 内部 `block_on` 辅助入口。
//!
//! 该文件为启用和未启用 runtime feature 的构建分别提供同步等待异步值的实现。
//! 启用 runtime 时必须先进入“可阻塞区域”，防止在正在驱动异步任务的线程中再次阻塞；
//! 未启用 runtime 时只能退化为 `CachedParkThread`，直接用当前线程的休眠/唤醒循环驱动异步值。

use std::future::Future;

cfg_rt! {
    #[track_caller]
    pub(crate) fn block_on<F: Future>(f: F) -> F::Output {
        // 运行时存在时，必须通过 context 检查当前线程是否允许阻塞。
        // 如果线程已经在 runtime 中驱动任务，继续阻塞会让该工作线程停止推进其它异步值。
        let mut e = crate::runtime::context::try_enter_blocking_region().expect(
            "Cannot block the current thread from within a runtime. This \
            happens because a function attempted to block the current \
            thread while the thread is being used to drive asynchronous \
            tasks."
        );
        // `BlockingRegionGuard` 持有本线程可阻塞的状态，并负责用 runtime 的线程停放机制
        // 驱动异步值；`unwrap` 只会在底层 park 失败时触发。
        e.block_on(f).unwrap()
    }
}

cfg_not_rt! {
    #[track_caller]
    pub(crate) fn block_on<F: Future>(f: F) -> F::Output {
        // 没有 runtime feature 时不存在上下文检查；这里直接创建本线程专用停放器，
        // 通过唤醒/休眠循环把异步值驱动到完成。
        let mut park = crate::runtime::park::CachedParkThread::new();
        park.block_on(f).unwrap()
    }
}
