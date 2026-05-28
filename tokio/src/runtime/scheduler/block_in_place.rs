// # `block_in_place` 顶层调度入口
//
// `block_in_place` 允许在异步上下文中执行阻塞操作，同时不阻塞整个运行时。
//
// ## 多线程调度器行为
//
// 真实实现位于 `scheduler::multi_thread::block_in_place`，核心流程是：
//
// 1. 将当前 worker 的 `Core` 转移给新线程。
// 2. 新线程继续驱动调度器。
// 3. 当前线程临时退出 runtime 上下文并执行阻塞闭包。
// 4. 阻塞闭包返回后，当前线程尝试重新取回 `Core`。
//
// ## flavor 差异
//
// - multi-thread runtime：支持 `block_in_place`，通过 core handoff 避免少一个 worker。
// - current-thread runtime / `LocalSet`：不允许阻塞当前执行线程，会在下层实现中 panic。
// - runtime 外部或嵌套阻塞区：无需 core handoff，直接执行闭包。

use crate::runtime::scheduler;

/// 在当前 worker 线程上执行阻塞闭包，同时允许其他任务继续运行。
///
/// 此函数只是 `rt-multi-thread` feature 下的统一入口；真正的 core handoff、
/// runtime enter/exit 和 panic 条件都由 multi-thread worker 实现处理。
#[track_caller]
pub(crate) fn block_in_place<F, R>(f: F) -> R
where
    F: FnOnce() -> R,
{
    scheduler::multi_thread::block_in_place(f)
}
