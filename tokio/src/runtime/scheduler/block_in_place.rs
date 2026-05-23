// block_in_place — 在当前 worker 线程上执行阻塞操作
//
// block_in_place 允许在异步上下文中执行阻塞操作，同时不阻塞整个运行时：
//   1. 将当前 worker 的 Core 转移给新线程（新线程继续驱动调度器）
//   2. 当前线程执行阻塞操作（不再参与调度）
//   3. 阻塞操作完成后，当前线程尝试重新获取 Core 继续执行
//
// 只有多线程调度器支持 block_in_place（单线程调度器会 panic）。

use crate::runtime::scheduler;

/// 在当前 worker 线程上执行阻塞闭包，同时允许其他任务继续运行。
///
/// 通过将 Core 转移给新线程，使调度器在当前线程阻塞期间仍能继续运行。
/// 只支持多线程调度器（rt-multi-thread feature）。
#[track_caller]
pub(crate) fn block_in_place<F, R>(f: F) -> R
where
    F: FnOnce() -> R,
{
    scheduler::multi_thread::block_in_place(f)
}
