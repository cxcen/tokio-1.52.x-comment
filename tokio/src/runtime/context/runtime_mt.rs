// 运行时上下文进入/退出辅助函数（多线程专用）
//
// 本模块提供两个辅助函数，用于在多线程调度器中管理运行时上下文状态：
//
//   current_enter_context：读取当前线程的 EnterRuntime 状态
//   exit_runtime：临时退出运行时上下文（用于 block_in_place）
//
// # exit_runtime 的使用场景
//
// block_in_place 调用时，当前线程需要临时退出运行时上下文，
// 以便在阻塞操作期间允许其他线程进入运行时（避免嵌套进入检测误报）。
// 操作完成后，通过 Reset guard 自动恢复之前的状态。

use super::{EnterRuntime, CONTEXT};

/// 返回当前线程的运行时上下文状态（Entered 或 NotEntered）
pub(crate) fn current_enter_context() -> EnterRuntime {
    CONTEXT.with(|c| c.runtime.get())
}

/// 临时退出运行时上下文，在闭包执行期间清除 Entered 状态。
///
/// 主要用于 block_in_place：
///   1. 保存当前 EnterRuntime 状态
///   2. 将状态设置为 NotEntered
///   3. 执行闭包（阻塞操作）
///   4. 通过 Reset guard 恢复之前的状态（即使闭包 panic 也能恢复）
///
/// # Panics
///
/// 若当前线程不在运行时上下文中（NotEntered），panic。
pub(crate) fn exit_runtime<F: FnOnce() -> R, R>(f: F) -> R {
    /// RAII 守卫：drop 时恢复之前的 EnterRuntime 状态
    struct Reset(EnterRuntime);

    impl Drop for Reset {
        fn drop(&mut self) {
            CONTEXT.with(|c| {
                assert!(
                    !c.runtime.get().is_entered(),
                    "closure claimed permanent executor"
                );
                c.runtime.set(self.0);
            });
        }
    }

    // 保存当前状态并设置为 NotEntered
    let was = CONTEXT.with(|c| {
        let e = c.runtime.get();
        assert!(e.is_entered(), "asked to exit when not entered");
        c.runtime.set(EnterRuntime::NotEntered);
        e
    });

    // _reset 在 f() 返回后 drop，自动恢复之前的状态
    let _reset = Reset(was);
    f()
}
