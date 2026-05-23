// 当前调度器 Handle 的线程局部管理
//
// 每个线程通过 HandleCell 存储当前活跃的调度器 Handle。
// 支持嵌套进入（depth 计数器），确保 Guard drop 时正确恢复之前的 Handle。
//
// # 使用场景
//
//   tokio::spawn → context::with_current(|handle| handle.spawn(...))
//     → 从线程局部变量获取当前调度器 Handle，调用其 spawn 方法
//
//   Runtime::enter() → try_set_current(handle)
//     → 将 Handle 设置为当前活跃 Handle，返回 SetCurrentGuard
//     → Guard drop 时恢复之前的 Handle（支持嵌套）
//
// # 嵌套支持
//
//   let guard1 = handle1.enter();  // depth: 0 → 1, current = handle1
//   let guard2 = handle2.enter();  // depth: 1 → 2, current = handle2
//   drop(guard2);                  // depth: 2 → 1, current = handle1
//   drop(guard1);                  // depth: 1 → 0, current = None
//
// Guard 必须按 LIFO 顺序 drop（否则 panic），确保 Handle 栈的一致性。

use super::{Context, CONTEXT};

use crate::runtime::{scheduler, TryCurrentError};
use crate::util::markers::SyncNotSend;

use std::cell::{Cell, RefCell};
use std::marker::PhantomData;

/// 进入运行时上下文的守卫（RAII 模式）。
///
/// drop 时自动恢复之前的调度器 Handle。
/// 标记为 !Send（不能跨线程移动），确保 Guard 在创建它的线程上 drop。
#[derive(Debug)]
#[must_use]
pub(crate) struct SetCurrentGuard {
    /// 进入前的调度器 Handle（drop 时恢复）
    prev: Option<scheduler::Handle>,

    /// 此 Guard 对应的嵌套深度（用于验证 drop 顺序）
    depth: usize,

    /// 标记为 !Send（线程局部变量不能跨线程使用）
    _p: PhantomData<SyncNotSend>,
}

/// 线程局部的调度器 Handle 存储单元
pub(super) struct HandleCell {
    /// 当前活跃的调度器 Handle（None 表示不在任何运行时上下文中）
    handle: RefCell<Option<scheduler::Handle>>,

    /// 嵌套进入深度（每次 try_set_current 递增，Guard drop 时递减）
    depth: Cell<usize>,
}

/// 将指定 Handle 设置为当前活跃 Handle，返回 SetCurrentGuard。
///
/// Guard drop 时自动恢复之前的 Handle。
/// 若线程局部变量已被销毁（线程退出后），返回 None。
pub(crate) fn try_set_current(handle: &scheduler::Handle) -> Option<SetCurrentGuard> {
    CONTEXT.try_with(|ctx| ctx.set_current(handle)).ok()
}

/// 获取当前活跃的调度器 Handle 并调用 f。
///
/// 返回值：
///   - Ok(R)：成功获取 Handle 并调用 f
///   - Err(TryCurrentError::NoContext)：当前线程不在任何运行时上下文中
///   - Err(TryCurrentError::ThreadLocalDestroyed)：线程局部变量已被销毁
pub(crate) fn with_current<F, R>(f: F) -> Result<R, TryCurrentError>
where
    F: FnOnce(&scheduler::Handle) -> R,
{
    match CONTEXT.try_with(|ctx| ctx.current.handle.borrow().as_ref().map(f)) {
        Ok(Some(ret)) => Ok(ret),
        Ok(None) => Err(TryCurrentError::new_no_context()),
        Err(_access_error) => Err(TryCurrentError::new_thread_local_destroyed()),
    }
}

impl Context {
    /// 将 Handle 设置为当前活跃 Handle，返回 SetCurrentGuard。
    ///
    /// 保存之前的 Handle（用于 Guard drop 时恢复），递增嵌套深度。
    pub(super) fn set_current(&self, handle: &scheduler::Handle) -> SetCurrentGuard {
        // 替换当前 Handle，保存之前的 Handle
        let old_handle = self.current.handle.borrow_mut().replace(handle.clone());
        let depth = self.current.depth.get();

        assert!(depth != usize::MAX, "reached max `enter` depth");

        let depth = depth + 1;
        self.current.depth.set(depth);

        SetCurrentGuard {
            prev: old_handle,
            depth,
            _p: PhantomData,
        }
    }
}

impl HandleCell {
    /// 创建空的 HandleCell（const 初始化，用于线程局部变量）
    pub(super) const fn new() -> HandleCell {
        HandleCell {
            handle: RefCell::new(None),
            depth: Cell::new(0),
        }
    }
}

/// SetCurrentGuard drop 时恢复之前的调度器 Handle。
///
/// 验证 drop 顺序（depth 必须匹配），确保 Guard 按 LIFO 顺序 drop。
/// 若 drop 顺序错误且不在 panic 中，则 panic（防止 Handle 栈损坏）。
impl Drop for SetCurrentGuard {
    fn drop(&mut self) {
        CONTEXT.with(|ctx| {
            let depth = ctx.current.depth.get();

            if depth != self.depth {
                if !std::thread::panicking() {
                    // Guard drop 顺序错误（非 LIFO），panic 提示用户
                    panic!(
                        "`EnterGuard` values dropped out of order. Guards returned by \
                         `tokio::runtime::Handle::enter()` must be dropped in the reverse \
                         order as they were acquired."
                    );
                } else {
                    // 已在 panic 中，不再触发新 panic（避免双重 panic 中止进程）
                    // 注意：这会使 Handle 栈处于不一致状态
                    return;
                }
            }

            // 恢复之前的 Handle，递减嵌套深度
            *ctx.current.handle.borrow_mut() = self.prev.take();
            ctx.current.depth.set(depth - 1);
        });
    }
}
