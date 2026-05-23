// 阻塞区域管理（blocking region）
//
// 本模块管理线程进入/退出阻塞区域的状态。
//
// # 核心概念
//
// "阻塞区域"是指线程可以安全地执行阻塞操作（如 std::thread::sleep、文件 I/O 等）的区域。
// 在运行时上下文中，阻塞操作会阻塞整个线程，影响其他任务的执行。
//
// # BlockingRegionGuard
//
// 持有此 Guard 表示当前线程处于阻塞区域中，可以安全地调用阻塞操作。
// 通过 block_on 方法在阻塞区域中驱动 Future（用于 Runtime::block_on）。
//
// # DisallowBlockInPlaceGuard
//
// 临时禁止 block_in_place 调用（用于 spawn_blocking 内部，防止递归 block_in_place）。
// drop 时恢复之前的 allow_block_in_place 状态。
//
// # try_enter_blocking_region
//
// 尝试进入阻塞区域：
//   - 若当前线程不在运行时上下文中（NotEntered），允许进入（返回 Some(Guard)）
//   - 若当前线程在运行时上下文中（Entered），不允许进入（返回 None）
//   - 若线程局部变量已销毁（线程退出），默认允许进入（宽松策略）

use super::{EnterRuntime, CONTEXT};

use crate::loom::thread::AccessError;
use crate::util::markers::NotSendOrSync;

use std::marker::PhantomData;
use std::time::Duration;

/// 阻塞区域守卫（RAII 模式）。
///
/// 持有此 Guard 表示当前线程处于阻塞区域中，可以安全地调用阻塞操作。
/// 标记为 !Send + !Sync（不能跨线程移动或共享）。
#[must_use]
pub(crate) struct BlockingRegionGuard {
    _p: PhantomData<NotSendOrSync>,
}

/// 临时禁止 block_in_place 的守卫。
///
/// 持有 bool 值：true 表示之前允许 block_in_place（drop 时需要恢复）。
pub(crate) struct DisallowBlockInPlaceGuard(bool);

/// 尝试进入阻塞区域。
///
/// 若当前线程不在运行时上下文中，返回 Some(BlockingRegionGuard)；
/// 若在运行时上下文中，返回 None（不允许在运行时中直接阻塞线程）。
/// 若线程局部变量已销毁，默认允许进入（宽松策略，避免误报）。
pub(crate) fn try_enter_blocking_region() -> Option<BlockingRegionGuard> {
    CONTEXT
        .try_with(|c| {
            if c.runtime.get().is_entered() {
                None // 在运行时上下文中，不允许阻塞
            } else {
                Some(BlockingRegionGuard::new())
            }
            // 若线程局部变量访问失败（线程正在退出），默认允许进入
        })
        .unwrap_or_else(|_| Some(BlockingRegionGuard::new()))
}

/// 临时禁止 block_in_place（在当前运行时上下文中）。
///
/// 若当前允许 block_in_place（allow_block_in_place=true），
/// 将其设置为 false，并返回 DisallowBlockInPlaceGuard(true)（drop 时恢复）。
/// 否则返回 DisallowBlockInPlaceGuard(false)（drop 时无需恢复）。
pub(crate) fn disallow_block_in_place() -> DisallowBlockInPlaceGuard {
    let reset = CONTEXT.try_with(|c| {
        if let EnterRuntime::Entered {
            allow_block_in_place: true,
        } = c.runtime.get()
        {
            // 当前允许 block_in_place，临时禁止
            c.runtime.set(EnterRuntime::Entered {
                allow_block_in_place: false,
            });
            true // 需要在 drop 时恢复
        } else {
            false // 已经禁止，无需操作
        }
    });

    DisallowBlockInPlaceGuard(reset.unwrap_or(false))
}

impl BlockingRegionGuard {
    pub(super) fn new() -> BlockingRegionGuard {
        BlockingRegionGuard { _p: PhantomData }
    }

    /// 在阻塞区域中驱动 Future（Runtime::block_on 的核心实现）。
    ///
    /// 使用 CachedParkThread 在当前线程上阻塞执行 Future：
    ///   1. 创建基于 UnparkThread 的 Waker
    ///   2. 在循环中 poll Future
    ///   3. 若返回 Pending，休眠当前线程
    ///   4. 被 Waker 唤醒后重新 poll
    pub(crate) fn block_on<F>(&mut self, f: F) -> Result<F::Output, AccessError>
    where
        F: std::future::Future,
    {
        use crate::runtime::park::CachedParkThread;
        let mut park = CachedParkThread::new();
        park.block_on(f)
    }

    /// 在阻塞区域中驱动 Future，最多等待 timeout 时间。
    ///
    /// 若 Future 在 timeout 前完成，返回 Ok(output)；
    /// 若超时，返回 Err(())。
    pub(crate) fn block_on_timeout<F>(&mut self, f: F, timeout: Duration) -> Result<F::Output, ()>
    where
        F: std::future::Future,
    {
        use crate::runtime::park::CachedParkThread;
        use std::task::Context;
        use std::task::Poll::Ready;
        use std::time::Instant;

        let mut park = CachedParkThread::new();
        let waker = park.waker().map_err(|_| ())?;
        let mut cx = Context::from_waker(&waker);

        pin!(f);
        let when = Instant::now() + timeout;

        loop {
            if let Ready(v) = crate::task::coop::budget(|| f.as_mut().poll(&mut cx)) {
                return Ok(v);
            }

            let now = Instant::now();

            if now >= when {
                return Err(());
            }

            park.park_timeout(when - now);
        }
    }
}

/// DisallowBlockInPlaceGuard drop：恢复之前的 allow_block_in_place 状态
impl Drop for DisallowBlockInPlaceGuard {
    fn drop(&mut self) {
        if self.0 {
            // 之前允许 block_in_place，恢复
            CONTEXT.with(|c| {
                if let EnterRuntime::Entered {
                    allow_block_in_place: false,
                } = c.runtime.get()
                {
                    c.runtime.set(EnterRuntime::Entered {
                        allow_block_in_place: true,
                    });
                }
            });
        }
    }
}
