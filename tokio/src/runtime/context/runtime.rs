// 运行时上下文进入/退出管理
//
// 本模块管理线程进入/退出运行时上下文的状态，
// 防止在运行时内部再次进入运行时（避免当前线程既驱动任务又同步等待自己）。
//
// # EnterRuntime 状态
//
//   NotEntered：当前线程不在任何运行时上下文中
//   Entered { allow_block_in_place }：当前线程在运行时上下文中
//     - allow_block_in_place=true：允许调用 block_in_place
//     - allow_block_in_place=false：不允许调用 block_in_place（已在 block_in_place 中）
//
// # enter_runtime 的作用
//
//   1. 设置 EnterRuntime::Entered 状态（防止嵌套进入）
//   2. 设置当前调度器 Handle（用于 spawn 等操作）
//   3. 初始化线程局部随机数生成器（使用运行时提供的种子）
//   4. 返回 EnterRuntimeGuard，drop 时自动恢复之前的状态
//
// 注意：设置 current Handle 由 current.rs 负责；这里额外维护的是“当前线程是否正在
// 驱动运行时”的 entered 标志，以及该 entered 状态是否允许 block_in_place。

use super::{BlockingRegionGuard, SetCurrentGuard, CONTEXT};

use crate::runtime::scheduler;
use crate::util::rand::{FastRand, RngSeed};

use std::fmt;

/// 运行时上下文状态
#[derive(Debug, Clone, Copy)]
#[must_use]
pub(crate) enum EnterRuntime {
    /// 当前线程在运行时上下文中。
    #[cfg_attr(not(feature = "rt"), allow(dead_code))]
    Entered {
        /// 是否允许调用 block_in_place（多线程调度器允许，单线程不允许）。
        ///
        /// LocalSet 等不允许迁移任务的上下文会临时把它改为 false。
        allow_block_in_place: bool,
    },

    /// 当前线程不在运行时上下文中（或正在普通阻塞区域中）。
    NotEntered,
}

/// 进入运行时上下文的守卫（RAII 模式）。
///
/// drop 时自动恢复之前的运行时状态（EnterRuntime、Handle、RNG 种子）。
#[must_use]
pub(crate) struct EnterRuntimeGuard {
    /// 阻塞区域守卫（传给 Runtime::block_on 的阻塞驱动器使用）。
    pub(crate) blocking: BlockingRegionGuard,

    /// 调度器 Handle 守卫（字段 drop 时恢复之前的 Handle）。
    #[allow(dead_code)] // 仅用于追踪守卫生命周期
    pub(crate) handle: SetCurrentGuard,

    /// 进入前的 RNG 种子（drop 时恢复）
    old_seed: RngSeed,
}

/// 将当前线程标记为在运行时上下文中，并执行 f。
///
/// 步骤：
///   1. 检查是否已在运行时上下文中（防止嵌套进入）
///   2. 设置 EnterRuntime::Entered 状态
///   3. 从 Handle 获取新的 RNG 种子，替换线程局部 RNG
///   4. 设置当前调度器 Handle
///   5. 执行 f（传入 BlockingRegionGuard）
///   6. EnterRuntimeGuard drop 时自动恢复状态
///
/// # Panics
///
/// 若当前线程已在运行时上下文中（嵌套进入），panic 提示用户。
#[track_caller]
pub(crate) fn enter_runtime<F, R>(handle: &scheduler::Handle, allow_block_in_place: bool, f: F) -> R
where
    F: FnOnce(&mut BlockingRegionGuard) -> R,
{
    let maybe_guard = CONTEXT.with(|c| {
        if c.runtime.get().is_entered() {
            None // 已在运行时上下文中，返回 None 触发 panic
        } else {
            // 先设置 entered 状态，再构造 guard。这样 f 执行期间所有 TLS 查询都会看到
            // 当前线程正在驱动运行时，嵌套 block_on 会被拒绝。
            c.runtime.set(EnterRuntime::Entered {
                allow_block_in_place,
            });

            // 从 Handle 获取新的 RNG 种子（每次进入运行时使用不同种子），
            // 避免不同 runtime enter 共享完全相同的 select! 随机序列。
            let rng_seed = handle.seed_generator().next_seed();

            // 替换线程局部 RNG 种子，保存旧种子（drop 时恢复）
            let mut rng = c.rng.get().unwrap_or_else(FastRand::new);
            let old_seed = rng.replace_seed(rng_seed);
            c.rng.set(Some(rng));

            Some(EnterRuntimeGuard {
                blocking: BlockingRegionGuard::new(),
                handle: c.set_current(handle), // 设置当前 Handle，字段 drop 时恢复。
                old_seed,
            })
        }
    });

    if let Some(mut guard) = maybe_guard {
        // guard 活到 f 返回；返回后先运行 EnterRuntimeGuard::drop 恢复 entered/RNG，
        // 再由字段 drop 恢复 current Handle。
        return f(&mut guard.blocking);
    }

    // 嵌套进入运行时，panic 提示用户
    panic!(
        "Cannot start a runtime from within a runtime. This happens \
            because a function (like `block_on`) attempted to block the \
            current thread while the thread is being used to drive \
            asynchronous tasks."
    );
}

impl fmt::Debug for EnterRuntimeGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Enter").finish()
    }
}

/// EnterRuntimeGuard drop：恢复之前的运行时状态。
impl Drop for EnterRuntimeGuard {
    fn drop(&mut self) {
        CONTEXT.with(|c| {
            assert!(c.runtime.get().is_entered());
            // 恢复 NotEntered 状态；current Handle 由 SetCurrentGuard 字段随后恢复。
            c.runtime.set(EnterRuntime::NotEntered);
            // 恢复之前的 RNG 种子，避免一次 runtime enter 改变外层上下文的随机状态。
            let mut rng = c.rng.get().unwrap_or_else(FastRand::new);
            rng.replace_seed(self.old_seed.clone());
            c.rng.set(Some(rng));
        });
    }
}

impl EnterRuntime {
    /// 是否在运行时上下文中
    pub(crate) fn is_entered(self) -> bool {
        matches!(self, EnterRuntime::Entered { .. })
    }
}
