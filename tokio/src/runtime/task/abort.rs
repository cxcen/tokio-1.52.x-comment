// # `AbortHandle`：任务取消句柄
//
// `AbortHandle` 是 `JoinHandle` 的“轻量版”：
//
// - 只能取消任务，不能等待任务完成（无 `Future` 实现）。
// - 可以克隆，每次克隆增加引用计数。
// - drop 时只减少引用计数，不取消任务。
//
// ## 与 `JoinHandle` 的区别
//
// - `JoinHandle`：持有 `JOIN_INTEREST` 位，可以 `await` 获取输出。
// - `AbortHandle`：不持有 `JOIN_INTEREST` 位，只能调用 `abort()`。
//
// ## 取消流程
//
// ```text
// remote_abort
//   -> state::transition_to_notified_and_cancel
//   -> 设置 `CANCELLED` 位 + `NOTIFIED` 位
//   -> 若任务处于 Idle：提交新 `Notified` 到运行队列
//   -> 任务被 poll 时检测到 `CANCELLED` 位，drop `Future` 并存储 `JoinError`
// ```

use crate::runtime::task::{Header, RawTask};
use std::fmt;
use std::panic::{RefUnwindSafe, UnwindSafe};

/// 任务取消句柄（可克隆，不能等待任务完成）。
///
/// drop `AbortHandle` 不会取消任务，只会释放引用计数。
/// 调用 `abort()` 才会请求取消任务。
#[cfg_attr(docsrs, doc(cfg(feature = "rt")))]
pub struct AbortHandle {
    /// 任务的原始句柄（类型擦除后的指针）。
    raw: RawTask,
}

impl AbortHandle {
    /// 从 `RawTask` 创建 `AbortHandle`（由 `JoinHandle::abort_handle` 调用）。
    pub(super) fn new(raw: RawTask) -> Self {
        Self { raw }
    }

    /// 请求取消任务（远程中止）。
    ///
    /// 通过 `remote_abort` 设置 `CANCELLED` 位并将任务重新入队。
    /// 任务在下次被 `poll` 时会检测到 `CANCELLED` 位并执行取消逻辑。
    ///
    /// 若任务已取消或已完成，此方法无效。
    /// `spawn_blocking` 任务无法被中止（非 async）。
    pub fn abort(&self) {
        self.raw.remote_abort();
    }

    /// 检查任务是否已完成（`COMPLETE` 位是否已设置）。
    pub fn is_finished(&self) -> bool {
        let state = self.raw.state().load();
        state.is_complete()
    }

    /// 返回任务的唯一 ID。
    pub fn id(&self) -> super::Id {
        // Safety: `AbortHandle` 持有有效引用计数，因此 `Header` 指针有效。
        unsafe { Header::get_id(self.raw.header_ptr()) }
    }
}

// Safety: `AbortHandle` 只持有 `RawTask` 引用计数句柄；取消通过原子状态机与调度器交互，
// 可以安全地跨线程传递和共享。
unsafe impl Send for AbortHandle {}
unsafe impl Sync for AbortHandle {}

impl UnwindSafe for AbortHandle {}
impl RefUnwindSafe for AbortHandle {}

impl fmt::Debug for AbortHandle {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        let id_ptr = unsafe { Header::get_id_ptr(self.raw.header_ptr()) };
        let id = unsafe { id_ptr.as_ref() };
        fmt.debug_struct("AbortHandle").field("id", id).finish()
    }
}

/// drop `AbortHandle`：减少引用计数（不取消任务）。
///
/// 通过 vtable 的 `drop_abort_handle` 函数指针调用 `Harness::drop_reference`，
/// 若引用计数归零则释放任务内存。
impl Drop for AbortHandle {
    fn drop(&mut self) {
        self.raw.drop_abort_handle();
    }
}

/// clone `AbortHandle`：增加引用计数，返回新句柄。
impl Clone for AbortHandle {
    fn clone(&self) -> Self {
        self.raw.ref_inc(); // 为新句柄增加引用计数。
        Self::new(self.raw)
    }
}
