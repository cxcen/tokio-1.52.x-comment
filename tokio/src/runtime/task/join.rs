// # `JoinHandle`：任务完成等待句柄
//
// `JoinHandle<T>` 是 `tokio::spawn` 返回的句柄，允许调用者：
//
// 1. `await` 等待任务完成并获取输出（实现了 `Future` trait）。
// 2. `abort()` 请求取消任务。
// 3. `is_finished()` 检查任务是否已完成。
// 4. `abort_handle()` 获取可克隆的 `AbortHandle`。
//
// # 内部实现
//
// `JoinHandle` 内部只持有一个 `RawTask`（任务的引用计数指针）。
// 任务状态中的 `JOIN_INTEREST` 位标记 `JoinHandle` 是否存活。
// `JOIN_WAKER` 位和 `Trailer::waker` 字段用于在任务完成时通知 `JoinHandle`。
//
// # 生命周期
//
// - spawn 时：创建 `JoinHandle`，设置 `JOIN_INTEREST=1`，引用计数为 `3`。
// - drop `JoinHandle`：
//   - 快速路径（`drop_join_handle_fast`）：任务处于初始状态，CAS 直接清除 `JOIN_INTEREST`。
//   - 慢路径（`drop_join_handle_slow`）：清除 `JOIN_INTEREST`，可能需要 drop waker 和输出。
// - `await JoinHandle`（`poll`）：
//   - 任务未完成：注册 waker（`try_read_output -> can_read_output -> set_join_waker`）。
//   - 任务已完成：读取输出（`try_read_output -> Core::take_output`）。

use crate::runtime::task::{AbortHandle, Header, RawTask};

use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::pin::Pin;
use std::task::{ready, Context, Poll, Waker};

cfg_rt! {
    /// 任务完成等待句柄（类似 `std::thread::JoinHandle`）。
    ///
    /// drop `JoinHandle` 会使任务继续在后台运行（detach），但无法再获取其输出。
    /// `await JoinHandle` 会等待任务完成并返回 `Result<T, JoinError>`：
    ///
    /// - `Ok(T)`：任务正常完成。
    /// - `Err(JoinError)`：任务 panic 或被取消。
    pub struct JoinHandle<T> {
        /// 任务的原始句柄（类型擦除后的指针）。
        raw: RawTask,
        /// 输出类型标记（零大小，仅用于类型系统）。
        _p: PhantomData<T>,
    }
}

// Safety: `JoinHandle<T: Send>` 的输出可以跨线程移动；内部同步由任务状态机负责。
unsafe impl<T: Send> Send for JoinHandle<T> {}
unsafe impl<T: Send> Sync for JoinHandle<T> {}

// `JoinHandle` 在 panic 时是安全的（不持有任何需要特殊处理的状态）。
impl<T> UnwindSafe for JoinHandle<T> {}
impl<T> RefUnwindSafe for JoinHandle<T> {}

impl<T> JoinHandle<T> {
    /// 从 `RawTask` 创建 `JoinHandle`（仅在 `new_task` 中调用）。
    pub(super) fn new(raw: RawTask) -> JoinHandle<T> {
        JoinHandle {
            raw,
            _p: PhantomData,
        }
    }

    /// 请求取消任务（远程中止）。
    ///
    /// 通过 `remote_abort` 设置 `CANCELLED` 位并将任务重新入队，
    /// 任务在下次被 `poll` 时会检测到 `CANCELLED` 位并执行取消逻辑。
    ///
    /// 注意：`spawn_blocking` 任务无法被中止（非 async，不受 `CANCELLED` 位控制）。
    pub fn abort(&self) {
        self.raw.remote_abort();
    }

    /// 检查任务是否已完成（`COMPLETE` 位是否已设置）。
    ///
    /// 即使调用了 `abort`，此方法也可能返回 `false`（取消过程需要时间）。
    pub fn is_finished(&self) -> bool {
        let state = self.raw.header().state.load();
        state.is_complete()
    }

    /// 设置任务完成时的通知 waker（内部使用，供 `JoinSet` 等使用）。
    ///
    /// 若任务已完成，立即唤醒 waker。
    pub(crate) fn set_join_waker(&mut self, waker: &Waker) {
        if self.raw.try_set_join_waker(waker) {
            // 任务已完成，立即唤醒。
            waker.wake_by_ref();
        }
    }

    /// 创建一个可克隆的 `AbortHandle`（增加引用计数）。
    ///
    /// `AbortHandle` 可以在不持有 `JoinHandle` 的情况下取消任务。
    #[must_use = "abort handles do nothing unless `.abort` is called"]
    pub fn abort_handle(&self) -> AbortHandle {
        self.raw.ref_inc(); // 为 `AbortHandle` 增加引用计数。
        AbortHandle::new(self.raw)
    }

    /// 返回任务的唯一 ID。
    pub fn id(&self) -> super::Id {
        // Safety: `JoinHandle` 持有有效引用计数，因此 `Header` 指针有效。
        unsafe { Header::get_id(self.raw.header_ptr()) }
    }
}

impl<T> Unpin for JoinHandle<T> {}

/// `JoinHandle` 实现 `Future`，允许 `await` 等待任务完成。
///
/// `poll` 流程：
///
/// 1. 检查 coop budget，防止单个 `await` 点占用过多 CPU。
/// 2. 调用 `try_read_output`，通过 vtable 分发类型擦除调用：
///    - 任务未完成：注册 waker（`JOIN_WAKER` 协议），返回 `Pending`。
///    - 任务已完成：读取输出，返回 `Ready(result)`。
/// 3. 若返回 `Ready`，通知 coop 系统已取得进展。
impl<T> Future for JoinHandle<T> {
    type Output = super::Result<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        ready!(crate::trace::trace_leaf(cx));
        let mut ret = Poll::Pending;

        // 检查 coop budget（协作式调度，防止任务独占线程）。
        let coop = ready!(crate::task::coop::poll_proceed(cx));

        // 通过 vtable 读取任务输出（类型擦除调用）。
        // 输出变量 `ret` 在调用前放在栈上，通过 `*mut ()` 传入函数，
        // 函数内部将其转换回 `*mut Poll<Result<T::Output>>` 并写入结果。
        //
        // Safety: `T` 必须与任务的输出类型匹配（由类型系统保证）。
        unsafe {
            self.raw.try_read_output(&mut ret, cx.waker());
        }

        if ret.is_ready() {
            // 通知 coop 系统：此 `poll` 取得了进展（消耗了一个 budget 单位）。
            coop.made_progress();
        }

        ret
    }
}

/// `JoinHandle` drop 时的处理。
///
/// ## 快速路径（`drop_join_handle_fast`）
///
/// - 任务处于初始状态（`INITIAL_STATE`），说明 `JoinHandle` 从未被 `poll`。
/// - 使用 CAS 直接清除 `JOIN_INTEREST` 位并减少引用计数。
/// - 成功则直接返回（无需额外操作）。
///
/// ## 慢路径（`drop_join_handle_slow`）
///
/// - 任务已被 poll 过，可能有 waker 需要清理。
/// - 清除 `JOIN_INTEREST` 和 `JOIN_WAKER` 位。
/// - 若任务已完成，drop 输出结果。
/// - 若有 waker，drop waker。
/// - 减少引用计数，可能触发内存释放。
impl<T> Drop for JoinHandle<T> {
    fn drop(&mut self) {
        if self.raw.state().drop_join_handle_fast().is_ok() {
            return; // 快速路径成功。
        }
        self.raw.drop_join_handle_slow(); // 慢路径。
    }
}

impl<T> fmt::Debug for JoinHandle<T>
where
    T: fmt::Debug,
{
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Safety: `JoinHandle` 持有有效引用计数，因此 `Header` 指针有效。
        let id_ptr = unsafe { Header::get_id_ptr(self.raw.header_ptr()) };
        let id = unsafe { id_ptr.as_ref() };
        fmt.debug_struct("JoinHandle").field("id", id).finish()
    }
}
