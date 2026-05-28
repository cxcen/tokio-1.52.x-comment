// # 任务执行框架（Harness）模块
//
// `Harness` 是任务执行的核心驱动器，负责：
//
// 1. 驱动 `Future::poll`，并捕获 poll 过程中的 panic。
// 2. 管理任务生命周期状态转换：`Running -> Idle/Complete/Terminal`。
// 3. 处理任务取消（`CANCELLED` 位）。
// 4. 管理引用计数和内存释放。
// 5. 与 `JoinHandle` 交互，包括输出读取和 waker 管理。
//
// 所有操作都通过 `Harness<T, S>` 进行。它持有指向 `Cell<T, S>` 的裸指针，
// 通过泛型参数恢复类型信息，实现对类型擦除后的 `RawTask` 的具体操作。

use crate::future::Future;
use crate::runtime::task::core::{Cell, Core, Header, Trailer};
use crate::runtime::task::state::{Snapshot, State};
use crate::runtime::task::waker::waker_ref;
use crate::runtime::task::{Id, JoinError, Notified, RawTask, Schedule, Task};

#[cfg(tokio_unstable)]
use crate::runtime::TaskMeta;
use std::any::Any;
use std::mem;
use std::mem::ManuallyDrop;
use std::panic;
use std::ptr::NonNull;
use std::task::{Context, Poll, Waker};

/// 带类型信息的任务句柄（Harness）。
///
/// 内部持有指向 `Cell<T, S>` 的裸指针。`Cell` 的第一个字段是 `Header`，因此
/// `*mut Cell<T, S>` 与 `*mut Header` 指向同一地址，可以通过 `ptr.cast()` 在两者之间转换。
pub(super) struct Harness<T: Future, S: 'static> {
    cell: NonNull<Cell<T, S>>,
}

impl<T, S> Harness<T, S>
where
    T: Future,
    S: 'static,
{
    /// 从 `Header` 指针构造 `Harness`，恢复泛型类型信息。
    pub(super) unsafe fn from_raw(ptr: NonNull<Header>) -> Harness<T, S> {
        Harness {
            cell: ptr.cast::<Cell<T, S>>(),
        }
    }

    fn header_ptr(&self) -> NonNull<Header> {
        self.cell.cast()
    }

    fn header(&self) -> &Header {
        unsafe { &*self.header_ptr().as_ptr() }
    }

    fn state(&self) -> &State {
        &self.header().state
    }

    fn trailer(&self) -> &Trailer {
        unsafe { &self.cell.as_ref().trailer }
    }

    fn core(&self) -> &Core<T, S> {
        unsafe { &self.cell.as_ref().core }
    }
}

/// 不依赖调度器泛型的任务操作。
///
/// 这些方法只需要 `RawTask`，可以减少泛型实例化导致的代码膨胀。
impl RawTask {
    /// 减少引用计数，若归零则释放内存。
    pub(super) fn drop_reference(self) {
        if self.state().ref_dec() {
            self.dealloc();
        }
    }

    /// 消费型唤醒（wake_by_val）：消费一个引用计数并唤醒任务。
    ///
        /// 若需要提交新的 `Notified`，则调用 `schedule` 并在之后释放调用者的引用计数。
        /// 保留调用者引用计数直到 `schedule` 返回，防止 `schedule` 内部 drop 任务时提前释放。
    pub(super) fn wake_by_val(&self) {
        use super::state::TransitionToNotifiedByVal;

        match self.state().transition_to_notified_by_val() {
            TransitionToNotifiedByVal::Submit => {
                    // 状态转换创建了新的引用计数（用于 `Notified`），调用者也持有一个引用计数。
                    // 将新引用计数包装为 `Notified` 提交给调度器。
                    // 保留调用者的引用计数，防止 `schedule` 调用期间任务被释放。
                self.schedule();

                    // `schedule` 返回后，释放调用者的引用计数。
                self.drop_reference();
            }
            TransitionToNotifiedByVal::Dealloc => {
                    // 引用计数归零，释放内存。
                self.dealloc();
            }
            TransitionToNotifiedByVal::DoNothing => {}
        }
    }

    /// 借用型唤醒（wake_by_ref）：不消费引用计数，唤醒任务。
    ///
        /// 若需要提交新的 `Notified`，内部会增加引用计数。
        /// 调用者持有的引用计数确保 `schedule` 期间任务不会被释放。
    pub(super) fn wake_by_ref(&self) {
        use super::state::TransitionToNotifiedByRef;

        match self.state().transition_to_notified_by_ref() {
            TransitionToNotifiedByRef::Submit => {
                    // 状态转换已增加引用计数（用于新 `Notified`）。
                    // 调用者的引用计数确保任务在 `schedule` 返回前不会被释放。
                self.schedule();
            }
            TransitionToNotifiedByRef::DoNothing => {}
        }
    }

    /// 远程中止任务（`remote_abort`）：请求运行时在正确的线程上执行关闭。
    ///
    /// 与 `shutdown` 的区别：`shutdown` 直接执行，`remote_abort` 通过调度器间接执行，
    /// 这对于 non-`Send` 任务是必要的（必须在 spawn 线程上执行）。
    /// 调用者持有引用计数但不消费它。
    pub(super) fn remote_abort(&self) {
        if self.state().transition_to_notified_and_cancel() {
                // 状态转换创建了新的引用计数，包装为 `Notified` 提交给调度器。
                // 调用者的引用计数确保 `schedule` 期间任务不会被释放。
            self.schedule();
        }
    }

    /// 尝试设置 `JoinHandle` 的 waker（任务完成时通知 `JoinHandle`）。
    ///
    /// 返回 true 表示任务已完成（JoinHandle 可以直接读取输出）。
    /// 返回 `false` 表示 waker 已注册，任务完成时会通过 waker 通知。
    pub(super) fn try_set_join_waker(&self, waker: &Waker) -> bool {
        can_read_output(self.header(), self.trailer(), waker)
    }
}

impl<T, S> Harness<T, S>
where
    T: Future,
    S: Schedule,
{
    /// 减少引用计数，若归零则释放内存。
    pub(super) fn drop_reference(self) {
        if self.state().ref_dec() {
            self.dealloc();
        }
    }

    /// 驱动 Future 执行一步（poll）。消费一个引用计数。
    ///
        /// 执行所有必要的状态检查和转换，处理 `poll` 期间的 panic。
        /// 根据 `poll_inner` 的返回值决定后续操作：
    ///
    /// - `Notified`：任务在 poll 期间被再次唤醒，通过 `yield_now` 重新调度。
    /// - `Complete`：`Future` 完成，调用 `complete` 进行收尾。
    /// - `Dealloc`：引用计数归零，释放内存。
    /// - `Done`：正常完成，无需额外操作。
    pub(super) fn poll(self) {
        match self.poll_inner() {
            PollFuture::Notified => {
                    // `poll_inner` 返回了两个引用计数。
                    // 将其中一个包装为新 `Task` 并调用 `yield_now`（让出执行权，重新入队）。
                    // 保留另一个引用计数直到 `yield_now` 返回，防止任务提前释放。
                self.core()
                    .scheduler
                    .yield_now(Notified(self.get_new_task()));

                    // `yield_now` 返回后，释放保留的引用计数。
                self.drop_reference();
            }
            PollFuture::Complete => {
                self.complete();
            }
            PollFuture::Dealloc => {
                self.dealloc();
            }
            PollFuture::Done => (),
        }
    }

    /// 内部 poll 实现：执行状态转换并驱动 Future。
    ///
    /// 返回值语义（引用计数所有权）：
    ///
    /// - `Notified`：调用者获得两个引用计数。
    /// - `Complete`：调用者获得一个引用计数（传给 `complete`）。
    /// - `Dealloc`：消费了最后一个引用计数，调用者应调用 `dealloc`。
    /// - `Done`：引用计数已被消费，调用者不应再访问 `self`。
    fn poll_inner(&self) -> PollFuture {
        use super::state::{TransitionToIdle, TransitionToRunning};

        match self.state().transition_to_running() {
            TransitionToRunning::Success => {
                // 成功获取 `RUNNING` 锁，开始 `poll Future`。

                // 将 `TransitionToIdle` 结果映射为 `PollFuture`，分离为独立函数减少代码膨胀。
                fn transition_result_to_poll_future(result: TransitionToIdle) -> PollFuture {
                    match result {
                        TransitionToIdle::Ok => PollFuture::Done,
                        TransitionToIdle::OkNotified => PollFuture::Notified,
                        TransitionToIdle::OkDealloc => PollFuture::Dealloc,
                        TransitionToIdle::Cancelled => PollFuture::Complete,
                    }
                }

                // 构造 `Waker`（借用型，不增加引用计数）。
                let header_ptr = self.header_ptr();
                let waker_ref = waker_ref::<S>(&header_ptr);
                let cx = Context::from_waker(&waker_ref);

                // 驱动 `Future` 执行一步。
                let res = poll_future(self.core(), cx);

                if res == Poll::Ready(()) {
                    // `Future` 已完成，进入 `complete` 流程。
                    return PollFuture::Complete;
                }

                // `Future` 返回 `Pending`，尝试转换回 Idle。
                let transition_res = self.state().transition_to_idle();
                if let TransitionToIdle::Cancelled = transition_res {
                    // `poll` 期间任务被取消，执行取消逻辑。
                    cancel_task(self.core());
                }
                transition_result_to_poll_future(transition_res)
            }
            TransitionToRunning::Cancelled => {
                // 任务在进入 Running 前已被取消，直接执行取消逻辑。
                cancel_task(self.core());
                PollFuture::Complete
            }
            TransitionToRunning::Failed => PollFuture::Done, // 任务不在 Idle 状态。
            TransitionToRunning::Dealloc => PollFuture::Dealloc, // 引用计数归零。
        }
    }

    /// 强制关闭任务（调度器关闭时调用）。
    ///
    /// 尝试转换为 Running 状态以强制取消 Future。
    /// 若任务正在运行或已完成，则无需操作（运行中的线程会检测到 CANCELLED 位）。
    pub(super) fn shutdown(self) {
        if !self.state().transition_to_shutdown() {
            // 任务正在并发运行，无需额外操作（运行线程会处理取消）。
            self.drop_reference();
            return;
        }

        // 成功转换为 Running，有权 drop `Future`。
        cancel_task(self.core());
        self.complete();
    }

    /// 释放任务内存（引用计数归零时调用）。
    ///
    /// 在释放前通过 with_mut 访问 waker 和 stage 字段，
    /// 这在 loom 测试中用于验证互斥访问。
    pub(super) fn dealloc(self) {
            // 在 loom 下，这些 `with_mut` 调用用于验证我们确实有独占访问权。
        self.trailer().waker.with_mut(|_| ());
        self.core().stage.with_mut(|_| ());

            // Safety: 调用者已将引用计数减至零，我们有责任释放内存。
            // 此时可能仍有其他线程持有 &State 引用（已减少引用计数但尚未返回），
            // 但 `AtomicUsize` 的 `UnsafeCell` 包装允许悬空引用，因此是安全的。
        unsafe {
            drop(Box::from_raw(self.cell.as_ptr()));
        }
    }

    // # JoinHandle 相关操作

        /// 读取任务输出结果到 `dst`（`JoinHandle` `poll` 时调用）。
    ///
        /// 若任务未完成，注册 waker 并返回（`dst` 保持 `Pending`）。
    /// 若任务已完成，将输出移入 dst。
    pub(super) fn try_read_output(self, dst: &mut Poll<super::Result<T::Output>>, waker: &Waker) {
        if can_read_output(self.header(), self.trailer(), waker) {
            *dst = Poll::Ready(self.core().take_output());
        }
    }

    /// JoinHandle 被丢弃时的慢路径处理。
    ///
    /// 步骤：
    ///
    /// 1. 清除 `JOIN_INTEREST` 和 `JOIN_WAKER` 位。
    /// 2. 若需要，drop 输出结果（任务已完成但 `JoinHandle` 不关心输出）。
    /// 3. 若需要，drop waker（`JoinHandle` 有独占访问权）。
    /// 4. 减少引用计数。
    pub(super) fn drop_join_handle_slow(self) {
            // 首先清除 `JOIN_INTEREST` 和 `JOIN_WAKER` 位。
        let transition = self.state().transition_to_join_handle_dropped();

        if transition.drop_output {
                // 我们有责任 drop 输出。这很关键：任务输出可能不是 `Send`，
                // 必须在调度器或 `JoinHandle` 所在线程上 drop，不能在任意线程上 drop。
                // 用 `catch_unwind` 捕获 drop 时的 panic（`JoinHandle` 已丢弃，不关心 panic）。
            let _ = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                self.core().drop_future_or_output();
            }));
        }

        if transition.drop_waker {
                // `JOIN_WAKER` 位未设置，`JoinHandle` 有独占访问权，负责 drop waker。
                // Safety: 遵守 `task/mod.rs` 中规则 2 的访问控制。
            unsafe { self.trailer().set_waker(None) };
        }

            // 减少 `JoinHandle` 持有的引用计数，可能触发内存释放。
        self.drop_reference();
    }

    // # 内部辅助方法

    /// 任务完成后的收尾工作（状态为 RUNNING 时调用）。
    ///
    /// 步骤：
    ///
    /// 1. 转换状态为 `COMPLETE`。
    /// 2. 若 `JoinHandle` 存在且已注册 waker，唤醒 `JoinHandle`。
    /// 3. 调用 `task_terminate_callback` hook（若已注册）。
    /// 4. 从调度器释放任务（`release`）。
    /// 5. 若引用计数归零，释放内存。
    fn complete(self) {
            // 转换为 `COMPLETE` 状态，获取转换前的状态快照。
        let snapshot = self.state().transition_to_complete();

            // 用 `catch_unwind` 捕获 drop `Future` 或唤醒 `JoinHandle` 时的 panic。
        let _ = panic::catch_unwind(panic::AssertUnwindSafe(|| {
            if !snapshot.is_join_interested() {
                    // `JoinHandle` 不关心输出（已丢弃），我们负责 drop 输出。
                    // `JoinHandle` 在丢弃前已 drop 了 join waker。
                self.core().drop_future_or_output();
            } else if snapshot.is_join_waker_set() {
                    // `JoinHandle` 已注册 waker，唤醒它。
                    // 读取 waker 字段是安全的：`JOIN_WAKER=1` 且 `COMPLETE=1`（规则 4）。
                self.trailer().wake_join();

                    // 清除 `JOIN_WAKER` 位，将 waker 访问权归还给 `JoinHandle`。
                    // 若 `JoinHandle` 已丢弃（`JOIN_INTEREST=0`），我们负责 drop waker。
                if !self
                    .state()
                    .unset_waker_after_complete()
                    .is_join_interested()
                {
                        // `COMPLETE=1` 且 `JOIN_INTEREST=0`，我们有独占访问权。
                    unsafe { self.trailer().set_waker(None) };
                }
            }
        }));

            // 调用 `task_terminate_callback` hook：在任务看起来已完成后调用，
            // 即使析构函数 panic 也会执行。
        #[cfg(tokio_unstable)]
        if let Some(f) = self.trailer().hooks.task_terminate_callback.as_ref() {
            let _ = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                f(&TaskMeta {
                    id: self.core().task_id,
                    spawned_at: self.core().spawned_at.into(),
                    _phantom: Default::default(),
                })
            }));
        }

            // 从调度器释放任务，获取需要减少的引用计数数量。
        let num_release = self.release();

            // 若引用计数归零，释放内存。
        if self.state().transition_to_terminal(num_release) {
            self.dealloc();
        }
    }

    /// 从调度器释放任务，返回需要减少的引用计数数量。
    ///
        /// 若调度器返回了任务（说明调度器持有引用），则需要减少 2 个引用计数；
        /// 否则只需减少 1 个（当前 poll 持有的引用）。
    fn release(&self) -> usize {
            // 使用 `ManuallyDrop` 防止 `Task` 析构时减少引用计数（我们手动管理）。
        let me = ManuallyDrop::new(self.get_new_task());

        if let Some(task) = self.core().scheduler.release(&me) {
                mem::forget(task); // 防止 `Task` 析构时减少引用计数。
                2 // 调度器归还了引用，需要减少 2 个。
            } else {
                1 // 调度器已释放，只需减少 1 个。
            }
    }

    /// 创建一个持有自身引用计数的新 Task 句柄。
    ///
    /// # Safety
    ///
            /// 调用此方法后，任何对 `self` 的使用都必须确保有引用计数持有任务存活，
            /// 直到对 `self` 的使用结束。将返回的 `Task` 传给 `self` 的方法是不安全的，
            /// 因为 drop `Task` 可能在方法返回前就释放 `self`。
    fn get_new_task(&self) -> Task<S> {
            // Safety: `Header` 是 `Cell` 的第一个字段，指针转换安全。
        unsafe { Task::from_raw(self.cell.cast()) }
    }
}

/// 检查是否可以读取任务输出，并在不能读取时注册 waker。
///
    /// 返回 `true` 表示任务已完成，可以直接读取输出。
    /// 返回 `false` 表示任务未完成，waker 已注册（或已是最新的）。
fn can_read_output(header: &Header, trailer: &Trailer, waker: &Waker) -> bool {
    let snapshot = header.state.load();

    debug_assert!(snapshot.is_join_interested());

    if !snapshot.is_complete() {
            // 任务未完成，尝试注册 waker。

            let res = if snapshot.is_join_waker_set() {
                // `JOIN_WAKER=1`：`JoinHandle` 之前已存储了 waker（规则 5(iii)）。

                // 优化：若存储的 waker 与新 waker 等价，直接返回，避免不必要的更新。
                // 读取 waker 字段是安全的：规则 3，`JOIN_WAKER=1` 时 `JoinHandle` 有共享读权限。
            if unsafe { trailer.will_wake(waker) } {
                return false;
            }

                // waker 不同，需要更新：先清除 `JOIN_WAKER` 位，再存储新 waker。
            header
                .state
                .unset_waker()
                .and_then(|snapshot| set_join_waker(header, trailer, waker.clone(), snapshot))
        } else {
                // `JOIN_WAKER=0`：`JoinHandle` 有独占访问权（规则 2），直接存储 waker。
            set_join_waker(header, trailer, waker.clone(), snapshot)
        };

        match res {
                    Ok(_) => return false, // waker 注册成功，等待唤醒。
            Err(snapshot) => {
                    // 注册失败，说明任务在注册期间已完成。
                assert!(snapshot.is_complete());
            }
        }
    }
        true // 任务已完成，可以读取输出。
}

    /// 存储 join waker 并设置 `JOIN_WAKER` 位。
    ///
    /// 若设置 `JOIN_WAKER` 位失败（任务已完成），清除已存储的 waker 并返回 `Err`。
fn set_join_waker(
    header: &Header,
    trailer: &Trailer,
    waker: Waker,
    snapshot: Snapshot,
) -> Result<Snapshot, Snapshot> {
    assert!(snapshot.is_join_interested());
    assert!(!snapshot.is_join_waker_set());

    // Safety: 只有 `JoinHandle` 可以设置 waker 字段。
    // `JOIN_INTEREST=1` 且 `JOIN_WAKER=0` 时，`JoinHandle` 有独占访问权（规则 2）。
    unsafe {
        trailer.set_waker(Some(waker));
    }

        // 设置 `JOIN_WAKER` 位。
    let res = header.state.set_join_waker();

        // 若设置失败（任务已完成），清除已存储的 waker。
    if res.is_err() {
        unsafe {
            trailer.set_waker(None);
        }
    }

    res
}

/// `poll_inner` 的返回值，描述 poll 后需要执行的操作。
enum PollFuture {
    /// `Future` 已完成，需要执行 `complete` 收尾。
    Complete,
    /// `poll` 期间收到新的唤醒通知，需要通过 `yield_now` 重新调度。
    Notified,
    /// 正常完成：`Future` 返回 `Pending`，无新通知。
    Done,
    /// 引用计数归零，需要释放内存。
    Dealloc,
}

/// 取消任务：drop Future 并存储取消错误作为输出。
///
    /// 用 `catch_unwind` 捕获 drop `Future` 时的 panic。
fn cancel_task<T: Future, S: Schedule>(core: &Core<T, S>) {
    let res = panic::catch_unwind(panic::AssertUnwindSafe(|| {
        core.drop_future_or_output();
    }));

    // 将 drop 结果（`Ok` 表示正常取消，`Err` 表示 drop 时 panic）转换为 `JoinError`。
    core.store_output(Err(panic_result_to_join_error(core.task_id, res)));
}

    /// 将 panic 捕获结果转换为 `JoinError`。
fn panic_result_to_join_error(
    task_id: Id,
    res: Result<(), Box<dyn Any + Send + 'static>>,
) -> JoinError {
    match res {
        Ok(()) => JoinError::cancelled(task_id),
        Err(panic) => JoinError::panic(task_id, panic),
    }
}

    /// 驱动 `Future` 执行一步，若完成则将输出存储到 `stage` 字段。
    ///
    /// 使用 `Guard` 结构体确保 `Future` panic 时也能正确 drop。
    /// 返回 `Poll::Ready(())` 表示 `Future` 已完成（输出已存储）。
fn poll_future<T: Future, S: Schedule>(core: &Core<T, S>, cx: Context<'_>) -> Poll<()> {
    let output = panic::catch_unwind(panic::AssertUnwindSafe(|| {
            // `Guard`：若 `Future` `poll` 时 panic，在 panic guard 内 drop `Future`。
        struct Guard<'a, T: Future, S: Schedule> {
            core: &'a Core<T, S>,
        }
        impl<'a, T: Future, S: Schedule> Drop for Guard<'a, T, S> {
            fn drop(&mut self) {
                    // `Future` panic 时在此 drop，防止悬空引用。
                self.core.drop_future_or_output();
            }
        }
        let guard = Guard { core };
        let res = guard.core.poll(cx);
            mem::forget(guard); // `poll` 成功，不需要 `Guard` 执行 drop。
        res
    }));

        // 处理 `poll` 结果。
        let output = match output {
            Ok(Poll::Pending) => return Poll::Pending, // `Future` 未完成。
            Ok(Poll::Ready(output)) => Ok(output),     // `Future` 完成，输出结果。
            Err(panic) => Err(panic_to_error(&core.scheduler, core.task_id, panic)), // `poll` 时 panic。
        };

        // 存储输出，用 `catch_unwind` 捕获存储时的 panic。
    let res = panic::catch_unwind(panic::AssertUnwindSafe(|| {
        core.store_output(output);
    }));

    if res.is_err() {
        core.scheduler.unhandled_panic();
    }

    Poll::Ready(())
}

    /// 将 `poll` 时的 panic 转换为 `JoinError`（冷路径，标记为 `#[cold]`）。
#[cold]
fn panic_to_error<S: Schedule>(
    scheduler: &S,
    task_id: Id,
    panic: Box<dyn Any + Send + 'static>,
) -> JoinError {
    scheduler.unhandled_panic();
    JoinError::panic(task_id, panic)
}
