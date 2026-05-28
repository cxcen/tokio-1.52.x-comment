//! # 任务模块（Task Module）
//!
//! 本模块管理所有 spawn 的任务，为运行时其他部分提供安全的 API。
//! 每个任务存储在 `OwnedTasks` 或 `LocalOwnedTasks` 中。
//!
//! # 任务引用类型
//!
//! 一个任务通常被多个句柄引用，每种句柄类型对应不同的访问权限：
//!
//! - `Task<S>`（OwnedTask）：存储在 `OwnedTasks`/`LocalOwnedTasks` 中的所有权引用。
//!   持有此引用意味着任务在链表中，运行时负责其生命周期。
//!
//! - `JoinHandle<T>`：允许等待任务完成并获取输出的句柄。
//!   持有 `JOIN_INTEREST` 位，可以 `await` 获取 `Result<T, JoinError>`。
//!
//! - `Waker`：任务的唤醒器，可以有任意数量。
//!   每个 `Waker` 持有一个引用计数，通过 `wake()` 将任务重新入队。
//!
//! - `Notified<S>`：追踪任务是否已被通知（已入队）。
//!   同一时刻最多只有一个 `Notified` 存在（由 `NOTIFIED` 位保证）。
//!   持有此引用意味着任务在运行队列中，等待被 `poll`。
//!
//! - `UnownedTask<S>`：不存储在任何运行时中的任务引用（主要用于 blocking 任务）。
//!   持有两个引用计数（相当于 `Task + Notified`）。
//!
//! 任务使用引用计数追踪活跃引用数量：
//!
//! - `UnownedTask` 占用两个引用计数。
//! - 其他所有引用类型各占一个引用计数。
//! - 除 `Waker` 外，每种引用类型最多只有一个实例。
//!
//! # 初始引用计数
//!
//! 任务创建时引用计数为 3：
//!
//! 1. `Task`：存入 `OwnedTasks`。
//! 2. `Notified`：提交给调度器。
//! 3. `JoinHandle`：返回给调用者。
//!
//! # 状态位（State Bitfields）
//!
//! 任务状态存储在一个原子 usize 中，通过位域编码：
//!
//! - `RUNNING`（bit 0）：任务正在被 `poll` 或取消中（充当互斥锁）。
//! - `COMPLETE`（bit 1）：`Future` 已完成并被 drop（一旦置位永不清除）。
//! - `NOTIFIED`（bit 2）：存在一个 `Notified` 对象（任务已入队）。
//! - `JOIN_INTEREST`（bit 3）：`JoinHandle` 仍然存活。
//! - `JOIN_WAKER`（bit 4）：`JoinHandle` 的 waker 访问控制位。
//! - `CANCELLED`（bit 5）：任务应尽快被取消。
//! - 高位：引用计数。
//!
//! # 任务字段访问规则
//!
//! - `state` 字段：通过原子指令访问。
//! - `owned` 字段（链表指针）：`OwnedTask` 引用有独占访问权。
//! - `queue_next` 字段（注入队列指针）：`Notified` 引用有独占访问权。
//! - `owner_id` 字段：构造时设置，之后不可变，任何人可以无锁读取。
//! - `stage` 字段（`Future` 或输出）：
//!   - `COMPLETE=0` 时：`RUNNING` 位充当锁，只有设置了 `RUNNING` 的线程可以访问。
//!   - `COMPLETE=1` 时：`JoinHandle` 有独占访问权。
//! - `waker` 字段（`JoinHandle` 的 waker）：通过 `JOIN_WAKER` 位控制访问。
//!
//! ## JOIN_WAKER 访问控制协议
//!
//! 1. `JOIN_WAKER` 初始化为 `0`。
//! 2. `JOIN_WAKER=0` 时：`JoinHandle` 有独占（可变）访问权。
//! 3. `JOIN_WAKER=1` 时：`JoinHandle` 有共享（只读）访问权。
//! 4. `JOIN_WAKER=1 && COMPLETE=1` 时：运行时有共享（只读）访问权。
//! 5. `JoinHandle` 写入 waker 的步骤：
//!    1. 将 `JOIN_WAKER` 从 `1` 改为 `0`，获取独占访问权。
//!    2. 写入新 waker。
//!    3. 将 `JOIN_WAKER` 从 `0` 改为 `1`。
//! 6. `JoinHandle` 只能在 `COMPLETE=0` 时修改 `JOIN_WAKER`；运行时只能在
//!    `COMPLETE=1` 时修改 `JOIN_WAKER`。
//! 7. `JOIN_INTEREST=0 && COMPLETE=1` 时：运行时有独占（可变）访问权。
//!
//! # 安全性说明
//!
//! ## poll/drop Future
//!
//! 对 `Future` 的任何可变访问都在通过 `RUNNING` 位获取锁之后进行，保证独占访问。
//! 任务完成时，输出的独占访问权转移给 `JoinHandle`。
//! 若 `JoinHandle` 已丢弃，执行完成转换的线程保留独占访问权并立即 drop 输出。
//!
//! ## non-Send Future
//!
//! non-Send `Future` 绑定到 `LocalOwnedTasks`，只能通过 `LocalNotified` 或
//! `LocalOwnedTasks::shutdown_all` 来 `poll` 或 drop，保证在正确的线程上执行。
//!
//! ## non-Send 输出
//!
//! non-Send 输出只能在 `Future` 被 `poll` 的线程上 drop（即 spawn 线程）。
//! 由于 `JoinHandle<Output>` 在 `Output` 非 `Send` 时也是 `!Send`，
//! `JoinHandle` 不会将输出跨线程移动。
//!
//! ## 递归 poll/shutdown
//!
//! 在 `shutdown` 调用中调用 `poll`（或反之）是安全的：
//!
//! - `RUNNING` 位会使内层调用立即返回。
//! - 若内层是 `shutdown`，`CANCELLED` 位会被设置，外层 `poll` 完成后会检测到并取消任务。

mod core;
use self::core::Cell;
use self::core::Header;

mod error;
pub use self::error::JoinError;

mod harness;
use self::harness::Harness;

mod id;
pub use id::{id, try_id, Id};

#[cfg(feature = "rt")]
mod abort;
mod join;

#[cfg(feature = "rt")]
pub use self::abort::AbortHandle;

pub use self::join::JoinHandle;

mod list;
pub(crate) use self::list::{LocalOwnedTasks, OwnedTasks};

mod raw;
pub(crate) use self::raw::RawTask;

mod state;
use self::state::State;

mod waker;

pub(crate) use self::spawn_location::SpawnLocation;

cfg_taskdump! {
    pub(crate) mod trace;
}

use crate::future::Future;
use crate::util::linked_list;
use crate::util::sharded_list;

use crate::runtime::TaskCallback;
use std::marker::PhantomData;
use std::panic::Location;
use std::ptr::NonNull;
use std::{fmt, mem};

/// # 任务所有权句柄（OwnedTask）
///
/// 存储在 `OwnedTasks` 或 `LocalOwnedTasks` 链表中的引用类型。
///
/// - 持有此句柄意味着任务在链表中，运行时负责其生命周期。
/// - 任务完成后通过 `Schedule::release` 从链表中移除。
#[repr(transparent)]
pub(crate) struct Task<S: 'static> {
    raw: RawTask,
    _p: PhantomData<S>,
}

unsafe impl<S> Send for Task<S> {}
unsafe impl<S> Sync for Task<S> {}

/// # 已通知的任务句柄（Notified）
///
/// 表示任务已被通知（`NOTIFIED` 位已设置），正在运行队列中等待被 `poll`。
/// 同一时刻最多只有一个 `Notified` 存在（由 `NOTIFIED` 位保证互斥）。
///
/// 持有 `Notified` 意味着：
///
/// 1. 任务的 `NOTIFIED` 位已设置。
/// 2. 持有一个引用计数。
/// 3. 对 `Header::queue_next` 字段有独占访问权（用于注入队列链表）。
///
/// `Notified` 是 `Send` 的（即使 `Future` 是 `!Send`），因为：
///
/// - 持有 `Notified` 不允许直接访问 `Future`。
/// - 只有通过 `OwnedTasks::assert_owner` 转换为 `LocalNotified` 后才能 `poll`。
#[repr(transparent)]
pub(crate) struct Notified<S: 'static>(Task<S>);

impl<S> Notified<S> {
    #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
    #[inline]
    pub(crate) fn task_meta<'meta>(&self) -> crate::runtime::TaskMeta<'meta> {
        self.0.task_meta()
    }
}

// Safety: `Notified` 只能在经过 `assert_owner` 验证后变成 `LocalNotified` 并 `poll` 任务。
unsafe impl<S: Schedule> Send for Notified<S> {}
unsafe impl<S: Schedule> Sync for Notified<S> {}

/// # 本地已通知的任务句柄（LocalNotified）
///
/// 是 `Notified` 的“已验证线程安全”版本，表示当前线程有权 `poll` 此任务。
/// 通过 `OwnedTasks::assert_owner` 或 `LocalOwnedTasks::assert_owner` 创建。
///
/// 标记为 `!Send`（不能跨线程移动），确保 non-`Send` 任务只在正确的线程上执行。
#[repr(transparent)]
pub(crate) struct LocalNotified<S: 'static> {
    task: Task<S>,
    /// 标记为 `!Send`（non-`Send` 任务只能在 spawn 线程上 `poll`）。
    _not_send: PhantomData<*const ()>,
}

impl<S> LocalNotified<S> {
    #[cfg(tokio_unstable)]
    #[inline]
    pub(crate) fn task_meta<'meta>(&self) -> crate::runtime::TaskMeta<'meta> {
        self.task.task_meta()
    }
}

/// # 无所有者的任务句柄（UnownedTask）
///
/// 不存储在任何 `OwnedTasks` 中的任务引用，主要用于 blocking 任务。
///
/// 持有两个引用计数，相当于 `Task + Notified` 的组合。
pub(crate) struct UnownedTask<S: 'static> {
    raw: RawTask,
    _p: PhantomData<S>,
}

// Safety: `UnownedTask` 只能从 `Send` 任务创建；blocking 任务可能在线程池中迁移。
unsafe impl<S> Send for UnownedTask<S> {}
unsafe impl<S> Sync for UnownedTask<S> {}

/// 任务执行结果类型：`Ok(T)` 或 `Err(JoinError)`。
pub(crate) type Result<T> = std::result::Result<T, JoinError>;

/// 任务 harness 所需的调度 hooks。
#[derive(Clone)]
pub(crate) struct TaskHarnessScheduleHooks {
    /// 任务终止时的回调函数，用于监控、追踪等扩展逻辑。
    pub(crate) task_terminate_callback: Option<TaskCallback>,
}

/// # 调度器 trait
///
/// 定义任务与调度器之间的接口。
///
/// 实现此 trait 的类型（如 `Arc<Handle>`）可以作为任务的调度器。
/// 任务的 `Waker` 被调用时，最终通过 `schedule` 方法将任务重新入队。
pub(crate) trait Schedule: Sync + Sized + 'static {
    /// 任务完成后从调度器释放（从 `OwnedTasks` 中移除）。
    ///
    /// 调度器应立即释放任务并返回它（用于批量减少引用计数）。
    /// 若调度器已释放任务，返回 None。
    fn release(&self, task: &Task<Self>) -> Option<Task<Self>>;

    /// 将任务提交到运行队列（`Waker::wake` 的最终目标）。
    fn schedule(&self, task: Notified<Self>);

    /// 返回任务 harness 所需的 hooks。
    fn hooks(&self) -> TaskHarnessScheduleHooks;

    /// 以 yield 模式提交任务（让出 CPU，任务放入队列尾部）。
    ///
    /// 默认实现与 schedule 相同，调度器可以覆盖以实现 FIFO 语义。
    fn yield_now(&self, task: Notified<Self>) {
        self.schedule(task);
    }

    /// `poll` 任务时发生了未处理的 panic。
    ///
    /// 默认实现：不做任何事（保持 1.0 行为）。
    fn unhandled_panic(&self) {
        // By default, do nothing. This maintains the 1.0 behavior.
    }
}

cfg_rt! {
    /// 创建新任务，返回三个句柄：`(Task, Notified, JoinHandle)`。
    ///
    /// 三个句柄对应初始的三个引用计数：
    ///
    /// 1. `Task`：存入 `OwnedTasks`，建立所有权。
    /// 2. `Notified`：提交给调度器，触发首次 `poll`。
    /// 3. `JoinHandle`：返回给调用者，用于等待结果或取消。
    ///
    /// 初始状态：`NOTIFIED=1`（`Notified` 已创建），
    /// `JOIN_INTEREST=1`（`JoinHandle` 存活）。
    fn new_task<T, S>(
        task: T,
        scheduler: S,
        id: Id,
        spawned_at: SpawnLocation,
    ) -> (Task<S>, Notified<S>, JoinHandle<T::Output>)
    where
        S: Schedule,
        T: Future + 'static,
        T::Output: 'static,
    {
        let raw = RawTask::new::<T, S>(
            task,
            scheduler,
            id,
            spawned_at,
        );
        let task = Task {
            raw,
            _p: PhantomData,
        };
        let notified = Notified(Task {
            raw,
            _p: PhantomData,
        });
        let join = JoinHandle::new(raw);

        (task, notified, join)
    }

    /// 创建不绑定到 `OwnedTasks` 列表的任务及其 `JoinHandle`。
    ///
    /// 当前仅 blocking 任务使用此入口。
    pub(crate) fn unowned<T, S>(
        task: T,
        scheduler: S,
        id: Id,
        spawned_at: SpawnLocation,
    ) -> (UnownedTask<S>, JoinHandle<T::Output>)
    where
        S: Schedule,
        T: Send + Future + 'static,
        T::Output: Send + 'static,
    {
        let (task, notified, join) = new_task(
            task,
            scheduler,
            id,
            spawned_at,
        );

        // 将 `task` 与 `notified` 的两个引用计数转移给 `UnownedTask`。
        // `UnownedTask` 的语义正是同时持有这两个引用。
        let unowned = UnownedTask {
            raw: task.raw,
            _p: PhantomData,
        };
        std::mem::forget(task);
        std::mem::forget(notified);

        (unowned, join)
    }
}

impl<S: 'static> Task<S> {
    /// 从 `RawTask` 创建 `Task`（不增加引用计数）。
    unsafe fn new(raw: RawTask) -> Task<S> {
        Task {
            raw,
            _p: PhantomData,
        }
    }

    /// 从 `Header` 指针创建 `Task`（不增加引用计数）。
    ///
    /// # Safety
    ///
    /// `ptr` 必须是指向有效 `Header` 的非空指针。
    unsafe fn from_raw(ptr: NonNull<Header>) -> Task<S> {
        unsafe { Task::new(RawTask::from_raw(ptr)) }
    }

    #[cfg(all(
        tokio_unstable,
        feature = "taskdump",
        feature = "rt",
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86", target_arch = "x86_64")
    ))]
    pub(super) fn as_raw(&self) -> RawTask {
        self.raw
    }

    fn header(&self) -> &Header {
        self.raw.header()
    }

    fn header_ptr(&self) -> NonNull<Header> {
        self.raw.header_ptr()
    }

    /// 返回任务的唯一 ID。
    #[cfg(tokio_unstable)]
    pub(crate) fn id(&self) -> crate::task::Id {
        // Safety: `Task` 持有有效引用计数，因此 `Header` 指针有效。
        unsafe { Header::get_id(self.raw.header_ptr()) }
    }

    /// 返回任务的 spawn 位置（源码位置）。
    #[cfg(tokio_unstable)]
    pub(crate) fn spawned_at(&self) -> &'static Location<'static> {
        // Safety: `Task` 持有有效引用计数，因此 `Header` 指针有效。
        unsafe { Header::get_spawn_location(self.raw.header_ptr()) }
    }

    /// 返回任务元数据（ID + spawn 位置），用于 hooks 回调。
    //
    // 显式声明 `'task` 和 `'meta` 生命周期，防止编译器将两者推断为相同，
    // 导致 `task` 在 `TaskMeta` 的生命周期内被借用。
    #[cfg(tokio_unstable)]
    pub(crate) fn task_meta<'meta>(&self) -> crate::runtime::TaskMeta<'meta> {
        crate::runtime::TaskMeta {
            id: self.id(),
            spawned_at: self.spawned_at().into(),
            _phantom: PhantomData,
        }
    }

    cfg_taskdump! {
        /// 为任务追踪（taskdump）通知任务。
        ///
        /// - 若任务已被通知（`NOTIFIED=1`），返回 `None`，避免重复通知。
        /// - 若成功设置 `NOTIFIED` 位，返回 `Some(Notified)`；引用计数已增加。
        pub(super) fn notify_for_tracing(&self) -> Option<Notified<S>> {
            if self.as_raw().state().transition_to_notified_for_tracing() {
                // Safety: `transition_to_notified_for_tracing` 已增加引用计数。
                Some(unsafe { Notified(Task::new(self.raw)) })
            } else {
                None
            }
        }
    }
}

impl<S: 'static> Notified<S> {
    fn header(&self) -> &Header {
        self.0.header()
    }

    #[cfg(tokio_unstable)]
    #[allow(dead_code)]
    pub(crate) fn task_id(&self) -> crate::task::Id {
        self.0.id()
    }
}

impl<S: 'static> Notified<S> {
    /// 从 `RawTask` 创建 `Notified`（不增加引用计数）。
    ///
    /// # Safety
    ///
    /// `ptr` 必须是指向有效 `Header` 的 `RawTask`，且 `NOTIFIED` 位已设置。
    pub(crate) unsafe fn from_raw(ptr: RawTask) -> Notified<S> {
        Notified(unsafe { Task::new(ptr) })
    }
}

impl<S: 'static> Notified<S> {
    /// 将 `Notified` 转换为 `RawTask`（转移所有权，不减少引用计数）。
    ///
    /// 用于将任务推入注入队列（链表操作需要裸指针）。
    pub(crate) fn into_raw(self) -> RawTask {
        let raw = self.0.raw;
        mem::forget(self); // 防止 `Drop` 减少引用计数。
        raw
    }
}

impl<S: Schedule> Task<S> {
    /// 作为关闭流程的一部分，强制取消任务。
    ///
    /// 通过 vtable 的 `shutdown` 函数指针调用 `Harness::shutdown`，
    /// 设置 `CANCELLED` 位并 drop `Future`，存储取消错误作为输出。
    pub(crate) fn shutdown(self) {
        let raw = self.raw;
        mem::forget(self); // 防止 `Drop` 减少引用计数（`shutdown` 内部会处理）。
        raw.shutdown();
    }
}

impl<S: Schedule> LocalNotified<S> {
    /// 执行任务（`poll Future` 一步）。
    ///
    /// 通过 vtable 的 `poll` 函数指针调用 `Harness::poll`，
    /// 执行状态转换并驱动 `Future`。
    pub(crate) fn run(self) {
        let raw = self.task.raw;
        mem::forget(self); // 防止 `Drop` 减少引用计数（`poll` 内部会处理）。
        raw.poll();
    }
}

impl<S: Schedule> UnownedTask<S> {
    // 测试用：将 `UnownedTask` 转换为 `Notified`（减少一个引用计数）。
    #[cfg(test)]
    #[cfg_attr(target_family = "wasm", allow(dead_code))]
    pub(super) fn into_notified(self) -> Notified<S> {
        Notified(self.into_task())
    }

    /// 将 `UnownedTask` 转换为 `Task`（减少一个引用计数）。
    ///
    /// `UnownedTask` 持有两个引用计数，转换为 `Task` 后只持有一个。
    fn into_task(self) -> Task<S> {
        let task = Task {
            raw: self.raw,
            _p: PhantomData,
        };
        mem::forget(self); // 防止 `Drop` 减少两个引用计数。

        // 减少一个引用计数（`UnownedTask` 持有两个，`Task` 只持有一个）。
        task.header().state.ref_dec();

        task
    }

    /// 执行 `UnownedTask`（用于 blocking 任务）。
    ///
    /// - 使用两个引用计数中的一个作为 `Task`（存入 `task` 变量）。
    /// - 另一个引用计数用于 `poll`（通过 `raw.poll()`）。
    /// - `poll` 完成后，drop `task` 变量减少第一个引用计数。
    pub(crate) fn run(self) {
        let raw = self.raw;
        mem::forget(self); // 防止 `Drop` 减少两个引用计数。

        // 将一个引用计数转移给 `Task` 对象（用于 `poll` 完成后的清理）。
        let task = Task::<S> {
            raw,
            _p: PhantomData,
        };

        // 使用另一个引用计数 `poll` 任务。
        raw.poll();
        // 减少第一个引用计数（drop `task`）。
        drop(task);
    }

    /// 强制取消 `UnownedTask`（关闭流程使用）。
    pub(crate) fn shutdown(self) {
        self.into_task().shutdown();
    }
}

/// `Task` drop：减少引用计数，若归零则释放内存。
impl<S: 'static> Drop for Task<S> {
    fn drop(&mut self) {
        if self.header().state.ref_dec() {
            // 引用计数归零，释放任务内存。
            self.raw.dealloc();
        }
    }
}

/// `UnownedTask` drop：减少两个引用计数，若归零则释放内存。
impl<S: 'static> Drop for UnownedTask<S> {
    fn drop(&mut self) {
        if self.raw.header().state.ref_dec_twice() {
            // 引用计数归零，释放任务内存。
            self.raw.dealloc();
        }
    }
}

impl<S> fmt::Debug for Task<S> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(fmt, "Task({:p})", self.header())
    }
}

impl<S> fmt::Debug for Notified<S> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(fmt, "task::Notified({:p})", self.0.header())
    }
}

/// # Safety
///
/// 任务存放在堆分配的 `Cell<T, S>` 中，创建后不会移动，因此链表节点可视为已 pin。
unsafe impl<S> linked_list::Link for Task<S> {
    type Handle = Task<S>;
    type Target = Header;

    fn as_raw(handle: &Task<S>) -> NonNull<Header> {
        handle.raw.header_ptr()
    }

    unsafe fn from_raw(ptr: NonNull<Header>) -> Task<S> {
        unsafe { Task::from_raw(ptr) }
    }

    unsafe fn pointers(target: NonNull<Header>) -> NonNull<linked_list::Pointers<Header>> {
        unsafe { self::core::Trailer::addr_of_owned(Header::get_trailer(target)) }
    }
}

/// # Safety
///
/// 任务 ID 在创建后不会变化，因此 `get_shard_id` 的返回值也不会变化。
/// 即使转换到 `usize` 时可能丢弃任务 ID 的高 32 位，同一个任务在多次调用中仍会得到
/// 相同的 shard id。
unsafe impl<S> sharded_list::ShardedListItem for Task<S> {
    unsafe fn get_shard_id(target: NonNull<Self::Target>) -> usize {
        // SAFETY: 调用者保证 `target` 指向有效任务。
        let task_id = unsafe { Header::get_id(target) };
        task_id.0.get() as usize
    }
}

/// `std::panic::Location` 的包装类型。
///
/// 未启用 `tokio_unstable` 时会被条件编译为空类型。
#[cfg(tokio_unstable)]
mod spawn_location {

    use std::panic::Location;

    #[derive(Copy, Clone)]
    pub(crate) struct SpawnLocation(pub &'static Location<'static>);

    impl From<&'static Location<'static>> for SpawnLocation {
        fn from(location: &'static Location<'static>) -> Self {
            Self(location)
        }
    }
}

#[cfg(not(tokio_unstable))]
mod spawn_location {
    use std::panic::Location;

    #[derive(Copy, Clone)]
    pub(crate) struct SpawnLocation();

    impl From<&'static Location<'static>> for SpawnLocation {
        fn from(_: &'static Location<'static>) -> Self {
            Self()
        }
    }

    #[cfg(test)]
    #[test]
    fn spawn_location_is_zero_sized() {
        assert_eq!(std::mem::size_of::<SpawnLocation>(), 0);
    }
}

impl SpawnLocation {
    #[track_caller]
    #[inline]
    pub(crate) fn capture() -> Self {
        Self::from(Location::caller())
    }
}
