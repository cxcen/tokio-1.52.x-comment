// # Raw task 与 vtable 分发
//
// 本模块允许大量 `unsafe` 操作，因为这是底层任务管理的核心，过多的 `unsafe {}`
// 块会严重影响可读性。
// TODO: 在 MSRV 升级到 1.81.0 后替换为 `#[expect(unsafe_op_in_unsafe_fn)]`
#![allow(unsafe_op_in_unsafe_fn)]

use crate::future::Future;
use crate::runtime::task::core::{Core, Trailer};
use crate::runtime::task::{Cell, Harness, Header, Id, Schedule, State};
#[cfg(tokio_unstable)]
use std::panic::Location;
use std::ptr::NonNull;
use std::task::{Poll, Waker};

/// 原始任务句柄（类型擦除后的任务指针）。
///
/// 内部只存储一个指向 `Header` 的裸指针。`Header` 始终是 `Cell<T, S>` 的第一个字段，
/// 因此 `*mut Header` 与 `*mut Cell<T, S>` 可以互转。
///
/// 类型擦除后的所有操作都通过 `Vtable` 中的函数指针重新分发到具体的 `T`、`S` 实现。
#[derive(Clone)]
pub(crate) struct RawTask {
    /// 指向任务内存块首部（`Header`）的非空裸指针。
    ptr: NonNull<Header>,
}

/// 任务虚函数表（Vtable）。
///
/// 每种 `(T: Future, S: Schedule)` 组合对应一个静态 `Vtable` 实例。
/// 通过函数指针实现对泛型任务的类型擦除调用，类似 C++ 的虚函数表。
pub(super) struct Vtable {
    /// 驱动 `Future` 执行一步（`poll`）。
    pub(super) poll: unsafe fn(NonNull<Header>),

    /// 将任务重新提交到调度器的运行队列。
    pub(super) schedule: unsafe fn(NonNull<Header>),

    /// 释放任务占用的堆内存。
    pub(super) dealloc: unsafe fn(NonNull<Header>),

    /// 读取任务的输出结果（仅在任务完成后有效）。
    pub(super) try_read_output: unsafe fn(NonNull<Header>, *mut (), &Waker),

    /// `JoinHandle` 被丢弃时的慢路径处理（需要清理 waker 等资源）。
    pub(super) drop_join_handle_slow: unsafe fn(NonNull<Header>),

    /// `AbortHandle` 被丢弃时减少引用计数。
    pub(super) drop_abort_handle: unsafe fn(NonNull<Header>),

    /// 调度器关闭时强制取消任务。
    pub(super) shutdown: unsafe fn(NonNull<Header>),

    /// `Trailer` 字段相对于 `Header` 起始地址的字节偏移量。
    ///
    /// 用于从 `Header` 指针定位 `Trailer`。
    pub(super) trailer_offset: usize,

    /// `scheduler` 字段相对于 `Header` 起始地址的字节偏移量。
    ///
    /// `Core<T, S>` 的第一个字段就是 `scheduler`，所以该值与 `Core` 偏移相同。
    pub(super) scheduler_offset: usize,

    /// `task_id` 字段相对于 `Header` 起始地址的字节偏移量。
    pub(super) id_offset: usize,

    /// 任务 spawn 位置（源码位置）相对于 `Header` 起始地址的字节偏移量。
    #[cfg(tokio_unstable)]
    pub(super) spawn_location_offset: usize,
}

/// 为指定的 `T: Future` 和 `S: Schedule` 类型获取对应的静态 `Vtable` 引用。
pub(super) fn vtable<T: Future, S: Schedule>() -> &'static Vtable {
    &Vtable {
        poll: poll::<T, S>,
        schedule: schedule::<S>,
        dealloc: dealloc::<T, S>,
        try_read_output: try_read_output::<T, S>,
        drop_join_handle_slow: drop_join_handle_slow::<T, S>,
        drop_abort_handle: drop_abort_handle::<T, S>,
        shutdown: shutdown::<T, S>,
        trailer_offset: OffsetHelper::<T, S>::TRAILER_OFFSET,
        scheduler_offset: OffsetHelper::<T, S>::SCHEDULER_OFFSET,
        id_offset: OffsetHelper::<T, S>::ID_OFFSET,
        #[cfg(tokio_unstable)]
        spawn_location_offset: OffsetHelper::<T, S>::SPAWN_LOCATION_OFFSET,
    }
}

/// 辅助结构体，用于在编译期计算 `Cell<T, S>` 各字段的内存偏移量。
///
/// 直接在 vtable 函数中调用 `get_trailer_offset` 等函数会阻止 vtable 被提升为静态引用，
/// 因此通过这个辅助结构体的关联常量来绕过该限制。
///
/// 参考：<https://users.rust-lang.org/t/custom-vtables-with-integers/78508>
struct OffsetHelper<T, S>(T, S);
impl<T: Future, S: Schedule> OffsetHelper<T, S> {
    // 将 `size_of`/`align_of` 作为参数传入，而不是在 `const fn` 内直接调用，
    // 是因为当前 MSRV 上 `const fn` 的泛型参数 trait bound 还不稳定。

    /// `Trailer` 字段在 `Cell<T, S>` 中的字节偏移（按 `#[repr(C)]` 布局规则计算）。
    const TRAILER_OFFSET: usize = get_trailer_offset(
        std::mem::size_of::<Header>(),
        std::mem::size_of::<Core<T, S>>(),
        std::mem::align_of::<Core<T, S>>(),
        std::mem::align_of::<Trailer>(),
    );

    /// `scheduler` 字段在 `Cell<T, S>` 中的字节偏移。
    ///
    /// `scheduler` 是 `Core` 的第一个字段，所以偏移等于 `Core` 的偏移。
    const SCHEDULER_OFFSET: usize = get_core_offset(
        std::mem::size_of::<Header>(),
        std::mem::align_of::<Core<T, S>>(),
    );

    /// task id 字段在 `Cell<T, S>` 中的字节偏移。
    const ID_OFFSET: usize = get_id_offset(
        std::mem::size_of::<Header>(),
        std::mem::align_of::<Core<T, S>>(),
        std::mem::size_of::<S>(),
        std::mem::align_of::<Id>(),
    );

    /// spawn 位置字段在 `Cell<T, S>` 中的字节偏移。
    #[cfg(tokio_unstable)]
    const SPAWN_LOCATION_OFFSET: usize = get_spawn_location_offset(
        std::mem::size_of::<Header>(),
        std::mem::align_of::<Core<T, S>>(),
        std::mem::size_of::<S>(),
        std::mem::align_of::<Id>(),
        std::mem::size_of::<Id>(),
        std::mem::align_of::<&'static Location<'static>>(),
    );
}

/// 按 `#[repr(C)]` 布局规则计算 `Trailer` 字段在 `Cell<T, S>` 中的字节偏移。
///
/// `#[repr(C)]` 布局算法伪代码参见：
/// <https://doc.rust-lang.org/reference/type-layout.html#reprc-structs>
const fn get_trailer_offset(
    header_size: usize,
    core_size: usize,
    core_align: usize,
    trailer_align: usize,
) -> usize {
    let mut offset = header_size;

    // 对齐 `Core` 字段。
    let core_misalign = offset % core_align;
    if core_misalign > 0 {
        offset += core_align - core_misalign;
    }
    offset += core_size;

    // 对齐 `Trailer` 字段。
    let trailer_misalign = offset % trailer_align;
    if trailer_misalign > 0 {
        offset += trailer_align - trailer_misalign;
    }

    offset
}

/// 按 `#[repr(C)]` 布局规则计算 `Core<T, S>` 字段在 `Cell<T, S>` 中的字节偏移。
const fn get_core_offset(header_size: usize, core_align: usize) -> usize {
    let mut offset = header_size;

    let core_misalign = offset % core_align;
    if core_misalign > 0 {
        offset += core_align - core_misalign;
    }

    offset
}

/// 按 `#[repr(C)]` 布局规则计算 `Id` 字段在 `Cell<T, S>` 中的字节偏移。
const fn get_id_offset(
    header_size: usize,
    core_align: usize,
    scheduler_size: usize,
    id_align: usize,
) -> usize {
    let mut offset = get_core_offset(header_size, core_align);
    offset += scheduler_size;

    let id_misalign = offset % id_align;
    if id_misalign > 0 {
        offset += id_align - id_misalign;
    }

    offset
}

/// 按 `#[repr(C)]` 布局规则计算 spawn 位置字段在 `Cell<T, S>` 中的字节偏移。
#[cfg(tokio_unstable)]
const fn get_spawn_location_offset(
    header_size: usize,
    core_align: usize,
    scheduler_size: usize,
    id_align: usize,
    id_size: usize,
    spawn_location_align: usize,
) -> usize {
    let mut offset = get_id_offset(header_size, core_align, scheduler_size, id_align);
    offset += id_size;

    let spawn_location_misalign = offset % spawn_location_align;
    if spawn_location_misalign > 0 {
        offset += spawn_location_align - spawn_location_misalign;
    }

    offset
}

impl RawTask {
    /// 创建新任务，在堆上分配 `Cell<T, S>`，返回指向其 `Header` 的 `RawTask`。
    ///
    /// 初始引用计数为 3：
    ///
    /// 1. `OwnedTasks` 持有的引用。
    /// 2. 作为 `Notified` 提交给调度器的引用。
    /// 3. `JoinHandle` 持有的引用。
    pub(super) fn new<T, S>(
        task: T,
        scheduler: S,
        id: Id,
        _spawned_at: super::SpawnLocation,
    ) -> RawTask
    where
        T: Future,
        S: Schedule,
    {
        // 在堆上分配 `Cell<T, S>`，然后将 `Box` 转为裸指针（转移所有权）。
        let ptr = Box::into_raw(Cell::<_, S>::new(
            task,
            scheduler,
            State::new(),
            id,
            #[cfg(tokio_unstable)]
            _spawned_at.0,
        ));
        // `Cell` 的第一个字段是 `Header`，所以可以直接将 `*mut Cell` 转为 `*mut Header`。
        let ptr = unsafe { NonNull::new_unchecked(ptr.cast()) };

        RawTask { ptr }
    }

    /// 从已有的 `Header` 指针构造 `RawTask`（不增加引用计数）。
    ///
    /// # Safety
    ///
    /// `ptr` 必须是指向有效 `Header` 的非空指针。
    pub(super) unsafe fn from_raw(ptr: NonNull<Header>) -> RawTask {
        RawTask { ptr }
    }

    /// 返回 `Header` 的非空指针。
    pub(super) fn header_ptr(&self) -> NonNull<Header> {
        self.ptr
    }

    /// 返回 `Trailer` 的非空指针（通过 vtable 中的偏移量计算）。
    pub(super) fn trailer_ptr(&self) -> NonNull<Trailer> {
        unsafe { Header::get_trailer(self.ptr) }
    }

    /// 返回 `Header` 的不可变引用。
    pub(super) fn header(&self) -> &Header {
        unsafe { self.ptr.as_ref() }
    }

    /// 返回 `Trailer` 的不可变引用。
    pub(super) fn trailer(&self) -> &Trailer {
        unsafe { &*self.trailer_ptr().as_ptr() }
    }

    /// 返回任务状态（`State`）的不可变引用。
    pub(super) fn state(&self) -> &State {
        &self.header().state
    }

    /// 驱动 `Future` 执行一步（`poll`）。
    ///
    /// # Safety
    ///
    /// 调用者必须保证对任务的互斥访问（通过 `RUNNING` 位实现）。
    pub(crate) fn poll(self) {
        let vtable = self.header().vtable;
        unsafe { (vtable.poll)(self.ptr) }
    }

    /// 将任务重新提交到调度器的运行队列（通过 vtable 分发到具体调度器）。
    pub(super) fn schedule(self) {
        let vtable = self.header().vtable;
        unsafe { (vtable.schedule)(self.ptr) }
    }

    /// 释放任务占用的堆内存（引用计数归零时调用）。
    pub(super) fn dealloc(self) {
        let vtable = self.header().vtable;
        unsafe {
            (vtable.dealloc)(self.ptr);
        }
    }

    /// 尝试读取任务的输出结果。
    ///
    /// # Safety
    ///
    /// `dst` 必须是 `*mut Poll<super::Result<T::Output>>` 类型的指针，
    /// 其中 `T` 是该任务存储的 `Future` 类型。
    pub(super) unsafe fn try_read_output<O>(self, dst: *mut Poll<super::Result<O>>, waker: &Waker) {
        let vtable = self.header().vtable;
        (vtable.try_read_output)(self.ptr, dst as *mut _, waker);
    }

    /// `JoinHandle` 丢弃时的慢路径处理（需要清理 waker 等资源）。
    pub(super) fn drop_join_handle_slow(self) {
        let vtable = self.header().vtable;
        unsafe { (vtable.drop_join_handle_slow)(self.ptr) }
    }

    /// `AbortHandle` 丢弃时减少引用计数。
    pub(super) fn drop_abort_handle(self) {
        let vtable = self.header().vtable;
        unsafe { (vtable.drop_abort_handle)(self.ptr) }
    }

    /// 调度器关闭时强制取消任务。
    pub(super) fn shutdown(self) {
        let vtable = self.header().vtable;
        unsafe { (vtable.shutdown)(self.ptr) }
    }

    /// 增加任务引用计数（目前仅在创建 `AbortHandle` 时使用）。
    pub(super) fn ref_inc(self) {
        self.header().state.ref_inc();
    }

    /// 获取注入队列中的 `next` 指针（用于无锁链表）。
    ///
    /// # Safety
    ///
    /// 调用者必须确保只有一个队列使用此字段，且访问已同步。
    pub(crate) unsafe fn get_queue_next(self) -> Option<RawTask> {
        self.header()
            .queue_next
            .with(|ptr| *ptr)
            .map(|p| RawTask::from_raw(p))
    }

    /// 设置注入队列中的 `next` 指针（用于无锁链表）。
    ///
    /// # Safety
    ///
    /// 调用者必须确保只有一个队列使用此字段，且访问已同步。
    pub(crate) unsafe fn set_queue_next(self, val: Option<RawTask>) {
        self.header().set_next(val.map(|task| task.ptr));
    }
}

impl Copy for RawTask {}

// # Vtable 函数实现
//
// 以下函数是 Vtable 中函数指针的具体实现，通过泛型参数恢复类型信息，
// 然后委托给 Harness<T, S> 执行实际操作。

/// `poll` vtable 函数：将 `Header` 指针转为 `Harness<T, S>`，然后 `poll Future`。
unsafe fn poll<T: Future, S: Schedule>(ptr: NonNull<Header>) {
    let harness = Harness::<T, S>::from_raw(ptr);
    harness.poll();
}

/// `schedule` vtable 函数：从 `Header` 指针获取调度器，将任务作为 `Notified` 提交。
unsafe fn schedule<S: Schedule>(ptr: NonNull<Header>) {
    use crate::runtime::task::{Notified, Task};

    let scheduler = Header::get_scheduler::<S>(ptr);
    scheduler
        .as_ref()
        .schedule(Notified(Task::from_raw(ptr.cast())));
}

/// `dealloc` vtable 函数：释放任务内存。
unsafe fn dealloc<T: Future, S: Schedule>(ptr: NonNull<Header>) {
    let harness = Harness::<T, S>::from_raw(ptr);
    harness.dealloc();
}

/// `try_read_output` vtable 函数：读取任务输出结果。
unsafe fn try_read_output<T: Future, S: Schedule>(
    ptr: NonNull<Header>,
    dst: *mut (),
    waker: &Waker,
) {
    let out = &mut *(dst as *mut Poll<super::Result<T::Output>>);

    let harness = Harness::<T, S>::from_raw(ptr);
    harness.try_read_output(out, waker);
}

/// `drop_join_handle_slow` vtable 函数：`JoinHandle` 丢弃时的慢路径。
unsafe fn drop_join_handle_slow<T: Future, S: Schedule>(ptr: NonNull<Header>) {
    let harness = Harness::<T, S>::from_raw(ptr);
    harness.drop_join_handle_slow();
}

/// `drop_abort_handle` vtable 函数：`AbortHandle` 丢弃时减少引用计数。
unsafe fn drop_abort_handle<T: Future, S: Schedule>(ptr: NonNull<Header>) {
    let harness = Harness::<T, S>::from_raw(ptr);
    harness.drop_reference();
}

/// `shutdown` vtable 函数：强制关闭任务。
unsafe fn shutdown<T: Future, S: Schedule>(ptr: NonNull<Header>) {
    let harness = Harness::<T, S>::from_raw(ptr);
    harness.shutdown();
}
