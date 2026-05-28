// # 任务唤醒器（Waker）实现模块
//
// 本模块将 Tokio 任务的 `Header` 指针包装成标准库的 `Waker`，
// 使得 `Future` 在 `poll` 时可以通过 `Waker` 将自身重新调度到运行队列。
//
// ## 核心设计
//
// - 任务的 `Header` 指针即为 `Waker` 的 `data` 指针。
// - 通过静态 `WAKER_VTABLE` 分发 `clone` / `wake` / `drop` 操作。
// - `WakerRef` 是零开销的借用型 `Waker`，避免不必要的引用计数增减。

use crate::runtime::task::{Header, RawTask, Schedule};

use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::ops;
use std::ptr::NonNull;
use std::task::{RawWaker, RawWakerVTable, Waker};

/// # 借用型 `Waker` 引用
///
/// 生命周期绑定到 `Header` 引用。
///
/// 使用 `ManuallyDrop<Waker>` 包装，确保 drop 时不会调用 `Waker` 的析构函数
/// （即不会减少引用计数），因为这只是一个借用，不拥有所有权。
pub(super) struct WakerRef<'a, S: 'static> {
    /// 内部 `Waker`，使用 `ManuallyDrop` 防止析构时减少引用计数。
    waker: ManuallyDrop<Waker>,
    /// 生命周期标记：绑定到 `Header` 引用 `'a`，以及调度器类型 `S`。
    _p: PhantomData<(&'a Header, S)>,
}

/// 从 `Header` 指针创建一个借用型 `WakerRef`，不增加引用计数。
///
/// 设计要点：
///
/// - `Waker::will_wake` 通过比较 `VTABLE` 指针来判断两个 `Waker` 是否等价。
///   若每个任务使用不同的 vtable，`will_wake` 永远返回 `false`（见 rust-lang/rust#66281）。
///   因此所有任务共用同一个静态 `WAKER_VTABLE`，保证 `will_wake` 能正确工作。
/// - 传入的是引用（非所有权），所以必须用 `ManuallyDrop` 防止 drop 时减少引用计数。
pub(super) fn waker_ref<S>(header: &NonNull<Header>) -> WakerRef<'_, S>
where
    S: Schedule,
{
    // 将 `Header` 指针包装成 `RawWaker`，再构造 `Waker`。
    // 用 `ManuallyDrop` 包裹，确保 `WakerRef` 析构时不调用 `Waker::drop`。
    let waker = unsafe { ManuallyDrop::new(Waker::from_raw(raw_waker(*header))) };

    WakerRef {
        waker,
        _p: PhantomData,
    }
}

/// 实现 `Deref`，使 `WakerRef` 可以像 `&Waker` 一样使用。
impl<S> ops::Deref for WakerRef<'_, S> {
    type Target = Waker;

    fn deref(&self) -> &Waker {
        &self.waker
    }
}

cfg_trace! {
    // tracing 功能开启时，记录 waker 操作日志的宏。
    //
    // # Safety
    //
    // `$header` 必须是指向 `Header` 的有效指针。
    macro_rules! trace {
        ($header:expr, $op:expr) => {
            if let Some(id) = Header::get_tracing_id(&$header) {
                tracing::trace!(
                    target: "tokio::task::waker",
                    op = $op,
                    task.id = id.into_u64(),
                );
            }
        }
    }
}

cfg_not_trace! {
    // tracing 功能关闭时，`trace!` 宏为空操作。
    macro_rules! trace {
        ($header:expr, $op:expr) => {
            // noop
            let _ = &$header;
        }
    }
}

/// 克隆 `Waker`：增加任务引用计数，返回新的 `RawWaker`。
///
/// - 对应 `RawWakerVTable::clone` 函数指针。
/// - `ptr` 是 `Header` 的裸指针（由 `raw_waker` 函数设置）。
unsafe fn clone_waker(ptr: *const ()) -> RawWaker {
    // Safety: `ptr` 由 `raw_waker` 创建，指向有效的 `Header`。
    let header = unsafe { NonNull::new_unchecked(ptr as *mut Header) };
    #[cfg_attr(not(all(tokio_unstable, feature = "tracing")), allow(unused_unsafe))]
    unsafe {
        trace!(header, "waker.clone");
    }
    // 增加引用计数，对应新克隆出的 `Waker` 所有权。
    unsafe { header.as_ref() }.state.ref_inc();
    raw_waker(header)
}

/// 释放 `Waker`：减少任务引用计数，若引用计数归零则释放任务内存。
///
/// 对应 `RawWakerVTable::drop` 函数指针。
unsafe fn drop_waker(ptr: *const ()) {
    // Safety: `ptr` 由 `raw_waker` 创建，指向有效的 `Header`。
    let ptr = unsafe { NonNull::new_unchecked(ptr as *mut Header) };
    #[cfg_attr(not(all(tokio_unstable, feature = "tracing")), allow(unused_unsafe))]
    unsafe {
        trace!(ptr, "waker.drop");
    }
    let raw = unsafe { RawTask::from_raw(ptr) };
    // `drop_reference` 会减少引用计数，若归零则释放任务。
    raw.drop_reference();
}

/// 消费型唤醒：转移 `Waker` 所有权并唤醒任务。
///
/// - 对应 `RawWakerVTable::wake` 函数指针。
/// - 调用后 `Waker` 的所有权被消费，不需要再调用 `drop_waker`。
/// - 不额外增加引用计数。
unsafe fn wake_by_val(ptr: *const ()) {
    // Safety: `ptr` 由 `raw_waker` 创建，指向有效的 `Header`。
    let ptr = unsafe { NonNull::new_unchecked(ptr as *mut Header) };
    #[cfg_attr(not(all(tokio_unstable, feature = "tracing")), allow(unused_unsafe))]
    unsafe {
        trace!(ptr, "waker.wake");
    }
    let raw = unsafe { RawTask::from_raw(ptr) };
    // `wake_by_val` 消费引用计数并将任务提交到调度队列。
    raw.wake_by_val();
}

/// 借用型唤醒：不消费 `Waker` 所有权，唤醒任务。
///
/// - 对应 `RawWakerVTable::wake_by_ref` 函数指针。
/// - 调用后 `Waker` 仍然有效，调用者仍持有所有权。
/// - 若需要提交任务，内部会增加一个引用计数用于调度。
unsafe fn wake_by_ref(ptr: *const ()) {
    // Safety: `ptr` 由 `raw_waker` 创建，指向有效的 `Header`。
    let ptr = unsafe { NonNull::new_unchecked(ptr as *mut Header) };
    #[cfg_attr(not(all(tokio_unstable, feature = "tracing")), allow(unused_unsafe))]
    unsafe {
        trace!(ptr, "waker.wake_by_ref");
    }
    let raw = unsafe { RawTask::from_raw(ptr) };
    // `wake_by_ref` 不消费引用计数，内部会增加一个新的引用计数用于调度。
    raw.wake_by_ref();
}

/// 全局静态 `Waker` 虚函数表。
///
/// 所有 Tokio 任务共用同一个 `WAKER_VTABLE`，这样 `Waker::will_wake`
/// 才能通过比较 vtable 指针正确判断两个 `Waker` 是否指向同一任务。
static WAKER_VTABLE: RawWakerVTable =
    RawWakerVTable::new(clone_waker, wake_by_val, wake_by_ref, drop_waker);

/// 将 `Header` 指针包装成 `RawWaker`。
///
/// `data` 指针直接存储 `Header` 的裸指针，vtable 使用全局静态 `WAKER_VTABLE`。
fn raw_waker(header: NonNull<Header>) -> RawWaker {
    let ptr = header.as_ptr() as *const ();
    RawWaker::new(ptr, &WAKER_VTABLE)
}
