use crate::loom::sync::Arc;

use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::ops::Deref;
use std::task::{RawWaker, RawWakerVTable, Waker};

/// 基于 `Arc` 的简化唤醒接口。
pub(crate) trait Wake: Send + Sync + Sized + 'static {
    /// 按值唤醒。
    fn wake(arc_self: Arc<Self>);

    /// 按引用唤醒。
    fn wake_by_ref(arc_self: &Arc<Self>);
}

/// 只在给定生命周期内有效的 `Waker`。
#[derive(Debug)]
pub(crate) struct WakerRef<'a> {
    waker: ManuallyDrop<Waker>,
    _p: PhantomData<&'a ()>,
}

impl Deref for WakerRef<'_> {
    type Target = Waker;

    fn deref(&self) -> &Waker {
        &self.waker
    }
}

/// 从 `Arc<impl Wake>` 的引用创建 `Waker` 引用。
pub(crate) fn waker_ref<W: Wake>(wake: &Arc<W>) -> WakerRef<'_> {
    let ptr = Arc::as_ptr(wake).cast::<()>();

    let waker = unsafe { Waker::from_raw(RawWaker::new(ptr, waker_vtable::<W>())) };

    WakerRef {
        waker: ManuallyDrop::new(waker),
        _p: PhantomData,
    }
}

fn waker_vtable<W: Wake>() -> &'static RawWakerVTable {
    &RawWakerVTable::new(
        clone_arc_raw::<W>,
        wake_arc_raw::<W>,
        wake_by_ref_arc_raw::<W>,
        drop_arc_raw::<W>,
    )
}

unsafe fn clone_arc_raw<T: Wake>(data: *const ()) -> RawWaker {
    // SAFETY: `data` 由 `waker_ref` 函数中的 `Arc::as_ptr` 创建。
    unsafe {
        Arc::<T>::increment_strong_count(data as *const T);
    }
    RawWaker::new(data, waker_vtable::<T>())
}

unsafe fn wake_arc_raw<T: Wake>(data: *const ()) {
    // SAFETY: `data` 由 `waker_ref` 函数中的 `Arc::as_ptr` 创建。
    let arc: Arc<T> = unsafe { Arc::from_raw(data as *const T) };
    Wake::wake(arc);
}

// 供 `waker_ref` 使用。
unsafe fn wake_by_ref_arc_raw<T: Wake>(data: *const ()) {
    // 保留 `Arc`，但用 `ManuallyDrop` 包装以避免触碰引用计数。
    // SAFETY: `data` 由 `waker_ref` 函数中的 `Arc::as_ptr` 创建。
    let arc = ManuallyDrop::new(unsafe { Arc::<T>::from_raw(data.cast()) });
    Wake::wake_by_ref(&arc);
}

unsafe fn drop_arc_raw<T: Wake>(data: *const ()) {
    // SAFETY: `data` 由 `waker_ref` 函数中的 `Arc::as_ptr` 创建。
    drop(unsafe { Arc::<T>::from_raw(data.cast()) });
}
