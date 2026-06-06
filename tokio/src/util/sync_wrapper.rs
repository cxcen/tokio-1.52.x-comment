//! 通过禁止对内部值进行不可变访问，让 `Send + !Sync` 类型可以作为 `Sync` 使用。
//!
//! `sync_wrapper` crate 中也提供了类似原语。

use std::any::Any;

pub(crate) struct SyncWrapper<T> {
    value: T,
}

// SAFETY: `SyncWrapper` 可发送意味着内部值可以跨线程转移。
unsafe impl<T: Send> Send for SyncWrapper<T> {}

// SAFETY: `SyncWrapper` 的不可变引用无法访问内部值，因此跨线程移动这种引用是安全的。
unsafe impl<T> Sync for SyncWrapper<T> {}

impl<T> SyncWrapper<T> {
    pub(crate) fn new(value: T) -> Self {
        Self { value }
    }

    pub(crate) fn into_inner(self) -> T {
        self.value
    }
}

impl SyncWrapper<Box<dyn Any + Send>> {
    /// 尝试用 `Any::downcast_ref()` 向下转换到已知为 `Sync` 的类型。
    pub(crate) fn downcast_ref_sync<T: Any + Sync>(&self) -> Option<&T> {
        // SAFETY: 如果 downcast 失败，不会触碰内部值，因此不会造成线程安全违规。
        self.value.downcast_ref()
    }
}
