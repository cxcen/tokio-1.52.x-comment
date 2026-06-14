use std::cell::UnsafeCell;
use std::fmt;
use std::ops::Deref;
use std::panic;

/// 提供额外 `unsync_load` 函数的 `AtomicU16`。
pub(crate) struct AtomicU16 {
    inner: UnsafeCell<std::sync::atomic::AtomicU16>,
}

unsafe impl Send for AtomicU16 {}
unsafe impl Sync for AtomicU16 {}
impl panic::RefUnwindSafe for AtomicU16 {}
impl panic::UnwindSafe for AtomicU16 {}

impl AtomicU16 {
    pub(crate) const fn new(val: u16) -> AtomicU16 {
        let inner = UnsafeCell::new(std::sync::atomic::AtomicU16::new(val));
        AtomicU16 { inner }
    }

    /// 执行一次非同步 load。
    ///
    /// # Safety
    ///
    /// 所有 mutation 都必须发生在这次非同步 load 之前。
    /// 此外，不能存在并发 mutation。
    pub(crate) unsafe fn unsync_load(&self) -> u16 {
        unsafe { core::ptr::read(self.inner.get() as *const u16) }
    }
}

impl Deref for AtomicU16 {
    type Target = std::sync::atomic::AtomicU16;

    fn deref(&self) -> &Self::Target {
        // safety: 访问内部值上的 `&self` 函数始终是安全的，因为我们从不执行不安全 mutation。
        unsafe { &*self.inner.get() }
    }
}

impl fmt::Debug for AtomicU16 {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.deref().fmt(fmt)
    }
}
