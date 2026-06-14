use std::cell::UnsafeCell;
use std::fmt;
use std::ops;
use std::panic;

/// 提供额外 `unsync_load` 函数的 `AtomicUsize`。
pub(crate) struct AtomicUsize {
    inner: UnsafeCell<std::sync::atomic::AtomicUsize>,
}

unsafe impl Send for AtomicUsize {}
unsafe impl Sync for AtomicUsize {}
impl panic::RefUnwindSafe for AtomicUsize {}
impl panic::UnwindSafe for AtomicUsize {}

impl AtomicUsize {
    pub(crate) const fn new(val: usize) -> AtomicUsize {
        let inner = UnsafeCell::new(std::sync::atomic::AtomicUsize::new(val));
        AtomicUsize { inner }
    }

    /// 执行一次非同步 load。
    ///
    /// # Safety
    ///
    /// 所有 mutation 都必须发生在这次非同步 load 之前。
    /// 此外，不能存在并发 mutation。
    pub(crate) unsafe fn unsync_load(&self) -> usize {
        unsafe { core::ptr::read(self.inner.get() as *const usize) }
    }

    pub(crate) fn with_mut<R>(&mut self, f: impl FnOnce(&mut usize) -> R) -> R {
        // safety: 我们持有可变访问权。
        f(unsafe { (*self.inner.get()).get_mut() })
    }
}

impl ops::Deref for AtomicUsize {
    type Target = std::sync::atomic::AtomicUsize;

    fn deref(&self) -> &Self::Target {
        // safety: 访问内部值上的 `&self` 函数始终是安全的，因为我们从不执行不安全 mutation。
        unsafe { &*self.inner.get() }
    }
}

impl ops::DerefMut for AtomicUsize {
    fn deref_mut(&mut self) -> &mut Self::Target {
        // safety: 我们持有 `&mut self`。
        unsafe { &mut *self.inner.get() }
    }
}

impl fmt::Debug for AtomicUsize {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        (**self).fmt(fmt)
    }
}
