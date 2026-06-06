use crate::loom::cell::UnsafeCell;

use std::rc::Rc;

/// 类似 `Cell<Option<Rc<T>>>`，但即使 `Rc` 不是 `Copy` 也提供 `get` 方法。
pub(crate) struct RcCell<T> {
    inner: UnsafeCell<Option<Rc<T>>>,
}

impl<T> RcCell<T> {
    #[cfg(not(all(loom, test)))]
    pub(crate) const fn new() -> Self {
        Self {
            inner: UnsafeCell::new(None),
        }
    }

    // loom 中的 `UnsafeCell` 没有 const `new` 函数。
    #[cfg(all(loom, test))]
    pub(crate) fn new() -> Self {
        Self {
            inner: UnsafeCell::new(None),
        }
    }

    /// # Safety
    ///
    /// 该方法不能递归调用。
    #[inline]
    unsafe fn with_inner<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&mut Option<Rc<T>>) -> R,
    {
        // SAFETY: 该类型不是 `Sync`，因此该方法不会并发调用。调用方还保证不会
        // 递归调用。最后，这是唯一会创建内部 `Rc` 可变引用的位置，因此这里创建的
        // 可变引用是独占的。
        self.inner.with_mut(|ptr| f(unsafe { &mut *ptr }))
    }

    pub(crate) fn get(&self) -> Option<Rc<T>> {
        // SAFETY: `Rc::clone` 不会调用未知用户代码，因此不会递归进入 `with_inner`。
        unsafe { self.with_inner(|rc| rc.clone()) }
    }

    pub(crate) fn replace(&self, val: Option<Rc<T>>) -> Option<Rc<T>> {
        // SAFETY: `with_inner` 调用内部不会运行析构函数或其它未知用户代码，因此不会递归进入
        // `with_inner`。
        unsafe { self.with_inner(|rc| std::mem::replace(rc, val)) }
    }

    pub(crate) fn set(&self, val: Option<Rc<T>>) {
        let old = self.replace(val);
        drop(old);
    }
}
