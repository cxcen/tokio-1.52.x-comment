//! 帮助 miri 理解 Tokio 暴露指针的工具。
//!
//! 正常执行时，本模块等价于普通指针 cast。运行在 miri 下时，指针 cast 会替换为
//! hash map 查找，让 Tokio 在 miri 的 strict provenance 模式下仍然兼容，代价是额外性能开销。

use std::marker::PhantomData;
#[cfg(miri)]
use {crate::loom::sync::Mutex, std::collections::BTreeMap};

pub(crate) struct PtrExposeDomain<T> {
    #[cfg(miri)]
    map: Mutex<BTreeMap<usize, *const T>>,
    _phantom: PhantomData<T>,
}

// SAFETY: 真正使用这些指针仍然是 unsafe，因此仅在线程之间传递它们本身是 sound 的。
unsafe impl<T> Sync for PtrExposeDomain<T> {}

impl<T> PtrExposeDomain<T> {
    pub(crate) const fn new() -> Self {
        Self {
            #[cfg(miri)]
            map: Mutex::const_new(BTreeMap::new()),
            _phantom: PhantomData,
        }
    }

    #[inline]
    pub(crate) fn expose_provenance(&self, ptr: *const T) -> usize {
        #[cfg(miri)]
        {
            let addr: usize = ptr.addr();
            self.map.lock().insert(addr, ptr);
            addr
        }

        #[cfg(not(miri))]
        {
            ptr as usize
        }
    }

    #[inline]
    #[allow(clippy::wrong_self_convention)] // 与标准库命名保持一致。
    pub(crate) fn from_exposed_addr(&self, addr: usize) -> *const T {
        #[cfg(miri)]
        {
            let maybe_ptr = self.map.lock().get(&addr).copied();

            // SAFETY: 如果期望的 provenance 没有暴露出来，这里有意触发 miri 失败。
            unsafe { maybe_ptr.unwrap_unchecked() }
        }

        #[cfg(not(miri))]
        {
            addr as *const T
        }
    }

    #[inline]
    pub(crate) fn unexpose_provenance(&self, _ptr: *const T) {
        #[cfg(miri)]
        {
            let addr: usize = _ptr.addr();
            let maybe_ptr = self.map.lock().remove(&addr);

            // SAFETY: 如果期望的 provenance 没有暴露出来，这里有意触发 miri 失败。
            unsafe { maybe_ptr.unwrap_unchecked() };
        }
    }
}
