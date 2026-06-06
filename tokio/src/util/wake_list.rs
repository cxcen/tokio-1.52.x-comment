use core::mem::MaybeUninit;
use core::ptr;
use std::task::Waker;

const NUM_WAKERS: usize = 32;

/// 等待被唤醒的 waker 列表。
///
/// # 不变量
///
/// `inner` 的前 `curr` 个元素已经初始化。
pub(crate) struct WakeList {
    inner: [MaybeUninit<Waker>; NUM_WAKERS],
    curr: usize,
}

impl WakeList {
    pub(crate) fn new() -> Self {
        const UNINIT_WAKER: MaybeUninit<Waker> = MaybeUninit::uninit();

        Self {
            inner: [UNINIT_WAKER; NUM_WAKERS],
            curr: 0,
        }
    }

    #[inline]
    pub(crate) fn can_push(&self) -> bool {
        self.curr < NUM_WAKERS
    }

    pub(crate) fn push(&mut self, val: Waker) {
        debug_assert!(self.can_push());

        self.inner[self.curr] = MaybeUninit::new(val);
        self.curr += 1;
    }

    pub(crate) fn wake_all(&mut self) {
        struct DropGuard {
            start: *mut Waker,
            end: *mut Waker,
        }

        impl Drop for DropGuard {
            fn drop(&mut self) {
                // SAFETY: 两个指针属于同一个对象，且满足 `start <= end`。
                let len = unsafe { self.end.offset_from(self.start) } as usize;
                let slice = ptr::slice_from_raw_parts_mut(self.start, len);
                // SAFETY: `start..len` 中的所有元素均已初始化，因此可以 drop。
                unsafe { ptr::drop_in_place(slice) };
            }
        }

        debug_assert!(self.curr <= NUM_WAKERS);

        let mut guard = {
            let start = self.inner.as_mut_ptr().cast::<Waker>();
            // SAFETY: 结果指针位于同一对象范围内，或正好位于对象末尾后一位。
            let end = unsafe { start.add(self.curr) };
            // 将 `inner` 中 waker 的所有权转交给 `DropGuard`。
            self.curr = 0;
            DropGuard { start, end }
        };
        while !ptr::eq(guard.start, guard.end) {
            // SAFETY: 当 `start != end` 时，`start` 一定指向已初始化元素。
            let waker = unsafe { ptr::read(guard.start) };
            // SAFETY: 结果指针位于同一对象范围内，或正好位于对象末尾后一位。
            guard.start = unsafe { guard.start.add(1) };
            // 如果这里 panic，`guard` 会清理剩余 waker。
            waker.wake();
        }
    }
}

impl Drop for WakeList {
    fn drop(&mut self) {
        let slice =
            ptr::slice_from_raw_parts_mut(self.inner.as_mut_ptr().cast::<Waker>(), self.curr);
        // SAFETY: 前 `curr` 个元素已初始化，因此可以 drop。
        unsafe { ptr::drop_in_place(slice) };
    }
}
