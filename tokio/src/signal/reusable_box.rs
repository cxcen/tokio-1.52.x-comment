use std::alloc::Layout;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::ptr::{self, NonNull};
use std::task::{Context, Poll};
use std::{fmt, panic};

/// 可复用的 `Pin<Box<dyn Future<Output = T> + Send>>`。
///
/// `RxFuture` 会在每次信号通知后用新的 `Receiver::changed` future 替换旧 future。该类型在新旧
/// future 的大小和对齐一致时复用原有分配，只重写对象内容和 vtable，从而减少信号流热路径上的分配。
pub(crate) struct ReusableBoxFuture<T> {
    boxed: NonNull<dyn Future<Output = T> + Send>,
}

impl<T> ReusableBoxFuture<T> {
    /// 创建一个保存指定 future 的 `ReusableBoxFuture<T>`。
    pub(crate) fn new<F>(future: F) -> Self
    where
        F: Future<Output = T> + Send + 'static,
    {
        let boxed: Box<dyn Future<Output = T> + Send> = Box::new(future);

        let boxed = Box::into_raw(boxed);

        // 安全性：`Box::into_raw` 不会返回空指针，且分配的所有权转移给 `ReusableBoxFuture`。
        let boxed = unsafe { NonNull::new_unchecked(boxed) };

        Self { boxed }
    }

    /// 替换当前保存在 box 中的 future。
    ///
    /// 只有当新 future 的布局与当前 future 不同时才重新分配；布局一致时走 `try_set` 的原地替换路径。
    pub(crate) fn set<F>(&mut self, future: F)
    where
        F: Future<Output = T> + Send + 'static,
    {
        if let Err(future) = self.try_set(future) {
            *self = Self::new(future);
        }
    }

    /// 尝试替换当前保存在 box 中的 future。
    ///
    /// 该函数绝不重新分配。如果新 future 与当前 future 的大小或对齐不同，则把原 future 返回给调用者，
    /// 由调用者决定是否走重新分配路径。
    pub(crate) fn try_set<F>(&mut self, future: F) -> Result<(), F>
    where
        F: Future<Output = T> + Send + 'static,
    {
        // 安全性：`boxed` 始终来自 `Box::into_raw` 或后续同分配内的 vtable 更新，尚未释放。
        let self_layout = {
            let dyn_future: &(dyn Future<Output = T> + Send) = unsafe { self.boxed.as_ref() };
            Layout::for_value(dyn_future)
        };

        if Layout::new::<F>() == self_layout {
            // 安全性：上面的布局比较保证 `F` 与当前 dyn future 的大小和对齐完全一致。
            unsafe {
                self.set_same_layout(future);
            }

            Ok(())
        } else {
            Err(future)
        }
    }

    /// 在不重新分配的前提下替换当前 future。
    ///
    /// # 安全性
    ///
    /// 调用者必须保证 `F` 的布局与当前 `boxed` 指向的动态 future 布局完全一致。否则下面的
    /// `ptr::write` 会用错误类型覆盖同一分配，破坏分配布局和 vtable 的一致性。
    unsafe fn set_same_layout<F>(&mut self, future: F)
    where
        F: Future<Output = T> + Send + 'static,
    {
        // 安全性：前置条件保证 `boxed` 指向一个有效的当前 future；这里先 drop 旧值并捕获析构 panic，
        // 确保后续可以恢复 unwind。
        let result = panic::catch_unwind(AssertUnwindSafe(|| unsafe {
            ptr::drop_in_place(self.boxed.as_ptr());
        }));

        // 使用新 future 覆盖原指针后的存储。由于布局一致，原分配仍适合存放 `F`。
        let self_ptr: *mut F = self.boxed.as_ptr() as *mut F;
        // 安全性：`self_ptr` 指向仍然有效的同一分配，并且上面的前置条件保证布局与 `F` 完全一致。
        unsafe {
            ptr::write(self_ptr, future);
        }

        // 安全性：更新 `self.boxed` 的 vtable，使 trait object 指向新 future 类型。数据指针来自非空的
        // `self.boxed`，因此仍然非空。
        self.boxed = unsafe { NonNull::new_unchecked(self_ptr) };

        // 如果旧 future 析构时 panic，在对象已经恢复为可析构状态后继续 unwind。
        match result {
            Ok(()) => {}
            Err(payload) => {
                panic::resume_unwind(payload);
            }
        }
    }

    /// 获取底层 future 的 pinned 可变引用。
    pub(crate) fn get_pin(&mut self) -> Pin<&mut (dyn Future<Output = T> + Send)> {
        // 安全性：调用者无法直接移动 `boxed` 中的 future；本类型只会在布局一致时原地覆盖，且不会在
        // 返回的 pinned 引用存活期间移动该分配。
        unsafe { Pin::new_unchecked(self.boxed.as_mut()) }
    }

    /// 轮询当前保存在 box 内的 future。
    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<T> {
        self.get_pin().poll(cx)
    }
}

impl<T> Future for ReusableBoxFuture<T> {
    type Output = T;

    /// 轮询当前保存在 box 内的 future。
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        Pin::into_inner(self).get_pin().poll(cx)
    }
}

// `ReusableBoxFuture<T>` 只允许存放 `Send` future，因此移动到其他线程不会降低底层 future 的安全性。
unsafe impl<T> Send for ReusableBoxFuture<T> {}

// 对 `boxed` 的实际访问都需要 `&mut self` 并通过 `poll` 进行；即使结构体本身是 `Sync`，也不会允许
// 多线程同时拿到同一个非 `Sync` future 的可变访问。
unsafe impl<T> Sync for ReusableBoxFuture<T> {}

// 与 `Pin<Box<dyn Future>>` 类似，移动该包装器不会移动堆上保存的 future 本体。
impl<T> Unpin for ReusableBoxFuture<T> {}

impl<T> Drop for ReusableBoxFuture<T> {
    fn drop(&mut self) {
        // 安全性：`boxed` 的所有权最初由 `Box::into_raw` 交给本类型；原地替换只更新同一分配中的
        // 值和 vtable，因此 drop 时可以重新构造 `Box` 释放当前 future 及其分配。
        unsafe {
            drop(Box::from_raw(self.boxed.as_ptr()));
        }
    }
}

impl<T> fmt::Debug for ReusableBoxFuture<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReusableBoxFuture").finish()
    }
}

#[cfg(test)]
mod test {
    use super::ReusableBoxFuture;
    use futures::future::FutureExt;
    use std::alloc::Layout;
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    #[test]
    fn test_different_futures() {
        let fut = async move { 10 };
        // 该 async block 不是零大小，便于测试同布局原地替换。
        assert_eq!(Layout::for_value(&fut).size(), 1);

        let mut b = ReusableBoxFuture::new(fut);

        assert_eq!(b.get_pin().now_or_never(), Some(10));

        b.try_set(async move { 20 })
            .unwrap_or_else(|_| panic!("incorrect size"));

        assert_eq!(b.get_pin().now_or_never(), Some(20));

        b.try_set(async move { 30 })
            .unwrap_or_else(|_| panic!("incorrect size"));

        assert_eq!(b.get_pin().now_or_never(), Some(30));
    }

    #[test]
    fn test_different_sizes() {
        let fut1 = async move { 10 };
        let val = [0u32; 1000];
        let fut2 = async move { val[0] };
        let fut3 = ZeroSizedFuture {};

        assert_eq!(Layout::for_value(&fut1).size(), 1);
        assert_eq!(Layout::for_value(&fut2).size(), 4004);
        assert_eq!(Layout::for_value(&fut3).size(), 0);

        let mut b = ReusableBoxFuture::new(fut1);
        assert_eq!(b.get_pin().now_or_never(), Some(10));
        b.set(fut2);
        assert_eq!(b.get_pin().now_or_never(), Some(0));
        b.set(fut3);
        assert_eq!(b.get_pin().now_or_never(), Some(5));
    }

    struct ZeroSizedFuture {}
    impl Future for ZeroSizedFuture {
        type Output = u32;
        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<u32> {
            Poll::Ready(5)
        }
    }

    #[test]
    fn test_zero_sized() {
        let fut = ZeroSizedFuture {};
        // 零大小 future 也要支持原地替换和重复 poll。
        assert_eq!(Layout::for_value(&fut).size(), 0);

        let mut b = ReusableBoxFuture::new(fut);

        assert_eq!(b.get_pin().now_or_never(), Some(5));
        assert_eq!(b.get_pin().now_or_never(), Some(5));

        b.try_set(ZeroSizedFuture {})
            .unwrap_or_else(|_| panic!("incorrect size"));

        assert_eq!(b.get_pin().now_or_never(), Some(5));
        assert_eq!(b.get_pin().now_or_never(), Some(5));
    }
}
