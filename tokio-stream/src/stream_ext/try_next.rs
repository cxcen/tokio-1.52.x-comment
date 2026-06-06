use crate::stream_ext::Next;
use crate::Stream;

use core::future::Future;
use core::marker::PhantomPinned;
use core::pin::Pin;
use core::task::{Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// [`try_next`](super::StreamExt::try_next) 方法返回的 Future。
    ///
    /// 面向 `Item = Result<T, E>` 的流：在 `Next` 之上做一层 `Option::transpose`，
    /// 把 `Option<Result<T, E>>` 翻转成 `Result<Option<T>, E>`，使调用方可用 `?`
    /// 直接传播错误。
    ///
    /// # 取消安全（Cancel safety）
    ///
    /// 本方法是取消安全的。它只持有对底层流的可变引用，不缓存任何元素，
    /// 因此 drop 本 Future 绝不会丢失流中的值。
    #[derive(Debug)]
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct TryNext<'a, St: ?Sized> {
        #[pin]
        inner: Next<'a, St>,
        // 内嵌被 pin 的 `PhantomPinned`，使本 Future `!Unpin`，以兼容 async
        // trait 方法返回的 Future。
        #[pin]
        _pin: PhantomPinned,
    }
}

impl<'a, St: ?Sized> TryNext<'a, St> {
    pub(super) fn new(stream: &'a mut St) -> Self {
        Self {
            inner: Next::new(stream),
            _pin: PhantomPinned,
        }
    }
}

impl<T, E, St: ?Sized + Stream<Item = Result<T, E>> + Unpin> Future for TryNext<'_, St> {
    type Output = Result<Option<T>, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let me = self.project();
        // `inner.poll` 产出 `Option<Result<T, E>>`，`Option::transpose` 将其转为
        // `Result<Option<T>, E>`：`Some(Ok(v))→Ok(Some(v))`、`Some(Err(e))→Err(e)`、
        // `None→Ok(None)`（流正常结束）。
        me.inner.poll(cx).map(Option::transpose)
    }
}
