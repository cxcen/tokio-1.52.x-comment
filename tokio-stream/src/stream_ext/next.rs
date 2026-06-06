use crate::Stream;

use core::future::Future;
use core::marker::PhantomPinned;
use core::pin::Pin;
use core::task::{Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// [`next`](super::StreamExt::next) 方法返回的 Future。
    ///
    /// # 取消安全（Cancel safety）
    ///
    /// 本方法是取消安全的。它只持有对底层流的可变引用，不缓存任何元素，
    /// 因此在 `.await` 处被取消（drop 本 Future）绝不会丢失流中的值——
    /// 下次再调用 `next()` 仍会从同一位置继续取。
    #[derive(Debug)]
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct Next<'a, St: ?Sized> {
        stream: &'a mut St,
        // 内嵌被 pin 的 `PhantomPinned`，使本 Future `!Unpin`，以兼容 async
        // trait 方法返回的 Future。
        #[pin]
        _pin: PhantomPinned,
    }
}

impl<'a, St: ?Sized> Next<'a, St> {
    pub(super) fn new(stream: &'a mut St) -> Self {
        Next {
            stream,
            _pin: PhantomPinned,
        }
    }
}

impl<St: ?Sized + Stream + Unpin> Future for Next<'_, St> {
    type Output = Option<St::Item>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // 底层流要求 `Unpin`，直接 `Pin::new` 重新包裹后转发一次 `poll_next`。
        let me = self.project();
        Pin::new(me.stream).poll_next(cx)
    }
}
