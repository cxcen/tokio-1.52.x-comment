use crate::Stream;

use core::future::Future;
use core::marker::PhantomPinned;
use core::pin::Pin;
use core::task::{ready, Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// [`fold`](super::StreamExt::fold) 方法返回的 Future。
    ///
    /// 自左向右把整个流归约成单个累加值：以 `init` 为初值，对每个元素调用
    /// `f(acc, item)` 得到新的累加值，流耗尽后产出最终累加值。
    #[derive(Debug)]
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct FoldFuture<St, B, F> {
        #[pin]
        stream: St,
        // 累加值存放在 `Option` 里，是为了在调用 `f` 时能以 `take()` 取得其
        // 所有权（`f` 按值消费旧累加值并返回新值），调用前后该槽位短暂为空。
        acc: Option<B>,
        f: F,
        // 内嵌被 pin 的 `PhantomPinned`，使本 Future `!Unpin`，以兼容 async
        // trait 方法返回的 Future。
        #[pin]
        _pin: PhantomPinned,
    }
}

impl<St, B, F> FoldFuture<St, B, F> {
    pub(super) fn new(stream: St, init: B, f: F) -> Self {
        Self {
            stream,
            acc: Some(init),
            f,
            _pin: PhantomPinned,
        }
    }
}

impl<St, B, F> Future for FoldFuture<St, B, F>
where
    St: Stream,
    F: FnMut(B, St::Item) -> B,
{
    type Output = B;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut me = self.project();
        loop {
            // `stream` 是 `#[pin]` 字段，用 `as_mut()` 在循环中复用其可变投影。
            let next = ready!(me.stream.as_mut().poll_next(cx));

            match next {
                Some(v) => {
                    // 取出旧累加值的所有权（此处 `unwrap` 不会失败：仅在调用
                    // `f` 期间槽位才为空，而那是同步完成的，不会跨越 await/poll）。
                    let old = me.acc.take().unwrap();
                    let new = (me.f)(old, v);
                    *me.acc = Some(new);
                }
                // 流耗尽：取出并返回最终累加值。
                None => return Poll::Ready(me.acc.take().unwrap()),
            }
        }
    }
}
