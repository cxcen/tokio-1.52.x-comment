use crate::Stream;

use futures_core::FusedStream;
use pin_project_lite::pin_project;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

pin_project! {
    /// [`fuse()`][super::StreamExt::fuse] 返回的流。
    ///
    /// 为底层流提供「终止即锁定」语义：普通 `Stream` 在返回 `None` 之后再被
    /// poll 的行为是未定义的（可能 panic、可能又产出元素）。`Fuse` 一旦观察
    /// 到底层流返回 `None`，就把它丢弃并将内部状态置空，此后任何 poll 都直接
    /// 返回 `None`，保证「耗尽后恒为 `None`」这一稳定契约。
    ///
    /// `chain`、`merge`、`chunks_timeout` 等组合器都依赖该契约，才能安全地在
    /// 一个流耗尽后继续 poll 另一个流或重复 poll 自身。
    #[derive(Debug)]
    pub struct Fuse<T> {
        // `None` 表示底层流已耗尽并被丢弃；`Some` 表示仍在运行。
        #[pin]
        stream: Option<T>,
    }
}

impl<T> Fuse<T>
where
    T: Stream,
{
    pub(crate) fn new(stream: T) -> Fuse<T> {
        Fuse {
            stream: Some(stream),
        }
    }
}

impl<T> Stream for Fuse<T>
where
    T: Stream,
{
    type Item = T::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T::Item>> {
        // `Option::as_pin_mut` 把 `Pin<&mut Option<T>>` 转成 `Option<Pin<&mut T>>`，
        // 从而对内部流做结构化 pin 投影。若已为 `None`（流已耗尽），直接返回 `None`。
        let res = match Option::as_pin_mut(self.as_mut().project().stream) {
            Some(stream) => ready!(stream.poll_next(cx)),
            None => return Poll::Ready(None),
        };

        if res.is_none() {
            // 底层流首次返回 `None`：将其槽位置空（drop 掉底层流），此后不再 poll。
            self.as_mut().project().stream.set(None);
        }

        Poll::Ready(res)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self.stream {
            Some(ref stream) => stream.size_hint(),
            // 已耗尽：精确地不再产出任何元素，下界与上界都是 0。
            None => (0, Some(0)),
        }
    }
}

impl<T> FusedStream for Fuse<T>
where
    T: Stream,
{
    // 实现 `FusedStream`：内部流被置空即代表已终止。下游可据此免去
    // 「耗尽后是否还能安全 poll」的判断。
    fn is_terminated(&self) -> bool {
        self.stream.is_none()
    }
}
