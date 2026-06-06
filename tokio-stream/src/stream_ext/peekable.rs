use std::pin::Pin;
use std::task::{Context, Poll};

use futures_core::Stream;
use pin_project_lite::pin_project;

use crate::stream_ext::Fuse;
use crate::StreamExt;

pin_project! {
    /// [`peekable`](super::StreamExt::peekable) 方法返回的流。
    ///
    /// 允许在不消费元素的前提下「窥视」下一个元素：`peek()` 会预取一个元素
    /// 缓存到 `peek` 字段并返回其引用；后续的 `poll_next` 优先返回这个被缓存
    /// 的元素，从而保证窥视过的值不会丢失。底层流用 `Fuse` 包裹，确保耗尽后
    /// 重复 poll 仍安全地返回 `None`。
    pub struct Peekable<T: Stream> {
        // 已预取但尚未被消费的元素；`None` 表示当前没有缓存。
        peek: Option<T::Item>,
        #[pin]
        stream: Fuse<T>,
    }
}

impl<T: Stream> Peekable<T> {
    pub(crate) fn new(stream: T) -> Self {
        let stream = stream.fuse();
        Self { peek: None, stream }
    }

    /// 窥视流中的下一个元素而不消费它。
    ///
    /// 若已有缓存则直接返回其引用；否则先用 `next().await` 预取一个元素存入
    /// `peek` 再返回引用。被窥视的元素会保留到下一次 `poll_next` 时才真正产出。
    pub async fn peek(&mut self) -> Option<&T::Item>
    where
        T: Unpin,
    {
        if let Some(ref it) = self.peek {
            Some(it)
        } else {
            self.peek = self.next().await;
            self.peek.as_ref()
        }
    }
}

impl<T: Stream> Stream for Peekable<T> {
    type Item = T::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        // 若存在被窥视缓存的元素，优先取出并产出（`take` 同时清空缓存），
        // 否则直接向底层流拉取。
        if let Some(it) = this.peek.take() {
            Poll::Ready(Some(it))
        } else {
            this.stream.poll_next(cx)
        }
    }
}
