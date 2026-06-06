use crate::stream_ext::Fuse;
use crate::Stream;
use tokio::time::{sleep, Sleep};

use core::future::Future;
use core::pin::Pin;
use core::task::{ready, Context, Poll};
use pin_project_lite::pin_project;
use std::time::Duration;

pin_project! {
    /// [`chunks_timeout`](super::StreamExt::chunks_timeout) 方法返回的流。
    ///
    /// 把底层流的元素按「容量上限」或「时间窗口」两个条件分批产出：
    /// - 当缓冲区累积到 `cap` 个元素时，立即产出一整批；
    /// - 否则在收到本批第一个元素时启动一个时长为 `duration` 的 `Sleep`，
    ///   到期后把当前已缓冲的（不足 `cap` 的）元素作为一批产出。
    ///
    /// 内部流用 `Fuse` 包裹：底层流耗尽后，仍能安全地把缓冲区里残留的最后一批
    /// 产出（见 `poll_next` 中对 `Poll::Ready(None)` 的处理）。
    #[must_use = "streams do nothing unless polled"]
    #[derive(Debug)]
    pub struct ChunksTimeout<S: Stream> {
        #[pin]
        stream: Fuse<S>,
        // 当前批次的计时器；`None` 表示本批尚未开始（缓冲区为空）。
        // 它是 `#[pin]` 字段，因为 `Sleep` 是 `!Unpin` 的定时器 Future。
        #[pin]
        deadline: Option<Sleep>,
        // 每批的时间窗口长度。
        duration: Duration,
        // 当前批次已缓冲的元素。
        items: Vec<S::Item>,
        cap: usize, // https://github.com/rust-lang/futures-rs/issues/1475
    }
}

impl<S: Stream> ChunksTimeout<S> {
    pub(super) fn new(stream: S, max_size: usize, duration: Duration) -> Self {
        ChunksTimeout {
            stream: Fuse::new(stream),
            deadline: None,
            duration,
            items: Vec::with_capacity(max_size),
            cap: max_size,
        }
    }

    /// 消费此 [`ChunksTimeout`]，返回当前仍缓冲在内的全部元素。
    pub fn into_remainder(mut self: Pin<&mut Self>) -> Vec<S::Item> {
        let me = self.as_mut().project();
        std::mem::take(me.items)
    }
}

impl<S: Stream> Stream for ChunksTimeout<S> {
    type Item = Vec<S::Item>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut me = self.as_mut().project();
        loop {
            match me.stream.as_mut().poll_next(cx) {
                // 底层流暂无元素就绪：跳出循环，转去检查计时器是否到期。
                Poll::Pending => break,
                Poll::Ready(Some(item)) => {
                    if me.items.is_empty() {
                        // 本批的第一个元素：启动时间窗口计时器，并为整批预留容量。
                        me.deadline.set(Some(sleep(*me.duration)));
                        me.items.reserve_exact(*me.cap);
                    }
                    me.items.push(item);
                    // 攒满一批：立即产出（用 `take` 取走缓冲并清空，下批从头开始）。
                    if me.items.len() >= *me.cap {
                        return Poll::Ready(Some(std::mem::take(me.items)));
                    }
                }
                Poll::Ready(None) => {
                    // 只有因为内部流被 `Fuse` 包裹（耗尽后恒返回 `None`），
                    // 这里产出残留批次才是正确的——不会再因后续 poll 漏掉元素。
                    let last = if me.items.is_empty() {
                        None
                    } else {
                        Some(std::mem::take(me.items))
                    };

                    return Poll::Ready(last);
                }
            }
        }

        // 底层流为 `Pending`：若已有缓冲元素，则看时间窗口是否到期。
        if !me.items.is_empty() {
            if let Some(deadline) = me.deadline.as_pin_mut() {
                // `ready!`：计时器未到期则返回 `Pending`（继续等待更多元素或到期）；
                // 到期后落到下一行，把当前这批不足 `cap` 的元素产出。
                ready!(deadline.poll(cx));
            }
            return Poll::Ready(Some(std::mem::take(me.items)));
        }

        // 缓冲区为空且底层流未就绪：无可产出，等待唤醒。
        Poll::Pending
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // 把元素数换算成「批数」：底层下界整除 `cap` 得到至少能凑出的整批数，
        // 若当前已缓冲有元素则再加上这未满的一批（`chunk_len`）。
        let chunk_len = if self.items.is_empty() { 0 } else { 1 };
        let (lower, upper) = self.stream.size_hint();
        let lower = (lower / self.cap).saturating_add(chunk_len);
        let upper = upper.and_then(|x| x.checked_add(chunk_len));
        (lower, upper)
    }
}
