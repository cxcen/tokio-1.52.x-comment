use crate::Stream;
use pin_project_lite::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

pin_project! {
    /// 一个把内层流产出的值用 `Option` 包裹起来的 `Stream` 适配器，专门用来
    /// 显式地通知“某条流已关闭”。
    ///
    /// 行为：
    ///
    /// - 内层流每产出一个元素 `item`，本流就产出 `Some(item)`；
    /// - 当内层流结束（产出 `None`）时，本流先产出**一次** `None`（作为“流已
    ///   关闭”的信号），之后本流自身也随即结束。
    ///
    /// 这正是它与 [`StreamMap`](crate::StreamMap) 搭配的意义：`StreamMap` 会
    /// 静默地移除已结束的子流，调用方无从得知某条流何时关闭；用
    /// `StreamNotifyClose` 包裹后，子流关闭会以一个 `None` 元素的形式被显式
    /// 上报。
    ///
    /// # 实现细节
    ///
    /// 内部用 `Option<S>` 同时充当“内层流”和“是否已结束”的标记：一旦内层流
    /// 返回 `None`，就把它 `set(None)` 释放掉，从而保证不会在结束之后再次
    /// `poll` 内层流（那是未定义行为）。
    ///
    /// # 示例
    ///
    /// 借助 `StreamNotifyClose` 在 `StreamMap` 中感知流的关闭。
    ///
    /// ```
    /// use tokio_stream::{StreamExt, StreamMap, StreamNotifyClose};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut map = StreamMap::new();
    /// let stream = StreamNotifyClose::new(tokio_stream::iter(vec![0, 1]));
    /// let stream2 = StreamNotifyClose::new(tokio_stream::iter(vec![0, 1]));
    /// map.insert(0, stream);
    /// map.insert(1, stream2);
    /// while let Some((key, val)) = map.next().await {
    ///     match val {
    ///         Some(val) => println!("got {val:?} from stream {key:?}"),
    ///         None => println!("stream {key:?} closed"),
    ///     }
    /// }
    /// # }
    /// ```
    #[must_use = "streams do nothing unless polled"]
    pub struct StreamNotifyClose<S> {
        #[pin]
        inner: Option<S>,
    }
}

impl<S> StreamNotifyClose<S> {
    /// 用给定的流创建一个 `StreamNotifyClose`。
    pub fn new(stream: S) -> Self {
        Self {
            inner: Some(stream),
        }
    }

    /// 取回内层 `Stream`。
    ///
    /// 如果该流已经走到末尾（即已经上报过关闭信号），内层流已被释放，此时
    /// 返回 `None`。
    pub fn into_inner(self) -> Option<S> {
        self.inner
    }
}

impl<S> Stream for StreamNotifyClose<S>
where
    S: Stream,
{
    type Item = Option<S::Item>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // 内层流结束后不能再对它调用 poll_next，所以这里用“把 inner 置空”作为
        // 已结束的标记：`as_pin_mut()` 把 `Pin<&mut Option<S>>` 转成
        // `Option<Pin<&mut S>>`，仅当内层流仍存在时才对其 poll。
        match self
            .as_mut()
            .project()
            .inner
            .as_pin_mut()
            .map(|stream| S::poll_next(stream, cx))
        {
            // 内层流产出值：原样向上包一层 `Some`。
            Some(Poll::Ready(Some(item))) => Poll::Ready(Some(Some(item))),
            // 内层流刚刚结束：释放内层流（置为 None 作为结束标记），并产出
            // 一次 `Some(None)` 作为“流已关闭”的通知。
            Some(Poll::Ready(None)) => {
                self.project().inner.set(None);
                Poll::Ready(Some(None))
            }
            // 内层流尚未就绪：透传 `Pending`。
            Some(Poll::Pending) => Poll::Pending,
            // inner 已为 None：关闭通知在上一轮已发出，本流就此结束。
            None => Poll::Ready(None),
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        if let Some(inner) = &self.inner {
            // 内层流仍存在时，本流至少还会多产出一个元素（那一次关闭通知
            // `None`），所以在内层提示的上下界上都 +1（用饱和/检查加法防止
            // 溢出）。
            let (l, u) = inner.size_hint();
            (l.saturating_add(1), u.and_then(|u| u.checked_add(1)))
        } else {
            // 内层流已释放，关闭通知也已发出，再无元素可产出。
            (0, Some(0))
        }
    }
}
