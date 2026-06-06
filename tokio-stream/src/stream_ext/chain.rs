use crate::stream_ext::Fuse;
use crate::Stream;

use core::pin::Pin;
use core::task::{ready, Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// [`chain`](super::StreamExt::chain) 方法返回的流。
    ///
    /// 将两个流首尾相接：先完整产出 `a` 的全部元素，待 `a` 耗尽后再产出 `b`。
    /// 两个流的 `Item` 类型必须相同。
    pub struct Chain<T, U> {
        // 第一个流用 `Fuse` 包裹：一旦它返回过 `None`，`Fuse` 会记住这一终止
        // 状态而不再转发 poll。这样即便某些流在耗尽后被再次 poll 会有异常行为，
        // 切换到 `b` 之后也绝不会再触碰 `a`。
        #[pin]
        a: Fuse<T>,
        #[pin]
        b: U,
    }
}

impl<T, U> Chain<T, U> {
    pub(super) fn new(a: T, b: U) -> Chain<T, U>
    where
        T: Stream,
        U: Stream,
    {
        Chain { a: Fuse::new(a), b }
    }
}

impl<T, U> Stream for Chain<T, U>
where
    T: Stream,
    U: Stream<Item = T::Item>,
{
    type Item = T::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T::Item>> {
        use Poll::Ready;

        let me = self.project();

        // 先尝试从 `a` 取元素：只要 `a` 还能产出 `Some`，就直接转发。
        // `ready!` 会在 `a` 返回 `Pending` 时把 `Pending` 向上传播。
        if let Some(v) = ready!(me.a.poll_next(cx)) {
            return Ready(Some(v));
        }

        // 走到这里说明 `a` 已耗尽（返回 `None`），此后所有元素都来自 `b`。
        me.b.poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // 链接后的长度是两个流长度之和：下界相加、上界相加（任一为无界则结果无界）。
        super::merge_size_hints(self.a.size_hint(), self.b.size_hint())
    }
}
