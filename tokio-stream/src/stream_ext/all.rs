use crate::Stream;

use core::future::Future;
use core::marker::PhantomPinned;
use core::pin::Pin;
use core::task::{ready, Context, Poll};
use pin_project_lite::pin_project;

// 这里用 `pin_project!` 而非手写投影，是因为下面的 `_pin: PhantomPinned`
// 字段需要被结构化 pin（`#[pin]`），由宏负责生成安全的投影方法。
pin_project! {
    /// [`all`](super::StreamExt::all) 方法返回的 Future。
    ///
    /// 语义：从底层流中逐个取出元素并送入谓词 `f`，
    /// - 一旦某个元素令 `f` 返回 `false`，立即以 `false` 结束（短路）；
    /// - 若流耗尽（`poll_next` 返回 `None`）时所有元素都满足谓词，则以 `true` 结束。
    ///   注意空流会得到 `true`（全称量词在空集上恒真）。
    #[derive(Debug)]
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct AllFuture<'a, St: ?Sized, F> {
        // 只借用底层流的可变引用，本 Future 不拥有流；因此 drop 本 Future
        // 不会丢弃流中尚未取出的元素。
        stream: &'a mut St,
        f: F,
        // 通过内嵌一个被 pin 的 `PhantomPinned` 把整个 Future 标记为 `!Unpin`，
        // 以便与 async trait 方法（其返回的 Future 默认 `!Unpin`）保持兼容。
        #[pin]
        _pin: PhantomPinned,
    }
}

impl<'a, St: ?Sized, F> AllFuture<'a, St, F> {
    pub(super) fn new(stream: &'a mut St, f: F) -> Self {
        Self {
            stream,
            f,
            _pin: PhantomPinned,
        }
    }
}

impl<St, F> Future for AllFuture<'_, St, F>
where
    St: ?Sized + Stream + Unpin,
    F: FnMut(St::Item) -> bool,
{
    type Output = bool;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let me = self.project();
        // 底层流要求 `Unpin`，故可直接用 `Pin::new` 重新包裹 `&mut St`。
        let mut stream = Pin::new(me.stream);

        // 单次 poll 最多消费 32 个元素就主动让出，避免一个始终就绪的流
        // 在本 Future 内长时间独占执行器线程（饿死其他任务）。
        for _ in 0..32 {
            match ready!(stream.as_mut().poll_next(cx)) {
                Some(v) => {
                    if !(me.f)(v) {
                        return Poll::Ready(false);
                    }
                }
                None => return Poll::Ready(true),
            }
        }

        // 达到 32 个的预算上限但流仍有就绪元素：先主动唤醒自己再返回
        // `Pending`，把执行权交还调度器，下次被 poll 时从中断处继续。
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}
