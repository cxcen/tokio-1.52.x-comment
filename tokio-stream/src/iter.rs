use crate::Stream;

use core::pin::Pin;
use core::task::{Context, Poll};

/// [`iter`](fn@iter) 函数返回的流类型。
///
/// 内部持有被包装的迭代器 `iter`，以及一个 `yield_amt` 计数器，用于实现
/// 协作式让出（见 `poll_next`）。
#[derive(Debug)]
#[must_use = "streams do nothing unless polled"]
pub struct Iter<I> {
    iter: I,
    yield_amt: usize,
}

// 该流的状态全部以普通值形式存放（不涉及自引用），移动它不会使任何指针失效，
// 因此对任意 `I` 都可安全实现 `Unpin`。
impl<I> Unpin for Iter<I> {}

/// 将一个 `Iterator` 转换为始终就绪、可立即产出下一个值的 `Stream`。
///
/// Rust 的 `Iterator` 无法表达“阻塞/等待”的语义，所以这个适配器只是简单地在
/// 每次 poll 时调用 `iter.next()` 并把结果原样返回——也就是说它从不返回
/// `Poll::Pending` 来等待外部事件。
///
/// # 协作式调度
///
/// 由于底层迭代器永远不会让任务挂起，一个很长（甚至无限）的迭代器可能会独占
/// 执行器、饿死同一线程上的其它任务。为缓解这一点，本适配器每产出 32 个元素
/// 就主动让出一次：它返回 `Poll::Pending` 并立即唤醒自身的 `Waker`，从而给
/// 调度器一个轮转其它任务的机会，随后自己很快会被重新调度继续推进。
///
/// ```
/// # async fn dox() {
/// use tokio_stream::{self as stream, StreamExt};
///
/// let mut stream = stream::iter(vec![17, 19]);
///
/// assert_eq!(stream.next().await, Some(17));
/// assert_eq!(stream.next().await, Some(19));
/// assert_eq!(stream.next().await, None);
/// # }
/// ```
pub fn iter<I>(i: I) -> Iter<I::IntoIter>
where
    I: IntoIterator,
{
    Iter {
        iter: i.into_iter(),
        yield_amt: 0,
    }
}

impl<I> Stream for Iter<I>
where
    I: Iterator,
{
    type Item = I::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<I::Item>> {
        // TODO: add coop back
        // 每累计产出 32 个元素就强制让出一次：重置计数器、唤醒自身并返回
        // `Pending`，避免长迭代器独占执行线程（参见类型文档的“协作式调度”）。
        if self.yield_amt >= 32 {
            self.yield_amt = 0;

            cx.waker().wake_by_ref();

            Poll::Pending
        } else {
            // 否则递增计数并立即返回底层迭代器的下一个元素。`iter.next()`
            // 返回 `None` 时即代表流结束。
            self.yield_amt += 1;

            Poll::Ready(self.iter.next())
        }
    }

    // 直接转发底层迭代器的 `size_hint`，二者元素数量完全一致。
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.iter.size_hint()
    }
}
