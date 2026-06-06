use core::future::Future;
use futures_core::Stream;

mod all;
use all::AllFuture;

mod any;
use any::AnyFuture;

mod chain;
pub use chain::Chain;

pub(crate) mod collect;
use collect::{Collect, FromStream};

mod filter;
pub use filter::Filter;

mod filter_map;
pub use filter_map::FilterMap;

mod fold;
use fold::FoldFuture;

mod fuse;
pub use fuse::Fuse;

mod map;
pub use map::Map;

mod map_while;
pub use map_while::MapWhile;

mod merge;
pub use merge::Merge;

mod next;
use next::Next;

mod skip;
pub use skip::Skip;

mod skip_while;
pub use skip_while::SkipWhile;

mod take;
pub use take::Take;

mod take_while;
pub use take_while::TakeWhile;

mod then;
pub use then::Then;

mod try_next;
use try_next::TryNext;

mod peekable;
pub use peekable::Peekable;

cfg_time! {
    pub(crate) mod timeout;
    pub(crate) mod timeout_repeating;
    pub use timeout::Timeout;
    pub use timeout_repeating::TimeoutRepeating;
    use tokio::time::{Duration, Interval};
    mod throttle;
    use throttle::{throttle, Throttle};
    mod chunks_timeout;
    pub use chunks_timeout::ChunksTimeout;
}

/// [`Stream`] trait 的扩展 trait，提供一系列方便的组合器（combinator）方法。
///
/// 请注意：Tokio 中的 `Stream` trait 实际上是 [futures] crate 中同名 trait 的
/// 重导出；但 Tokio 与 futures **各自**提供了独立的 `StreamExt` 扩展 trait，
/// 有些工具方法只存在于其中一个。点击 [这里][futures-StreamExt] 可查看 futures
/// crate 中的另一个 `StreamExt`。
///
/// 如果你需要同时用到两个 `StreamExt` 的方法，建议只 `use` 其中之一，另一个
/// 通过完全限定调用语法来使用，以避免方法名冲突。例如：
/// ```
/// // 引入其中一个 trait：
/// use futures::stream::StreamExt;
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
///
/// let a = tokio_stream::iter(vec![1, 3, 5]);
/// let b = tokio_stream::iter(vec![2, 4, 6]);
///
/// // 对另一个 trait 使用完全限定调用语法：
/// let merged = tokio_stream::StreamExt::merge(a, b);
///
/// // 对 futures::stream::StreamExt::collect 使用普通调用语法
/// let output: Vec<_> = merged.collect().await;
/// assert_eq!(output, vec![1, 2, 3, 4, 5, 6]);
/// # }
/// ```
///
/// [`Stream`]: crate::Stream
/// [futures]: https://docs.rs/futures
/// [futures-StreamExt]: https://docs.rs/futures/0.3/futures/stream/trait.StreamExt.html
pub trait StreamExt: Stream {
    /// 取出并返回流中的下一个值；若流已结束则返回 `None`。
    ///
    /// 等价于：
    ///
    /// ```ignore
    /// async fn next(&mut self) -> Option<Self::Item>;
    /// ```
    ///
    /// 注意：由于 `next` 只借用而不获取流的所有权，所以 [`Stream`] 必须是
    /// [`Unpin`]。若想对一个 [`!Unpin`](Unpin) 的流调用 `next`，需先将其固定
    /// （pin）：可用 [`Box::pin`] 固定到堆上，或用 `pin_utils` crate 的
    /// `pin_mut!` 宏固定到栈上。
    ///
    /// # 取消安全性（Cancel safety）
    ///
    /// 该方法是取消安全的。返回的 future 仅持有对底层流的引用，因此即便丢弃
    /// 它也绝不会丢失任何值。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// let mut stream = stream::iter(1..=3);
    ///
    /// assert_eq!(stream.next().await, Some(1));
    /// assert_eq!(stream.next().await, Some(2));
    /// assert_eq!(stream.next().await, Some(3));
    /// assert_eq!(stream.next().await, None);
    /// # }
    /// ```
    fn next(&mut self) -> Next<'_, Self>
    where
        Self: Unpin,
    {
        Next::new(self)
    }

    /// 取出并返回流中的下一项；若在拿到下一项之前遇到错误，则返回该错误。
    ///
    /// 等价于：
    ///
    /// ```ignore
    /// async fn try_next(&mut self) -> Result<Option<T>, E>;
    /// ```
    ///
    /// 它与 [`next`](StreamExt::next) 组合器类似，但返回的是
    /// [`Result<Option<T>, E>`](Result) 而非
    /// [`Option<Result<T, E>>`](Option)，从而便于配合 [`?`](std::ops::Try)
    /// 运算符使用。
    ///
    /// # 取消安全性（Cancel safety）
    ///
    /// 该方法是取消安全的。返回的 future 仅持有对底层流的引用，因此即便丢弃
    /// 它也绝不会丢失任何值。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    ///
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// let mut stream = stream::iter(vec![Ok(1), Ok(2), Err("nope")]);
    ///
    /// assert_eq!(stream.try_next().await, Ok(Some(1)));
    /// assert_eq!(stream.try_next().await, Ok(Some(2)));
    /// assert_eq!(stream.try_next().await, Err("nope"));
    /// # }
    /// ```
    fn try_next<T, E>(&mut self) -> TryNext<'_, Self>
    where
        Self: Stream<Item = Result<T, E>> + Unpin,
    {
        TryNext::new(self)
    }

    /// 将本流的每一项映射为另一种类型，返回一条产出新类型的流。
    ///
    /// 给定的闭包会在流的每个元素可用时对其执行；它是**内联**在对
    /// [`poll_next`](Stream::poll_next) 的调用中同步执行的（即映射本身不应是
    /// 异步/会阻塞的操作，若需异步映射请用 [`then`](StreamExt::then)）。
    ///
    /// 注意：本函数会消耗传入的流并返回它的包装版本，行为类似标准库中现有的
    /// `map` 方法。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// let stream = stream::iter(1..=3);
    /// let mut stream = stream.map(|x| x + 3);
    ///
    /// assert_eq!(stream.next().await, Some(4));
    /// assert_eq!(stream.next().await, Some(5));
    /// assert_eq!(stream.next().await, Some(6));
    /// # }
    /// ```
    fn map<T, F>(self, f: F) -> Map<Self, F>
    where
        F: FnMut(Self::Item) -> T,
        Self: Sized,
    {
        Map::new(self, f)
    }

    /// 在给定闭包允许的范围内，把本流的各项映射为另一种类型。返回一条产出目标
    /// 类型的流，它会持续产出元素，直到闭包返回 `None` 为止。
    ///
    /// 闭包会在每个元素可用时对其执行，内联于对
    /// [`poll_next`](Stream::poll_next) 的调用中。**一旦闭包返回 `None`，底层
    /// 流就不会再被轮询**（即新流就此结束）。
    ///
    /// 注意：本函数会消耗传入的流并返回它的包装版本，行为类似标准库中的
    /// [`Iterator::map_while`] 方法。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// let stream = stream::iter(1..=10);
    /// let mut stream = stream.map_while(|x| {
    ///     if x < 4 {
    ///         Some(x + 3)
    ///     } else {
    ///         None
    ///     }
    /// });
    /// assert_eq!(stream.next().await, Some(4));
    /// assert_eq!(stream.next().await, Some(5));
    /// assert_eq!(stream.next().await, Some(6));
    /// assert_eq!(stream.next().await, None);
    /// # }
    /// ```
    fn map_while<T, F>(self, f: F) -> MapWhile<Self, F>
    where
        F: FnMut(Self::Item) -> Option<T>,
        Self: Sized,
    {
        MapWhile::new(self, f)
    }

    /// 异步地把本流的各项映射为另一种类型，返回一条产出新类型的流。
    ///
    /// 给定闭包会在每个元素可用时对其执行，并 `await` 它返回的 future。
    /// **同一时刻只会执行一个 future**（即元素是顺序处理而非并发处理的）。
    ///
    /// 注意：本函数会消耗传入的流并返回它的包装版本，行为类似标准库中现有的
    /// `then` 方法。
    ///
    /// 另请注意：如果闭包返回的 future 不是 `Unpin`，那么本方法返回的 `Stream`
    /// 也不是 `Unpin`。要处理这种情况，可像下面的示例那样使用 `tokio::pin!`，
    /// 或用 `Box::pin(stream)` 把流放进 `Box`。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// async fn do_async_work(value: i32) -> i32 {
    ///     value + 3
    /// }
    ///
    /// let stream = stream::iter(1..=3);
    /// let stream = stream.then(do_async_work);
    ///
    /// tokio::pin!(stream);
    ///
    /// assert_eq!(stream.next().await, Some(4));
    /// assert_eq!(stream.next().await, Some(5));
    /// assert_eq!(stream.next().await, Some(6));
    /// # }
    /// ```
    fn then<F, Fut>(self, f: F) -> Then<Self, Fut, F>
    where
        F: FnMut(Self::Item) -> Fut,
        Fut: Future,
        Self: Sized,
    {
        Then::new(self, f)
    }

    /// 把两条流交织（interleave）合并为一条，边产生边输出。
    ///
    /// 合并后的流按值从两条源流到达的先后顺序产出。如果两条源流**同时**有值
    /// 就绪，合并流会在二者之间轮流取值，从而提供一定程度的公平性。**不应**
    /// 把多个 `merge` 调用链式串联，否则会破坏这种公平性（应改用
    /// [`StreamMap`]）。
    ///
    /// 合并流只有在**两条**源流都结束后才结束。当其中一条先结束时，合并流会
    /// 专一地轮询剩下的那条。
    ///
    /// 若要合并多条流，请考虑改用 [`StreamMap`]。
    ///
    /// [`StreamMap`]: crate::StreamMap
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{StreamExt, Stream};
    /// use tokio::sync::mpsc;
    /// use tokio::time;
    ///
    /// use std::time::Duration;
    /// use std::pin::Pin;
    ///
    /// # /*
    /// #[tokio::main]
    /// # */
    /// # #[tokio::main(flavor = "current_thread")]
    /// async fn main() {
    /// # time::pause();
    ///     let (tx1, mut rx1) = mpsc::channel::<usize>(10);
    ///     let (tx2, mut rx2) = mpsc::channel::<usize>(10);
    ///
    ///     // 把这两个 channel 转换为 `Stream`。
    ///     let rx1 = Box::pin(async_stream::stream! {
    ///           while let Some(item) = rx1.recv().await {
    ///               yield item;
    ///           }
    ///     }) as Pin<Box<dyn Stream<Item = usize> + Send>>;
    ///
    ///     let rx2 = Box::pin(async_stream::stream! {
    ///           while let Some(item) = rx2.recv().await {
    ///               yield item;
    ///           }
    ///     }) as Pin<Box<dyn Stream<Item = usize> + Send>>;
    ///
    ///     let mut rx = rx1.merge(rx2);
    ///
    ///     tokio::spawn(async move {
    ///         // 立即发送一些值
    ///         tx1.send(1).await.unwrap();
    ///         tx1.send(2).await.unwrap();
    ///
    ///         // 让另一个任务有机会发送值
    ///         time::sleep(Duration::from_millis(20)).await;
    ///
    ///         tx1.send(4).await.unwrap();
    ///     });
    ///
    ///     tokio::spawn(async move {
    ///         // 等待第一个任务先发送值
    ///         time::sleep(Duration::from_millis(5)).await;
    ///
    ///         tx2.send(3).await.unwrap();
    ///
    ///         time::sleep(Duration::from_millis(25)).await;
    ///
    ///         // 发送最后一个值
    ///         tx2.send(5).await.unwrap();
    ///     });
    ///
    ///    assert_eq!(1, rx.next().await.unwrap());
    ///    assert_eq!(2, rx.next().await.unwrap());
    ///    assert_eq!(3, rx.next().await.unwrap());
    ///    assert_eq!(4, rx.next().await.unwrap());
    ///    assert_eq!(5, rx.next().await.unwrap());
    ///
    ///    // 合并流已被消费完毕
    ///    assert!(rx.next().await.is_none());
    /// }
    /// ```
    fn merge<U>(self, other: U) -> Merge<Self, U>
    where
        U: Stream<Item = Self::Item>,
        Self: Sized,
    {
        Merge::new(self, other)
    }

    /// 按给定谓词过滤本流产出的值。
    ///
    /// 当流中的值可用时，谓词 `f` 会作用于它们：若谓词返回 `true`，流就产出该
    /// 值；若返回 `false`，该值被丢弃并继续产生下一个值。
    ///
    /// 注意：本函数会消耗传入的流并返回它的包装版本，行为类似标准库中的
    /// [`Iterator::filter`] 方法。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// let stream = stream::iter(1..=8);
    /// let mut evens = stream.filter(|x| x % 2 == 0);
    ///
    /// assert_eq!(Some(2), evens.next().await);
    /// assert_eq!(Some(4), evens.next().await);
    /// assert_eq!(Some(6), evens.next().await);
    /// assert_eq!(Some(8), evens.next().await);
    /// assert_eq!(None, evens.next().await);
    /// # }
    /// ```
    fn filter<F>(self, f: F) -> Filter<Self, F>
    where
        F: FnMut(&Self::Item) -> bool,
        Self: Sized,
    {
        Filter::new(self, f)
    }

    /// 在过滤本流的同时，按给定闭包把保留下来的值映射为另一种类型。
    ///
    /// 当流中的值可用时，给定函数会作用于它们：若 `f` 返回
    /// [`Some(item)`](Some)，流就产出值 `item`；若返回 [`None`]，该值被跳过。
    ///
    /// 注意：本函数会消耗传入的流并返回它的包装版本，行为类似标准库中的
    /// [`Iterator::filter_map`] 方法。
    ///
    /// # 示例
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// let stream = stream::iter(1..=8);
    /// let mut evens = stream.filter_map(|x| {
    ///     if x % 2 == 0 { Some(x + 1) } else { None }
    /// });
    ///
    /// assert_eq!(Some(3), evens.next().await);
    /// assert_eq!(Some(5), evens.next().await);
    /// assert_eq!(Some(7), evens.next().await);
    /// assert_eq!(Some(9), evens.next().await);
    /// assert_eq!(None, evens.next().await);
    /// # }
    /// ```
    fn filter_map<T, F>(self, f: F) -> FilterMap<Self, F>
    where
        F: FnMut(Self::Item) -> Option<T>,
        Self: Sized,
    {
        FilterMap::new(self, f)
    }

    /// 创建一条在首次出现 `None` 之后即结束的流。
    ///
    /// 按 `Stream` 契约，一条流返回 `None` 之后其行为是未定义的：后续对
    /// `poll_next` 的调用可能再次返回 `Some(T)`，也可能 panic。`fuse()` 对流
    /// 进行适配，确保**一旦返回过 `None`，此后将永远返回 `None`**。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{Stream, StreamExt};
    ///
    /// use std::pin::Pin;
    /// use std::task::{Context, Poll};
    ///
    /// // 一条在 Some 与 None 之间交替的流
    /// struct Alternate {
    ///     state: i32,
    /// }
    ///
    /// impl Stream for Alternate {
    ///     type Item = i32;
    ///
    ///     fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<i32>> {
    ///         let val = self.state;
    ///         self.state = self.state + 1;
    ///
    ///         // 偶数返回 Some(i32)，否则返回 None
    ///         if val % 2 == 0 {
    ///             Poll::Ready(Some(val))
    ///         } else {
    ///             Poll::Ready(None)
    ///         }
    ///     }
    /// }
    ///
    /// # /*
    /// #[tokio::main]
    /// # */
    /// # #[tokio::main(flavor = "current_thread")]
    /// async fn main() {
    ///     let mut stream = Alternate { state: 0 };
    ///
    ///     // 这条流来回往复地交替
    ///     assert_eq!(stream.next().await, Some(0));
    ///     assert_eq!(stream.next().await, None);
    ///     assert_eq!(stream.next().await, Some(2));
    ///     assert_eq!(stream.next().await, None);
    ///
    ///     // 然而，一旦它被 fuse
    ///     let mut stream = stream.fuse();
    ///
    ///     assert_eq!(stream.next().await, Some(4));
    ///     assert_eq!(stream.next().await, None);
    ///
    ///     // 此后它在首次返回 None 之后将永远返回 `None`。
    ///     assert_eq!(stream.next().await, None);
    ///     assert_eq!(stream.next().await, None);
    ///     assert_eq!(stream.next().await, None);
    /// }
    /// ```
    fn fuse(self) -> Fuse<Self>
    where
        Self: Sized,
    {
        Fuse::new(self)
    }

    /// 创建一条最多产出底层流前 `n` 项的新流。
    ///
    /// 一旦已从本流产出 `n` 项，它此后将始终报告流已结束。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// let mut stream = stream::iter(1..=10).take(3);
    ///
    /// assert_eq!(Some(1), stream.next().await);
    /// assert_eq!(Some(2), stream.next().await);
    /// assert_eq!(Some(3), stream.next().await);
    /// assert_eq!(None, stream.next().await);
    /// # }
    /// ```
    fn take(self, n: usize) -> Take<Self>
    where
        Self: Sized,
    {
        Take::new(self, n)
    }

    /// 在给定谓词持续返回 `true` 期间，从本流取元素。
    ///
    /// 与 `Iterator::take_while` 一样，本方法会不断从流中取元素，直到谓词 `f`
    /// 对某个元素返回 `false`。**一旦有一个元素使谓词返回 `false`，此后将始终
    /// 报告流已结束**（且那个使谓词为假的元素本身也不会被产出）。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// let mut stream = stream::iter(1..=10).take_while(|x| *x <= 3);
    ///
    /// assert_eq!(Some(1), stream.next().await);
    /// assert_eq!(Some(2), stream.next().await);
    /// assert_eq!(Some(3), stream.next().await);
    /// assert_eq!(None, stream.next().await);
    /// # }
    /// ```
    fn take_while<F>(self, f: F) -> TakeWhile<Self, F>
    where
        F: FnMut(&Self::Item) -> bool,
        Self: Sized,
    {
        TakeWhile::new(self, f)
    }

    /// 创建一条会跳过底层流前 `n` 项的新流。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// let mut stream = stream::iter(1..=10).skip(7);
    ///
    /// assert_eq!(Some(8), stream.next().await);
    /// assert_eq!(Some(9), stream.next().await);
    /// assert_eq!(Some(10), stream.next().await);
    /// assert_eq!(None, stream.next().await);
    /// # }
    /// ```
    fn skip(self, n: usize) -> Skip<Self>
    where
        Self: Sized,
    {
        Skip::new(self, n)
    }

    /// 在给定谓词持续返回 `true` 期间，跳过底层流中的元素。
    ///
    /// 与 [`Iterator::skip_while`] 一样，本方法会忽略流中的元素，直到谓词 `f`
    /// 对某个元素返回 `false`。**一旦有一个元素使谓词返回 `false`，其后的所有
    /// 元素（包括该元素本身）都会被产出**。
    ///
    /// [`Iterator::skip_while`]: std::iter::Iterator::skip_while()
    ///
    /// # 示例
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, StreamExt};
    /// let mut stream = stream::iter(vec![1,2,3,4,1]).skip_while(|x| *x < 3);
    ///
    /// assert_eq!(Some(3), stream.next().await);
    /// assert_eq!(Some(4), stream.next().await);
    /// assert_eq!(Some(1), stream.next().await);
    /// assert_eq!(None, stream.next().await);
    /// # }
    /// ```
    fn skip_while<F>(self, f: F) -> SkipWhile<Self, F>
    where
        F: FnMut(&Self::Item) -> bool,
        Self: Sized,
    {
        SkipWhile::new(self, f)
    }

    /// 测试流中是否**每个**元素都满足某谓词。
    ///
    /// 等价于：
    ///
    /// ```ignore
    /// async fn all<F>(&mut self, f: F) -> bool;
    /// ```
    ///
    /// `all()` 接受一个返回 `true` 或 `false` 的闭包，并把它作用于流的每个
    /// 元素：若全部返回 `true`，`all` 也返回 `true`；只要有一个返回 `false`，
    /// 它就返回 `false`。空流返回 `true`。
    ///
    /// `all()` 是**短路**的：一旦遇到 `false` 就立即停止处理，因为无论后续如何
    /// 结果都必定为 `false`。注意它只借用 `&mut self`，因此短路返回后流中剩余
    /// 的元素仍可继续使用。
    ///
    /// 空流返回 `true`。
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// let a = [1, 2, 3];
    ///
    /// assert!(stream::iter(&a).all(|&x| x > 0).await);
    ///
    /// assert!(!stream::iter(&a).all(|&x| x > 2).await);
    /// # }
    /// ```
    ///
    /// 在第一个 `false` 处停止：
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// let a = [1, 2, 3];
    ///
    /// let mut iter = stream::iter(&a);
    ///
    /// assert!(!iter.all(|&x| x != 2).await);
    ///
    /// // 由于流中还有更多元素，`iter` 仍可继续使用。
    /// assert_eq!(iter.next().await, Some(&3));
    /// # }
    /// ```
    fn all<F>(&mut self, f: F) -> AllFuture<'_, Self, F>
    where
        Self: Unpin,
        F: FnMut(Self::Item) -> bool,
    {
        AllFuture::new(self, f)
    }

    /// 测试流中是否**存在**某个元素满足某谓词。
    ///
    /// 等价于：
    ///
    /// ```ignore
    /// async fn any<F>(&mut self, f: F) -> bool;
    /// ```
    ///
    /// `any()` 接受一个返回 `true` 或 `false` 的闭包，并把它作用于流的每个
    /// 元素：只要有一个返回 `true`，`any()` 就返回 `true`；若全部返回
    /// `false`，它就返回 `false`。
    ///
    /// `any()` 是**短路**的：一旦遇到 `true` 就立即停止处理，因为无论后续如何
    /// 结果都必定为 `true`。注意它只借用 `&mut self`，因此短路返回后流中剩余
    /// 的元素仍可继续使用。
    ///
    /// 空流返回 `false`。
    ///
    /// 基本用法：
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// let a = [1, 2, 3];
    ///
    /// assert!(stream::iter(&a).any(|&x| x > 0).await);
    ///
    /// assert!(!stream::iter(&a).any(|&x| x > 5).await);
    /// # }
    /// ```
    ///
    /// 在第一个 `true` 处停止：
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// let a = [1, 2, 3];
    ///
    /// let mut iter = stream::iter(&a);
    ///
    /// assert!(iter.any(|&x| x != 2).await);
    ///
    /// // 由于流中还有更多元素，`iter` 仍可继续使用。
    /// assert_eq!(iter.next().await, Some(&2));
    /// # }
    /// ```
    fn any<F>(&mut self, f: F) -> AnyFuture<'_, Self, F>
    where
        Self: Unpin,
        F: FnMut(Self::Item) -> bool,
    {
        AnyFuture::new(self, f)
    }

    /// 把两条流首尾相接为一条：先产出第一条流的全部值，再产出第二条流的全部值。
    ///
    /// 只要 `self`（第一条流）还有值可产出，就**绝不会**产出 `other` 的任何值，
    /// 即使 `other` 已经有值就绪也是如此。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let one = stream::iter(vec![1, 2, 3]);
    /// let two = stream::iter(vec![4, 5, 6]);
    ///
    /// let mut stream = one.chain(two);
    ///
    /// assert_eq!(stream.next().await, Some(1));
    /// assert_eq!(stream.next().await, Some(2));
    /// assert_eq!(stream.next().await, Some(3));
    /// assert_eq!(stream.next().await, Some(4));
    /// assert_eq!(stream.next().await, Some(5));
    /// assert_eq!(stream.next().await, Some(6));
    /// assert_eq!(stream.next().await, None);
    /// # }
    /// ```
    fn chain<U>(self, other: U) -> Chain<Self, U>
    where
        U: Stream<Item = Self::Item>,
        Self: Sized,
    {
        Chain::new(self, other)
    }

    /// 把某个函数作用于流中每个元素，最终归约（fold）出单个值的组合器。
    ///
    /// 它从初始累加值 `init` 出发，依次对每个元素调用 `f(acc, item)` 更新累加
    /// 值，待流结束后返回最终累加值。
    ///
    /// 等价于：
    ///
    /// ```ignore
    /// async fn fold<B, F>(self, init: B, f: F) -> B;
    /// ```
    ///
    /// # 示例
    /// 基本用法：
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, *};
    ///
    /// let s = stream::iter(vec![1u8, 2, 3]);
    /// let sum = s.fold(0, |acc, x| acc + x).await;
    ///
    /// assert_eq!(sum, 6);
    /// # }
    /// ```
    fn fold<B, F>(self, init: B, f: F) -> FoldFuture<Self, B, F>
    where
        Self: Sized,
        F: FnMut(B, Self::Item) -> B,
    {
        FoldFuture::new(self, init, f)
    }

    /// 抽干（drain）整条流，把产出的所有值收集进一个集合。
    ///
    /// 等价于：
    ///
    /// ```ignore
    /// async fn collect<T>(self) -> T;
    /// ```
    ///
    /// `collect` 会按需 `await` 并流式取出所有值，逐个推入目标集合。支持多种
    /// 目标集合类型，包括 [`Vec`]、[`String`] 和 [`Bytes`]。
    ///
    /// [`Bytes`]: https://docs.rs/bytes/0.6.0/bytes/struct.Bytes.html
    ///
    /// # `Result`
    ///
    /// 当流的元素类型为 `Result<T, E>`（且 `T: FromStream<_>`）时也可使用
    /// `collect()`。此时它会在元素为 `Ok(_)` 期间持续收集；**一旦遇到
    /// `Err(_)`，立即终止收集并返回该 `Err`**（即“短路”出第一个错误）。
    ///
    /// # 注意
    ///
    /// `FromStream` 目前是一个**密封（sealed）trait**，无法在外部为自定义类型
    /// 实现。其稳定化有待 Rust 语言的相关增强。
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let doubled: Vec<i32> =
    ///     stream::iter(vec![1, 2, 3])
    ///         .map(|x| x * 2)
    ///         .collect()
    ///         .await;
    ///
    /// assert_eq!(vec![2, 4, 6], doubled);
    /// # }
    /// ```
    ///
    /// 收集一条产出 `Result` 的流
    ///
    /// ```
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// // 全为 `Ok` 的流会被完整收集
    /// let values: Result<Vec<i32>, &str> =
    ///     stream::iter(vec![Ok(1), Ok(2), Ok(3)])
    ///         .collect()
    ///         .await;
    ///
    /// assert_eq!(Ok(vec![1, 2, 3]), values);
    ///
    /// // 含 `Err` 的流会返回第一个错误。
    /// let results = vec![Ok(1), Err("no"), Ok(2), Ok(3), Err("nein")];
    ///
    /// let values: Result<Vec<i32>, &str> =
    ///     stream::iter(results)
    ///         .collect()
    ///         .await;
    ///
    /// assert_eq!(Err("no"), values);
    /// # }
    /// ```
    fn collect<T>(self) -> Collect<Self, T, T::InternalCollection>
    where
        T: FromStream<Self::Item>,
        Self: Sized,
    {
        Collect::new(self)
    }

    /// 为传入的流施加**逐项超时**。
    ///
    /// `timeout()` 接受一个 `Duration`，表示流的每个元素在超时之前最多可用多长
    /// 时间来产生。
    ///
    /// 若被包装的流在截止时刻之前产出了值，则返回该值；否则返回一个错误。调用
    /// 方可以选择继续消费该流，并在下一个源值就绪时拿到它。若希望超时后**反复**
    /// 报错，请参见 [`timeout_repeating`](StreamExt::timeout_repeating)。
    ///
    /// # 注意
    ///
    /// 本函数会消耗传入的流并返回它的包装版本。
    ///
    /// 即便有一项或多项超时，继续轮询返回的流仍会继续轮询内层流（超时不会终止
    /// 内层流）。
    ///
    /// # 示例
    ///
    /// 设有一条流 `int_stream` 会产出 3 个数字（1, 2, 3）：
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, StreamExt};
    /// use std::time::Duration;
    /// # let int_stream = stream::iter(1..=3);
    ///
    /// let int_stream = int_stream.timeout(Duration::from_secs(1));
    /// tokio::pin!(int_stream);
    ///
    /// // 没有任何项超时时，会依次拿到 3 个元素：
    /// assert_eq!(int_stream.try_next().await, Ok(Some(1)));
    /// assert_eq!(int_stream.try_next().await, Ok(Some(2)));
    /// assert_eq!(int_stream.try_next().await, Ok(Some(3)));
    /// assert_eq!(int_stream.try_next().await, Ok(None));
    ///
    /// // 若第二项超时，会拿到一个错误，之后仍可继续轮询该流：
    /// # let mut int_stream = stream::iter(vec![Ok(1), Err(()), Ok(2), Ok(3)]);
    /// assert_eq!(int_stream.try_next().await, Ok(Some(1)));
    /// assert!(int_stream.try_next().await.is_err());
    /// assert_eq!(int_stream.try_next().await, Ok(Some(2)));
    /// assert_eq!(int_stream.try_next().await, Ok(Some(3)));
    /// assert_eq!(int_stream.try_next().await, Ok(None));
    ///
    /// // 如果希望在某项首次超时时就停止消费源流，可以配合 `take_while`：
    /// # let int_stream = stream::iter(vec![Ok(1), Err(()), Ok(2), Ok(3)]);
    /// let mut int_stream = int_stream.take_while(Result::is_ok);
    ///
    /// assert_eq!(int_stream.try_next().await, Ok(Some(1)));
    /// assert_eq!(int_stream.try_next().await, Ok(None));
    /// # }
    /// ```
    ///
    /// 一旦收到一个超时错误，在被包装的流产出下一个值之前不会再收到任何事件
    /// （即超时**不会重复**）。
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// # async fn main() {
    /// use tokio_stream::{StreamExt, wrappers::IntervalStream};
    /// use std::time::Duration;
    /// let interval_stream = IntervalStream::new(tokio::time::interval(Duration::from_millis(100)));
    /// let timeout_stream = interval_stream.timeout(Duration::from_millis(10));
    /// tokio::pin!(timeout_stream);
    ///
    /// // 源流的两个值之间只会收到一次超时。
    /// assert!(timeout_stream.try_next().await.is_ok());
    /// assert!(timeout_stream.try_next().await.is_err(), "expected one timeout");
    /// assert!(timeout_stream.try_next().await.is_ok(), "expected no more timeouts");
    /// # }
    /// ```
    #[cfg(feature = "time")]
    #[cfg_attr(docsrs, doc(cfg(feature = "time")))]
    fn timeout(self, duration: Duration) -> Timeout<Self>
    where
        Self: Sized,
    {
        Timeout::new(self, duration)
    }

    /// 为传入的流施加**逐项超时**。
    ///
    /// `timeout_repeating()` 接受一个 [`Interval`]，由它控制流的每个元素在超时
    /// 之前可用多长时间来产生。
    ///
    /// 若被包装的流在截止时刻之前产出了值，则返回该值；否则返回一个错误。调用
    /// 方可以选择继续消费该流，并在下一个源值就绪时拿到它。与 `timeout()` 不同
    /// 的是：若在截止时刻前始终没有值可用，本方法会按给定的 interval **反复**
    /// 返回错误。若希望超时**不重复**，请参见 [`timeout`](StreamExt::timeout)。
    ///
    /// # 注意
    ///
    /// 本函数会消耗传入的流并返回它的包装版本。
    ///
    /// 即便有一项或多项超时，继续轮询返回的流仍会继续轮询内层流（超时不会终止
    /// 内层流）。
    ///
    /// # 示例
    ///
    /// 设有一条流 `int_stream` 会产出 3 个数字（1, 2, 3）：
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_stream::{self as stream, StreamExt};
    /// use std::time::Duration;
    /// # let int_stream = stream::iter(1..=3);
    ///
    /// let int_stream = int_stream.timeout_repeating(tokio::time::interval(Duration::from_secs(1)));
    /// tokio::pin!(int_stream);
    ///
    /// // 没有任何项超时时，会依次拿到 3 个元素：
    /// assert_eq!(int_stream.try_next().await, Ok(Some(1)));
    /// assert_eq!(int_stream.try_next().await, Ok(Some(2)));
    /// assert_eq!(int_stream.try_next().await, Ok(Some(3)));
    /// assert_eq!(int_stream.try_next().await, Ok(None));
    ///
    /// // 若第二项超时，会拿到一个错误，之后仍可继续轮询该流：
    /// # let mut int_stream = stream::iter(vec![Ok(1), Err(()), Ok(2), Ok(3)]);
    /// assert_eq!(int_stream.try_next().await, Ok(Some(1)));
    /// assert!(int_stream.try_next().await.is_err());
    /// assert_eq!(int_stream.try_next().await, Ok(Some(2)));
    /// assert_eq!(int_stream.try_next().await, Ok(Some(3)));
    /// assert_eq!(int_stream.try_next().await, Ok(None));
    ///
    /// // 如果希望在某项首次超时时就停止消费源流，可以配合 `take_while`：
    /// # let int_stream = stream::iter(vec![Ok(1), Err(()), Ok(2), Ok(3)]);
    /// let mut int_stream = int_stream.take_while(Result::is_ok);
    ///
    /// assert_eq!(int_stream.try_next().await, Ok(Some(1)));
    /// assert_eq!(int_stream.try_next().await, Ok(None));
    /// # }
    /// ```
    ///
    /// 在被包装的流产出值之前，超时错误会按给定 interval **持续不断**地产生。
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// # async fn main() {
    /// use tokio_stream::{StreamExt, wrappers::IntervalStream};
    /// use std::time::Duration;
    /// let interval_stream = IntervalStream::new(tokio::time::interval(Duration::from_millis(23)));
    /// let timeout_stream = interval_stream.timeout_repeating(tokio::time::interval(Duration::from_millis(9)));
    /// tokio::pin!(timeout_stream);
    ///
    /// // 源流的两个值之间会收到多次超时。
    /// assert!(timeout_stream.try_next().await.is_ok());
    /// assert!(timeout_stream.try_next().await.is_err(), "expected one timeout");
    /// assert!(timeout_stream.try_next().await.is_err(), "expected a second timeout");
    /// // 最终会再次从源流收到一个值……
    /// assert!(timeout_stream.try_next().await.is_ok(), "expected non-timeout");
    /// # }
    /// ```
    #[cfg(feature = "time")]
    #[cfg_attr(docsrs, doc(cfg(feature = "time")))]
    fn timeout_repeating(self, interval: Interval) -> TimeoutRepeating<Self>
    where
        Self: Sized,
    {
        TimeoutRepeating::new(self, interval)
    }

    /// 通过在相邻项之间强制插入延迟来**减缓**一条流的产出速率。
    ///
    /// 该工具底层依赖的定时器粒度为 1 毫秒。
    ///
    /// # 示例
    ///
    /// 创建一条节流（throttle）后的流。
    /// ```rust,no_run
    /// use std::time::Duration;
    /// use tokio_stream::StreamExt;
    ///
    /// # async fn dox() {
    /// let item_stream = futures::stream::repeat("one").throttle(Duration::from_secs(2));
    /// tokio::pin!(item_stream);
    ///
    /// loop {
    ///     // 该字符串最多每 2 秒产生一次
    ///     println!("{:?}", item_stream.next().await);
    /// }
    /// # }
    /// ```
    #[cfg(feature = "time")]
    #[cfg_attr(docsrs, doc(cfg(feature = "time")))]
    fn throttle(self, duration: Duration) -> Throttle<Self>
    where
        Self: Sized,
    {
        throttle(duration, self)
    }

    /// 按给定的最大时长与最大批大小，把流中的项分批（batch）输出。
    ///
    /// 在以下任一情形发生时，本流会产出下一批项：
    ///  1. 自上一批以来，内层流已产出至少 `max_size` 个项；
    ///  2. 自本批第一个项到达起，经过的时间超过了给定的 `duration`；
    ///  3. 内层流到达末尾（流结束）。
    ///
    /// 返回的 `Vec` 既不会为空，也不会超过最大批大小。如果上游没有收到任何项，
    /// 则不会产出空批。
    ///
    /// # Panics
    ///
    /// 当 `max_size` 为 0 时，本函数会 panic。
    ///
    /// # 示例
    ///
    /// ```rust
    /// use std::time::Duration;
    /// use tokio::time;
    /// use tokio_stream::{self as stream, StreamExt};
    /// use futures::FutureExt;
    ///
    /// #[tokio::main]
    /// # async fn _unused() {}
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// async fn main() {
    ///     let iter = vec![1, 2, 3, 4].into_iter();
    ///     let stream0 = stream::iter(iter);
    ///
    ///     let iter = vec![5].into_iter();
    ///     let stream1 = stream::iter(iter)
    ///          .then(move |n| time::sleep(Duration::from_secs(5)).map(move |_| n));
    ///
    ///     let chunk_stream = stream0
    ///         .chain(stream1)
    ///         .chunks_timeout(3, Duration::from_secs(2));
    ///     tokio::pin!(chunk_stream);
    ///
    ///     // 凑满了一整批
    ///     assert_eq!(chunk_stream.next().await, Some(vec![1,2,3]));
    ///     // 在凑满 max_size 之前就先到达了截止时间
    ///     assert_eq!(chunk_stream.next().await, Some(vec![4]));
    ///     // 流中的最后一个元素
    ///     assert_eq!(chunk_stream.next().await, Some(vec![5]));
    /// }
    /// ```
    #[cfg(feature = "time")]
    #[cfg_attr(docsrs, doc(cfg(feature = "time")))]
    #[track_caller]
    fn chunks_timeout(self, max_size: usize, duration: Duration) -> ChunksTimeout<Self>
    where
        Self: Sized,
    {
        assert!(max_size > 0, "`max_size` must be non-zero.");
        ChunksTimeout::new(self, max_size, duration)
    }

    /// 把流转换成一条**可窥视（peekable）**的流：可以在不消费下一个元素的前提下
    /// 先“看一眼”它。
    /// ```rust
    /// use tokio_stream::{self as stream, StreamExt};
    ///
    /// #[tokio::main]
    /// # async fn _unused() {}
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// async fn main() {
    ///     let iter = vec![1, 2, 3, 4].into_iter();
    ///     let mut stream = stream::iter(iter).peekable();
    ///
    ///     assert_eq!(*stream.peek().await.unwrap(), 1);
    ///     assert_eq!(*stream.peek().await.unwrap(), 1);
    ///     assert_eq!(stream.next().await.unwrap(), 1);
    ///     assert_eq!(*stream.peek().await.unwrap(), 2);
    /// }
    /// ```
    fn peekable(self) -> Peekable<Self>
    where
        Self: Sized,
    {
        Peekable::new(self)
    }
}

// 为所有实现了 `Stream` 的类型自动实现 `StreamExt`（blanket impl）：因此任意流
// 都能直接使用上面的全部组合器方法。`?Sized` 允许对 `dyn Stream` 这类非定长
// 类型也生效。
impl<St: ?Sized> StreamExt for St where St: Stream {}

/// 合并两条流的大小提示（size hint）。
///
/// 下界相加（用饱和加法防溢出）；上界仅在两侧都已知时相加（用 checked 加法，
/// 溢出则视为未知），任一侧未知则结果上界为 `None`。
fn merge_size_hints(
    (left_low, left_high): (usize, Option<usize>),
    (right_low, right_high): (usize, Option<usize>),
) -> (usize, Option<usize>) {
    let low = left_low.saturating_add(right_low);
    let high = match (left_high, right_high) {
        (Some(h1), Some(h2)) => h1.checked_add(h2),
        _ => None,
    };
    (low, high)
}
