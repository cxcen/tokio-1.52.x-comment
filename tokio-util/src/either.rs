//! 定义 [`Either`] 类型的模块。
//!
//! 在 Rust 中，`if`/`else` 或 `match` 的各分支必须产出**同一个具体类型**。
//! 但每个 `async fn`、每个闭包、每个组合子链都会被编译器赋予一个**匿名且互不相同**
//! 的具体类型，即便它们的 `Output` 完全一致。因此无法直接把两个不同的 future/stream/sink
//! 写进同一条 `if`/`else` 表达式里。`Either<L, R>` 通过把两种可能的具体类型收拢进一个
//! 枚举，提供了一个统一的「外壳」类型来绕开这一限制（不需要 `Box<dyn ...>` 的堆分配与
//! 动态分发）。
use std::{
    future::Future,
    io::SeekFrom,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncBufRead, AsyncRead, AsyncSeek, AsyncWrite, ReadBuf, Result};

/// 把两个**具体类型不同、但关联类型相同**的 future、stream 或 sink 合并为单一类型。
///
/// 该类型为两个变体统一实现了常用的异步 trait：标准库的 [`Future`]，以及 Tokio 的
/// [`AsyncRead`]/[`AsyncBufRead`]/[`AsyncWrite`]/[`AsyncSeek`]，还有
/// `futures_core::Stream` 与 `futures_sink::Sink`。每次方法调用都会在运行时按当前持有的
/// 变体（`Left`/`Right`）转发给内部对象，因此对外表现得像一个普通的异步类型。
///
/// 相较 `Box<dyn Future>` 这类装箱方案，`Either` 不需要堆分配、也不引入 vtable 动态分发，
/// 两个分支的类型在编译期就已确定，代价是枚举体积取两个变体中较大者。
///
/// [`Future`]: std::future::Future
/// [`AsyncRead`]: tokio::io::AsyncRead
/// [`AsyncBufRead`]: tokio::io::AsyncBufRead
/// [`AsyncWrite`]: tokio::io::AsyncWrite
/// [`AsyncSeek`]: tokio::io::AsyncSeek
///
/// # Example
///
/// The following code will not work:
///
/// ```compile_fail
/// # fn some_condition() -> bool { true }
/// # async fn some_async_function() -> u32 { 10 }
/// # async fn other_async_function() -> u32 { 20 }
/// #[tokio::main]
/// async fn main() {
///     let result = if some_condition() {
///         some_async_function()
///     } else {
///         other_async_function() // <- Will print: "`if` and `else` have incompatible types"
///     };
///
///     println!("Result is {}", result.await);
/// }
/// ```
///
// 上面这段无法编译，是因为：尽管两个 future 的输出类型相同，但它们的**具体 future
// 类型**不同，而编译器必须为 `result` 变量选定唯一一个类型。
///
/// 当输出类型相同时，可以把每个 future 包进 `Either`，从而规避该问题：
///
/// ```
/// use tokio_util::either::Either;
/// # fn some_condition() -> bool { true }
/// # async fn some_async_function() -> u32 { 10 }
/// # async fn other_async_function() -> u32 { 20 }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let result = if some_condition() {
///     Either::Left(some_async_function())
/// } else {
///     Either::Right(other_async_function())
/// };
///
/// let value = result.await;
/// println!("Result is {}", value);
/// # assert_eq!(value, 10);
/// # }
/// ```
#[allow(missing_docs)] // 此处给各变体单独写文档意义不大。
#[derive(Debug, Clone)]
pub enum Either<L, R> {
    Left(L),
    Right(R),
}

/// 一个小工具宏，用于削减各 trait 方法实现中的样板代码。
///
/// 它接受一次方法调用作为参数（例如 `self.poll(cx)`），并将其转发给 `self` 当前持有的
/// 那个枚举变体。
///
/// 安全性：
///
/// 这些异步 trait 的方法都以 `Pin<&mut Self>` 为接收者。为了把内部字段也当作 pinned
/// 来转发，需要：
/// 1. `get_unchecked_mut()` 拿到 `&mut Self`——前提是我们绝不会把内部数据移出原位；
/// 2. `Pin::new_unchecked(...)` 重新为内部对象建立 pin 不变量——前提是只要 `Either`
///    保持 pinned，内部的 `l`/`r` 同样保持 pinned（这里成立，因为我们只是借用，从不移动）。
///
/// 因此 `Either` 在结构上对其内部对象是 pin-projection，且不会破坏 pin 契约。
macro_rules! delegate_call {
    ($self:ident.$method:ident($($args:ident),+)) => {
        unsafe {
            match $self.get_unchecked_mut() {
                Self::Left(l) => Pin::new_unchecked(l).$method($($args),+),
                Self::Right(r) => Pin::new_unchecked(r).$method($($args),+),
            }
        }
    }
}

impl<L, R, O> Future for Either<L, R>
where
    L: Future<Output = O>,
    R: Future<Output = O>,
{
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        delegate_call!(self.poll(cx))
    }
}

impl<L, R> AsyncRead for Either<L, R>
where
    L: AsyncRead,
    R: AsyncRead,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<Result<()>> {
        delegate_call!(self.poll_read(cx, buf))
    }
}

impl<L, R> AsyncBufRead for Either<L, R>
where
    L: AsyncBufRead,
    R: AsyncBufRead,
{
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<&[u8]>> {
        delegate_call!(self.poll_fill_buf(cx))
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        delegate_call!(self.consume(amt));
    }
}

impl<L, R> AsyncSeek for Either<L, R>
where
    L: AsyncSeek,
    R: AsyncSeek,
{
    fn start_seek(self: Pin<&mut Self>, position: SeekFrom) -> Result<()> {
        delegate_call!(self.start_seek(position))
    }

    fn poll_complete(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<u64>> {
        delegate_call!(self.poll_complete(cx))
    }
}

impl<L, R> AsyncWrite for Either<L, R>
where
    L: AsyncWrite,
    R: AsyncWrite,
{
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<Result<usize>> {
        delegate_call!(self.poll_write(cx, buf))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<tokio::io::Result<()>> {
        delegate_call!(self.poll_flush(cx))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<tokio::io::Result<()>> {
        delegate_call!(self.poll_shutdown(cx))
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::result::Result<usize, std::io::Error>> {
        delegate_call!(self.poll_write_vectored(cx, bufs))
    }

    // `is_write_vectored` 不接受 `Pin`，因此不能复用 `delegate_call!`，需要直接按变体分发。
    // 该提示必须如实反映**当前**内部对象的能力：若内部不支持向量化写，谎报为 `true`
    // 会让上层走 `poll_write_vectored` 路径却得不到收益甚至触发错误处理。
    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Left(l) => l.is_write_vectored(),
            Self::Right(r) => r.is_write_vectored(),
        }
    }
}

// Stream 的两个变体必须产出同一 `Item` 类型（`R::Item = L::Item`），否则 `poll_next`
// 无法给出统一的返回类型。`Item` 统一取 `L::Item`。
impl<L, R> futures_core::stream::Stream for Either<L, R>
where
    L: futures_core::stream::Stream,
    R: futures_core::stream::Stream<Item = L::Item>,
{
    type Item = L::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        delegate_call!(self.poll_next(cx))
    }
}

impl<L, R, Item, Error> futures_sink::Sink<Item> for Either<L, R>
where
    L: futures_sink::Sink<Item, Error = Error>,
    R: futures_sink::Sink<Item, Error = Error>,
{
    type Error = Error;

    fn poll_ready(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        delegate_call!(self.poll_ready(cx))
    }

    fn start_send(self: Pin<&mut Self>, item: Item) -> std::result::Result<(), Self::Error> {
        delegate_call!(self.start_send(item))
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        delegate_call!(self.poll_flush(cx))
    }

    fn poll_close(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        delegate_call!(self.poll_close(cx))
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use tokio::io::{repeat, AsyncReadExt, Repeat};
    use tokio_stream::{once, Once, StreamExt};

    #[tokio::test]
    async fn either_is_stream() {
        let mut either: Either<Once<u32>, Once<u32>> = Either::Left(once(1));

        assert_eq!(Some(1u32), either.next().await);
    }

    #[tokio::test]
    async fn either_is_async_read() {
        let mut buffer = [0; 3];
        let mut either: Either<Repeat, Repeat> = Either::Right(repeat(0b101));

        either.read_exact(&mut buffer).await.unwrap();
        assert_eq!(buffer, [0b101, 0b101, 0b101]);
    }
}
