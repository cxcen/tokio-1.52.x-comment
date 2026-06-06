/// 将值固定在栈上。
///
/// 调用 `async fn` 会返回匿名 [`Future`] 值，这类值通常是 `!Unpin`。
/// 它们在被轮询前必须先被 pin 住。直接调用 `.await` 会处理 pinning，
/// 但也会消费该 future；如果需要在 `&mut _` 引用上调用 `.await`，
/// 调用者就必须先负责 pin 住这个 future。
///
/// Pinning 可以通过 [`Box::pin`] 分配到堆上完成，也可以使用 `pin!` 宏在栈上完成。
///
/// 下面的代码会 **编译失败**：
///
/// ```compile_fail
/// async fn my_async_fn() {
///     // 这里是异步逻辑。
/// }
///
/// #[tokio::main]
/// async fn main() {
///     let mut future = my_async_fn();
///     (&mut future).await;
/// }
/// ```
///
/// 要让它正常工作，需要先进行 pinning：
///
/// ```
/// use tokio::pin;
///
/// async fn my_async_fn() {
///     // 这里是异步逻辑。
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let future = my_async_fn();
/// pin!(future);
///
/// (&mut future).await;
/// # }
/// ```
///
/// 使用 `select!`，以及使用要求 `T: Stream + Unpin` 的 stream 操作符时，
/// pinning 会很有用。
///
/// [`Future`]: trait@std::future::Future
/// [`Box::pin`]: std::boxed::Box::pin
///
/// # 用法
///
/// `pin!` 宏接受 **标识符** 作为参数。它 **不能** 直接作用于表达式。
///
/// 下面的代码把表达式传给了 `pin!`，因此无法编译。
///
/// ```compile_fail
/// async fn my_async_fn() {
///     // 这里是异步逻辑。
/// }
///
/// #[tokio::main]
/// async fn main() {
///     let mut future = pin!(my_async_fn());
///     (&mut future).await;
/// }
/// ```
///
/// # 示例
///
/// 与 `select!` 配合使用：
///
/// ```
/// use tokio::{pin, select};
/// use tokio_stream::{self as stream, StreamExt};
///
/// async fn my_async_fn() {
///     // 这里是异步逻辑。
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let mut stream = stream::iter(vec![1, 2, 3, 4]);
///
/// let future = my_async_fn();
/// pin!(future);
///
/// loop {
///     select! {
///         _ = &mut future => {
///             // `future` 完成后停止循环，避免继续轮询它。
///             break;
///         }
///         Some(val) = stream.next() => {
///             println!("got value = {}", val);
///         }
///     }
/// }
/// # }
/// ```
///
/// 由于“先赋值给变量，再 pin 住变量”很常见，该宏还提供了一个变体，
/// 可以一次性完成这两步。
///
/// ```
/// use tokio::{pin, select};
///
/// async fn my_async_fn() {
///     // 这里是异步逻辑。
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// pin! {
///     let future1 = my_async_fn();
///     let future2 = my_async_fn();
/// }
///
/// select! {
///     _ = &mut future1 => {}
///     _ = &mut future2 => {}
/// }
/// # }
/// ```
#[macro_export]
macro_rules! pin {
    ($($x:ident),*) => { $(
        // 移动该值，确保当前绑定拥有它。
        let mut $x = $x;
        // 遮蔽原始绑定，避免之后再直接访问未 pin 的值。
        #[allow(unused_mut)]
        let mut $x = unsafe {
            $crate::macros::support::Pin::new_unchecked(&mut $x)
        };
    )* };
    ($(
            let $x:ident = $init:expr;
    )*) => {
        $(
            let $x = $init;
            $crate::pin!($x);
        )*
    };
}
