#![cfg_attr(not(feature = "sync"), allow(dead_code, unreachable_pub))]

//! 一次性通道用于在异步任务之间发送单个消息。[`channel`] 函数会创建组成通道的
//! [`Sender`] 和 [`Receiver`] 句柄对。
//!
//! `Sender` 句柄由生产者使用，用于发送值；`Receiver` 句柄由消费者使用，用于接收值。
//!
//! 两个句柄可以分别在不同任务中使用。
//!
//! 因为 `send` 方法不是异步方法，它可以在任意位置使用，包括跨两个 runtime 发送，
//! 以及从非异步代码中发送。
//!
//! 如果 [`Receiver`] 在接收一个已经发送的消息前关闭，该消息会留在通道中，
//! 直到 receiver 被丢弃；届时消息会立即被丢弃。
//!
//! # 示例
//!
//! ```
//! use tokio::sync::oneshot;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let (tx, rx) = oneshot::channel();
//!
//! tokio::spawn(async move {
//!     if let Err(_) = tx.send(3) {
//!         println!("the receiver dropped");
//!     }
//! });
//!
//! match rx.await {
//!     Ok(v) => println!("got = {:?}", v),
//!     Err(_) => println!("the sender dropped"),
//! }
//! # }
//! ```
//!
//! 如果发送端未发送消息就被丢弃，接收端会以 [`error::RecvError`] 失败：
//!
//! ```
//! use tokio::sync::oneshot;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let (tx, rx) = oneshot::channel::<u32>();
//!
//! tokio::spawn(async move {
//!     drop(tx);
//! });
//!
//! match rx.await {
//!     Ok(_) => panic!("This doesn't happen"),
//!     Err(_) => println!("the sender dropped"),
//! }
//! # }
//! ```
//!
//! 如需在 `tokio::select!` 循环中使用 `oneshot` 通道，请在通道前加上 `&mut`。
//!
//! ```
//! use tokio::sync::oneshot;
//! use tokio::time::{interval, sleep, Duration};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn _doc() {}
//! # #[tokio::main(flavor = "current_thread", start_paused = true)]
//! # async fn main() {
//! let (send, mut recv) = oneshot::channel();
//! let mut interval = interval(Duration::from_millis(100));
//!
//! # let handle =
//! tokio::spawn(async move {
//!     sleep(Duration::from_secs(1)).await;
//!     send.send("shut down").unwrap();
//! });
//!
//! loop {
//!     tokio::select! {
//!         _ = interval.tick() => println!("Another 100ms"),
//!         msg = &mut recv => {
//!             println!("Got message: {}", msg.unwrap());
//!             break;
//!         }
//!     }
//! }
//! # handle.await.unwrap();
//! # }
//! ```
//!
//! 如需在析构逻辑中使用 `Sender`，请把它放入 [`Option`] 并调用 [`Option::take`]。
//!
//! ```
//! use tokio::sync::oneshot;
//!
//! struct SendOnDrop {
//!     sender: Option<oneshot::Sender<&'static str>>,
//! }
//! impl Drop for SendOnDrop {
//!     fn drop(&mut self) {
//!         if let Some(sender) = self.sender.take() {
//!             // 使用 `let _ =` 忽略发送错误。
//!             let _ = sender.send("I got dropped!");
//!         }
//!     }
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn _doc() {}
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let (send, recv) = oneshot::channel();
//!
//! let send_on_drop = SendOnDrop { sender: Some(send) };
//! drop(send_on_drop);
//!
//! assert_eq!(recv.await, Ok("I got dropped!"));
//! # }
//! ```

use crate::loom::cell::UnsafeCell;
use crate::loom::sync::atomic::AtomicUsize;
use crate::loom::sync::Arc;
#[cfg(all(tokio_unstable, feature = "tracing"))]
use crate::util::trace;

use std::fmt;
use std::future::Future;
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::sync::atomic::Ordering::{self, AcqRel, Acquire};
use std::task::Poll::{Pending, Ready};
use std::task::{ready, Context, Poll, Waker};

/// 向关联的 [`Receiver`] 发送一个值。
///
/// [`channel`](fn@channel) 函数会创建一对 [`Sender`] 和 [`Receiver`]。
///
/// # 示例
///
/// ```
/// use tokio::sync::oneshot;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (tx, rx) = oneshot::channel();
///
/// tokio::spawn(async move {
///     if let Err(_) = tx.send(3) {
///         println!("the receiver dropped");
///     }
/// });
///
/// match rx.await {
///     Ok(v) => println!("got = {:?}", v),
///     Err(_) => println!("the sender dropped"),
/// }
/// # }
/// ```
///
/// 如果发送端未发送消息就被丢弃，接收端会以 [`error::RecvError`] 失败：
///
/// ```
/// use tokio::sync::oneshot;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (tx, rx) = oneshot::channel::<u32>();
///
/// tokio::spawn(async move {
///     drop(tx);
/// });
///
/// match rx.await {
///     Ok(_) => panic!("This doesn't happen"),
///     Err(_) => println!("the sender dropped"),
/// }
/// # }
/// ```
///
/// 如需在析构逻辑中使用 `Sender`，请把它放入 [`Option`] 并调用 [`Option::take`]。
///
/// ```
/// use tokio::sync::oneshot;
///
/// struct SendOnDrop {
///     sender: Option<oneshot::Sender<&'static str>>,
/// }
/// impl Drop for SendOnDrop {
///     fn drop(&mut self) {
///         if let Some(sender) = self.sender.take() {
///             // 使用 `let _ =` 忽略发送错误。
///             let _ = sender.send("I got dropped!");
///         }
///     }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn _doc() {}
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (send, recv) = oneshot::channel();
///
/// let send_on_drop = SendOnDrop { sender: Some(send) };
/// drop(send_on_drop);
///
/// assert_eq!(recv.await, Ok("I got dropped!"));
/// # }
/// ```
///
/// [`Option`]: std::option::Option
/// [`Option::take`]: std::option::Option::take
#[derive(Debug)]
pub struct Sender<T> {
    inner: Option<Arc<Inner<T>>>,
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    resource_span: tracing::Span,
}

/// 从关联的 [`Sender`] 接收一个值。
///
/// [`channel`](fn@channel) 函数会创建一对 [`Sender`] 和 [`Receiver`]。
///
/// 该通道没有 `recv` 方法，因为 receiver 本身实现了 [`Future`] trait。
/// 如需接收 `Result<T, `[`error::RecvError`]`>`，请直接 `.await` 这个 `Receiver` 对象。
///
/// 即使消息已经发送，[`Future`] trait 的 `poll` 方法也允许伪造地返回 `Poll::Pending`。
/// 如果发生这种伪失败，调用者会在伪失败状态解决后被唤醒，从而再次尝试接收消息。
/// 注意，收到这种唤醒不保证下一次调用一定成功；它仍可能遇到另一次伪失败。
/// 伪失败不表示消息丢失，只表示接收被延后。
///
/// [`Future`]: trait@std::future::Future
///
/// # 取消安全
///
/// `Receiver` 是取消安全的。如果把它作为 [`tokio::select!`](crate::select) 的分支使用，
/// 而其他分支先完成，则可以保证该通道上没有消息被接收。
///
/// # 示例
///
/// ```
/// use tokio::sync::oneshot;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (tx, rx) = oneshot::channel();
///
/// tokio::spawn(async move {
///     if let Err(_) = tx.send(3) {
///         println!("the receiver dropped");
///     }
/// });
///
/// match rx.await {
///     Ok(v) => println!("got = {:?}", v),
///     Err(_) => println!("the sender dropped"),
/// }
/// # }
/// ```
///
/// 如果发送端未发送消息就被丢弃，接收端会以 [`error::RecvError`] 失败：
///
/// ```
/// use tokio::sync::oneshot;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (tx, rx) = oneshot::channel::<u32>();
///
/// tokio::spawn(async move {
///     drop(tx);
/// });
///
/// match rx.await {
///     Ok(_) => panic!("This doesn't happen"),
///     Err(_) => println!("the sender dropped"),
/// }
/// # }
/// ```
///
/// 如需在 `tokio::select!` 循环中使用 `Receiver`，请在通道前加上 `&mut`。
///
/// ```
/// use tokio::sync::oneshot;
/// use tokio::time::{interval, sleep, Duration};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn _doc() {}
/// # #[tokio::main(flavor = "current_thread", start_paused = true)]
/// # async fn main() {
/// let (send, mut recv) = oneshot::channel();
/// let mut interval = interval(Duration::from_millis(100));
///
/// # let handle =
/// tokio::spawn(async move {
///     sleep(Duration::from_secs(1)).await;
///     send.send("shut down").unwrap();
/// });
///
/// loop {
///     tokio::select! {
///         _ = interval.tick() => println!("Another 100ms"),
///         msg = &mut recv => {
///             println!("Got message: {}", msg.unwrap());
///             break;
///         }
///     }
/// }
/// # handle.await.unwrap();
/// # }
/// ```
#[derive(Debug)]
pub struct Receiver<T> {
    inner: Option<Arc<Inner<T>>>,
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    resource_span: tracing::Span,
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    async_op_span: tracing::Span,
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    async_op_poll_span: tracing::Span,
}

pub mod error {
    //! `oneshot` 错误类型。

    use std::fmt;

    /// `Receiver` 的 `Future` 实现返回的错误。
    ///
    /// 当发送端未发送消息就被丢弃时，接收端会返回此错误。
    #[derive(Debug, Eq, PartialEq, Clone)]
    pub struct RecvError(pub(super) ());

    /// `Receiver` 上的 `try_recv` 函数返回的错误。
    #[derive(Debug, Eq, PartialEq, Clone)]
    pub enum TryRecvError {
        /// 通道的发送半边尚未发送值。
        Empty,

        /// 通道的发送半边未发送值就被丢弃。
        Closed,
    }

    // ===== RecvError 实现 =====

    impl fmt::Display for RecvError {
        fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(fmt, "channel closed")
        }
    }

    impl std::error::Error for RecvError {}

    // ===== TryRecvError 实现 =====

    impl fmt::Display for TryRecvError {
        fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                TryRecvError::Empty => write!(fmt, "channel empty"),
                TryRecvError::Closed => write!(fmt, "channel closed"),
            }
        }
    }

    impl std::error::Error for TryRecvError {}
}

use self::error::*;

struct Inner<T> {
    /// 管理内部单元的状态位。
    state: AtomicUsize,

    /// 存储待传递的值。
    ///
    /// 该字段由 `Sender` 写入、由 `Receiver` 读取；是否允许访问由 `state` 中的状态位控制。
    value: UnsafeCell<Option<T>>,

    /// 接收端未消费值就丢弃时需要通知的发送任务。
    ///
    /// ## Safety
    ///
    /// 如果 `state` 字段中的 `TX_TASK_SET` 位已设置，则该字段已经初始化。
    /// 如果该位未设置，则该字段可能尚未初始化。
    tx_task: Task,

    /// 值发送完成时需要通知的接收任务。
    ///
    /// ## Safety
    ///
    /// 如果 `state` 字段中的 `RX_TASK_SET` 位已设置，则该字段已经初始化。
    /// 如果该位未设置，则该字段可能尚未初始化。
    rx_task: Task,
}

struct Task(UnsafeCell<MaybeUninit<Waker>>);

impl Task {
    /// # Safety
    ///
    /// 调用方必须完成必要同步，确保调用期间 [`Self::0`] 中包含有效的 [`Waker`]。
    unsafe fn will_wake(&self, cx: &mut Context<'_>) -> bool {
        unsafe { self.with_task(|w| w.will_wake(cx.waker())) }
    }

    /// # Safety
    ///
    /// 调用方必须完成必要同步，确保调用期间 [`Self::0`] 中包含有效的 [`Waker`]。
    unsafe fn with_task<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&Waker) -> R,
    {
        self.0.with(|ptr| {
            let waker: *const Waker = unsafe { (*ptr).as_ptr() };
            f(unsafe { &*waker })
        })
    }

    /// # Safety
    ///
    /// 调用方必须完成必要同步，确保调用期间 [`Self::0`] 中包含有效的 [`Waker`]。
    unsafe fn drop_task(&self) {
        self.0.with_mut(|ptr| {
            let ptr: *mut Waker = unsafe { (*ptr).as_mut_ptr() };
            unsafe {
                ptr.drop_in_place();
            }
        });
    }

    /// # Safety
    ///
    /// 调用方必须完成必要同步，确保调用期间 [`Self::0`] 中包含有效的 [`Waker`]。
    unsafe fn set_task(&self, cx: &mut Context<'_>) {
        self.0.with_mut(|ptr| {
            let ptr: *mut Waker = unsafe { (*ptr).as_mut_ptr() };
            unsafe {
                ptr.write(cx.waker().clone());
            }
        });
    }
}

#[derive(Clone, Copy)]
struct State(usize);

/// 创建一个新的 one-shot 通道，用于在异步任务之间发送单个值。
///
/// 该函数会返回独立的发送和接收句柄。`Sender` 句柄由生产者使用，用于发送值；
/// `Receiver` 句柄由消费者使用，用于接收值。
///
/// 两个句柄可以分别在不同任务中使用。
///
/// # 示例
///
/// ```
/// use tokio::sync::oneshot;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (tx, rx) = oneshot::channel();
///
/// tokio::spawn(async move {
///     if let Err(_) = tx.send(3) {
///         println!("the receiver dropped");
///     }
/// });
///
/// match rx.await {
///     Ok(v) => println!("got = {:?}", v),
///     Err(_) => println!("the sender dropped"),
/// }
/// # }
/// ```
#[track_caller]
pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    let resource_span = {
        let location = std::panic::Location::caller();

        let resource_span = tracing::trace_span!(
            parent: None,
            "runtime.resource",
            concrete_type = "Sender|Receiver",
            kind = "Sync",
            loc.file = location.file(),
            loc.line = location.line(),
            loc.col = location.column(),
        );

        resource_span.in_scope(|| {
            tracing::trace!(
            target: "runtime::resource::state_update",
            tx_dropped = false,
            tx_dropped.op = "override",
            )
        });

        resource_span.in_scope(|| {
            tracing::trace!(
            target: "runtime::resource::state_update",
            rx_dropped = false,
            rx_dropped.op = "override",
            )
        });

        resource_span.in_scope(|| {
            tracing::trace!(
            target: "runtime::resource::state_update",
            value_sent = false,
            value_sent.op = "override",
            )
        });

        resource_span.in_scope(|| {
            tracing::trace!(
            target: "runtime::resource::state_update",
            value_received = false,
            value_received.op = "override",
            )
        });

        resource_span
    };

    let inner = Arc::new(Inner {
        state: AtomicUsize::new(State::new().as_usize()),
        value: UnsafeCell::new(None),
        tx_task: Task(UnsafeCell::new(MaybeUninit::uninit())),
        rx_task: Task(UnsafeCell::new(MaybeUninit::uninit())),
    });

    let tx = Sender {
        inner: Some(inner.clone()),
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        resource_span: resource_span.clone(),
    };

    #[cfg(all(tokio_unstable, feature = "tracing"))]
    let async_op_span = resource_span
        .in_scope(|| tracing::trace_span!("runtime.resource.async_op", source = "Receiver::await"));

    #[cfg(all(tokio_unstable, feature = "tracing"))]
    let async_op_poll_span =
        async_op_span.in_scope(|| tracing::trace_span!("runtime.resource.async_op.poll"));

    let rx = Receiver {
        inner: Some(inner),
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        resource_span,
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        async_op_span,
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        async_op_poll_span,
    };

    (tx, rx)
}

impl<T> Sender<T> {
    /// 尝试在此通道上发送一个值；如果无法发送，则把值原样返回。
    ///
    /// 该方法会消耗 `self`，因为一个 `oneshot` 通道最多只能发送一个值。
    /// 它不是 async 方法，因为向 `oneshot` 通道发送消息不需要任何形式的等待。
    /// 因此，`send` 方法可以同时在同步代码和异步代码中使用。
    ///
    /// 发送成功只表示调用时确认通道另一端尚未断开；发送失败表示对应的接收端已经释放。
    /// 注意，返回 `Err` 表示数据一定不会被接收，但返回 `Ok` *不*表示数据一定会被接收。
    /// 对应的接收端可能在本函数返回 `Ok` 后立刻断开。
    ///
    /// # 示例
    ///
    /// 向另一个任务发送值：
    ///
    /// ```
    /// use tokio::sync::oneshot;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, rx) = oneshot::channel();
    ///
    /// tokio::spawn(async move {
    ///     if let Err(_) = tx.send(3) {
    ///         println!("the receiver dropped");
    ///     }
    /// });
    ///
    /// match rx.await {
    ///     Ok(v) => println!("got = {:?}", v),
    ///     Err(_) => println!("the sender dropped"),
    /// }
    /// # }
    /// ```
    pub fn send(mut self, t: T) -> Result<(), T> {
        let inner = self.inner.take().unwrap();

        inner.value.with_mut(|ptr| unsafe {
            // SAFETY: 只有通道被标记为“完成”（即 `VALUE_SENT` 状态位被设置）后，
            // 接收端才会访问 `UnsafeCell`。
            // 该位只会在本方法后续由发送端设置，并且调用本方法会消耗 `self`。
            // 因此，只要能够调用本方法，就说明 `VALUE_SENT` 位尚未设置，
            // 接收端当前不会访问 `UnsafeCell`。
            *ptr = Some(t);
        });

        if !inner.complete() {
            unsafe {
                // SAFETY: 只有通道被标记为“完成”后，接收端才会访问 `UnsafeCell`。
                // 调用 `complete()` 会在该位设置成功时返回 true，在未设置时返回 false。
                // 因此，如果 `complete()` 返回 false，我们就知道接收端不会访问该值，
                // 此处取回它是安全的。
                return Err(inner.consume_value().unwrap());
            }
        }

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        self.resource_span.in_scope(|| {
            tracing::trace!(
            target: "runtime::resource::state_update",
            value_sent = true,
            value_sent.op = "override",
            )
        });

        Ok(())
    }

    /// 等待关联的 [`Receiver`] 句柄关闭。
    ///
    /// 显式调用 [`close`] 或丢弃 [`Receiver`] 值，都会关闭 [`Receiver`]。
    ///
    /// 与 `select!` 配合使用时，该函数可在接收端不再关心结果时中止计算。
    ///
    /// # 返回值
    ///
    /// 返回一个必须 `.await` 的 `Future`。
    ///
    /// [`Receiver`]: Receiver
    /// [`close`]: Receiver::close
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```
    /// use tokio::sync::oneshot;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (mut tx, rx) = oneshot::channel::<()>();
    ///
    /// tokio::spawn(async move {
    ///     drop(rx);
    /// });
    ///
    /// tx.closed().await;
    /// println!("the receiver dropped");
    /// # }
    /// ```
    ///
    /// 与 `select!` 配合：
    ///
    /// ```
    /// use tokio::sync::oneshot;
    /// use tokio::time::{self, Duration};
    ///
    /// async fn compute() -> String {
    ///     // 返回 `String` 的复杂计算。
    /// # "hello".to_string()
    /// }
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (mut tx, rx) = oneshot::channel();
    ///
    /// tokio::spawn(async move {
    ///     tokio::select! {
    ///         _ = tx.closed() => {
    ///             // 接收端已丢弃，不需要继续工作。
    ///         }
    ///         value = compute() => {
    ///             // 如果通道关闭与 compute() 完成正好并发发生，发送可能失败，
    ///             // 因此这里直接忽略失败。
    ///             let _ = tx.send(value);
    ///         }
    ///     }
    /// });
    ///
    /// // 最多等待 10 秒。
    /// let _ = time::timeout(Duration::from_secs(10), rx).await;
    /// # }
    /// ```
    pub async fn closed(&mut self) {
        use std::future::poll_fn;

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let resource_span = self.resource_span.clone();
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let closed = trace::async_op(
            || poll_fn(|cx| self.poll_closed(cx)),
            resource_span,
            "Sender::closed",
            "poll_closed",
            false,
        );
        #[cfg(not(all(tokio_unstable, feature = "tracing")))]
        let closed = poll_fn(|cx| self.poll_closed(cx));

        closed.await;
    }

    /// 如果关联的 [`Receiver`] 句柄已经丢弃，则返回 `true`。
    ///
    /// 显式调用 [`close`] 或丢弃 [`Receiver`] 值，都会关闭 [`Receiver`]。
    ///
    /// 如果返回 `true`，后续调用 `send` 一定会返回错误。
    ///
    /// [`Receiver`]: Receiver
    /// [`close`]: Receiver::close
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::oneshot;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, rx) = oneshot::channel();
    ///
    /// assert!(!tx.is_closed());
    ///
    /// drop(rx);
    ///
    /// assert!(tx.is_closed());
    /// assert!(tx.send("never received").is_err());
    /// # }
    /// ```
    pub fn is_closed(&self) -> bool {
        let inner = self.inner.as_ref().unwrap();

        let state = State::load(&inner.state, Acquire);
        state.is_closed()
    }

    /// 检查 `oneshot` 通道是否已经关闭；如果尚未关闭，则把提供的 `Context` 中的
    /// `Waker` 注册为通道关闭时的通知目标。
    ///
    /// 显式调用 [`close`] 或丢弃 [`Receiver`] 值，都会关闭 [`Receiver`]。
    ///
    /// 注意，多次调用 poll 时，只有最近一次调用传入的 `Context` 中的 `Waker`
    /// 会被注册为唤醒目标。
    ///
    /// [`Receiver`]: struct@crate::sync::oneshot::Receiver
    /// [`close`]: fn@crate::sync::oneshot::Receiver::close
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    ///  * `Poll::Pending`：通道仍处于打开状态。
    ///  * `Poll::Ready(())`：通道已经关闭。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::oneshot;
    ///
    /// use std::future::poll_fn;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (mut tx, mut rx) = oneshot::channel::<()>();
    ///
    /// tokio::spawn(async move {
    ///     rx.close();
    /// });
    ///
    /// poll_fn(|cx| tx.poll_closed(cx)).await;
    ///
    /// println!("the receiver dropped");
    /// # }
    /// ```
    pub fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        ready!(crate::trace::trace_leaf(cx));

        // 跟踪协作式调度预算。
        let coop = ready!(crate::task::coop::poll_proceed(cx));

        let inner = self.inner.as_ref().unwrap();

        let mut state = State::load(&inner.state, Acquire);

        if state.is_closed() {
            coop.made_progress();
            return Ready(());
        }

        if state.is_tx_task_set() {
            let will_notify = unsafe { inner.tx_task.will_wake(cx) };

            if !will_notify {
                state = State::unset_tx_task(&inner.state);

                if state.is_closed() {
                    // 重新设置标志，确保 drop 路径会释放 waker。
                    State::set_tx_task(&inner.state);
                    coop.made_progress();
                    return Ready(());
                } else {
                    unsafe { inner.tx_task.drop_task() };
                }
            }
        }

        if !state.is_tx_task_set() {
            // 尝试注册当前任务。
            unsafe {
                inner.tx_task.set_task(cx);
            }

            // 发布任务已注册状态。
            state = State::set_tx_task(&inner.state);

            if state.is_closed() {
                coop.made_progress();
                return Ready(());
            }
        }

        Pending
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.as_ref() {
            inner.complete();
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            self.resource_span.in_scope(|| {
                tracing::trace!(
                target: "runtime::resource::state_update",
                tx_dropped = true,
                tx_dropped.op = "override",
                )
            });
        }
    }
}

impl<T> Receiver<T> {
    /// 阻止关联的 [`Sender`] 句柄继续发送值。
    ///
    /// 调用 `close` 之后发生的任何 `send` 操作都保证会失败。调用 `close` 后，
    /// 如果有值在 `close` 完成**之前**已经发送，则应调用 [`try_recv`] 接收该值。
    ///
    /// 该函数适合用于优雅关闭，确保不会有值被发送进通道后永远无人接收。
    ///
    /// 如果消息已经被接收，或通道已经关闭，则 `close` 不执行任何操作。
    ///
    /// [`Sender`]: Sender
    /// [`try_recv`]: Receiver::try_recv
    ///
    /// # 示例
    ///
    /// 阻止继续发送值：
    ///
    /// ```
    /// use tokio::sync::oneshot;
    /// use tokio::sync::oneshot::error::TryRecvError;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = oneshot::channel();
    ///
    /// assert!(!tx.is_closed());
    ///
    /// rx.close();
    ///
    /// assert!(tx.is_closed());
    /// assert!(tx.send("never received").is_err());
    ///
    /// match rx.try_recv() {
    ///     Err(TryRecvError::Closed) => {}
    ///     _ => unreachable!(),
    /// }
    /// # }
    /// ```
    ///
    /// 接收调用 `close` **之前**已经发送的值：
    ///
    /// ```
    /// use tokio::sync::oneshot;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = oneshot::channel();
    ///
    /// assert!(tx.send("will receive").is_ok());
    ///
    /// rx.close();
    ///
    /// let msg = rx.try_recv().unwrap();
    /// assert_eq!(msg, "will receive");
    /// # }
    /// ```
    pub fn close(&mut self) {
        if let Some(inner) = self.inner.as_ref() {
            inner.close();
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            self.resource_span.in_scope(|| {
                tracing::trace!(
                target: "runtime::resource::state_update",
                rx_dropped = true,
                rx_dropped.op = "override",
                )
            });
        }
    }

    /// 检查此 receiver 是否已经终止。
    ///
    /// 如果此 receiver 已经产出过 [`Poll::Ready`] 结果，本函数返回 true。
    /// 在这种情况下，不应再继续 poll 此 receiver。
    ///
    /// # 示例
    ///
    /// 发送一个值并 poll 它：
    ///
    /// ```
    /// use tokio::sync::oneshot;
    ///
    /// use std::task::Poll;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = oneshot::channel();
    ///
    /// // receiver 初始化后并未终止。
    /// assert!(!rx.is_terminated());
    ///
    /// // receiver 被 poll 后仍处于 pending 时，也尚未终止。
    /// let poll = futures::poll!(&mut rx);
    /// assert_eq!(poll, Poll::Pending);
    /// assert!(!rx.is_terminated());
    ///
    /// // 值已经发送但尚未读取时，receiver 仍未终止。
    /// tx.send(0).unwrap();
    /// assert!(!rx.is_terminated());
    ///
    /// // receiver 被 poll 并产出值后，就已经终止。
    /// assert_eq!((&mut rx).await, Ok(0));
    /// assert!(rx.is_terminated());
    /// # }
    /// ```
    ///
    /// 丢弃发送端：
    ///
    /// ```
    /// use tokio::sync::oneshot;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = oneshot::channel::<()>();
    ///
    /// // 发送端丢弃后，receiver 不会立即终止。
    /// drop(tx);
    /// assert!(!rx.is_terminated());
    ///
    /// // receiver 被 poll 并产出错误后，才会终止。
    /// let _ = (&mut rx).await.unwrap_err();
    /// assert!(rx.is_terminated());
    /// # }
    /// ```
    pub fn is_terminated(&self) -> bool {
        self.inner.is_none()
    }

    /// 检查通道是否为空。
    ///
    /// 如果通道中没有消息，本方法返回 `true`。
    ///
    /// 空 receiver 不一定可以安全地 poll，因为它可能已经产出过值。
    /// 如需判断 receiver 是否还能安全 poll，请改用 [`is_terminated()`][Self::is_terminated]。
    ///
    /// # 示例
    ///
    /// 发送一个值：
    ///
    /// ```
    /// use tokio::sync::oneshot;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = oneshot::channel();
    /// assert!(rx.is_empty());
    ///
    /// tx.send(0).unwrap();
    /// assert!(!rx.is_empty());
    ///
    /// let _ = (&mut rx).await;
    /// assert!(rx.is_empty());
    /// # }
    /// ```
    ///
    /// 丢弃发送端：
    ///
    /// ```
    /// use tokio::sync::oneshot;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = oneshot::channel::<()>();
    ///
    /// // 发送端丢弃后，通道为空。
    /// drop(tx);
    /// assert!(rx.is_empty());
    ///
    /// // 不过，已关闭通道仍会产出错误。
    /// (&mut rx).await.expect_err("should yield an error");
    /// assert!(rx.is_empty());
    /// # }
    /// ```
    ///
    /// 已终止通道为空：
    ///
    /// ```should_panic,ignore-wasm
    /// use tokio::sync::oneshot;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let (tx, mut rx) = oneshot::channel();
    ///     tx.send(0).unwrap();
    ///     let _ = (&mut rx).await;
    ///
    ///     // 注意：空通道不一定可以安全 poll。
    ///     assert!(rx.is_empty());
    ///     let _ = (&mut rx).await;
    /// }
    /// ```
    pub fn is_empty(&self) -> bool {
        let Some(inner) = self.inner.as_ref() else {
            // 通道已经终止。
            return true;
        };

        let state = State::load(&inner.state, Acquire);
        if state.is_complete() {
            // SAFETY: 如果 `state.is_complete()` 返回 true，则 `VALUE_SENT` 位已经设置，
            // 通道发送端不会再尝试访问内部 `UnsafeCell`。因此，此时由接收端访问该单元是安全的。
            //
            // 如果没有值，通道为空。
            unsafe { !inner.has_value() }
        } else {
            // 接收端关闭了通道，或尚未有值发送。
            true
        }
    }

    /// 尝试接收一个值。
    ///
    /// 如果通道中存在待接收的值，则返回该值。如果尚未发送值，
    /// 当前任务**不会**被注册为后续通知目标。
    ///
    /// 该函数适合在异步任务上下文之外调用。
    ///
    /// 注意，与 `poll` 方法不同，`try_recv` 不会伪失败。
    /// 在本次 `try_recv` 调用前发生的任何发送或关闭事件，都会正确返回给调用者。
    ///
    /// # 返回值
    ///
    /// - `Ok(T)`：通道中存在待接收的值。
    /// - `Err(TryRecvError::Empty)`：尚未发送值。
    /// - `Err(TryRecvError::Closed)`：发送端未发送值就被丢弃，或消息已经被接收。
    ///
    /// # 示例
    ///
    /// 在发送值之前和之后分别调用 `try_recv`：
    ///
    /// ```
    /// use tokio::sync::oneshot;
    /// use tokio::sync::oneshot::error::TryRecvError;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = oneshot::channel();
    ///
    /// match rx.try_recv() {
    ///     // 通道当前为空。
    ///     Err(TryRecvError::Empty) => {}
    ///     _ => unreachable!(),
    /// }
    ///
    /// // 发送一个值。
    /// tx.send("hello").unwrap();
    ///
    /// match rx.try_recv() {
    ///      Ok(value) => assert_eq!(value, "hello"),
    ///      _ => unreachable!(),
    /// }
    /// # }
    /// ```
    ///
    /// 发送端未发送值就丢弃时调用 `try_recv`：
    ///
    /// ```
    /// use tokio::sync::oneshot;
    /// use tokio::sync::oneshot::error::TryRecvError;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = oneshot::channel::<()>();
    ///
    /// drop(tx);
    ///
    /// match rx.try_recv() {
    ///     // 该通道永远不会再收到值。
    ///     Err(TryRecvError::Closed) => {}
    ///     _ => unreachable!(),
    /// }
    /// # }
    /// ```
    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        let result = if let Some(inner) = self.inner.as_ref() {
            let state = State::load(&inner.state, Acquire);

            if state.is_complete() {
                // SAFETY: 如果 `state.is_complete()` 返回 true，则 `VALUE_SENT` 位已经设置，
                // 通道发送端不会再尝试访问内部 `UnsafeCell`。因此，此时由接收端访问该单元是安全的。
                match unsafe { inner.consume_value() } {
                    Some(value) => {
                        #[cfg(all(tokio_unstable, feature = "tracing"))]
                        self.resource_span.in_scope(|| {
                            tracing::trace!(
                            target: "runtime::resource::state_update",
                            value_received = true,
                            value_received.op = "override",
                            )
                        });
                        Ok(value)
                    }
                    None => Err(TryRecvError::Closed),
                }
            } else if state.is_closed() {
                Err(TryRecvError::Closed)
            } else {
                // 尚未就绪；此分支不会清空 `inner`，后续仍可继续尝试接收。
                return Err(TryRecvError::Empty);
            }
        } else {
            Err(TryRecvError::Closed)
        };

        self.inner = None;
        result
    }

    /// 用于异步上下文之外的阻塞接收。
    ///
    /// # 触发 panic 的条件
    ///
    /// 如果在异步执行上下文中调用该函数，则会 panic。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use std::thread;
    /// use tokio::sync::oneshot;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let (tx, rx) = oneshot::channel::<u8>();
    ///
    ///     let sync_code = thread::spawn(move || {
    ///         assert_eq!(Ok(10), rx.blocking_recv());
    ///     });
    ///
    ///     let _ = tx.send(10);
    ///     sync_code.join().unwrap();
    /// }
    /// # }
    /// ```
    #[track_caller]
    #[cfg(feature = "sync")]
    #[cfg_attr(docsrs, doc(alias = "recv_blocking"))]
    pub fn blocking_recv(self) -> Result<T, RecvError> {
        crate::future::block_on(self)
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.as_ref() {
            let state = inner.close();

            if state.is_complete() {
                // SAFETY: 已确认 `VALUE_SENT` 位已经设置，因此只有接收端能访问该值。
                drop(unsafe { inner.consume_value() });
            }

            #[cfg(all(tokio_unstable, feature = "tracing"))]
            self.resource_span.in_scope(|| {
                tracing::trace!(
                target: "runtime::resource::state_update",
                rx_dropped = true,
                rx_dropped.op = "override",
                )
            });
        }
    }
}

impl<T> Future for Receiver<T> {
    type Output = Result<T, RecvError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // 如果 `inner` 为 `None`，说明 `poll()` 已经完成过。
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let _res_span = self.resource_span.clone().entered();
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let _ao_span = self.async_op_span.clone().entered();
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let _ao_poll_span = self.async_op_poll_span.clone().entered();

        let ret = if let Some(inner) = self.as_ref().get_ref().inner.as_ref() {
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            let res = ready!(trace_poll_op!("poll_recv", inner.poll_recv(cx))).map_err(Into::into);

            #[cfg(any(not(tokio_unstable), not(feature = "tracing")))]
            let res = ready!(inner.poll_recv(cx)).map_err(Into::into);

            res
        } else {
            panic!("called after complete");
        };

        self.inner = None;
        Ready(ret)
    }
}

impl<T> Inner<T> {
    fn complete(&self) -> bool {
        let prev = State::set_complete(&self.state);

        if prev.is_closed() {
            return false;
        }

        if prev.is_rx_task_set() {
            // TODO: 是否需要消费 waker？
            unsafe {
                self.rx_task.with_task(Waker::wake_by_ref);
            }
        }

        true
    }

    fn poll_recv(&self, cx: &mut Context<'_>) -> Poll<Result<T, RecvError>> {
        ready!(crate::trace::trace_leaf(cx));
        // 跟踪协作式调度预算。
        let coop = ready!(crate::task::coop::poll_proceed(cx));

        // 读取通道状态。
        let mut state = State::load(&self.state, Acquire);

        if state.is_complete() {
            coop.made_progress();
            match unsafe { self.consume_value() } {
                Some(value) => Ready(Ok(value)),
                None => Ready(Err(RecvError(()))),
            }
        } else if state.is_closed() {
            coop.made_progress();
            Ready(Err(RecvError(())))
        } else {
            if state.is_rx_task_set() {
                let will_notify = unsafe { self.rx_task.will_wake(cx) };

                // 检查注册的任务是否仍是同一个。
                if !will_notify {
                    // 清除旧任务。
                    state = State::unset_rx_task(&self.state);
                    if state.is_complete() {
                        // 重新设置标志，确保 drop 路径会释放 waker。
                        State::set_rx_task(&self.state);

                        coop.made_progress();
                        // SAFETY: 如果 `state.is_complete()` 返回 true，则 `VALUE_SENT` 位已经设置，
                        // 通道发送端不会再尝试访问内部 `UnsafeCell`。因此，此时由接收端访问该单元是安全的。
                        return match unsafe { self.consume_value() } {
                            Some(value) => Ready(Ok(value)),
                            None => Ready(Err(RecvError(()))),
                        };
                    } else {
                        unsafe { self.rx_task.drop_task() };
                    }
                }
            }

            if !state.is_rx_task_set() {
                // 尝试注册当前任务。
                unsafe {
                    self.rx_task.set_task(cx);
                }

                // 发布任务已注册状态。
                state = State::set_rx_task(&self.state);

                if state.is_complete() {
                    coop.made_progress();
                    match unsafe { self.consume_value() } {
                        Some(value) => Ready(Ok(value)),
                        None => Ready(Err(RecvError(()))),
                    }
                } else {
                    Pending
                }
            } else {
                Pending
            }
        }
    }

    /// 由 `Receiver` 调用，表示该值永远不会再被接收。
    fn close(&self) -> State {
        let prev = State::set_closed(&self.state);

        if prev.is_tx_task_set() && !prev.is_complete() {
            unsafe {
                self.tx_task.with_task(Waker::wake_by_ref);
            }
        }

        if prev.is_rx_task_set() && !prev.is_complete() {
            State::unset_rx_task(&self.state);
            // SAFETY: 发送端只会在 `complete()` 成功设置 `VALUE_SENT` 后，
            // 通过 `wake_by_ref` 访问 `rx_task`。但如果 `CLOSED` 已设置，
            // `set_complete` 不会设置 `VALUE_SENT`（它的 CAS 循环会提前退出）。
            // `prev` 表明在我们设置 `CLOSED` 前 `VALUE_SENT` 尚未设置，
            // 因此发送端已经无法再设置 `VALUE_SENT`，也就不会再访问 `rx_task`。
            // 所以此处拥有独占访问权。
            unsafe { self.rx_task.drop_task() };
        }

        prev
    }

    /// 消费通道中的值。
    ///
    /// 该函数不会检查 `state`。
    ///
    /// # Safety
    ///
    /// 在多个线程上并发调用该方法会导致数据竞争。`VALUE_SENT` 状态位用于保证任一时刻
    /// 只有发送端*或*接收端会调用该方法。如果 `VALUE_SENT` 未设置，则只有发送端可以调用；
    /// 如果已经设置，则只有接收端可以调用。
    unsafe fn consume_value(&self) -> Option<T> {
        self.value.with_mut(|ptr| unsafe { (*ptr).take() })
    }

    /// 如果当前保存了值，则返回 true。
    ///
    /// 该函数不会检查 `state`。
    ///
    /// # Safety
    ///
    /// 在多个线程上并发调用该方法会导致数据竞争。`VALUE_SENT` 状态位用于保证任一时刻
    /// 只有发送端*或*接收端会调用该方法。如果 `VALUE_SENT` 未设置，则只有发送端可以调用；
    /// 如果已经设置，则只有接收端可以调用。
    unsafe fn has_value(&self) -> bool {
        self.value.with(|ptr| unsafe { (*ptr).is_some() })
    }
}

unsafe impl<T: Send> Send for Inner<T> {}
unsafe impl<T: Send> Sync for Inner<T> {}

fn mut_load(this: &mut AtomicUsize) -> usize {
    this.with_mut(|v| *v)
}

impl<T> Drop for Inner<T> {
    fn drop(&mut self) {
        let state = State(mut_load(&mut self.state));

        if state.is_rx_task_set() {
            unsafe {
                self.rx_task.drop_task();
            }
        }

        if state.is_tx_task_set() {
            unsafe {
                self.tx_task.drop_task();
            }
        }

        // SAFETY: 这里持有 `&mut self`，因此拥有对值的独占访问权。
        unsafe {
            // 注意：该断言成立，因为如果值已经由发送端发出，
            // 在丢弃 `Inner` 前必须保证它已经被接收端消费。
            debug_assert!(self.consume_value().is_none());
        }
    }
}

impl<T: fmt::Debug> fmt::Debug for Inner<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        use std::sync::atomic::Ordering::Relaxed;

        fmt.debug_struct("Inner")
            .field("state", &State::load(&self.state, Relaxed))
            .finish()
    }
}

/// 表示已经设置接收任务的 waker。
///
/// # Safety
///
/// 如果该位未设置，`rx_task` 字段可能尚未初始化。
const RX_TASK_SET: usize = 0b00001;
/// 表示值已经存入通道内部的 `UnsafeCell`。
///
/// # Safety
///
/// 该位控制通道哪一侧可以访问 `UnsafeCell`。如果该位已设置，`UnsafeCell` **只能**
/// 由接收端访问；如果该位未设置，`UnsafeCell` **只能**由发送端访问。
const VALUE_SENT: usize = 0b00010;
const CLOSED: usize = 0b00100;

/// 表示已经设置发送任务的 waker。
///
/// # Safety
///
/// 如果该位未设置，`tx_task` 字段可能尚未初始化。
const TX_TASK_SET: usize = 0b01000;

impl State {
    fn new() -> State {
        State(0)
    }

    fn is_complete(self) -> bool {
        self.0 & VALUE_SENT == VALUE_SENT
    }

    fn set_complete(cell: &AtomicUsize) -> State {
        // 该方法使用 compare-and-swap 循环，而不是像其它 `State` 上的
        // `set_$WHATEVER` 方法那样使用 fetch-or，因为设置 `VALUE_SENT` 位前，
        // 必须先检查状态是否已经关闭。
        //
        // 如果 `CLOSED` 位已经设置，就不能再设置 `VALUE_SENT` 位，因为 `VALUE_SENT`
        // 会告诉接收端可以访问内部 `UnsafeCell`。调用 `set_complete` 后，如果通道已关闭，
        // 发送端也会访问 `UnsafeCell` 以取回值；如果此时 `poll_recv` 或 `try_recv`
        // 正在并发执行，在已关闭通道上设置 `VALUE_SENT` 位会让两个线程都可能访问
        // `UnsafeCell`。
        let mut state = cell.load(Ordering::Relaxed);
        loop {
            if State(state).is_closed() {
                break;
            }
            // TODO: 如果设置了 `RX_TASK_SET` 标志，这里可以改成 `Release`，
            // 后接一个 `Acquire` fence。不过 `loom` 目前还不支持 fence。
            match cell.compare_exchange_weak(
                state,
                state | VALUE_SENT,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => state = actual,
            }
        }
        State(state)
    }

    fn is_rx_task_set(self) -> bool {
        self.0 & RX_TASK_SET == RX_TASK_SET
    }

    fn set_rx_task(cell: &AtomicUsize) -> State {
        let val = cell.fetch_or(RX_TASK_SET, AcqRel);
        State(val | RX_TASK_SET)
    }

    fn unset_rx_task(cell: &AtomicUsize) -> State {
        let val = cell.fetch_and(!RX_TASK_SET, AcqRel);
        State(val & !RX_TASK_SET)
    }

    fn is_closed(self) -> bool {
        self.0 & CLOSED == CLOSED
    }

    fn set_closed(cell: &AtomicUsize) -> State {
        // 使用 Acquire，是为了让后续所有写入（尝试 poll）都排在这次关闭标记之后。
        let val = cell.fetch_or(CLOSED, Acquire);
        State(val)
    }

    fn set_tx_task(cell: &AtomicUsize) -> State {
        let val = cell.fetch_or(TX_TASK_SET, AcqRel);
        State(val | TX_TASK_SET)
    }

    fn unset_tx_task(cell: &AtomicUsize) -> State {
        let val = cell.fetch_and(!TX_TASK_SET, AcqRel);
        State(val & !TX_TASK_SET)
    }

    fn is_tx_task_set(self) -> bool {
        self.0 & TX_TASK_SET == TX_TASK_SET
    }

    fn as_usize(self) -> usize {
        self.0
    }

    fn load(cell: &AtomicUsize, order: Ordering) -> State {
        let val = cell.load(order);
        State(val)
    }
}

impl fmt::Debug for State {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("State")
            .field("is_complete", &self.is_complete())
            .field("is_closed", &self.is_closed())
            .field("is_rx_task_set", &self.is_rx_task_set())
            .field("is_tx_task_set", &self.is_tx_task_set())
            .finish()
    }
}
