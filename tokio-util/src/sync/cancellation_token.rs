//! 一个可异步等待的 [`CancellationToken`]（取消令牌）。
//!
//! 取消令牌用于向一个或多个任务发出“请求取消”的信号。令牌之间构成一棵取消树：
//! 取消某个令牌会级联取消它的所有后代令牌（详见 [`tree_node`] 模块对树结构与锁
//! 顺序不变量的说明）。
//!
//! - `clone()` 得到的克隆与原令牌共享同一个节点：取消任一方都会取消另一方；
//! - `child_token()` 得到的子令牌只受父级取消影响，取消子令牌不会回传影响父级。
pub(crate) mod guard;
pub(crate) mod guard_ref;
mod tree_node;

use crate::loom::sync::Arc;
use crate::util::MaybeDangling;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};

use guard::DropGuard;
use guard_ref::DropGuardRef;
use pin_project_lite::pin_project;

/// 可用于向一个或多个任务发出“请求取消”信号的令牌。
///
/// 任务可调用 [`CancellationToken::cancelled()`] 取得一个在取消被请求时完成的
/// `Future`。
///
/// 取消请求通过 [`CancellationToken::cancel`] 方法发出。
///
/// 本类型只是一个轻量句柄，内部以 `Arc` 指向真正承载逻辑与树结构的
/// [`tree_node::TreeNode`]。克隆只增加句柄引用计数，丢弃时减少计数；当某节点的
/// 句柄计数归零时会被从树中摘除（见 `tree_node` 的不变量说明）。
///
/// # 示例
///
/// ```no_run
/// use tokio::select;
/// use tokio_util::sync::CancellationToken;
///
/// #[tokio::main]
/// async fn main() {
///     let token = CancellationToken::new();
///     let cloned_token = token.clone();
///
///     let join_handle = tokio::spawn(async move {
///         // Wait for either cancellation or a very long time
///         select! {
///             _ = cloned_token.cancelled() => {
///                 // The token was cancelled
///                 5
///             }
///             _ = tokio::time::sleep(std::time::Duration::from_secs(9999)) => {
///                 99
///             }
///         }
///     });
///
///     tokio::spawn(async move {
///         tokio::time::sleep(std::time::Duration::from_millis(10)).await;
///         token.cancel();
///     });
///
///     assert_eq!(5, join_handle.await.unwrap());
/// }
/// ```
pub struct CancellationToken {
    inner: Arc<tree_node::TreeNode>,
}

impl std::panic::UnwindSafe for CancellationToken {}
impl std::panic::RefUnwindSafe for CancellationToken {}

pin_project! {
    /// 一个在对应的 [`CancellationToken`] 被取消时完成的 `Future`。
    #[must_use = "futures do nothing unless polled"]
    pub struct WaitForCancellationFuture<'a> {
        cancellation_token: &'a CancellationToken,
        #[pin]
        future: tokio::sync::futures::Notified<'a>,
    }
}

pin_project! {
    /// 一个在对应的 [`CancellationToken`] 被取消时完成的 `Future`。
    ///
    /// 它是 [`WaitForCancellationFuture`] 的“按值持有”版本：按值取得
    /// [`CancellationToken`] 而非借用引用。
    #[must_use = "futures do nothing unless polled"]
    pub struct WaitForCancellationFutureOwned {
        // 该字段内部持有一个指向取消令牌的引用，但用 `'static` 掩盖了这层关系。为
        // 避免未定义行为（UB），必须保证：只在取消令牌仍存活时使用该引用。为此我们
        // 把 `future` 放在结构体的第一个字段，使它在 `cancellation_token` 之前被析构。
        //
        // 这里用 `MaybeDangling` 包裹 future，是因为如果不这样做，编译器可能在该字段
        // 的析构函数已经运行之后，仍假定其内部引用有效。（具体来说，当
        // `WaitForCancellationFutureOwned` 作为参数传入某函数时，编译器可能在该函数
        // 余下的执行过程中都断言这个引用有效。）`MaybeDangling` 会告诉编译器：里面
        // 存放的引用可能并不有效，从而抑制上述假定。
        //
        // 更多背景见
        // <https://users.rust-lang.org/t/unsafe-code-review-semi-owning-weak-rwlock-t-guard/95706>。
        #[pin]
        future: MaybeDangling<tokio::sync::futures::Notified<'static>>,
        cancellation_token: CancellationToken,
    }
}

// ===== impl CancellationToken =====

impl core::fmt::Debug for CancellationToken {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("CancellationToken")
            .field("is_cancelled", &self.is_cancelled())
            .finish()
    }
}

impl Clone for CancellationToken {
    /// 创建本 [`CancellationToken`] 的一个克隆：取消任一方都会取消另一方（两者
    /// 共享同一个底层节点）。
    fn clone(&self) -> Self {
        tree_node::increase_handle_refcount(&self.inner);
        CancellationToken {
            inner: self.inner.clone(),
        }
    }
}

impl Drop for CancellationToken {
    fn drop(&mut self) {
        tree_node::decrease_handle_refcount(&self.inner);
    }
}

impl Default for CancellationToken {
    fn default() -> CancellationToken {
        CancellationToken::new()
    }
}

impl CancellationToken {
    /// 创建一个处于“未取消”状态的新 [`CancellationToken`]。
    pub fn new() -> CancellationToken {
        CancellationToken {
            inner: Arc::new(tree_node::TreeNode::new()),
        }
    }

    /// 创建一个子 [`CancellationToken`]：当前令牌被取消时它也会被取消。与克隆得到的
    /// [`CancellationToken`] 不同，取消子令牌**不会**取消父令牌。
    ///
    /// 如果当前令牌已经处于取消状态，则返回的子令牌也会处于取消状态。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::select;
    /// use tokio_util::sync::CancellationToken;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let token = CancellationToken::new();
    ///     let child_token = token.child_token();
    ///
    ///     let join_handle = tokio::spawn(async move {
    ///         // Wait for either cancellation or a very long time
    ///         select! {
    ///             _ = child_token.cancelled() => {
    ///                 // The token was cancelled
    ///                 5
    ///             }
    ///             _ = tokio::time::sleep(std::time::Duration::from_secs(9999)) => {
    ///                 99
    ///             }
    ///         }
    ///     });
    ///
    ///     tokio::spawn(async move {
    ///         tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    ///         token.cancel();
    ///     });
    ///
    ///     assert_eq!(5, join_handle.await.unwrap());
    /// }
    /// ```
    pub fn child_token(&self) -> CancellationToken {
        CancellationToken {
            inner: tree_node::child_node(&self.inner),
        }
    }

    /// 取消该 [`CancellationToken`] 以及由它派生出的所有子令牌。
    ///
    /// 这会唤醒所有正在等待取消的任务。
    ///
    /// 需要注意：取消并不是一个原子操作。一个与 `cancel` 调用并行运行的线程，有可能
    /// 先从某个子节点上读到 `is_cancelled` 为 `true`，又从另一个子节点上读到
    /// `is_cancelled` 为 `false`。不过，一旦 `cancel` 调用返回，所有子节点都已被
    /// 完全取消。
    pub fn cancel(&self) {
        tree_node::cancel(&self.inner);
    }

    /// 当 `CancellationToken` 已被取消时返回 `true`。
    pub fn is_cancelled(&self) -> bool {
        tree_node::is_cancelled(&self.inner)
    }

    /// 返回一个在“请求取消”时完成的 [`Future`]。
    ///
    /// 等价于：
    ///
    /// ```ignore
    /// async fn cancelled(&self);
    /// ```
    ///
    /// 如果调用本方法时令牌已经被取消，则该 future 会立即完成。
    ///
    /// # 取消安全性（Cancellation safety）
    ///
    /// 本方法是取消安全的。
    pub fn cancelled(&self) -> WaitForCancellationFuture<'_> {
        WaitForCancellationFuture {
            cancellation_token: self,
            future: self.inner.notified(),
        }
    }

    /// 返回一个在“请求取消”时完成的 [`Future`]。
    ///
    /// 等价于：
    ///
    /// ```ignore
    /// async fn cancelled_owned(self);
    /// ```
    ///
    /// 如果调用本方法时令牌已经被取消，则该 future 会立即完成。
    ///
    /// 本方法按值取得 `self`，返回的 future 持有该令牌的所有权。
    ///
    /// # 取消安全性（Cancellation safety）
    ///
    /// 本方法是取消安全的。
    pub fn cancelled_owned(self) -> WaitForCancellationFutureOwned {
        WaitForCancellationFutureOwned::new(self)
    }

    /// 为本令牌创建一个 [`DropGuard`]。
    ///
    /// 除非被解除（disarm），返回的守卫会在被丢弃时取消本令牌（及其所有子令牌）。
    pub fn drop_guard(self) -> DropGuard {
        DropGuard { inner: Some(self) }
    }

    /// 为本令牌创建一个 [`DropGuardRef`]。
    ///
    /// 除非被解除（disarm），返回的守卫会在被丢弃时取消本令牌（及其所有子令牌）。
    pub fn drop_guard_ref(&self) -> DropGuardRef<'_> {
        DropGuardRef { inner: Some(self) }
    }

    /// 运行一个 future 直至完成，并把结果用 `Option` 包裹后返回；除非该
    /// [`CancellationToken`] 在此期间被取消——那种情况下函数返回 `None`，并丢弃该
    /// future。
    ///
    /// # 公平性（Fairness）
    ///
    /// 在一个已经取消的令牌上调用本方法会直接返回 `None`。
    /// 之后的每一次轮询中，若“future 完成”与“取消”同时发生，则偏向于让 future 完成。
    ///
    /// # 取消安全性（Cancellation safety）
    ///
    /// 只有当 `fut` 本身取消安全时，本方法才是取消安全的。
    pub async fn run_until_cancelled<F>(&self, fut: F) -> Option<F::Output>
    where
        F: Future,
    {
        if self.is_cancelled() {
            None
        } else {
            RunUntilCancelledFuture {
                cancellation: self.cancelled(),
                future: fut,
            }
            .await
        }
    }

    /// 运行一个 future 直至完成，并把结果用 `Option` 包裹后返回；除非该
    /// [`CancellationToken`] 在此期间被取消——那种情况下函数返回 `None`，并丢弃该
    /// future。
    ///
    /// 本方法按值取得 `self`，返回的 future 持有该令牌的所有权。
    ///
    /// # 公平性（Fairness）
    ///
    /// 在一个已经取消的令牌上调用本方法会直接返回 `None`。
    /// 之后的每一次轮询中，若“future 完成”与“取消”同时发生，则偏向于让 future 完成。
    ///
    /// # 取消安全性（Cancellation safety）
    ///
    /// 只有当 `fut` 本身取消安全时，本方法才是取消安全的。
    pub async fn run_until_cancelled_owned<F>(self, fut: F) -> Option<F::Output>
    where
        F: Future,
    {
        self.run_until_cancelled(fut).await
    }
}

// ===== impl WaitForCancellationFuture =====

impl<'a> core::fmt::Debug for WaitForCancellationFuture<'a> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("WaitForCancellationFuture").finish()
    }
}

impl<'a> Future for WaitForCancellationFuture<'a> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        loop {
            if this.cancellation_token.is_cancelled() {
                return Poll::Ready(());
            }

            // 这里不会丢失任何唤醒：因为在创建 future 与调用 `poll` 之间总会先执行
            // 一次 `is_cancelled`，而设置 cancelled 标志的代码会在唤醒 `Notified`
            // 之前先把标志置好。
            if this.future.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }

            this.future.set(this.cancellation_token.inner.notified());
        }
    }
}

// ===== impl WaitForCancellationFutureOwned =====

impl core::fmt::Debug for WaitForCancellationFutureOwned {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("WaitForCancellationFutureOwned").finish()
    }
}

impl WaitForCancellationFutureOwned {
    fn new(cancellation_token: CancellationToken) -> Self {
        WaitForCancellationFutureOwned {
            // cancellation_token 持有一块堆分配，且保证其解引用（deref）地址稳定，
            // 因此即便 future 持有指向它的引用，移动 cancellation_token 也是安全的。
            //
            // # 安全性
            //
            // 由于字段顺序，cancellation_token 会在 future 之后才被析构。
            future: MaybeDangling::new(unsafe { Self::new_future(&cancellation_token) }),
            cancellation_token,
        }
    }

    /// # 安全性
    /// 返回的 future 必须在 cancellation token 被销毁之前先被销毁。
    unsafe fn new_future(
        cancellation_token: &CancellationToken,
    ) -> tokio::sync::futures::Notified<'static> {
        let inner_ptr = Arc::as_ptr(&cancellation_token.inner);
        // 安全性：`Arc::as_ptr` 保证只要该 Arc 的强引用计数还没归零，`inner_ptr`
        // 就一直有效；而调用方保证会在此之前先丢弃这个 future。
        (*inner_ptr).notified()
    }
}

impl Future for WaitForCancellationFutureOwned {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();

        loop {
            if this.cancellation_token.is_cancelled() {
                return Poll::Ready(());
            }

            // 这里不会丢失任何唤醒：因为在创建 future 与调用 `poll` 之间总会先执行
            // 一次 `is_cancelled`，而设置 cancelled 标志的代码会在唤醒 `Notified`
            // 之前先把标志置好。
            if this.future.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }

            // # 安全性
            //
            // 由于字段顺序，`cancellation_token` 会在 `future` 之后才被析构。
            this.future.set(MaybeDangling::new(unsafe {
                Self::new_future(this.cancellation_token)
            }));
        }
    }
}

pin_project! {
    /// 一个在“对应的 [`CancellationToken`] 被取消”或“给定的 Future 完成”二者之一
    /// 发生时即完成的 Future。当两者同时发生时，偏向于让该 Future 完成。
    #[must_use = "futures do nothing unless polled"]
    pub(crate) struct RunUntilCancelledFuture<'a, F: Future> {
        #[pin]
        cancellation: WaitForCancellationFuture<'a>,
        #[pin]
        future: F,
    }
}

impl<'a, F: Future> RunUntilCancelledFuture<'a, F> {
    pub(crate) fn new(cancellation_token: &'a CancellationToken, future: F) -> Self {
        Self {
            cancellation: cancellation_token.cancelled(),
            future,
        }
    }
}

impl<'a, F: Future> Future for RunUntilCancelledFuture<'a, F> {
    type Output = Option<F::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if let Poll::Ready(res) = this.future.poll(cx) {
            Poll::Ready(Some(res))
        } else if this.cancellation.poll(cx).is_ready() {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }
}

pin_project! {
    /// 一个在“对应的 [`CancellationToken`] 被取消”或“给定的 Future 完成”二者之一
    /// 发生时即完成的 Future。当两者同时发生时，偏向于让该 Future 完成。
    #[must_use = "futures do nothing unless polled"]
    pub(crate) struct RunUntilCancelledFutureOwned<F: Future> {
        #[pin]
        cancellation: WaitForCancellationFutureOwned,
        #[pin]
        future: F,
    }
}

impl<F: Future> Future for RunUntilCancelledFutureOwned<F> {
    type Output = Option<F::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if let Poll::Ready(res) = this.future.poll(cx) {
            Poll::Ready(Some(res))
        } else if this.cancellation.poll(cx).is_ready() {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }
}

impl<F: Future> RunUntilCancelledFutureOwned<F> {
    pub(crate) fn new(cancellation_token: CancellationToken, future: F) -> Self {
        Self {
            cancellation: cancellation_token.cancelled_owned(),
            future,
        }
    }
}
