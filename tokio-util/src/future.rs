//! 为 `Future` 提供一组便捷适配器的扩展 trait。
//!
//! 这些适配器本身不引入新功能，而是把已有的 Tokio API 包装成方法形式，便于写成流畅的
//! 链式调用（`fut.timeout(...)`、`fut.with_cancellation_token(...)`）。

mod with_cancellation_token;
use with_cancellation_token::{WithCancellationTokenFuture, WithCancellationTokenFutureOwned};

use std::future::Future;

use crate::sync::CancellationToken;

/// 一个扩展 trait，为所有 `Future` 提供若干便捷适配器与工具方法。
///
/// 通过 `impl<T: Future + ?Sized> FutureExt for T {}` 的 blanket impl，任何 future 都自动
/// 获得这些方法。
pub trait FutureExt: Future {
    cfg_time! {
        /// 对 [`tokio::time::timeout`] 的包装，好处是更便于写成流畅的链式调用。
        ///
        /// # Examples
        ///
        /// ```rust
        /// use tokio::{sync::oneshot, time::Duration};
        /// use tokio_util::future::FutureExt;
        ///
        /// # async fn dox() {
        /// let (_tx, rx) = oneshot::channel::<()>();
        ///
        /// let res = rx.timeout(Duration::from_millis(10)).await;
        /// assert!(res.is_err());
        /// # }
        /// ```
        #[track_caller]
        fn timeout(self, timeout: std::time::Duration) -> tokio::time::Timeout<Self>
        where
            Self: Sized,
        {
            tokio::time::timeout(timeout, self)
        }

        /// 对 [`tokio::time::timeout_at`] 的包装，好处是更便于写成流畅的链式调用。
        /// 与 `timeout` 的区别在于超时点是一个绝对的 [`Instant`] 截止时刻，而非相对时长。
        ///
        /// [`Instant`]: tokio::time::Instant
        ///
        /// # Examples
        ///
        /// ```rust
        /// use tokio::{sync::oneshot, time::{Duration, Instant}};
        /// use tokio_util::future::FutureExt;
        ///
        /// # async fn dox() {
        /// let (_tx, rx) = oneshot::channel::<()>();
        /// let deadline = Instant::now() + Duration::from_millis(10);
        ///
        /// let res = rx.timeout_at(deadline).await;
        /// assert!(res.is_err());
        /// # }
        /// ```
        fn timeout_at(self, deadline: tokio::time::Instant) -> tokio::time::Timeout<Self>
        where
            Self: Sized,
        {
            tokio::time::timeout_at(deadline, self)
        }
    }

    /// 类似 [`CancellationToken::run_until_cancelled`]，但更便于写成流畅的链式调用。
    ///
    /// 返回的 future 输出 `Option<F::Output>`：`self` 先完成则得到 `Some(输出)`；token
    /// 先被取消则得到 `None`。这里**借用** token（`&CancellationToken`），因此返回的 future
    /// 受该借用的生命周期约束。
    ///
    /// # Fairness（公平性 / 取消与完成的竞争）
    ///
    /// 如果在调用时 token 已处于取消状态，则直接返回 `None`。此后的每次轮询中，若
    /// `self` 的完成与 token 的取消同时就绪，则**偏向 `self` 的完成**（优先返回 `Some`）。
    ///
    /// # Examples
    ///
    /// ```rust
    /// use tokio::sync::oneshot;
    /// use tokio_util::future::FutureExt;
    /// use tokio_util::sync::CancellationToken;
    ///
    /// # async fn dox() {
    /// let (_tx, rx) = oneshot::channel::<()>();
    /// let token = CancellationToken::new();
    /// let token_clone = token.clone();
    /// tokio::spawn(async move {
    ///     tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    ///     token.cancel();
    /// });
    /// assert!(rx.with_cancellation_token(&token_clone).await.is_none())
    /// # }
    /// ```
    fn with_cancellation_token(
        self,
        cancellation_token: &CancellationToken,
    ) -> WithCancellationTokenFuture<'_, Self>
    where
        Self: Sized,
    {
        WithCancellationTokenFuture::new(cancellation_token, self)
    }

    /// 类似 [`CancellationToken::run_until_cancelled_owned`]，但更便于写成流畅的链式调用。
    ///
    /// 与 [`with_cancellation_token`] 的区别在于此方法**按值获取** token 的所有权，因此返回
    /// 的 future 不携带借用生命周期、更易于跨 `spawn` 等场景移动。
    ///
    /// [`with_cancellation_token`]: FutureExt::with_cancellation_token
    ///
    /// # Fairness（公平性 / 取消与完成的竞争）
    ///
    /// 如果在调用时 token 已处于取消状态，则直接返回 `None`。此后的每次轮询中，若
    /// `self` 的完成与 token 的取消同时就绪，则**偏向 `self` 的完成**（优先返回 `Some`）。
    ///
    /// # Examples
    ///
    /// ```rust
    /// use tokio::sync::oneshot;
    /// use tokio_util::future::FutureExt;
    /// use tokio_util::sync::CancellationToken;
    ///
    /// # async fn dox() {
    /// let (_tx, rx) = oneshot::channel::<()>();
    /// let token = CancellationToken::new();
    /// let token_clone = token.clone();
    /// tokio::spawn(async move {
    ///     tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    ///     token.cancel();
    /// });
    /// assert!(rx.with_cancellation_token_owned(token_clone).await.is_none())
    /// # }
    /// ```
    fn with_cancellation_token_owned(
        self,
        cancellation_token: CancellationToken,
    ) -> WithCancellationTokenFutureOwned<Self>
    where
        Self: Sized,
    {
        WithCancellationTokenFutureOwned::new(cancellation_token, self)
    }
}

impl<T: Future + ?Sized> FutureExt for T {}
