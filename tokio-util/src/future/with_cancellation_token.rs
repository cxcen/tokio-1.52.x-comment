use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use pin_project_lite::pin_project;

use crate::sync::{CancellationToken, RunUntilCancelledFuture, RunUntilCancelledFutureOwned};

pin_project! {
    /// 一个 [`Future`]：当对应的 [`CancellationToken`] 被取消，或给定的 [`Future`] 自身
    /// 完成时，它即告解析。
    ///
    /// 实现要点：内部字段是 `Option<RunUntilCancelledFuture>`。构造时若 token **已被取消**，
    /// 该 `Option` 直接置为 `None`，于是首次（及之后所有）轮询都立即返回 `Poll::Ready(None)`；
    /// 否则置为 `Some(...)`，轮询时转发给内部的 `RunUntilCancelledFuture`。这样把「已取消」
    /// 这一快路径与正常的「完成/取消竞争」路径在类型层面区分开。
    ///
    /// 取消与完成同时就绪时，本实现**偏向 future 的完成**（优先产出 `Some`）。
    #[must_use = "futures do nothing unless polled"]
    pub struct WithCancellationTokenFuture<'a, F: Future> {
        #[pin]
        run_until_cancelled: Option<RunUntilCancelledFuture<'a, F>>
    }
}

impl<'a, F: Future> WithCancellationTokenFuture<'a, F> {
    pub(crate) fn new(cancellation_token: &'a CancellationToken, future: F) -> Self {
        Self {
            // 仅当 token 尚未取消时才构造内部 future；已取消则留空（`None`），让轮询走立即
            // 返回 `None` 的快路径。
            run_until_cancelled: (!cancellation_token.is_cancelled())
                .then(|| RunUntilCancelledFuture::new(cancellation_token, future)),
        }
    }
}

impl<'a, F: Future> Future for WithCancellationTokenFuture<'a, F> {
    type Output = Option<F::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.run_until_cancelled.as_pin_mut() {
            // 仍在运行：转发轮询。内部 future 自身已处理「完成 vs 取消」的竞争与偏向。
            Some(fut) => fut.poll(cx),
            // 构造时 token 已取消：立即以 `None` 完成。
            None => Poll::Ready(None),
        }
    }
}

pin_project! {
    /// 一个 [`Future`]：当对应的 [`CancellationToken`] 被取消，或给定的 [`Future`] 自身
    /// 完成时，它即告解析。
    ///
    /// 与 [`WithCancellationTokenFuture`] 的唯一区别是它**按值持有** token（owned），
    /// 因而没有借用生命周期参数，更适合移动进 `spawn` 出去的任务。其余语义完全相同：
    /// 构造时若 token 已取消则内部 `Option` 为 `None`、轮询立即返回 `Poll::Ready(None)`；
    /// 取消与完成竞争时偏向 future 的完成。
    #[must_use = "futures do nothing unless polled"]
    pub struct WithCancellationTokenFutureOwned<F: Future> {
        #[pin]
        run_until_cancelled: Option<RunUntilCancelledFutureOwned<F>>
    }
}

impl<F: Future> WithCancellationTokenFutureOwned<F> {
    pub(crate) fn new(cancellation_token: CancellationToken, future: F) -> Self {
        Self {
            // 同上：token 已取消则留空，使轮询走立即返回 `None` 的快路径。
            run_until_cancelled: (!cancellation_token.is_cancelled())
                .then(|| RunUntilCancelledFutureOwned::new(cancellation_token, future)),
        }
    }
}

impl<F: Future> Future for WithCancellationTokenFutureOwned<F> {
    type Output = Option<F::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.run_until_cancelled.as_pin_mut() {
            Some(fut) => fut.poll(cx),
            None => Poll::Ready(None),
        }
    }
}
