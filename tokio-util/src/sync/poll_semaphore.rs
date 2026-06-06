use futures_core::Stream;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};
use tokio::sync::{AcquireError, OwnedSemaphorePermit, Semaphore, TryAcquireError};

use super::ReusableBoxFuture;

/// 对 [`Semaphore`] 的包装，额外提供 `poll_acquire` 方法。
///
/// `tokio::sync::Semaphore` 本身只提供 `async` 形式的 `acquire`。本类型用一个可复用的
/// future 槽（[`ReusableBoxFuture`]）把获取许可的过程暴露成 `poll_*` 风格的接口，便于
/// 在手写 `Future`/`Sink` 的 `poll` 上下文中使用，同时尽量避免每次获取都重新分配。
///
/// 内部状态 `permit_fut` 缓存“当前正在等待的获取 future”及其请求的许可数量：
/// - 为 `None` 时表示没有挂起的获取请求；
/// - 为 `Some((n, fut))` 时表示正在等待获取 `n` 个许可的 future `fut`。
///   当后续调用请求的许可数与 `n` 不同，会原地替换 `fut`（布局相同，不重新分配）。
///
/// [`Semaphore`]: tokio::sync::Semaphore
pub struct PollSemaphore {
    semaphore: Arc<Semaphore>,
    permit_fut: Option<(
        u32, // 本次请求的许可数量。
        ReusableBoxFuture<'static, Result<OwnedSemaphorePermit, AcquireError>>,
    )>,
}

impl PollSemaphore {
    /// 创建一个新的 `PollSemaphore`，包装给定的共享信号量。
    pub fn new(semaphore: Arc<Semaphore>) -> Self {
        Self {
            semaphore,
            permit_fut: None,
        }
    }

    /// 关闭信号量。
    ///
    /// 关闭后所有等待中的获取请求都会收到唤醒并返回错误（在本类型中表现为
    /// `poll_acquire` 返回 `Poll::Ready(None)`）。
    pub fn close(&self) {
        self.semaphore.close();
    }

    /// 获取内部信号量的一个克隆（`Arc` 引用计数 +1）。
    pub fn clone_inner(&self) -> Arc<Semaphore> {
        self.semaphore.clone()
    }

    /// 取回内部信号量，消费掉 `self`。
    pub fn into_inner(self) -> Arc<Semaphore> {
        self.semaphore
    }

    /// 轮询以从信号量获取一个许可。
    ///
    /// 可能返回以下值：
    ///
    ///  - `Poll::Pending`：当前没有可用许可；
    ///  - `Poll::Ready(Some(permit))`：成功获取到许可；
    ///  - `Poll::Ready(None)`：信号量已被关闭。
    ///
    /// 当返回 `Poll::Pending` 时，当前任务会被登记，在有许可可用或信号量被关闭时
    /// 收到唤醒。注意：多次调用 `poll_acquire` 时，只有**最近一次**传入的 `Context`
    /// 中的 `Waker` 会被登记接收唤醒。
    pub fn poll_acquire(&mut self, cx: &mut Context<'_>) -> Poll<Option<OwnedSemaphorePermit>> {
        self.poll_acquire_many(cx, 1)
    }

    /// 轮询以从信号量一次性获取多个许可。
    ///
    /// 可能返回以下值：
    ///
    ///  - `Poll::Pending`：当前没有足够的可用许可；
    ///  - `Poll::Ready(Some(permit))`：成功获取到全部 `permits` 个许可；
    ///  - `Poll::Ready(None)`：信号量已被关闭。
    ///
    /// 当返回 `Poll::Pending` 时，当前任务会被登记，在许可可用或信号量被关闭时
    /// 收到唤醒。注意：多次调用 `poll_acquire` 时，只有**最近一次**传入的 `Context`
    /// 中的 `Waker` 会被登记接收唤醒。
    pub fn poll_acquire_many(
        &mut self,
        cx: &mut Context<'_>,
        permits: u32,
    ) -> Poll<Option<OwnedSemaphorePermit>> {
        // 准备好用于本次轮询的获取 future。根据缓存状态分三种情况处理：
        let permit_future = match self.permit_fut.as_mut() {
            // 已有缓存且请求的许可数与上次相同：直接复用现有 future。
            Some((prev_permits, fut)) if *prev_permits == permits => fut,
            // 已有缓存但请求的许可数发生变化：原地替换为新数量的获取 future，
            // 并更新记录的许可数。由于 future 类型相同、布局一致，`set` 不会重新分配。
            Some((old_permits, fut_box)) => {
                let fut = Arc::clone(&self.semaphore).acquire_many_owned(permits);
                fut_box.set(fut);
                *old_permits = permits;
                fut_box
            }
            // 尚无缓存：先尝试同步立即获取，命中则完全避免任何分配。
            None => {
                match Arc::clone(&self.semaphore).try_acquire_many_owned(permits) {
                    Ok(permit) => return Poll::Ready(Some(permit)),
                    Err(TryAcquireError::Closed) => return Poll::Ready(None),
                    Err(TryAcquireError::NoPermits) => {}
                }

                // 无法立即获取，才构造并缓存一个获取 future（此处发生首次分配）。
                let next_fut = Arc::clone(&self.semaphore).acquire_many_owned(permits);
                &mut self
                    .permit_fut
                    .get_or_insert((permits, ReusableBoxFuture::new(next_fut)))
                    .1
            }
        };

        let result = ready!(permit_future.poll(cx));

        // future 已就绪（无论成功还是因关闭而失败），它已被消费完毕。预先在缓存槽里
        // 放入一个“请求相同许可数”的新 future，假定调用方下次仍请求同样数量，从而
        // 复用同一块分配。
        let next_fut = Arc::clone(&self.semaphore).acquire_many_owned(permits);
        permit_future.set(next_fut);

        match result {
            Ok(permit) => Poll::Ready(Some(permit)),
            // 信号量已关闭：清空缓存槽并向上报告关闭。
            Err(_closed) => {
                self.permit_fut = None;
                Poll::Ready(None)
            }
        }
    }

    /// 返回当前可用许可的数量。
    ///
    /// 等价于 `tokio::sync::Semaphore` 上的 [`Semaphore::available_permits`] 方法。
    ///
    /// [`Semaphore::available_permits`]: tokio::sync::Semaphore::available_permits
    pub fn available_permits(&self) -> usize {
        self.semaphore.available_permits()
    }

    /// 向信号量新增 `n` 个许可。
    ///
    /// 许可数量上限为 [`Semaphore::MAX_PERMITS`]，超出该上限会触发 panic。
    ///
    /// 等价于 `tokio::sync::Semaphore` 上的 [`Semaphore::add_permits`] 方法。
    ///
    /// [`Semaphore::add_permits`]: tokio::sync::Semaphore::add_permits
    pub fn add_permits(&self, n: usize) {
        self.semaphore.add_permits(n);
    }
}

impl Stream for PollSemaphore {
    type Item = OwnedSemaphorePermit;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<OwnedSemaphorePermit>> {
        Pin::into_inner(self).poll_acquire(cx)
    }
}

impl Clone for PollSemaphore {
    fn clone(&self) -> PollSemaphore {
        PollSemaphore::new(self.clone_inner())
    }
}

impl fmt::Debug for PollSemaphore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PollSemaphore")
            .field("semaphore", &self.semaphore)
            .finish()
    }
}

impl AsRef<Semaphore> for PollSemaphore {
    fn as_ref(&self) -> &Semaphore {
        &self.semaphore
    }
}
