#![cfg_attr(not(feature = "full"), allow(dead_code))]
#![cfg_attr(not(feature = "rt"), allow(unreachable_pub))]

//! 用于改进协作式调度的工具。
//!
//! ### 协作式调度
//!
//! 对顶层任务调用一次 [`poll`]，可能会在返回 `Poll::Pending` 之前完成大量工作。
//! 如果某个任务长时间运行而不把执行权交还给执行器，等待同一执行器运行的其他任务或底层资源驱动就可能被饿死。
//! Rust 语言本身没有运行时，因此很难强制抢占一个长时间运行的任务。
//! 本模块提供 opt-in 机制，让 future 能与执行器协作以避免饥饿。
//!
//! 考虑如下 future：
//!
//! ```
//! # use tokio_stream::{Stream, StreamExt};
//! async fn drop_all<I: Stream + Unpin>(mut input: I) {
//!     while let Some(_) = input.next().await {}
//! }
//! ```
//!
//! 它看起来无害，但在高负载下如果输入 stream _始终_ ready，就会产生问题。
//! 如果派生 `drop_all`，该任务将永不让出，并会饿死同一执行器上的其他任务和资源。
//!
//! 为处理这种情况，Tokio 在许多库函数中放置显式让出点，强制任务定期返回执行器。
//!
//!
//! #### unconstrained
//!
//! 如有必要，[`task::unconstrained`] 可让某个 future 退出 Tokio 的协作式调度。
//! future 被 `unconstrained` 包装后，Tokio 永远不会强制它让出。例如：
//!
//! ```
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! use tokio::{task, sync::mpsc};
//!
//! let fut = async {
//!     let (tx, mut rx) = mpsc::unbounded_channel();
//!
//!     for i in 0..1000 {
//!         let _ = tx.send(());
//!         // 这里会始终 ready。如果启用协作式预算，这段代码会被周期性强制让出。
//!         // 但如果保持 unconstrained，它就永远不会让出。
//!         rx.recv().await;
//!     }
//! };
//!
//! task::coop::unconstrained(fut).await;
//! # }
//! ```
//! [`poll`]: method@std::future::Future::poll
//! [`task::unconstrained`]: crate::task::unconstrained()

cfg_rt! {
    mod consume_budget;
    pub use consume_budget::consume_budget;

    mod unconstrained;
    pub use unconstrained::{unconstrained, Unconstrained};
}

// ```ignore
// # use tokio_stream::{Stream, StreamExt};
// async fn drop_all<I: Stream + Unpin>(mut input: I) {
//     while let Some(_) = input.next().await {
//         tokio::coop::proceed().await;
//     }
// }
// ```
//
// `proceed` future 会与执行器协调，确保控制权定期让回执行器，使其能够运行其他任务。
//
// # 放置让出点
//
// 自愿让出点应放在至少完成一些工作之后。如果过早放置，任务层级中足够深的 future
// 可能因为到达它之前已经经过太多让出点而最终 _永远_ 无法运行。
// 通常应只在“叶子”future 中放置让出点，也就是那些本身不 poll 其他 future 的位置。
// 这样可以避免把外层 future 的每次迭代重复计入协作式预算。

use crate::runtime::context;

/// 不透明类型，用于跟踪任务在让回调度器之前还能执行多少“工作”。
#[derive(Debug, Copy, Clone)]
pub(crate) struct Budget(Option<u8>);

pub(crate) struct BudgetDecrement {
    success: bool,
    hit_zero: bool,
}

impl Budget {
    /// 每次 poll 任务时分配的预算。
    ///
    /// 该值本身带有一定经验性。它需要足够大，以摊薄唤醒和调度成本；
    /// 同时又要足够小，避免其他任务被饿死太久。
    /// 它也必须足够大，让层级特别深的任务至少能完成一些有用工作。
    ///
    /// 随着生态中加入更多让出点，该值将来很可能也需要提高。
    const fn initial() -> Budget {
        Budget(Some(128))
    }

    /// 返回不受限制的预算；操作不会被协作式预算限制。
    pub(crate) const fn unconstrained() -> Budget {
        Budget(None)
    }

    fn has_remaining(self) -> bool {
        self.0.map_or(true, |budget| budget > 0)
    }
}

/// 在协作式任务预算下运行给定闭包。
/// 函数返回后，预算会恢复到调用前的值。
#[inline(always)]
pub(crate) fn budget<R>(f: impl FnOnce() -> R) -> R {
    with_budget(Budget::initial(), f)
}

/// 在不受限制的任务预算下运行给定闭包。
/// 函数返回后，预算会恢复到调用前的值。
#[inline(always)]
pub(crate) fn with_unconstrained<R>(f: impl FnOnce() -> R) -> R {
    with_budget(Budget::unconstrained(), f)
}

#[inline(always)]
fn with_budget<R>(budget: Budget, f: impl FnOnce() -> R) -> R {
    struct ResetGuard {
        prev: Budget,
    }

    impl Drop for ResetGuard {
        fn drop(&mut self) {
            let _ = context::budget(|cell| {
                cell.set(self.prev);
            });
        }
    }

    #[allow(unused_variables)]
    let maybe_guard = context::budget(|cell| {
        let prev = cell.get();
        cell.set(budget);

        ResetGuard { prev }
    });

    // 即使 thread-local 已销毁导致预算无法成功设置，也仍然调用该函数。
    f()
}

/// 如果当前任务仍有剩余预算，则返回 `true`。
///
/// # 示例
///
/// 此示例定义了一个 `Timeout` future，要求给定 `future` 在指定时长结束前完成。
/// 如果按时完成，则返回其结果；否则返回错误并取消该 future。
///
/// 需要注意，内部 future 可能在检查超时之前耗尽预算。
/// 使用 `has_budget_remaining` 可以检测该场景，并确保超时逻辑总会被检查。
///
/// ```
/// # use std::future::Future;
/// # use std::pin::{pin, Pin};
/// # use std::task::{ready, Context, Poll};
/// # use tokio::task::coop;
/// # use tokio::time::Sleep;
/// pub struct Timeout<T> {
///     future: T,
///     delay: Pin<Box<Sleep>>,
/// }
///
/// impl<T> Future for Timeout<T>
/// where
///     T: Future + Unpin,
/// {
///     type Output = Result<T::Output, ()>;
///
///     fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
///         let this = Pin::into_inner(self);
///         let future = Pin::new(&mut this.future);
///         let delay = Pin::new(&mut this.delay);
///
///         // 检查 future 是否已经 ready。
///         let had_budget_before = coop::has_budget_remaining();
///         if let Poll::Ready(v) = future.poll(cx) {
///             return Poll::Ready(Ok(v));
///         }
///         let has_budget_now = coop::has_budget_remaining();
///
///         // 检查超时。
///         if let (true, false) = (had_budget_before, has_budget_now) {
///             // 是底层 future 耗尽了预算。
///             ready!(pin!(coop::unconstrained(delay)).poll(cx));
///         } else {
///             ready!(delay.poll(cx));
///         }
///         return Poll::Ready(Err(()));
///     }
/// }
///```
#[inline(always)]
#[cfg_attr(docsrs, doc(cfg(feature = "rt")))]
pub fn has_budget_remaining() -> bool {
    // 如果 thread-local 已关闭导致无法访问当前预算，则假定仍有剩余预算。
    context::budget(|cell| cell.get().has_remaining()).unwrap_or(true)
}

cfg_rt_multi_thread! {
    /// 设置当前任务的预算。
    pub(crate) fn set(budget: Budget) {
        let _ = context::budget(|cell| cell.set(budget));
    }
}

cfg_rt! {
    /// 提前强制移除预算限制。
    ///
    /// 返回移除前的剩余预算。
    pub(crate) fn stop() -> Budget {
        context::budget(|cell| {
            let prev = cell.get();
            cell.set(Budget::unconstrained());
            prev
        }).unwrap_or(Budget::unconstrained())
    }
}

cfg_coop! {
    use pin_project_lite::pin_project;
    use std::cell::Cell;
    use std::future::Future;
    use std::marker::PhantomData;
    use std::pin::Pin;
    use std::task::{ready, Context, Poll};

    /// [`poll_proceed`] 方法返回的值。
    #[derive(Debug)]
    #[must_use]
    pub struct RestoreOnPending(Cell<Budget>, PhantomData<*mut ()>);

    impl RestoreOnPending {
        fn new(budget: Budget) -> Self {
            RestoreOnPending(
                Cell::new(budget),
                PhantomData,
            )
        }

        /// 标记获得此 `RestoreOnPending` 的任务已经取得进展。
        /// 这样在该值被丢弃时，任务预算不会恢复到获取它之前的值。
        pub fn made_progress(&self) {
            self.0.set(Budget::unconstrained());
        }
    }

    impl Drop for RestoreOnPending {
        fn drop(&mut self) {
            // 如果预算本来不受限制，或任务已经取得进展，则不要重置预算。
            // 两种情况都会表示为记住的预算不受限制。
            let budget = self.0.get();
            if !budget.is_unconstrained() {
                let _ = context::budget(|cell| {
                    cell.set(budget);
                });
            }
        }
    }

    /// 递减任务预算；如果预算已耗尽，则返回 [`Poll::Pending`]。
    /// 这表示任务应让出给调度器。否则返回 [`RestoreOnPending`]，调用者可用它提交本次预算消耗。
    ///
    /// 返回的 [`RestoreOnPending`] 被丢弃时会把预算恢复到旧值，
    /// 除非调用者先调用 [`RestoreOnPending::made_progress`]。
    /// 如果调用 [`poll_proceed`] 后确实取得了进展，调用者负责调用该方法。
    /// 自动恢复预算可以确保任务还有机会通过其他路径取得进展。
    ///
    /// 注意，[`RestoreOnPending`] 会把预算恢复为 **调用 [`poll_proceed`] 前** 的状态。
    /// 因此，如果 [`poll_proceed`] 返回后到 [`RestoreOnPending`] 被丢弃前预算又被调整，
    /// 除非调用者标记已经取得进展，否则这些调整会被抹掉。
    ///
    /// # 示例
    ///
    /// 此示例包装 `futures::channel::mpsc::UnboundedReceiver`，让它与 Tokio 调度器协作。
    /// 每次收到值时都会消耗任务预算；如果没有可用预算，任务会让出给调度器。
    ///
    /// ```
    /// use std::pin::Pin;
    /// use std::task::{ready, Context, Poll};
    /// use tokio::task::coop;
    /// use futures::stream::{Stream, StreamExt};
    /// use futures::channel::mpsc::UnboundedReceiver;
    ///
    /// struct CoopUnboundedReceiver<T> {
    ///    receiver: UnboundedReceiver<T>,
    /// }
    ///
    /// impl<T> Stream for CoopUnboundedReceiver<T> {
    ///     type Item = T;
    ///     fn poll_next(
    ///         mut self: Pin<&mut Self>,
    ///         cx: &mut Context<'_>
    ///     ) -> Poll<Option<T>> {
    ///         let coop = ready!(coop::poll_proceed(cx));
    ///         match self.receiver.poll_next_unpin(cx) {
    ///             Poll::Ready(v) => {
    ///                 // 已收到一个值，因此提交预算消耗。
    ///                 coop.made_progress();
    ///                 Poll::Ready(v)
    ///             }
    ///             Poll::Pending => Poll::Pending,
    ///        }
    ///     }
    /// }
    /// ```
    #[inline]
    pub fn poll_proceed(cx: &mut Context<'_>) -> Poll<RestoreOnPending> {
        context::budget(|cell| {
            let mut budget = cell.get();

            let decrement = budget.decrement();

            if decrement.success {
                let restore = RestoreOnPending::new(cell.get());
                cell.set(budget);

                // 避免重复计数。
                if decrement.hit_zero {
                    inc_budget_forced_yield_count();
                }

                Poll::Ready(restore)
            } else {
                register_waker(cx);
                Poll::Pending
            }
        }).unwrap_or(Poll::Ready(RestoreOnPending::new(Budget::unconstrained())))
    }

    /// 如果当前任务还有可消耗预算，则返回 `Poll::Ready`；否则返回 `Poll::Pending`。
    ///
    /// 与 `poll_proceed` 不同，此方法不会消耗预算，只用于 poll 预算是否可用。
    #[inline]
    pub(crate) fn poll_budget_available(cx: &mut Context<'_>) -> Poll<()> {
        if has_budget_remaining() {
            Poll::Ready(())
        } else {
            register_waker(cx);

            Poll::Pending
        }
    }

    cfg_rt! {
        cfg_unstable_metrics! {
            #[inline(always)]
            fn inc_budget_forced_yield_count() {
                let _ = context::with_current(|handle| {
                    handle.scheduler_metrics().inc_budget_forced_yield_count();
                });
            }
        }

        cfg_not_unstable_metrics! {
            #[inline(always)]
            fn inc_budget_forced_yield_count() {}
        }

        fn register_waker(cx: &mut Context<'_>) {
            context::defer(cx.waker());
        }
    }

    cfg_not_rt! {
        #[inline(always)]
        fn inc_budget_forced_yield_count() {}

        fn register_waker(cx: &mut Context<'_>) {
            cx.waker().wake_by_ref()
        }
    }

    impl Budget {
        /// 递减预算。成功时返回 `true`；剩余预算不足时递减失败。
        fn decrement(&mut self) -> BudgetDecrement {
            if let Some(num) = &mut self.0 {
                if *num > 0 {
                    *num -= 1;

                    let hit_zero = *num == 0;

                    BudgetDecrement { success: true, hit_zero }
                } else {
                    BudgetDecrement { success: false, hit_zero: false }
                }
            } else {
                BudgetDecrement { success: true, hit_zero: false }
            }
        }

        fn is_unconstrained(self) -> bool {
            self.0.is_none()
        }
    }

    pin_project! {
        /// 由 [`cooperative`] 创建、用于确保协作式调度的 future 包装器。
        #[must_use = "futures do nothing unless polled"]
        pub struct Coop<F: Future> {
            #[pin]
            pub(crate) fut: F,
        }
    }

    impl<F: Future> Future for Coop<F> {
        type Output = F::Output;

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let coop = ready!(poll_proceed(cx));
            let me = self.project();
            if let Poll::Ready(ret) = me.fut.poll(cx) {
                coop.made_progress();
                Poll::Ready(ret)
            } else {
                Poll::Pending
            }
        }
    }

    /// 创建一个包装 future，使内部 future 与 Tokio 调度器协作。
    ///
    /// 被 poll 时，包装器会先调用 [`poll_proceed`] 消耗任务预算；如果预算已经耗尽，则立即让出。
    /// 如果还有预算，则继续 poll 内部 future。
    /// 如果内部 future 解析为最终值，会通过 [`RestoreOnPending::made_progress`] 提交预算消耗。
    ///
    /// # 示例
    ///
    /// 对 [`tokio::sync::mpsc`](crate::sync::mpsc) channel 的 `Receiver` 调用 `recv` 时，
    /// 返回下一个值会自动消耗任务预算。因此，使用 Tokio mpsc channel 的任务会自动参与协作式调度。
    ///
    /// 如果改用 [`futures::channel::mpsc`](https://docs.rs/futures/latest/futures/channel/mpsc/index.html)，
    /// 则不会自动消耗任务预算。此示例展示如何使用 `cooperative`，
    /// 让 `futures::channel::mpsc` channel 像 Tokio channel 一样与调度器协作。
    ///
    /// ```
    /// use tokio::task::coop::cooperative;
    /// use futures::channel::mpsc::Receiver;
    /// use futures::stream::StreamExt;
    ///
    /// async fn receive_next<T>(receiver: &mut Receiver<T>) -> Option<T> {
    ///     // 使用 `StreamExt::next` 获取一个解析为下一个值的 `Future`。
    ///     let recv_future = receiver.next();
    ///     // 用协作式包装器包裹它。
    ///     let coop_future = cooperative(recv_future);
    ///     // 等待包装后的 future。
    ///     coop_future.await
    /// }
    #[inline]
    pub fn cooperative<F: Future>(fut: F) -> Coop<F> {
        Coop { fut }
    }
}

#[cfg(all(test, not(loom)))]
mod test {
    use super::*;

    #[cfg(all(target_family = "wasm", not(target_os = "wasi")))]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    fn get() -> Budget {
        context::budget(|cell| cell.get()).unwrap_or(Budget::unconstrained())
    }

    #[test]
    fn budgeting() {
        use std::future::poll_fn;
        use tokio_test::*;

        assert!(get().0.is_none());

        let coop = assert_ready!(task::spawn(()).enter(|cx, _| poll_proceed(cx)));

        assert!(get().0.is_none());
        drop(coop);
        assert!(get().0.is_none());

        budget(|| {
            assert_eq!(get().0, Budget::initial().0);

            let coop = assert_ready!(task::spawn(()).enter(|cx, _| poll_proceed(cx)));
            assert_eq!(get().0.unwrap(), Budget::initial().0.unwrap() - 1);
            drop(coop);
            // 没有取得进展。
            assert_eq!(get().0, Budget::initial().0);

            let coop = assert_ready!(task::spawn(()).enter(|cx, _| poll_proceed(cx)));
            assert_eq!(get().0.unwrap(), Budget::initial().0.unwrap() - 1);
            coop.made_progress();
            drop(coop);
            // 已经取得进展。
            assert_eq!(get().0.unwrap(), Budget::initial().0.unwrap() - 1);

            let coop = assert_ready!(task::spawn(()).enter(|cx, _| poll_proceed(cx)));
            assert_eq!(get().0.unwrap(), Budget::initial().0.unwrap() - 2);
            coop.made_progress();
            drop(coop);
            assert_eq!(get().0.unwrap(), Budget::initial().0.unwrap() - 2);

            budget(|| {
                assert_eq!(get().0, Budget::initial().0);

                let coop = assert_ready!(task::spawn(()).enter(|cx, _| poll_proceed(cx)));
                assert_eq!(get().0.unwrap(), Budget::initial().0.unwrap() - 1);
                coop.made_progress();
                drop(coop);
                assert_eq!(get().0.unwrap(), Budget::initial().0.unwrap() - 1);
            });

            assert_eq!(get().0.unwrap(), Budget::initial().0.unwrap() - 2);
        });

        assert!(get().0.is_none());

        budget(|| {
            let n = get().0.unwrap();

            for _ in 0..n {
                let coop = assert_ready!(task::spawn(()).enter(|cx, _| poll_proceed(cx)));
                coop.made_progress();
            }

            let mut task = task::spawn(poll_fn(|cx| {
                let coop = std::task::ready!(poll_proceed(cx));
                coop.made_progress();
                Poll::Ready(())
            }));

            assert_pending!(task.poll());
        });
    }
}
