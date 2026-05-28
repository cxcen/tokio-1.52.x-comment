//! [`MaybeDone`] 组合器的定义。
//!
//! 该组合器把一个异步值包装成三态状态机：尚未完成、已经保存输出、输出已经被取走。
//! join 类组合器可以先把多个子异步值都 poll 到完成，再按需要从 `Done` 状态中移动出输出。
//! 这样既能保留固定（pinning）约束，也能避免在结果被取走后再次访问已经移动的值。

use pin_project_lite::pin_project;
use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::task::{ready, Context, Poll};

pin_project! {
    /// 可能已经完成的异步值。
    ///
    /// `MaybeDone` 自身实现 [`Future<Output = ()>`](Future)，完成时只表示内部异步值已经
    /// 结束；真正的输出保存在 `Done` 变体中，必须通过 [`take_output`] 显式取走。
    ///
    /// [`take_output`]: MaybeDone::take_output
    #[derive(Debug)]
    #[project = MaybeDoneProj]
    #[project_replace = MaybeDoneProjReplace]
    // 保持枚举布局稳定，用于覆盖 Miri 中的投影/替换问题：
    // https://github.com/rust-lang/miri/issues/3780
    #[repr(C)]
    pub enum MaybeDone<Fut: Future> {
        /// 内部异步值尚未完成。
        ///
        /// 只有该字段会被固定；在 `poll` 返回 `Ready` 前不能移动它。
        Future { #[pin] future: Fut },
        /// 已完成异步值的输出。
        ///
        /// 进入该状态后，内部异步值已被消费，输出可以被借用或移动走。
        Done { output: Fut::Output },
        /// [`take_output`](MaybeDone::take_output) 取走结果后的空状态。
        ///
        /// 该状态防止同一个输出被重复移动；再次 poll 这种状态是调用方逻辑错误。
        Gone,
    }
}

/// 将异步值包装成 [`MaybeDone`]。
///
/// 入参实现 [`IntoFuture`]，因此可以接收异步值或可转换成异步值的值。
/// 包装后初始状态始终为 `Future`，输出只有在后续 poll 到 `Ready` 时才会存入 `Done`。
pub fn maybe_done<F: IntoFuture>(future: F) -> MaybeDone<F::IntoFuture> {
    MaybeDone::Future {
        future: future.into_future(),
    }
}

impl<Fut: Future> MaybeDone<Fut> {
    /// 返回内部异步值输出的可变引用。
    ///
    /// 只有当内部异步值已经完成且 [`take_output`](MaybeDone::take_output) 尚未取走输出时，
    /// 才会返回 [`Some`]。该方法不会推进异步值，也不会改变状态，适合 join 组合器先检查
    /// `Result` 是否为错误，再决定是否移动输出。
    pub fn output_mut(self: Pin<&mut Self>) -> Option<&mut Fut::Output> {
        match self.project() {
            MaybeDoneProj::Done { output } => Some(output),
            _ => None,
        }
    }

    /// 尝试在不继续 poll 的情况下取走 [`MaybeDone`] 中保存的输出。
    ///
    /// 只有 `Done` 状态会返回 [`Some`]。返回后状态会被替换成 `Gone`，表示输出所有权已经
    /// 转移给调用方。`Future` 和 `Gone` 状态都会返回 [`None`]，前者表示尚未完成，后者表示
    /// 输出已经被取走。
    #[inline]
    pub fn take_output(self: Pin<&mut Self>) -> Option<Fut::Output> {
        match *self {
            MaybeDone::Done { .. } => {}
            MaybeDone::Future { .. } | MaybeDone::Gone => return None,
        };
        if let MaybeDoneProjReplace::Done { output } = self.project_replace(MaybeDone::Gone) {
            Some(output)
        } else {
            unreachable!()
        }
    }
}

impl<Fut: Future> Future for MaybeDone<Fut> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let output = match self.as_mut().project() {
            // 只在 `Future` 状态 poll 内部异步值；若它仍 pending，保持原状态不变。
            MaybeDoneProj::Future { future } => ready!(future.poll(cx)),
            // `Done` 表示输出已经缓存，`MaybeDone` 作为异步值已经完成。
            MaybeDoneProj::Done { .. } => return Poll::Ready(()),
            // 输出被取走后再 poll 会让调用方误以为还有可用结果，因此直接 panic。
            MaybeDoneProj::Gone => panic!("MaybeDone polled after value taken"),
        };
        // 内部异步值已完成。`set` 会安全地丢弃原 `Future` 变体并保存输出。
        self.set(MaybeDone::Done { output });
        Poll::Ready(())
    }
}

// 覆盖 https://github.com/tokio-rs/tokio/issues/6729 中的 Miri 失败场景。
#[cfg(test)]
mod miri_tests {
    use super::maybe_done;

    use std::{
        future::Future,
        pin::Pin,
        sync::Arc,
        task::{Context, Poll, Wake},
    };

    struct ThingAdder<'a> {
        thing: &'a mut String,
    }

    impl Future for ThingAdder<'_> {
        type Output = ();

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            unsafe {
                *self.get_unchecked_mut().thing += ", world";
            }
            Poll::Pending
        }
    }

    #[test]
    fn maybe_done_miri() {
        let mut thing = "hello".to_owned();

        // 这里必须保留异步块（async block），才能触发原始 Miri 失败路径。
        #[allow(clippy::redundant_async_block)]
        let fut = async move { ThingAdder { thing: &mut thing }.await };

        let mut fut = maybe_done(fut);
        let mut fut = unsafe { Pin::new_unchecked(&mut fut) };

        let waker = Arc::new(DummyWaker).into();
        let mut ctx = Context::from_waker(&waker);
        assert_eq!(fut.as_mut().poll(&mut ctx), Poll::Pending);
        assert_eq!(fut.as_mut().poll(&mut ctx), Poll::Pending);
    }

    struct DummyWaker;

    impl Wake for DummyWaker {
        fn wake(self: Arc<Self>) {}
    }
}
