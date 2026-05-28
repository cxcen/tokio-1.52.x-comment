//! 内部三路 `try_join` 异步值。
//!
//! 该组合器用于同时等待三个输出为 `Result` 的异步值。任一分支返回 `Err` 时会立即返回该错误；
//! 三个分支都返回 `Ok` 时才会移动出各自输出并组成三元组。未完成或未取走的子异步值
//! 会随 `TryJoin3` 一起析构，因此错误提前返回会取消其它尚未完成的分支。

use crate::future::maybe_done::{maybe_done, MaybeDone};

use pin_project_lite::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

pub(crate) fn try_join3<T1, F1, T2, F2, T3, F3, E>(
    future1: F1,
    future2: F2,
    future3: F3,
) -> TryJoin3<F1, F2, F3>
where
    F1: Future<Output = Result<T1, E>>,
    F2: Future<Output = Result<T2, E>>,
    F3: Future<Output = Result<T3, E>>,
{
    // 每个分支都先包装成 `MaybeDone`，这样完成的输出可以留在原位置，
    // 等所有分支都成功后再一次性移动出来。
    TryJoin3 {
        future1: maybe_done(future1),
        future2: maybe_done(future2),
        future3: maybe_done(future3),
    }
}

pin_project! {
    /// 保存三个被 join 的异步值。
    ///
    /// 字段必须被 pin 投影，因为子异步值在 poll 过程中不能移动。
    /// `MaybeDone` 负责把“未完成异步值”和“已完成输出”统一放在同一个字段位置。
    pub(crate) struct TryJoin3<F1, F2, F3>
    where
        F1: Future,
        F2: Future,
        F3: Future,
    {
        /// 第一个分支；完成后输出保存在 `MaybeDone::Done` 中。
        #[pin]
        future1: MaybeDone<F1>,
        /// 第二个分支；错误会让整个组合器提前返回。
        #[pin]
        future2: MaybeDone<F2>,
        /// 第三个分支；只有三个分支都成功时才会取走输出。
        #[pin]
        future3: MaybeDone<F3>,
    }
}

impl<T1, F1, T2, F2, T3, F3, E> Future for TryJoin3<F1, F2, F3>
where
    F1: Future<Output = Result<T1, E>>,
    F2: Future<Output = Result<T2, E>>,
    F3: Future<Output = Result<T3, E>>,
{
    type Output = Result<(T1, T2, T3), E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // 假设本轮可以完成；任一分支 pending 时再置回 false。
        let mut all_done = true;

        let mut me = self.project();

        // 按固定顺序 poll 三个分支。完成的分支在后续 poll 中会立即 Ready，
        // 不会再次 poll 已经结束的内部异步值。
        if me.future1.as_mut().poll(cx).is_pending() {
            all_done = false;
        } else if me.future1.as_mut().output_mut().unwrap().is_err() {
            // 发现错误时立即移动出该错误并完成整个组合器。
            // 其它分支随后随 `TryJoin3` 析构，相当于被取消。
            return Poll::Ready(Err(me.future1.take_output().unwrap().err().unwrap()));
        }

        if me.future2.as_mut().poll(cx).is_pending() {
            all_done = false;
        } else if me.future2.as_mut().output_mut().unwrap().is_err() {
            // 同上：错误优先于等待其它分支完成，匹配 `try_join` 的短路语义。
            return Poll::Ready(Err(me.future2.take_output().unwrap().err().unwrap()));
        }

        if me.future3.as_mut().poll(cx).is_pending() {
            all_done = false;
        } else if me.future3.as_mut().output_mut().unwrap().is_err() {
            // 第三个分支返回错误时，也会取消其它尚未完成或尚未取走输出的分支。
            return Poll::Ready(Err(me.future3.take_output().unwrap().err().unwrap()));
        }

        if all_done {
            // 所有分支都已经完成且均为 `Ok`，此时可以按字段顺序取走输出。
            // `take_output` 会把每个 `MaybeDone` 置为 `Gone`，防止结果被重复移动。
            Poll::Ready(Ok((
                me.future1.take_output().unwrap().ok().unwrap(),
                me.future2.take_output().unwrap().ok().unwrap(),
                me.future3.take_output().unwrap().ok().unwrap(),
            )))
        } else {
            Poll::Pending
        }
    }
}
