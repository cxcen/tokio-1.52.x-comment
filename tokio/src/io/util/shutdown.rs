use crate::io::AsyncWrite;

use pin_project_lite::pin_project;
use std::future::Future;
use std::io;
use std::marker::PhantomPinned;
use std::pin::Pin;
use std::task::{Context, Poll};

pin_project! {
    /// 用于关闭 I/O 对象的异步值。
    ///
    /// 由 [`AsyncWriteExt::shutdown`][shutdown] 创建。轮询时会把关闭请求转发给
    /// 底层 [`AsyncWrite::poll_shutdown`](crate::io::AsyncWrite::poll_shutdown)，
    /// 因而关闭过程可以跨多个 `poll` 分步完成。
    /// [shutdown]: [`crate::io::AsyncWriteExt::shutdown`]
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    #[derive(Debug)]
    pub struct Shutdown<'a, A: ?Sized> {
        a: &'a mut A,
        // 让该异步值保持 `!Unpin`，与异步特征方法生成的 `Future` 行为兼容。
        #[pin]
        _pin: PhantomPinned,
    }
}

/// 创建一个推进 I/O 对象关闭流程的异步值。
pub(super) fn shutdown<A>(a: &mut A) -> Shutdown<'_, A>
where
    A: AsyncWrite + Unpin + ?Sized,
{
    Shutdown {
        a,
        _pin: PhantomPinned,
    }
}

impl<A> Future for Shutdown<'_, A>
where
    A: AsyncWrite + Unpin + ?Sized,
{
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let me = self.project();
        Pin::new(me.a).poll_shutdown(cx)
    }
}
