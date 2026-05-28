use crate::io::AsyncWrite;

use pin_project_lite::pin_project;
use std::future::Future;
use std::io;
use std::marker::PhantomPinned;
use std::pin::Pin;
use std::task::{Context, Poll};

pin_project! {
    /// 用于完全刷新 I/O 对象的异步值。
    ///
    /// 由 [`AsyncWriteExt::flush`][flush] 创建。该类型只保存对写入端的可变借用，
    /// 每次轮询都继续调用底层 `poll_flush`，直到所有内部缓冲数据被推进到底层目标。
    ///
    /// [flush]: crate::io::AsyncWriteExt::flush
    #[derive(Debug)]
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct Flush<'a, A: ?Sized> {
        a: &'a mut A,
        // 让该异步值保持 `!Unpin`，与异步特征方法生成的 `Future` 行为兼容。
        #[pin]
        _pin: PhantomPinned,
    }
}

/// 创建一个完全刷新 I/O 对象的异步值。
pub(super) fn flush<A>(a: &mut A) -> Flush<'_, A>
where
    A: AsyncWrite + Unpin + ?Sized,
{
    Flush {
        a,
        _pin: PhantomPinned,
    }
}

impl<A> Future for Flush<'_, A>
where
    A: AsyncWrite + Unpin + ?Sized,
{
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let me = self.project();
        Pin::new(&mut *me.a).poll_flush(cx)
    }
}
