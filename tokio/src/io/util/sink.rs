use crate::io::util::poll_proceed_and_make_progress;
use crate::io::AsyncWrite;

use std::fmt;
use std::io;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

cfg_io_util! {
    /// 会把所有写入数据丢弃的异步写入端。
    ///
    /// 该结构体通常由 [`sink`][sink] 创建。它适合需要一个成功消费所有字节、
    /// 但不关心内容的写入目标，例如测试、统计写入长度或占位输出端。
    ///
    /// 这是 [`std::io::Sink`][std] 的异步版本。
    ///
    /// [sink]: sink()
    /// [std]: std::io::Sink
    pub struct Sink {
        _p: (),
    }

    /// 创建一个会成功消费所有数据的异步写入端。
    ///
    /// 对返回值调用 [`poll_write`] 总会返回 `Poll::Ready(Ok(buf.len()))`，
    /// 且不会检查缓冲区内容。刷新和关闭也会立即成功，但仍会经过 Tokio 的跟踪和协作
    /// 预算路径，避免在紧密循环中绕过调度。
    ///
    /// 这是 [`std::io::sink`][std] 的异步版本。
    ///
    /// [`poll_write`]: crate::io::AsyncWrite::poll_write()
    /// [std]: std::io::sink
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::io::{self, AsyncWriteExt};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> io::Result<()> {
    /// let buffer = vec![1, 2, 3, 5, 8];
    /// let num_bytes = io::sink().write(&buffer).await?;
    /// assert_eq!(num_bytes, 5);
    /// Ok(())
    /// # }
    /// ```
    pub fn sink() -> Sink {
        Sink { _p: () }
    }
}

impl AsyncWrite for Sink {
    #[inline]
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        ready!(crate::trace::trace_leaf(cx));
        ready!(poll_proceed_and_make_progress(cx));
        Poll::Ready(Ok(buf.len()))
    }

    #[inline]
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        ready!(crate::trace::trace_leaf(cx));
        ready!(poll_proceed_and_make_progress(cx));
        Poll::Ready(Ok(()))
    }

    #[inline]
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        ready!(crate::trace::trace_leaf(cx));
        ready!(poll_proceed_and_make_progress(cx));
        Poll::Ready(Ok(()))
    }
}

impl fmt::Debug for Sink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad("Sink { .. }")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assert_unpin() {
        crate::is_unpin::<Sink>();
    }
}
