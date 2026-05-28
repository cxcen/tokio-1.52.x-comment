use crate::io::util::read_until::read_until_internal;
use crate::io::AsyncBufRead;

use pin_project_lite::pin_project;
use std::io;
use std::mem;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

pin_project! {
    /// [`split`](crate::io::AsyncBufReadExt::split) 方法返回的分段读取适配器。
    ///
    /// `Split` 会按指定分隔字节切分输入，返回的每个片段不包含分隔符本身。
    /// 如果需要把它作为 `Stream` 使用，可以通过 [`SplitStream`] 包装。
    ///
    /// [`SplitStream`]: https://docs.rs/tokio-stream/0.1/tokio_stream/wrappers/struct.SplitStream.html
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    #[cfg_attr(docsrs, doc(cfg(feature = "io-util")))]
    pub struct Split<R> {
        #[pin]
        reader: R,
        buf: Vec<u8>,
        delim: u8,
        read: usize,
    }
}

pub(crate) fn split<R>(reader: R, delim: u8) -> Split<R>
where
    R: AsyncBufRead,
{
    Split {
        reader,
        buf: Vec::new(),
        delim,
        read: 0,
    }
}

impl<R> Split<R>
where
    R: AsyncBufRead + Unpin,
{
    /// 返回流中的下一个片段。
    ///
    /// # 示例
    ///
    /// ```
    /// # use tokio::io::AsyncBufRead;
    /// use tokio::io::AsyncBufReadExt;
    ///
    /// # async fn dox(my_buf_read: impl AsyncBufRead + Unpin) -> std::io::Result<()> {
    /// let mut segments = my_buf_read.split(b'f');
    ///
    /// while let Some(segment) = segments.next_segment().await? {
    ///     println!("length = {}", segment.len())
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn next_segment(&mut self) -> io::Result<Option<Vec<u8>>> {
        use std::future::poll_fn;

        poll_fn(|cx| Pin::new(&mut *self).poll_next_segment(cx)).await
    }
}

impl<R> Split<R>
where
    R: AsyncBufRead,
{
    /// 轮询流中的下一个片段。
    ///
    /// 返回值含义如下：
    ///
    /// - `Poll::Pending`：下一个片段尚不可用。
    /// - `Poll::Ready(Ok(Some(segment)))`：已经读取到下一个片段。
    /// - `Poll::Ready(Ok(None))`：底层读取端到达 EOF，且没有剩余片段。
    /// - `Poll::Ready(Err(err))`：读取下一个片段期间发生 I/O 错误。
    ///
    /// 返回 `Poll::Pending` 时，传入 [`Context`] 中的 `Waker` 会被注册到底层 I/O
    /// 资源上；当更多字节可读时任务会被唤醒。
    ///
    /// 多次调用 `poll_next_segment` 时，只保留最近一次调用提供的 `Waker`。
    pub fn poll_next_segment(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<Option<Vec<u8>>>> {
        let me = self.project();

        let n = ready!(read_until_internal(
            me.reader, cx, *me.delim, me.buf, me.read,
        ))?;
        // `read_until_internal` 找到分隔符或 EOF 后会把 `me.read` 重置为 0。
        debug_assert_eq!(*me.read, 0);

        if n == 0 && me.buf.is_empty() {
            return Poll::Ready(Ok(None));
        }

        if me.buf.last() == Some(me.delim) {
            me.buf.pop();
        }

        Poll::Ready(Ok(Some(mem::take(me.buf))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assert_unpin() {
        crate::is_unpin::<Split<()>>();
    }
}
