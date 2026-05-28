use crate::io::util::read_line::read_line_internal;
use crate::io::AsyncBufRead;

use pin_project_lite::pin_project;
use std::io;
use std::mem;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

pin_project! {
    /// 从 [`AsyncBufRead`] 中按行读取字符串的流式适配器。
    ///
    /// `Lines` 每次返回一行，不包含行尾的 `\n`，并会在存在 `\r\n` 时一并去掉
    /// `\r`。如果需要把它作为 `Stream` 使用，可以通过 [`LinesStream`] 包装。
    ///
    /// 该类型通常由 [`lines`] 方法创建。
    ///
    /// [`AsyncBufRead`]: crate::io::AsyncBufRead
    /// [`LinesStream`]: https://docs.rs/tokio-stream/0.1/tokio_stream/wrappers/struct.LinesStream.html
    /// [`lines`]: crate::io::AsyncBufReadExt::lines
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    #[cfg_attr(docsrs, doc(cfg(feature = "io-util")))]
    pub struct Lines<R> {
        #[pin]
        reader: R,
        buf: String,
        bytes: Vec<u8>,
        read: usize,
    }
}

pub(crate) fn lines<R>(reader: R) -> Lines<R>
where
    R: AsyncBufRead,
{
    Lines {
        reader,
        buf: String::new(),
        bytes: Vec::new(),
        read: 0,
    }
}

impl<R> Lines<R>
where
    R: AsyncBufRead + Unpin,
{
    /// 返回流中的下一行。
    ///
    /// # 取消安全性
    ///
    /// 该方法是取消安全的。取消等待不会丢弃已经保存在内部缓冲区中的字节；
    /// 下次调用会继续解析同一行。
    ///
    /// # 示例
    ///
    /// ```
    /// # use tokio::io::AsyncBufRead;
    /// use tokio::io::AsyncBufReadExt;
    ///
    /// # async fn dox(my_buf_read: impl AsyncBufRead + Unpin) -> std::io::Result<()> {
    /// let mut lines = my_buf_read.lines();
    ///
    /// while let Some(line) = lines.next_line().await? {
    ///     println!("length = {}", line.len())
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn next_line(&mut self) -> io::Result<Option<String>> {
        use std::future::poll_fn;

        poll_fn(|cx| Pin::new(&mut *self).poll_next_line(cx)).await
    }

    /// 获取底层读取端的可变引用。
    pub fn get_mut(&mut self) -> &mut R {
        &mut self.reader
    }

    /// 获取底层读取端的共享引用。
    pub fn get_ref(&mut self) -> &R {
        &self.reader
    }

    /// 拆开 `Lines<R>`，返回底层读取端。
    ///
    /// 注意：内部缓冲区中尚未返回的数据会被丢弃。因此之后直接读取底层对象时，
    /// 可能看不到已经被 `Lines` 预读但尚未交给调用方的数据。
    pub fn into_inner(self) -> R {
        self.reader
    }
}

impl<R> Lines<R>
where
    R: AsyncBufRead,
{
    /// 轮询流中的下一行。
    ///
    /// 返回值含义如下：
    ///
    /// - `Poll::Pending`：下一行尚不可用。
    /// - `Poll::Ready(Ok(Some(line)))`：已经读取到下一行。
    /// - `Poll::Ready(Ok(None))`：底层读取端到达 EOF，且没有剩余行。
    /// - `Poll::Ready(Err(err))`：读取下一行期间发生 I/O 错误或 UTF-8 错误。
    ///
    /// 返回 `Poll::Pending` 时，传入 [`Context`] 中的 `Waker` 会被注册到底层 I/O
    /// 资源上；当更多字节可读时任务会被唤醒。多次调用 `poll_next_line` 时，只保留
    /// 最近一次调用提供的 `Waker`。
    pub fn poll_next_line(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<Option<String>>> {
        let me = self.project();

        let n = ready!(read_line_internal(me.reader, cx, me.buf, me.bytes, me.read))?;
        debug_assert_eq!(*me.read, 0);

        if n == 0 && me.buf.is_empty() {
            return Poll::Ready(Ok(None));
        }

        if me.buf.ends_with('\n') {
            me.buf.pop();

            if me.buf.ends_with('\r') {
                me.buf.pop();
            }
        }

        Poll::Ready(Ok(Some(mem::take(me.buf))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assert_unpin() {
        crate::is_unpin::<Lines<()>>();
    }
}
