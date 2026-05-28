use crate::io::{AsyncBufRead, AsyncWrite};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

cfg_io_util! {
    /// 将读取端的全部内容异步复制到写入端的异步值。
    ///
    /// 该结构体通常由 [`copy_buf`][copy_buf] 创建。它直接使用
    /// [`AsyncBufRead::poll_fill_buf`] 暴露的内部缓冲区，避免额外分配中转缓冲区。
    ///
    /// [copy_buf]: copy_buf()
    #[derive(Debug)]
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    struct CopyBuf<'a, R: ?Sized, W: ?Sized> {
        reader: &'a mut R,
        writer: &'a mut W,
        amt: u64,
    }

    /// 异步地把读取端的全部内容复制到写入端。
    ///
    /// 返回的异步值会持续从 `reader` 取得已缓冲数据，并以流式方式写入 `writer`，
    /// 直到读取端返回 EOF 或任一方向出错。
    ///
    /// 成功时返回从 `reader` 复制到 `writer` 的总字节数。遇到 EOF 时，会先刷新
    /// 写入端，再返回累计值。
    ///
    /// 对已经实现 [`AsyncBufRead`] 的读取端来说，这是 [`tokio::io::copy`] 的无额外
    /// 缓冲区分配版本，因为 [`AsyncBufRead`] 允许直接访问读取端内部缓冲区。
    ///
    /// # 何时优先使用异步替代方案而不是 `SyncIoBridge`
    ///
    /// 如果目标是把异步读取端接给同步消费者（例如哈希器或压缩器），优先考虑使用
    /// 现成的异步替代方案，而不是用 [`SyncIoBridge`] 包装读取端。关于哈希、压缩
    /// 和数据解析的细节可参考 [`SyncIoBridge`] 文档。
    ///
    /// [`tokio::io::copy`]: crate::io::copy
    /// [`AsyncBufRead`]: crate::io::AsyncBufRead
    /// [`SyncIoBridge`]: https://docs.rs/tokio-util/latest/tokio_util/io/struct.SyncIoBridge.html
    ///
    /// # 错误
    ///
    /// 任何一次 `poll_fill_buf`、`poll_write` 或最终 `poll_flush` 返回错误时，
    /// 该异步值都会立即以该错误完成。已经写出的字节不会回滚。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::io;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let mut reader: &[u8] = b"hello";
    /// let mut writer: Vec<u8> = vec![];
    ///
    /// io::copy_buf(&mut reader, &mut writer).await?;
    ///
    /// assert_eq!(b"hello", &writer[..]);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn copy_buf<'a, R, W>(reader: &'a mut R, writer: &'a mut W) -> io::Result<u64>
    where
        R: AsyncBufRead + Unpin + ?Sized,
        W: AsyncWrite + Unpin + ?Sized,
    {
        CopyBuf {
            reader,
            writer,
            amt: 0,
        }.await
    }
}

impl<R, W> Future for CopyBuf<'_, R, W>
where
    R: AsyncBufRead + Unpin + ?Sized,
    W: AsyncWrite + Unpin + ?Sized,
{
    type Output = io::Result<u64>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        loop {
            let me = &mut *self;
            let buffer = ready!(Pin::new(&mut *me.reader).poll_fill_buf(cx))?;
            if buffer.is_empty() {
                ready!(Pin::new(&mut self.writer).poll_flush(cx))?;
                return Poll::Ready(Ok(self.amt));
            }

            let i = ready!(Pin::new(&mut *me.writer).poll_write(cx, buffer))?;
            if i == 0 {
                return Poll::Ready(Err(std::io::ErrorKind::WriteZero.into()));
            }
            self.amt += i as u64;
            Pin::new(&mut *self.reader).consume(i);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assert_unpin() {
        use std::marker::PhantomPinned;
        crate::is_unpin::<CopyBuf<'_, PhantomPinned, PhantomPinned>>();
    }
}
