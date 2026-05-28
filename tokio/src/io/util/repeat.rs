use bytes::BufMut;

use crate::io::util::poll_proceed_and_make_progress;
use crate::io::{AsyncRead, ReadBuf};

use std::io;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

cfg_io_util! {
    /// 会无限重复同一个字节的异步读取端。
    ///
    /// 该结构体通常由 [`repeat`][repeat] 创建。每次读取都会用配置好的字节填满调用方
    /// 提供的剩余缓冲区，因此它不会自然返回 EOF。
    ///
    /// 这是 [`std::io::Repeat`][std] 的异步版本。
    ///
    /// [repeat]: fn@repeat
    /// [std]: std::io::Repeat
    #[derive(Debug)]
    pub struct Repeat {
        byte: u8,
    }

    /// 创建一个无限重复指定字节的异步读取端。
    ///
    /// 对该读取端的所有读取都会立即成功，并用给定字节填充目标缓冲区的剩余部分。
    /// 如果调用方传入空缓冲区，本次读取也会成功完成但不会写入字节。
    ///
    /// 这是 [`std::io::repeat`][std] 的异步版本。
    ///
    /// [std]: std::io::repeat
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::io::{self, AsyncReadExt};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut buffer = [0; 3];
    /// io::repeat(0b101).read_exact(&mut buffer).await.unwrap();
    /// assert_eq!(buffer, [0b101, 0b101, 0b101]);
    /// # }
    /// ```
    pub fn repeat(byte: u8) -> Repeat {
        Repeat { byte }
    }
}

impl AsyncRead for Repeat {
    #[inline]
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        ready!(crate::trace::trace_leaf(cx));
        ready!(poll_proceed_and_make_progress(cx));
        buf.put_bytes(self.byte, buf.remaining());
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assert_unpin() {
        crate::is_unpin::<Repeat>();
    }
}
