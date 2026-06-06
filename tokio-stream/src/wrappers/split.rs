use crate::Stream;
use pin_project_lite::pin_project;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncBufRead, Split};

pin_project! {
    /// 将 [`tokio::io::Split`] 适配为 [`Stream`] 的包装器。
    ///
    /// `Split` 来自 `AsyncBufReadExt::split(byte)`，按指定分隔字节切分异步读取流。
    /// `SplitStream` 把它的 `next_segment().await` 封装成 `Stream`，逐段产出
    /// `io::Result<Vec<u8>>`。
    ///
    /// 每个产出项是**不含分隔符**的字节段；读到末尾返回 `None`。注意 `Item` 是裸
    /// `Vec<u8>` 而非 `String`，不做 UTF-8 校验，适合处理二进制或非文本分隔数据。
    /// `poll_next` 内部通过 `Result::transpose` 把 `Result<Option<_>>` 转成
    /// `Option<Result<_>>` 以契合 `Stream` 约定。
    ///
    /// # Example
    ///
    /// ```
    /// use tokio::io::AsyncBufReadExt;
    /// use tokio_stream::{StreamExt, wrappers::SplitStream};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> std::io::Result<()> {
    /// let input = "Hello\nWorld\n".as_bytes();
    /// let lines = AsyncBufReadExt::split(input, b'\n');
    ///
    /// let mut stream = SplitStream::new(lines);
    /// while let Some(line) = stream.next().await {
    ///     println!("length = {}", line?.len())
    /// }
    /// # Ok(())
    /// # }
    /// ```
    /// [`tokio::io::Split`]: struct@tokio::io::Split
    /// [`Stream`]: trait@crate::Stream
    #[derive(Debug)]
    #[cfg_attr(docsrs, doc(cfg(feature = "io-util")))]
    pub struct SplitStream<R> {
        #[pin]
        inner: Split<R>,
    }
}

impl<R> SplitStream<R> {
    /// 创建一个 `SplitStream`。
    pub fn new(split: Split<R>) -> Self {
        Self { inner: split }
    }

    /// 取回内部的 `Split`。
    pub fn into_inner(self) -> Split<R> {
        self.inner
    }

    /// 获取内部 `Split<R>` 的固定（pinned）可变引用。
    pub fn as_pin_mut(self: Pin<&mut Self>) -> Pin<&mut Split<R>> {
        self.project().inner
    }
}

impl<R: AsyncBufRead> Stream for SplitStream<R> {
    type Item = io::Result<Vec<u8>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project()
            .inner
            .poll_next_segment(cx)
            .map(Result::transpose)
    }
}

impl<R> AsRef<Split<R>> for SplitStream<R> {
    fn as_ref(&self) -> &Split<R> {
        &self.inner
    }
}

impl<R> AsMut<Split<R>> for SplitStream<R> {
    fn as_mut(&mut self) -> &mut Split<R> {
        &mut self.inner
    }
}
