use crate::Stream;
use pin_project_lite::pin_project;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncBufRead, Lines};

pin_project! {
    /// 将 [`tokio::io::Lines`] 适配为 [`Stream`] 的包装器。
    ///
    /// `Lines` 来自 `AsyncBufReadExt::lines()`，按行切分异步读取流。`LinesStream` 把它的
    /// `next_line().await` 封装成 `Stream`，逐行产出 `io::Result<String>`。
    ///
    /// 每个产出项是**已去除行尾换行符**（`\n` 或 `\r\n`）的一行文本；读到 EOF 返回
    /// `None`。`Item` 是 `String`，因此输入必须是合法 UTF-8，否则产出 `Err`。
    /// 与 `SplitStream`（产出裸 `Vec<u8>`）的区别正在于此。
    ///
    /// # Example
    ///
    /// ```
    /// use tokio::io::AsyncBufReadExt;
    /// use tokio_stream::wrappers::LinesStream;
    /// use tokio_stream::StreamExt;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> std::io::Result<()> {
    /// let input = b"Hello\nWorld\n";
    /// let mut stream = LinesStream::new(input.lines());
    /// while let Some(line) = stream.next().await {
    ///     println!("{}", line?);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`tokio::io::Lines`]: struct@tokio::io::Lines
    /// [`Stream`]: trait@crate::Stream
    #[derive(Debug)]
    #[cfg_attr(docsrs, doc(cfg(feature = "io-util")))]
    pub struct LinesStream<R> {
        #[pin]
        inner: Lines<R>,
    }
}

impl<R> LinesStream<R> {
    /// 创建一个 `LinesStream`。
    pub fn new(lines: Lines<R>) -> Self {
        Self { inner: lines }
    }

    /// 取回内部的 `Lines`。
    pub fn into_inner(self) -> Lines<R> {
        self.inner
    }

    /// 获取内部 `Lines<R>` 的固定（pinned）可变引用。
    pub fn as_pin_mut(self: Pin<&mut Self>) -> Pin<&mut Lines<R>> {
        self.project().inner
    }
}

impl<R: AsyncBufRead> Stream for LinesStream<R> {
    type Item = io::Result<String>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project()
            .inner
            .poll_next_line(cx)
            .map(Result::transpose)
    }
}

impl<R> AsRef<Lines<R>> for LinesStream<R> {
    fn as_ref(&self) -> &Lines<R> {
        &self.inner
    }
}

impl<R> AsMut<Lines<R>> for LinesStream<R> {
    fn as_mut(&mut self) -> &mut Lines<R> {
        &mut self.inner
    }
}
