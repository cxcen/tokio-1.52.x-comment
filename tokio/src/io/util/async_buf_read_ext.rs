use crate::io::util::fill_buf::{fill_buf, FillBuf};
use crate::io::util::lines::{lines, Lines};
use crate::io::util::read_line::{read_line, ReadLine};
use crate::io::util::read_until::{read_until, ReadUntil};
use crate::io::util::split::{split, Split};
use crate::io::AsyncBufRead;

cfg_io_util! {
    /// 为 [`AsyncBufRead`] 类型补充面向分隔符和行读取的便捷方法。
    ///
    /// 这些方法建立在 `poll_fill_buf` / `consume` 协议之上：读取逻辑会先借用内部缓冲区，
    /// 在确认要提交多少字节后再推进消费位置。因此，取消安全性取决于方法是否已经把
    /// 部分数据移动到调用方提供的缓冲区，或者是否还停留在只观察内部缓冲区的阶段。
    ///
    /// [`AsyncBufRead`]: crate::io::AsyncBufRead
    pub trait AsyncBufReadExt: AsyncBufRead {
        /// 持续读取字节并追加到 `buf`，直到遇到分隔符 `byte` 或到达 EOF。
        ///
        /// 等价形式如下：
        ///
        /// ```ignore
        /// async fn read_until(&mut self, byte: u8, buf: &mut Vec<u8>) -> io::Result<usize>;
        /// ```
        ///
        /// 该方法会从底层流读取数据，直到发现分隔符或 EOF。找到分隔符时，从当前位置
        /// 到分隔符本身的所有字节都会追加到 `buf`；到达 EOF 时，则把 EOF 前已经读到的
        /// 字节全部追加进去。
        ///
        /// 成功时，返回本次调用实际追加到 `buf` 的字节数。
        ///
        /// 如果返回 `Ok(0)`，表示流已经处于 EOF，且本次调用没有读取到任何新字节。
        ///
        /// # 错误
        ///
        /// 该方法会忽略 [`ErrorKind::Interrupted`] 并继续尝试读取；其他错误会原样返回，
        /// 错误来源与 [`fill_buf`] 的底层读取一致。
        ///
        /// 如果读取过程中遇到 I/O 错误，已经成功读取的字节会保留在 `buf` 中，`buf`
        /// 的长度也会反映这部分已提交的数据。调用方可以根据协议需要决定继续读取、
        /// 解析已有前缀，或丢弃当前缓冲区。
        ///
        /// [`fill_buf`]: AsyncBufRead::poll_fill_buf
        /// [`ErrorKind::Interrupted`]: std::io::ErrorKind::Interrupted
        ///
        /// # 取消安全性
        ///
        /// 如果该方法作为 [`tokio::select!`](crate::select) 的分支使用，而其他分支先完成，
        /// 那么本分支可能已经读取了一部分数据。已经读取的数据会追加到 `buf`，下一次
        /// 可以再次调用该方法，从当前流位置继续寻找同一个分隔符。
        ///
        /// 返回值只统计当前这一次调用读取的字节数。若一次调用被取消后再重新调用，
        /// 新调用的计数会重新从零开始；跨多次取消累积的字节总量需要由调用方根据
        /// `buf.len()` 或自己的计数器维护。
        ///
        /// # 示例
        ///
        /// [`std::io::Cursor`][`Cursor`] 实现了缓冲读取接口。下面示例用 [`Cursor`]
        /// 按连字符分段读取一个字节切片：
        ///
        /// [`Cursor`]: std::io::Cursor
        ///
        /// ```
        /// use tokio::io::AsyncBufReadExt;
        ///
        /// use std::io::Cursor;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let mut cursor = Cursor::new(b"lorem-ipsum");
        /// let mut buf = vec![];
        ///
        /// // 读取位置位于 'l'。
        /// let num_bytes = cursor.read_until(b'-', &mut buf)
        ///     .await
        ///     .expect("reading from cursor won't fail");
        ///
        /// assert_eq!(num_bytes, 6);
        /// assert_eq!(buf, b"lorem-");
        /// buf.clear();
        ///
        /// // 读取位置位于 'i'。
        /// let num_bytes = cursor.read_until(b'-', &mut buf)
        ///     .await
        ///     .expect("reading from cursor won't fail");
        ///
        /// assert_eq!(num_bytes, 5);
        /// assert_eq!(buf, b"ipsum");
        /// buf.clear();
        ///
        /// // 读取位置位于 EOF。
        /// let num_bytes = cursor.read_until(b'-', &mut buf)
        ///     .await
        ///     .expect("reading from cursor won't fail");
        /// assert_eq!(num_bytes, 0);
        /// assert_eq!(buf, b"");
        /// # }
        /// ```
        fn read_until<'a>(&'a mut self, byte: u8, buf: &'a mut Vec<u8>) -> ReadUntil<'a, Self>
        where
            Self: Unpin,
        {
            read_until(self, byte, buf)
        }

        /// 持续读取字节并追加到 `buf`，直到遇到换行符（字节 `0xA`）或到达 EOF。
        ///
        /// 等价形式如下：
        ///
        /// ```ignore
        /// async fn read_line(&mut self, buf: &mut String) -> io::Result<usize>;
        /// ```
        ///
        /// 该方法会从底层流读取数据，直到发现换行分隔符（字节 `0xA`）或 EOF。
        /// 找到换行符时，从当前位置到换行符本身的所有字节都会追加到 `buf`；
        /// 到达 EOF 时，则追加 EOF 前已经读到且能组成有效 `UTF-8` 的内容。
        ///
        /// 成功时，返回本次调用读取并追加到 `buf` 的字节数。
        ///
        /// 如果返回 `Ok(0)`，表示流已经到达 EOF，且没有读取到新的一行内容。
        ///
        /// # 错误
        ///
        /// 该方法的 I/O 错误语义与 [`read_until`] 相同；此外，如果读取到的字节不能组成
        /// 有效 `UTF-8`，也会返回错误。遇到 I/O 错误时，如果错误前读取的数据都是
        /// 有效 `UTF-8`，`buf` 可能已经包含这部分已提交的字符串内容。
        ///
        /// [`read_until`]: AsyncBufReadExt::read_until
        ///
        /// # 取消安全性
        ///
        /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
        /// 而其他分支先完成，内部可能已经读取了部分字节；由于这些字节需要先通过
        /// `UTF-8` 校验后才能写回 `String`，取消时这部分数据可能丢失。取消后的 `buf`
        /// 内容不属于稳定契约；当前实现会把 `buf` 替换为空字符串，但未来实现可以改变。
        ///
        /// 它不能像 [`read_until`] 那样保证取消后继续，因为 `String` 必须始终保持有效
        /// `UTF-8`。如果需要取消安全的按行读取，可以使用以下方式：
        ///
        /// * 使用换行符调用 [`read_until`]，再由调用方手动执行 `UTF-8` 校验。
        /// * 使用 [`lines`] 返回的流，它的 [`next_line`] 方法是取消安全的。
        /// * 使用 [`tokio_util::codec::LinesCodec`][LinesCodec]。
        ///
        /// [LinesCodec]: https://docs.rs/tokio-util/latest/tokio_util/codec/struct.LinesCodec.html
        /// [`read_until`]: Self::read_until
        /// [`lines`]: Self::lines
        /// [`next_line`]: crate::io::Lines::next_line
        ///
        /// # 示例
        ///
        /// [`std::io::Cursor`][`Cursor`] 实现了 `AsyncBufRead`。下面示例用 [`Cursor`]
        /// 从字节切片中逐行读取内容：
        ///
        /// [`Cursor`]: std::io::Cursor
        ///
        /// ```
        /// use tokio::io::AsyncBufReadExt;
        ///
        /// use std::io::Cursor;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let mut cursor = Cursor::new(b"foo\nbar");
        /// let mut buf = String::new();
        ///
        /// // 读取位置位于 'f'。
        /// let num_bytes = cursor.read_line(&mut buf)
        ///     .await
        ///     .expect("reading from cursor won't fail");
        ///
        /// assert_eq!(num_bytes, 4);
        /// assert_eq!(buf, "foo\n");
        /// buf.clear();
        ///
        /// // 读取位置位于 'b'。
        /// let num_bytes = cursor.read_line(&mut buf)
        ///     .await
        ///     .expect("reading from cursor won't fail");
        ///
        /// assert_eq!(num_bytes, 3);
        /// assert_eq!(buf, "bar");
        /// buf.clear();
        ///
        /// // 读取位置位于 EOF。
        /// let num_bytes = cursor.read_line(&mut buf)
        ///     .await
        ///     .expect("reading from cursor won't fail");
        ///
        /// assert_eq!(num_bytes, 0);
        /// assert_eq!(buf, "");
        /// # }
        /// ```
        fn read_line<'a>(&'a mut self, buf: &'a mut String) -> ReadLine<'a, Self>
        where
            Self: Unpin,
        {
            read_line(self, buf)
        }

        /// 返回一个流，把当前读取器的内容按字节 `byte` 分割后逐段产出。
        ///
        /// 这是 [`BufRead::split`](std::io::BufRead::split) 的异步版本。每次轮询流时，
        /// 内部都会继续从同一个读取器推进位置，因此分段之间不会重新读取已经消费的字节。
        ///
        /// 返回的流会产出 [`io::Result`]`<`[`Option`]`<`[`Vec<u8>`]`>>`。每个返回的
        /// `Vec<u8>` 都不会包含末尾分隔符；到达 EOF 且没有剩余分段时返回 `Ok(None)`。
        ///
        /// [`io::Result`]: std::io::Result
        /// [`Option`]: core::option::Option
        /// [`Vec<u8>`]: std::vec::Vec
        ///
        /// # 错误
        ///
        /// 流中的每一项都采用与 [`AsyncBufReadExt::read_until`](AsyncBufReadExt::read_until)
        /// 相同的错误语义：已读取并确认属于当前分段的字节会保存在该分段的内部缓冲中，
        /// 底层 I/O 错误则作为当前项的错误返回。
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
        fn split(self, byte: u8) -> Split<Self>
        where
            Self: Sized + Unpin,
        {
            split(self, byte)
        }

        /// 返回内部缓冲区的当前内容；如果缓冲区为空，会先尝试从内部读取器填充更多数据。
        ///
        /// 这是一个较底层的方法，必须与 [`consume`] 配合使用。调用该方法只是借出内部
        /// 缓冲区的切片，并不会提交消费进度；如果之后直接调用 `read`，同一批字节仍可能
        /// 再次返回。因此，调用方在解析完切片中的前缀后，应使用 [`consume`] 告知对象
        /// 已经消费了多少字节，避免同一数据被返回两次。
        ///
        /// 返回空切片表示流已经到达 EOF，或者底层读取器没有更多可填充的数据。
        ///
        /// 等价形式如下：
        ///
        /// ```ignore
        /// async fn fill_buf(&mut self) -> io::Result<&[u8]>;
        /// ```
        ///
        /// # 错误
        ///
        /// 如果为了填充缓冲区而读取底层对象，并且底层读取返回错误，该方法会返回该 I/O 错误。
        ///
        /// # 取消安全性
        ///
        /// 该方法是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
        /// 而其他分支先完成，则保证没有数据被提交为已消费；调用方稍后仍可重新调用
        /// `fill_buf` 观察相同的缓冲状态。
        ///
        /// [`consume`]: crate::io::AsyncBufReadExt::consume
        fn fill_buf(&mut self) -> FillBuf<'_, Self>
        where
            Self: Unpin,
        {
            fill_buf(self)
        }

        /// 告知缓冲区已有 `amt` 个字节被调用方消费，后续 [`read`] 不应再返回这些字节。
        ///
        /// 这是一个较底层的方法，需要与 [`fill_buf`] 配合使用。它不会执行任何 I/O，
        /// 只是在对象内部推进缓冲区的消费游标。通常应先调用 [`fill_buf`] 获取可读切片，
        /// 解析其中的一部分，再用 `consume` 提交实际消费的长度。
        ///
        /// `amt` 必须小于或等于最近一次 [`fill_buf`] 返回切片的长度；传入更大的值会让
        /// 实现进入未定义的协议状态，具体行为由实现决定。
        ///
        /// [`read`]: crate::io::AsyncReadExt::read
        /// [`fill_buf`]: crate::io::AsyncBufReadExt::fill_buf
        fn consume(&mut self, amt: usize)
        where
            Self: Unpin,
        {
            std::pin::Pin::new(self).consume(amt);
        }

        /// 返回一个按行产出内容的流。
        ///
        /// 这是 [`BufRead::lines`](std::io::BufRead::lines) 的异步版本。每次取下一行时，
        /// 内部都会读取到换行符、`CRLF` 或 EOF，并把行尾标记从返回的字符串中移除。
        ///
        /// 返回的流会产出 [`io::Result`]`<`[`Option`]`<`[`String`]`>>`。每个返回的
        /// `String` 都不会包含末尾换行字节（`0xA`）或 `CRLF`（`0xD, 0xA`）。
        ///
        /// [`io::Result`]: std::io::Result
        /// [`Option`]: core::option::Option
        /// [`String`]: String
        ///
        /// # 错误
        ///
        /// 流中的每一行都采用与 [`AsyncBufReadExt::read_line`] 相同的错误语义，包括
        /// I/O 错误和无效 `UTF-8` 数据的处理。
        ///
        /// # 示例
        ///
        /// [`std::io::Cursor`][`Cursor`] 实现了缓冲读取接口。下面示例用 [`Cursor`]
        /// 遍历字节切片中的所有行。
        ///
        /// [`Cursor`]: std::io::Cursor
        ///
        /// ```
        /// use tokio::io::AsyncBufReadExt;
        ///
        /// use std::io::Cursor;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let cursor = Cursor::new(b"lorem\nipsum\r\ndolor");
        ///
        /// let mut lines = cursor.lines();
        ///
        /// assert_eq!(lines.next_line().await.unwrap(), Some(String::from("lorem")));
        /// assert_eq!(lines.next_line().await.unwrap(), Some(String::from("ipsum")));
        /// assert_eq!(lines.next_line().await.unwrap(), Some(String::from("dolor")));
        /// assert_eq!(lines.next_line().await.unwrap(), None);
        /// # }
        /// ```
        ///
        /// [`AsyncBufReadExt::read_line`]: AsyncBufReadExt::read_line
        fn lines(self) -> Lines<Self>
        where
            Self: Sized,
        {
            lines(self)
        }
    }
}

impl<R: AsyncBufRead + ?Sized> AsyncBufReadExt for R {}
