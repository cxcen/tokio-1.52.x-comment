use crate::io::util::flush::{flush, Flush};
use crate::io::util::shutdown::{shutdown, Shutdown};
use crate::io::util::write::{write, Write};
use crate::io::util::write_all::{write_all, WriteAll};
use crate::io::util::write_all_buf::{write_all_buf, WriteAllBuf};
use crate::io::util::write_buf::{write_buf, WriteBuf};
use crate::io::util::write_int::{WriteF32, WriteF32Le, WriteF64, WriteF64Le};
use crate::io::util::write_int::{
    WriteI128, WriteI128Le, WriteI16, WriteI16Le, WriteI32, WriteI32Le, WriteI64, WriteI64Le,
    WriteI8,
};
use crate::io::util::write_int::{
    WriteU128, WriteU128Le, WriteU16, WriteU16Le, WriteU32, WriteU32Le, WriteU64, WriteU64Le,
    WriteU8,
};
use crate::io::util::write_vectored::{write_vectored, WriteVectored};
use crate::io::AsyncWrite;
use std::io::IoSlice;

use bytes::Buf;

cfg_io_util! {
    /// 定义按固定宽度写入数值的扩展方法。
    macro_rules! write_impl {
        (
            $(
                $(#[$outer:meta])*
                fn $name:ident(&mut self, n: $ty:ty) -> $($fut:ident)*;
            )*
        ) => {
            $(
                $(#[$outer])*
                fn $name(&mut self, n: $ty) -> $($fut)*<&mut Self> where Self: Unpin {
                    $($fut)*::new(self, n)
                }
            )*
        }
    }

    /// 向异步输出目标写入字节的扩展 trait。
    ///
    /// 该 trait 为所有 [`AsyncWrite`] 类型提供面向 `async/await` 的便捷方法。调用方通常
    /// 导入 `AsyncWriteExt` 来获得 `write`、`write_all`、缓冲写入、数值写入、刷新和
    /// 关闭写端等能力，而底层对象仍通过 [`AsyncWrite`] 的轮询式协议提交真实 I/O。
    ///
    /// ```no_run
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::io::{self, AsyncWriteExt};
    /// use tokio::fs::File;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let data = b"some bytes";
    ///
    ///     let mut pos = 0;
    ///     let mut buffer = File::create("foo.txt").await?;
    ///
    ///     while pos < data.len() {
    ///         let bytes_written = buffer.write(&data[pos..]).await?;
    ///         pos += bytes_written;
    ///     }
    ///
    ///     Ok(())
    /// }
    /// # }
    /// ```
    ///
    /// 更多异步 I/O 约定请参阅 [`crate::io`] 模块文档。
    ///
    /// [`AsyncWrite`]: AsyncWrite
    pub trait AsyncWriteExt: AsyncWrite {
        /// 尝试把 `src` 中的一批字节写入当前写入器，并返回实际写入的字节数。
        ///
        /// 等价形式如下：
        ///
        /// ```ignore
        /// async fn write(&mut self, buf: &[u8]) -> io::Result<usize>;
        /// ```
        ///
        /// 该方法会尝试写入 `src` 的全部内容，但一次调用允许只写入前缀，也可能返回错误。
        /// 对任何被包装的底层对象，一次 `write` 至多代表一次写入尝试；如果需要保证全部
        /// 数据写完，应使用 [`write_all`](Self::write_all) 或自行循环。
        ///
        /// # 返回值
        ///
        /// 如果返回 `Ok(n)`，则必须保证 `n <= src.len()`。返回 `0` 通常表示底层对象无法
        /// 继续接收字节且之后大概率也无法恢复，或者调用方传入的缓冲区本身为空。
        ///
        /// # 错误
        ///
        /// 每次 `write` 都可能返回 I/O 错误，表示本次写入尝试无法完成。返回错误时必须保证
        /// `src` 中没有任何字节被写入当前写入器。
        ///
        /// 没能一次写完整个缓冲区**不是**错误；这是异步写入接口的正常短写语义。
        ///
        /// # 取消安全性
        ///
        /// 该方法是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
        /// 而其他分支先完成，则保证没有数据被写入该 `AsyncWrite`。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::io::{self, AsyncWriteExt};
        /// use tokio::fs::File;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     let mut file = File::create("foo.txt").await?;
        ///
        ///     // 写入字节串的某个前缀，不保证一次写完整个切片。
        ///     file.write(b"some bytes").await?;
        ///     file.flush().await?;
        ///     Ok(())
        /// }
        /// # }
        /// ```
        fn write<'a>(&'a mut self, src: &'a [u8]) -> Write<'a, Self>
        where
            Self: Unpin,
        {
            write(self, src)
        }

        /// 类似 [`write`]，但从多个缓冲切片中发起一次向量写入。
        ///
        /// 等价形式如下：
        ///
        /// ```ignore
        /// async fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize>;
        /// ```
        ///
        /// 更底层的向量写入约定参见 [`AsyncWrite::poll_write_vectored`]。返回值表示所有
        /// `IoSlice` 按顺序拼接后的前缀中，实际写入了多少字节。
        ///
        /// # 取消安全性
        ///
        /// 该方法是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
        /// 而其他分支先完成，则保证没有数据被写入该 `AsyncWrite`。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::io::{self, AsyncWriteExt};
        /// use tokio::fs::File;
        /// use std::io::IoSlice;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     let mut file = File::create("foo.txt").await?;
        ///
        ///     let bufs: &[_] = &[
        ///         IoSlice::new(b"hello"),
        ///         IoSlice::new(b" "),
        ///         IoSlice::new(b"world"),
        ///     ];
        ///
        ///     file.write_vectored(&bufs).await?;
        ///     file.flush().await?;
        ///
        ///     Ok(())
        /// }
        /// # }
        /// ```
        ///
        /// [`write`]: AsyncWriteExt::write
        fn write_vectored<'a, 'b>(&'a mut self, bufs: &'a [IoSlice<'b>]) -> WriteVectored<'a, 'b, Self>
        where
            Self: Unpin,
        {
            write_vectored(self, bufs)
        }

        /// 从 [`Buf`] 中写入一批字节，并推进该缓冲区的内部读取游标。
        ///
        /// 等价形式如下：
        ///
        /// ```ignore
        /// async fn write_buf<B: Buf>(&mut self, buf: &mut B) -> io::Result<usize>;
        /// ```
        ///
        /// 该方法会尝试写入 `buf` 当前可见的全部内容，但一次调用允许只写入前缀，也可能
        /// 返回错误。成功写入后，`buf` 的内部游标会按实际写入字节数推进；后续使用同一个
        /// `buf` 调用 `write_buf` 时，会从上一次完成的位置继续。一次 `write_buf` 至多代表
        /// 对底层对象的一次写入尝试。
        ///
        /// # 返回值
        ///
        /// 如果返回 `Ok(n)`，则必须保证 `n <= buf.len()`。返回 `0` 通常表示底层对象无法
        /// 继续接收字节且之后大概率也无法恢复，或者 `buf` 当前没有剩余数据。
        ///
        /// # 错误
        ///
        /// 每次写入尝试都可能返回 I/O 错误。返回错误时必须保证没有字节从 `buf` 写入当前
        /// 写入器，`buf` 的内部游标也不会因本次调用推进。
        ///
        /// 没能一次写完整个缓冲区**不是**错误；这是异步写入接口的正常短写语义。
        ///
        /// # 取消安全性
        ///
        /// 该方法是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
        /// 而其他分支先完成，则保证没有数据被写入该 `AsyncWrite`，`buf` 也不会被推进。
        ///
        /// # 示例
        ///
        /// [`File`] 实现了 [`AsyncWrite`]，[`Cursor`]`<&[u8]>` 实现了 [`Buf`]：
        ///
        /// [`File`]: crate::fs::File
        /// [`Buf`]: bytes::Buf
        /// [`Cursor`]: std::io::Cursor
        ///
        /// ```no_run
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::io::{self, AsyncWriteExt};
        /// use tokio::fs::File;
        ///
        /// use bytes::Buf;
        /// use std::io::Cursor;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     let mut file = File::create("foo.txt").await?;
        ///     let mut buffer = Cursor::new(b"data to write");
        ///
        ///     // 循环，直到缓冲区中的全部内容都写入文件。
        ///     while buffer.has_remaining() {
        ///         // 写入字节串的某个前缀，不保证一次写完整个缓冲区。
        ///         file.write_buf(&mut buffer).await?;
        ///     }
        ///     file.flush().await?;
        ///
        ///     Ok(())
        /// }
        /// # }
        /// ```
        fn write_buf<'a, B>(&'a mut self, src: &'a mut B) -> WriteBuf<'a, Self, B>
        where
            Self: Sized + Unpin,
            B: Buf,
        {
            write_buf(self, src)
        }

        /// 尝试把 [`Buf`] 中剩余的全部字节写入当前写入器。
        ///
        /// 等价形式如下：
        ///
        /// ```ignore
        /// async fn write_all_buf(&mut self, buf: impl Buf) -> Result<(), io::Error> {
        ///     while buf.has_remaining() {
        ///         self.write_buf(&mut buf).await?;
        ///     }
        ///     Ok(())
        /// }
        /// ```
        ///
        /// 该方法会持续调用 [`write`]，直到 [`buf.has_remaining()`](bytes::Buf::has_remaining)
        /// 返回 `false`。只有全部剩余字节都成功写入，或者某次写入返回错误时，它才会完成；
        /// 若出现多个潜在错误，最先产生的错误会被返回。
        ///
        /// 每成功写入一段数据，`src` 都会推进相同的字节数。失败后，`src.chunk()` 会返回
        /// 未能写出的当前分片，调用方可以据此重试或记录剩余数据。
        ///
        /// # 取消安全性
        ///
        /// 如果 `write_all_buf` 作为 [`tokio::select!`](crate::select) 的分支使用，而其他
        /// 分支先完成，传入缓冲区中的数据可能已经被部分写出。但方法保证 `src` 已按实际
        /// 写出的字节数调用过 [advance]，因此取消后再次使用同一个 `src` 会从剩余部分继续。
        ///
        /// # 示例
        ///
        /// [`File`] 实现了 [`AsyncWrite`]，[`Cursor`]`<&[u8]>` 实现了 [`Buf`]：
        ///
        /// [`File`]: crate::fs::File
        /// [`Buf`]: bytes::Buf
        /// [`Cursor`]: std::io::Cursor
        /// [advanced]: bytes::Buf::advance
        ///
        /// ```no_run
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::io::{self, AsyncWriteExt};
        /// use tokio::fs::File;
        ///
        /// use std::io::Cursor;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     let mut file = File::create("foo.txt").await?;
        ///     let mut buffer = Cursor::new(b"data to write");
        ///
        ///     file.write_all_buf(&mut buffer).await?;
        ///     file.flush().await?;
        ///     Ok(())
        /// }
        /// # }
        /// ```
        ///
        /// [`write`]: AsyncWriteExt::write
        fn write_all_buf<'a, B>(&'a mut self, src: &'a mut B) -> WriteAllBuf<'a, Self, B>
        where
            Self: Sized + Unpin,
            B: Buf,
        {
            write_all_buf(self, src)
        }

        /// 尝试把字节切片中的全部内容写入当前写入器。
        ///
        /// 等价形式如下：
        ///
        /// ```ignore
        /// async fn write_all(&mut self, buf: &[u8]) -> io::Result<()>;
        /// ```
        ///
        /// 该方法会持续调用 [`write`]，直到没有剩余数据需要写入。只有整个切片都成功写出，
        /// 或某次写入返回错误时，它才会完成；最先产生的错误会被返回。
        ///
        /// # 取消安全性
        ///
        /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
        /// 而其他分支先完成，传入切片中的前缀可能已经被写出；但由于切片本身没有游标，
        /// 未来再次调用 `write_all` 会从切片开头重新尝试，可能造成重复写入。
        ///
        /// # 错误
        ///
        /// 该方法会返回 [`write`] 首次产生的错误。短写本身不会作为错误返回；只有底层
        /// 报错或无法继续写入时才会中止。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::io::{self, AsyncWriteExt};
        /// use tokio::fs::File;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     let mut file = File::create("foo.txt").await?;
        ///
        ///     file.write_all(b"some bytes").await?;
        ///     file.flush().await?;
        ///     Ok(())
        /// }
        /// # }
        /// ```
        ///
        /// [`write`]: AsyncWriteExt::write
        fn write_all<'a>(&'a mut self, src: &'a [u8]) -> WriteAll<'a, Self>
        where
            Self: Unpin,
        {
            write_all(self, src)
        }

        write_impl! {
            /// 向底层写入器写入一个无符号 8 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_u8(&mut self, n: u8) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入无符号 8 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_u8(2).await?;
            /// writer.write_u8(5).await?;
            ///
            /// assert_eq!(writer, b"\x02\x05");
            /// Ok(())
            /// # }
            /// ```
            fn write_u8(&mut self, n: u8) -> WriteU8;

            /// 向底层写入器写入一个有符号 8 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_i8(&mut self, n: i8) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入有符号 8 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_i8(-2).await?;
            /// writer.write_i8(126).await?;
            ///
            /// assert_eq!(writer, b"\xFE\x7E");
            /// Ok(())
            /// # }
            /// ```
            fn write_i8(&mut self, n: i8) -> WriteI8;

            /// 按大端字节序向底层写入器写入一个无符号 16 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_u16(&mut self, n: u16) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入无符号 16 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_u16(517).await?;
            /// writer.write_u16(768).await?;
            ///
            /// assert_eq!(writer, b"\x02\x05\x03\x00");
            /// Ok(())
            /// # }
            /// ```
            fn write_u16(&mut self, n: u16) -> WriteU16;

            /// 按大端字节序向底层写入器写入一个有符号 16 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_i16(&mut self, n: i16) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入有符号 16 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_i16(193).await?;
            /// writer.write_i16(-132).await?;
            ///
            /// assert_eq!(writer, b"\x00\xc1\xff\x7c");
            /// Ok(())
            /// # }
            /// ```
            fn write_i16(&mut self, n: i16) -> WriteI16;

            /// 按大端字节序向底层写入器写入一个无符号 32 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_u32(&mut self, n: u32) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入无符号 32 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_u32(267).await?;
            /// writer.write_u32(1205419366).await?;
            ///
            /// assert_eq!(writer, b"\x00\x00\x01\x0b\x47\xd9\x3d\x66");
            /// Ok(())
            /// # }
            /// ```
            fn write_u32(&mut self, n: u32) -> WriteU32;

            /// 按大端字节序向底层写入器写入一个有符号 32 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_i32(&mut self, n: i32) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入有符号 32 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_i32(267).await?;
            /// writer.write_i32(1205419366).await?;
            ///
            /// assert_eq!(writer, b"\x00\x00\x01\x0b\x47\xd9\x3d\x66");
            /// Ok(())
            /// # }
            /// ```
            fn write_i32(&mut self, n: i32) -> WriteI32;

            /// 按大端字节序向底层写入器写入一个无符号 64 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_u64(&mut self, n: u64) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入无符号 64 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_u64(918733457491587).await?;
            /// writer.write_u64(143).await?;
            ///
            /// assert_eq!(writer, b"\x00\x03\x43\x95\x4d\x60\x86\x83\x00\x00\x00\x00\x00\x00\x00\x8f");
            /// Ok(())
            /// # }
            /// ```
            fn write_u64(&mut self, n: u64) -> WriteU64;

            /// 按大端字节序向底层写入器写入一个有符号 64 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_i64(&mut self, n: i64) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入有符号 64 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_i64(i64::MIN).await?;
            /// writer.write_i64(i64::MAX).await?;
            ///
            /// assert_eq!(writer, b"\x80\x00\x00\x00\x00\x00\x00\x00\x7f\xff\xff\xff\xff\xff\xff\xff");
            /// Ok(())
            /// # }
            /// ```
            fn write_i64(&mut self, n: i64) -> WriteI64;

            /// 按大端字节序向底层写入器写入一个无符号 128 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_u128(&mut self, n: u128) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入无符号 128 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_u128(16947640962301618749969007319746179).await?;
            ///
            /// assert_eq!(writer, vec![
            ///     0x00, 0x03, 0x43, 0x95, 0x4d, 0x60, 0x86, 0x83,
            ///     0x00, 0x03, 0x43, 0x95, 0x4d, 0x60, 0x86, 0x83
            /// ]);
            /// Ok(())
            /// # }
            /// ```
            fn write_u128(&mut self, n: u128) -> WriteU128;

            /// 按大端字节序向底层写入器写入一个有符号 128 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_i128(&mut self, n: i128) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入有符号 128 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_i128(i128::MIN).await?;
            ///
            /// assert_eq!(writer, vec![
            ///     0x80, 0, 0, 0, 0, 0, 0, 0,
            ///     0, 0, 0, 0, 0, 0, 0, 0
            /// ]);
            /// Ok(())
            /// # }
            /// ```
            fn write_i128(&mut self, n: i128) -> WriteI128;

            /// 按大端字节序向底层写入器写入一个 32 位浮点数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_f32(&mut self, n: f32) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入 32 位浮点数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_f32(f32::MIN).await?;
            ///
            /// assert_eq!(writer, vec![0xff, 0x7f, 0xff, 0xff]);
            /// Ok(())
            /// # }
            /// ```
            fn write_f32(&mut self, n: f32) -> WriteF32;

            /// 按大端字节序向底层写入器写入一个 64 位浮点数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_f64(&mut self, n: f64) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入 64 位浮点数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_f64(f64::MIN).await?;
            ///
            /// assert_eq!(writer, vec![
            ///     0xff, 0xef, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff
            /// ]);
            /// Ok(())
            /// # }
            /// ```
            fn write_f64(&mut self, n: f64) -> WriteF64;

            /// 按小端字节序向底层写入器写入一个无符号 16 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_u16_le(&mut self, n: u16) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入无符号 16 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_u16_le(517).await?;
            /// writer.write_u16_le(768).await?;
            ///
            /// assert_eq!(writer, b"\x05\x02\x00\x03");
            /// Ok(())
            /// # }
            /// ```
            fn write_u16_le(&mut self, n: u16) -> WriteU16Le;

            /// 按小端字节序向底层写入器写入一个有符号 16 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_i16_le(&mut self, n: i16) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入有符号 16 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_i16_le(193).await?;
            /// writer.write_i16_le(-132).await?;
            ///
            /// assert_eq!(writer, b"\xc1\x00\x7c\xff");
            /// Ok(())
            /// # }
            /// ```
            fn write_i16_le(&mut self, n: i16) -> WriteI16Le;

            /// 按小端字节序向底层写入器写入一个无符号 32 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_u32_le(&mut self, n: u32) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入无符号 32 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_u32_le(267).await?;
            /// writer.write_u32_le(1205419366).await?;
            ///
            /// assert_eq!(writer, b"\x0b\x01\x00\x00\x66\x3d\xd9\x47");
            /// Ok(())
            /// # }
            /// ```
            fn write_u32_le(&mut self, n: u32) -> WriteU32Le;

            /// 按小端字节序向底层写入器写入一个有符号 32 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_i32_le(&mut self, n: i32) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入有符号 32 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_i32_le(267).await?;
            /// writer.write_i32_le(1205419366).await?;
            ///
            /// assert_eq!(writer, b"\x0b\x01\x00\x00\x66\x3d\xd9\x47");
            /// Ok(())
            /// # }
            /// ```
            fn write_i32_le(&mut self, n: i32) -> WriteI32Le;

            /// 按小端字节序向底层写入器写入一个无符号 64 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_u64_le(&mut self, n: u64) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入无符号 64 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_u64_le(918733457491587).await?;
            /// writer.write_u64_le(143).await?;
            ///
            /// assert_eq!(writer, b"\x83\x86\x60\x4d\x95\x43\x03\x00\x8f\x00\x00\x00\x00\x00\x00\x00");
            /// Ok(())
            /// # }
            /// ```
            fn write_u64_le(&mut self, n: u64) -> WriteU64Le;

            /// 按小端字节序向底层写入器写入一个有符号 64 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_i64_le(&mut self, n: i64) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入有符号 64 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_i64_le(i64::MIN).await?;
            /// writer.write_i64_le(i64::MAX).await?;
            ///
            /// assert_eq!(writer, b"\x00\x00\x00\x00\x00\x00\x00\x80\xff\xff\xff\xff\xff\xff\xff\x7f");
            /// Ok(())
            /// # }
            /// ```
            fn write_i64_le(&mut self, n: i64) -> WriteI64Le;

            /// 按小端字节序向底层写入器写入一个无符号 128 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_u128_le(&mut self, n: u128) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入无符号 128 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_u128_le(16947640962301618749969007319746179).await?;
            ///
            /// assert_eq!(writer, vec![
            ///     0x83, 0x86, 0x60, 0x4d, 0x95, 0x43, 0x03, 0x00,
            ///     0x83, 0x86, 0x60, 0x4d, 0x95, 0x43, 0x03, 0x00,
            /// ]);
            /// Ok(())
            /// # }
            /// ```
            fn write_u128_le(&mut self, n: u128) -> WriteU128Le;

            /// 按小端字节序向底层写入器写入一个有符号 128 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_i128_le(&mut self, n: i128) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入有符号 128 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_i128_le(i128::MIN).await?;
            ///
            /// assert_eq!(writer, vec![
            ///     0, 0, 0, 0, 0, 0, 0,
            ///     0, 0, 0, 0, 0, 0, 0, 0, 0x80
            /// ]);
            /// Ok(())
            /// # }
            /// ```
            fn write_i128_le(&mut self, n: i128) -> WriteI128Le;

            /// 按小端字节序向底层写入器写入一个 32 位浮点数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_f32_le(&mut self, n: f32) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入 32 位浮点数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_f32_le(f32::MIN).await?;
            ///
            /// assert_eq!(writer, vec![0xff, 0xff, 0x7f, 0xff]);
            /// Ok(())
            /// # }
            /// ```
            fn write_f32_le(&mut self, n: f32) -> WriteF32Le;

            /// 按小端字节序向底层写入器写入一个 64 位浮点数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn write_f64_le(&mut self, n: f64) -> io::Result<()>;
            /// ```
            ///
            /// 建议在外层使用缓冲写入器，以减少固定宽度字段连续写入时产生的底层
            /// 系统调用次数；该方法本身只负责把数值编码成字节并写完整个字段。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncWriteExt::write_all`] 相同，包括底层 I/O 错误和无法完整写出字段的情况。
            ///
            /// [`AsyncWriteExt::write_all`]: AsyncWriteExt::write_all
            ///
            /// # 示例
            ///
            /// 向 `AsyncWrite` 写入 64 位浮点数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncWriteExt};
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut writer = Vec::new();
            ///
            /// writer.write_f64_le(f64::MIN).await?;
            ///
            /// assert_eq!(writer, vec![
            ///     0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xef, 0xff
            /// ]);
            /// Ok(())
            /// # }
            /// ```
            fn write_f64_le(&mut self, n: f64) -> WriteF64Le;
        }

        /// 刷新当前输出流，确保中间缓冲的数据被推进到底层目标。
        ///
        /// 等价形式如下：
        ///
        /// ```ignore
        /// async fn flush(&mut self) -> io::Result<()>;
        /// ```
        ///
        /// # 错误
        ///
        /// 如果由于 I/O 错误、写端关闭或到达 EOF 等原因无法写出全部已缓冲数据，会返回错误。
        /// 具体哪些数据已经到达底层目标由写入器实现决定。
        ///
        /// # 取消安全性
        ///
        /// 该方法是取消安全的。
        ///
        /// 如果 `flush` 作为 [`tokio::select!`](crate::select) 的分支使用，而其他分支先完成，
        /// 当前 `AsyncWrite` 中的缓冲数据可能已经被部分刷新。但实现必须保证内部缓冲区会按
        /// 已经成功刷新的字节数推进，因此再次调用 `flush` 会继续处理剩余数据。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::io::{self, BufWriter, AsyncWriteExt};
        /// use tokio::fs::File;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     let f = File::create("foo.txt").await?;
        ///     let mut buffer = BufWriter::new(f);
        ///
        ///     buffer.write_all(b"some bytes").await?;
        ///     buffer.flush().await?;
        ///     Ok(())
        /// }
        /// # }
        /// ```
        fn flush(&mut self) -> Flush<'_, Self>
        where
            Self: Unpin,
        {
            flush(self)
        }

        /// 关闭输出流的写端，确保该值可以干净地丢弃。
        ///
        /// 等价形式如下：
        ///
        /// ```ignore
        /// async fn shutdown(&mut self) -> io::Result<()>;
        /// ```
        ///
        /// 与 [`flush`] 类似，该方法会先把中间缓冲的内容写入底层流。操作完成后，调用方
        /// 不应再尝试向该流写入数据；例如 `TcpStream` 的实现会发起 `shutdown(Write)`
        /// 系统调用，通知对端本地写半边已经结束。
        ///
        /// [`flush`]: fn@crate::io::AsyncWriteExt::flush
        ///
        /// # 示例
        ///
        /// ```no_run
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::io::{self, BufWriter, AsyncWriteExt};
        /// use tokio::fs::File;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     let f = File::create("foo.txt").await?;
        ///     let mut buffer = BufWriter::new(f);
        ///
        ///     buffer.write_all(b"some bytes").await?;
        ///     buffer.shutdown().await?;
        ///     Ok(())
        /// }
        /// # }
        /// ```
        fn shutdown(&mut self) -> Shutdown<'_, Self>
        where
            Self: Unpin,
        {
            shutdown(self)
        }
    }
}

impl<W: AsyncWrite + ?Sized> AsyncWriteExt for W {}
