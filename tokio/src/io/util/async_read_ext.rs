use crate::io::util::chain::{chain, Chain};
use crate::io::util::read::{read, Read};
use crate::io::util::read_buf::{read_buf, ReadBuf};
use crate::io::util::read_exact::{read_exact, ReadExact};
use crate::io::util::read_int::{ReadF32, ReadF32Le, ReadF64, ReadF64Le};
use crate::io::util::read_int::{
    ReadI128, ReadI128Le, ReadI16, ReadI16Le, ReadI32, ReadI32Le, ReadI64, ReadI64Le, ReadI8,
};
use crate::io::util::read_int::{
    ReadU128, ReadU128Le, ReadU16, ReadU16Le, ReadU32, ReadU32Le, ReadU64, ReadU64Le, ReadU8,
};
use crate::io::util::read_to_end::{read_to_end, ReadToEnd};
use crate::io::util::read_to_string::{read_to_string, ReadToString};
use crate::io::util::take::{take, Take};
use crate::io::AsyncRead;

use bytes::BufMut;

cfg_io_util! {
    /// 定义按固定宽度读取数值的扩展方法。
    macro_rules! read_impl {
        (
            $(
                $(#[$outer:meta])*
                fn $name:ident(&mut self) -> $($fut:ident)*;
            )*
        ) => {
            $(
                $(#[$outer])*
                fn $name(&mut self) -> $($fut)*<&mut Self> where Self: Unpin {
                    $($fut)*::new(self)
                }
            )*
        }
    }

    /// 从异步数据源读取字节的扩展 trait。
    ///
    /// 该 trait 为所有 [`AsyncRead`] 类型提供面向 `async/await` 的便捷方法。调用方通常
    /// 导入 `AsyncReadExt` 来获得 `read`、`read_exact`、整数读取和读取到末尾等能力，
    /// 而具体对象仍通过底层的 [`AsyncRead`] 轮询协议完成实际 I/O。
    ///
    /// ```no_run
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::fs::File;
    /// use tokio::io::{self, AsyncReadExt};
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let mut f = File::open("foo.txt").await?;
    ///     let mut buffer = [0; 10];
    ///
    ///     // `read` 方法由这个扩展 trait 提供。
    ///     let n = f.read(&mut buffer[..]).await?;
    ///
    ///     Ok(())
    /// }
    /// # }
    /// ```
    ///
    /// 更多异步 I/O 约定请参阅 [`crate::io`] 模块文档。
    ///
    /// [`AsyncRead`]: AsyncRead
    pub trait AsyncReadExt: AsyncRead {
        /// 创建一个新的 `AsyncRead` 适配器，把当前读取器与 `next` 串联起来。
        ///
        /// 返回的读取器会先从当前对象读取，直到当前对象返回 EOF；之后所有读取都转发给
        /// `next`。这个适配器不会预先合并数据，也不会回退已经读取的字节，因此两个读取器
        /// 的边界只通过 EOF 状态衔接。
        ///
        /// # 示例
        ///
        /// [`File`][crate::fs::File] 实现了 `AsyncRead`：
        ///
        /// ```no_run
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::fs::File;
        /// use tokio::io::{self, AsyncReadExt};
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     let f1 = File::open("foo.txt").await?;
        ///     let f2 = File::open("bar.txt").await?;
        ///
        ///     let mut handle = f1.chain(f2);
        ///     let mut buffer = String::new();
        ///
        ///     // 把串联后的内容读入 `String`；这里也可以使用其他 `AsyncRead` 方法。
        ///     handle.read_to_string(&mut buffer).await?;
        ///     Ok(())
        /// }
        /// # }
        /// ```
        fn chain<R>(self, next: R) -> Chain<Self, R>
        where
            Self: Sized,
            R: AsyncRead,
        {
            chain(self, next)
        }

        /// 从当前数据源读取一批字节到指定缓冲区，并返回实际读取的字节数。
        ///
        /// 等价形式如下：
        ///
        /// ```ignore
        /// async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize>;
        /// ```
        ///
        /// 该方法不保证会立即完成，也不保证一定挂起；具体取决于底层对象当前的就绪状态。
        ///
        /// # 返回值
        ///
        /// 如果返回 `Ok(n)`，则必须满足 `0 <= n <= buf.len()`。非零 `n` 表示 `buf`
        /// 的前 `n` 个字节已经由当前数据源写入。`n == 0` 通常表示以下两种情况之一：
        ///
        /// 1. 读取器已经到达 EOF，之后大概率不会再产生新字节；但某些特殊读取器仍可能在
        ///    后续状态变化后再次产生数据。
        /// 2. 调用方传入的缓冲区长度为 0。
        ///
        /// 调用时不对 `buf` 的旧内容作任何保证；实现不应依赖其中已有字节的含义。推荐
        /// *实现方* 只向 `buf` 写入新数据，而不要读取它的旧内容。
        ///
        /// 相应地，*调用方* 也不能假设实现只会写入 `buf`。某些实现可能在写入前读取该缓冲区，
        /// 因此调用 `read` 前必须确保 `buf` 已初始化，不能把未初始化内存交给这个方法。
        ///
        /// # 错误
        ///
        /// 如果遇到 I/O 或其他读取错误，会返回错误值。返回错误时必须保证没有新字节被提交
        /// 到 `buf`，因此调用方可以把错误路径视为“本次没有读取进度”。
        ///
        /// # 取消安全性
        ///
        /// 该方法是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
        /// 而其他分支先完成，则保证没有数据被读取或写入 `buf`。
        ///
        /// # 示例
        ///
        /// [`File`][crate::fs::File] 实现了 `Read`：
        ///
        /// ```no_run
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::fs::File;
        /// use tokio::io::{self, AsyncReadExt};
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     let mut f = File::open("foo.txt").await?;
        ///     let mut buffer = [0; 10];
        ///
        ///     // 最多读取 10 个字节。
        ///     let n = f.read(&mut buffer[..]).await?;
        ///
        ///     println!("The bytes: {:?}", &buffer[..n]);
        ///     Ok(())
        /// }
        /// # }
        /// ```
        fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> Read<'a, Self>
        where
            Self: Unpin,
        {
            read(self, buf)
        }

        /// 从当前数据源读取一批字节到 [`BufMut`]，并推进该缓冲区的内部写入游标。
        ///
        /// 等价形式如下：
        ///
        /// ```ignore
        /// async fn read_buf<B: BufMut>(&mut self, buf: &mut B) -> io::Result<usize>;
        /// ```
        ///
        /// 通常即使目标缓冲区仍有更多剩余容量，也只会发起一次底层 `read` 调用。调用方
        /// 如果需要填满缓冲区，应自行循环或使用更高层的精确读取方法。
        ///
        /// 该方法不保证会立即完成，也不保证一定挂起；具体取决于底层对象当前的就绪状态。
        ///
        /// # 返回值
        ///
        /// 非零 `n` 表示 `buf` 已追加了来自当前数据源的 `n` 个字节。`n == 0` 通常表示
        /// 以下两种情况之一：
        ///
        /// 1. 读取器已经到达 EOF，之后大概率不会再产生新字节；但某些特殊读取器仍可能在
        ///    后续状态变化后再次产生数据。
        /// 2. 调用方传入的 `BufMut` 剩余容量为 0。
        ///
        /// # 错误
        ///
        /// 如果遇到 I/O 或其他读取错误，会返回错误值。返回错误时必须保证没有新字节被追加
        /// 到 `buf`，其内部游标也不会因本次调用推进。
        ///
        /// # 取消安全性
        ///
        /// 该方法是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
        /// 而其他分支先完成，则保证没有数据被读取，也不会推进 `buf` 的内部游标。
        ///
        /// # 示例
        ///
        /// [`File`] 实现了 `Read`，[`BytesMut`] 实现了 [`BufMut`]：
        ///
        /// [`File`]: crate::fs::File
        /// [`BytesMut`]: bytes::BytesMut
        /// [`BufMut`]: bytes::BufMut
        ///
        /// ```no_run
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::fs::File;
        /// use tokio::io::{self, AsyncReadExt};
        ///
        /// use bytes::BytesMut;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     let mut f = File::open("foo.txt").await?;
        ///     let mut buffer = BytesMut::with_capacity(10);
        ///
        ///     assert!(buffer.is_empty());
        ///     assert!(buffer.capacity() >= 10);
        ///
        ///     // 由于 `buffer` 的内部游标会被推进，访问已读数据不需要依赖返回值。
        ///     //
        ///     // 如果 `buffer` 的实际容量大于 10，这次调用可能读取超过 10 个字节。
        ///     f.read_buf(&mut buffer).await?;
        ///
        ///     println!("The bytes: {:?}", &buffer[..]);
        ///     Ok(())
        /// }
        /// # }
        /// ```
        fn read_buf<'a, B>(&'a mut self, buf: &'a mut B) -> ReadBuf<'a, Self, B>
        where
            Self: Unpin,
            B: BufMut + ?Sized,
        {
            read_buf(self, buf)
        }

        /// 持续读取，直到刚好填满 `buf`。
        ///
        /// 等价形式如下：
        ///
        /// ```ignore
        /// async fn read_exact(&mut self, buf: &mut [u8]) -> io::Result<usize>;
        /// ```
        ///
        /// 该方法会根据需要多次读取底层对象，直到 `buf` 被完全填满，或者在完成前遇到错误。
        /// 它适合读取固定长度帧头或定长字段；对于可变长度协议，调用方应先解析长度再决定
        /// 目标缓冲区大小。
        ///
        /// # 错误
        ///
        /// 如果在填满缓冲区前遇到 EOF，会返回 [`ErrorKind::UnexpectedEof`]。此时 `buf`
        /// 的内容不属于稳定契约，调用方不能根据其中的部分字节继续解析。
        ///
        /// 如果遇到其他读取错误，操作会立即返回。此时 `buf` 的内容同样不作保证。
        ///
        /// 只要该操作返回错误，已经读取了多少字节就是未指定的；但它绝不会读取超过填满
        /// `buf` 所需的字节数。
        ///
        /// # 取消安全性
        ///
        /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
        /// 而其他分支先完成，部分数据可能已经写入 `buf`，并且下一次调用会从新的流位置继续，
        /// 而不是自动补齐上一次的剩余部分。
        ///
        /// # 示例
        ///
        /// [`File`][crate::fs::File] 实现了 `Read`：
        ///
        /// ```no_run
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::fs::File;
        /// use tokio::io::{self, AsyncReadExt};
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     let mut f = File::open("foo.txt").await?;
        ///     let len = 10;
        ///     let mut buffer = vec![0; len];
        ///
        ///     // 精确读取 10 个字节。
        ///     f.read_exact(&mut buffer).await?;
        ///     Ok(())
        /// }
        /// # }
        /// ```
        ///
        /// [`ErrorKind::UnexpectedEof`]: std::io::ErrorKind::UnexpectedEof
        fn read_exact<'a>(&'a mut self, buf: &'a mut [u8]) -> ReadExact<'a, Self>
        where
            Self: Unpin,
        {
            read_exact(self, buf)
        }

        read_impl! {
            /// 从底层读取器读取一个无符号 8 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_u8(&mut self) -> io::Result<u8>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，则保证没有读取任何字节，流位置也不会因本次调用推进。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中读取有符号 8 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![2, 5]);
            ///
            /// assert_eq!(2, reader.read_u8().await?);
            /// assert_eq!(5, reader.read_u8().await?);
            ///
            /// Ok(())
            /// # }
            /// ```
            fn read_u8(&mut self) -> ReadU8;

            /// 从底层读取器读取一个有符号 8 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_i8(&mut self) -> io::Result<i8>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，则保证没有读取任何字节，流位置也不会因本次调用推进。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中读取无符号 8 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![0x02, 0xfb]);
            ///
            /// assert_eq!(2, reader.read_i8().await?);
            /// assert_eq!(-5, reader.read_i8().await?);
            ///
            /// Ok(())
            /// # }
            /// ```
            fn read_i8(&mut self) -> ReadI8;

            /// 从底层读取器按大端字节序读取一个无符号 16 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_u16(&mut self) -> io::Result<u16>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中按大端字节序读取无符号 16 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![2, 5, 3, 0]);
            ///
            /// assert_eq!(517, reader.read_u16().await?);
            /// assert_eq!(768, reader.read_u16().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_u16(&mut self) -> ReadU16;

            /// 从底层读取器按大端字节序读取一个有符号 16 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_i16(&mut self) -> io::Result<i16>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中按大端字节序读取有符号 16 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![0x00, 0xc1, 0xff, 0x7c]);
            ///
            /// assert_eq!(193, reader.read_i16().await?);
            /// assert_eq!(-132, reader.read_i16().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_i16(&mut self) -> ReadI16;

            /// 从底层读取器按大端字节序读取一个无符号 32 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_u32(&mut self) -> io::Result<u32>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中按大端字节序读取无符号 32 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![0x00, 0x00, 0x01, 0x0b]);
            ///
            /// assert_eq!(267, reader.read_u32().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_u32(&mut self) -> ReadU32;

            /// 从底层读取器按大端字节序读取一个有符号 32 位整数。
            ///
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_i32(&mut self) -> io::Result<i32>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中按大端字节序读取有符号 32 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![0xff, 0xff, 0x7a, 0x33]);
            ///
            /// assert_eq!(-34253, reader.read_i32().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_i32(&mut self) -> ReadI32;

            /// 从底层读取器按大端字节序读取一个无符号 64 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_u64(&mut self) -> io::Result<u64>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中按大端字节序读取无符号 64 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![
            ///     0x00, 0x03, 0x43, 0x95, 0x4d, 0x60, 0x86, 0x83
            /// ]);
            ///
            /// assert_eq!(918733457491587, reader.read_u64().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_u64(&mut self) -> ReadU64;

            /// 从底层读取器按大端字节序读取一个有符号 64 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_i64(&mut self) -> io::Result<i64>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中按大端字节序读取有符号 64 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![0x80, 0, 0, 0, 0, 0, 0, 0]);
            ///
            /// assert_eq!(i64::MIN, reader.read_i64().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_i64(&mut self) -> ReadI64;

            /// 从底层读取器按大端字节序读取一个无符号 128 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_u128(&mut self) -> io::Result<u128>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中按大端字节序读取无符号 128 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![
            ///         0x00, 0x03, 0x43, 0x95, 0x4d, 0x60, 0x86, 0x83,
            ///     0x00, 0x03, 0x43, 0x95, 0x4d, 0x60, 0x86, 0x83
            /// ]);
            ///
            /// assert_eq!(16947640962301618749969007319746179, reader.read_u128().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_u128(&mut self) -> ReadU128;

            /// 从底层读取器按大端字节序读取一个有符号 128 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_i128(&mut self) -> io::Result<i128>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中按大端字节序读取有符号 128 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![
            ///     0x80, 0, 0, 0, 0, 0, 0, 0,
            ///     0, 0, 0, 0, 0, 0, 0, 0
            /// ]);
            ///
            /// assert_eq!(i128::MIN, reader.read_i128().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_i128(&mut self) -> ReadI128;

            /// 从底层读取器按大端字节序读取一个 32 位浮点数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_f32(&mut self) -> io::Result<f32>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中读取 32 位浮点数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![0xff, 0x7f, 0xff, 0xff]);
            ///
            /// assert_eq!(f32::MIN, reader.read_f32().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_f32(&mut self) -> ReadF32;

            /// 从底层读取器按大端字节序读取一个 64 位浮点数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_f64(&mut self) -> io::Result<f64>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中读取 64 位浮点数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![
            ///     0xff, 0xef, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff
            /// ]);
            ///
            /// assert_eq!(f64::MIN, reader.read_f64().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_f64(&mut self) -> ReadF64;

            /// 从底层读取器按小端字节序读取一个无符号 16 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_u16_le(&mut self) -> io::Result<u16>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中按小端字节序读取无符号 16 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![2, 5, 3, 0]);
            ///
            /// assert_eq!(1282, reader.read_u16_le().await?);
            /// assert_eq!(3, reader.read_u16_le().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_u16_le(&mut self) -> ReadU16Le;

            /// 从底层读取器按小端字节序读取一个有符号 16 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_i16_le(&mut self) -> io::Result<i16>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中按小端字节序读取有符号 16 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![0x00, 0xc1, 0xff, 0x7c]);
            ///
            /// assert_eq!(-16128, reader.read_i16_le().await?);
            /// assert_eq!(31999, reader.read_i16_le().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_i16_le(&mut self) -> ReadI16Le;

            /// 从底层读取器按小端字节序读取一个无符号 32 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_u32_le(&mut self) -> io::Result<u32>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中按小端字节序读取无符号 32 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![0x00, 0x00, 0x01, 0x0b]);
            ///
            /// assert_eq!(184614912, reader.read_u32_le().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_u32_le(&mut self) -> ReadU32Le;

            /// 从底层读取器按小端字节序读取一个有符号 32 位整数。
            ///
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_i32_le(&mut self) -> io::Result<i32>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中按小端字节序读取有符号 32 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![0xff, 0xff, 0x7a, 0x33]);
            ///
            /// assert_eq!(863698943, reader.read_i32_le().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_i32_le(&mut self) -> ReadI32Le;

            /// 从底层读取器按小端字节序读取一个无符号 64 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_u64_le(&mut self) -> io::Result<u64>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中按小端字节序读取无符号 64 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![
            ///     0x00, 0x03, 0x43, 0x95, 0x4d, 0x60, 0x86, 0x83
            /// ]);
            ///
            /// assert_eq!(9477368352180732672, reader.read_u64_le().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_u64_le(&mut self) -> ReadU64Le;

            /// 从底层读取器按小端字节序读取一个有符号 64 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_i64_le(&mut self) -> io::Result<i64>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中按小端字节序读取有符号 64 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![0x80, 0, 0, 0, 0, 0, 0, 0]);
            ///
            /// assert_eq!(128, reader.read_i64_le().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_i64_le(&mut self) -> ReadI64Le;

            /// 从底层读取器按小端字节序读取一个无符号 128 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_u128_le(&mut self) -> io::Result<u128>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中按小端字节序读取无符号 128 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![
            ///     0x00, 0x03, 0x43, 0x95, 0x4d, 0x60, 0x86, 0x83,
            ///     0x00, 0x03, 0x43, 0x95, 0x4d, 0x60, 0x86, 0x83
            /// ]);
            ///
            /// assert_eq!(174826588484952389081207917399662330624, reader.read_u128_le().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_u128_le(&mut self) -> ReadU128Le;

            /// 从底层读取器按小端字节序读取一个有符号 128 位整数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_i128_le(&mut self) -> io::Result<i128>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中按小端字节序读取有符号 128 位整数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![
            ///     0x80, 0, 0, 0, 0, 0, 0, 0,
            ///     0, 0, 0, 0, 0, 0, 0, 0
            /// ]);
            ///
            /// assert_eq!(128, reader.read_i128_le().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_i128_le(&mut self) -> ReadI128Le;

            /// 从底层读取器按小端字节序读取一个 32 位浮点数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_f32_le(&mut self) -> io::Result<f32>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中读取 32 位浮点数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![0xff, 0xff, 0x7f, 0xff]);
            ///
            /// assert_eq!(f32::MIN, reader.read_f32_le().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_f32_le(&mut self) -> ReadF32Le;

            /// 从底层读取器按小端字节序读取一个 64 位浮点数。
            ///
            /// 等价形式如下：
            ///
            /// ```ignore
            /// async fn read_f64_le(&mut self) -> io::Result<f64>;
            /// ```
            ///
            /// 建议在外层使用缓冲读取器，以减少固定宽度字段连续读取时产生的底层
            /// 系统调用次数；该方法本身只负责按协议读取所需字节。
            ///
            /// # 错误
            ///
            /// 该方法的错误语义与 [`AsyncReadExt::read_exact`] 相同，包括提前 EOF 和底层 I/O 错误。
            ///
            /// [`AsyncReadExt::read_exact`]: AsyncReadExt::read_exact
            ///
            /// # 取消安全性
            ///
            /// 该方法不是取消安全的。如果它作为 [`tokio::select!`](crate::select) 的分支使用，
            /// 而其他分支先完成，底层流位置可能已经推进，部分字段字节也可能已经被消耗；
            /// 重新调用会从新的流位置开始，不能自动恢复被取消的半个字段。
            ///
            /// # 示例
            ///
            /// 从 `AsyncRead` 中读取 64 位浮点数：
            ///
            /// ```rust
            /// use tokio::io::{self, AsyncReadExt};
            ///
            /// use std::io::Cursor;
            ///
            /// # #[tokio::main(flavor = "current_thread")]
            /// # async fn main() -> io::Result<()> {
            /// let mut reader = Cursor::new(vec![
            ///     0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xef, 0xff
            /// ]);
            ///
            /// assert_eq!(f64::MIN, reader.read_f64_le().await?);
            /// Ok(())
            /// # }
            /// ```
            fn read_f64_le(&mut self) -> ReadF64Le;
        }

        /// 从当前数据源持续读取到 EOF，并把所有字节追加到 `buf`。
        ///
        /// 等价形式如下：
        ///
        /// ```ignore
        /// async fn read_to_end(&mut self, buf: &mut Vec<u8>) -> io::Result<usize>;
        /// ```
        ///
        /// 从该数据源读出的所有字节都会追加到调用方提供的 `buf` 后面。该方法会持续调用
        /// [`read()`]，直到底层返回 `Ok(0)` 表示 EOF。它不会清空 `buf`，因此适合在已有
        /// 前缀后继续累积数据。
        ///
        /// 成功时，返回本次调用新读取并追加的字节总数。
        ///
        /// [`read()`]: AsyncReadExt::read
        ///
        /// # 错误
        ///
        /// 如果读取过程中遇到错误，`read_to_end` 会立即完成并返回该错误。错误前已经成功
        /// 读取的字节会保留在 `buf` 中，调用方可以根据协议选择继续读取或丢弃这批数据。
        ///
        /// # 示例
        ///
        /// [`File`][crate::fs::File] 实现了 `Read`：
        ///
        /// ```no_run
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::io::{self, AsyncReadExt};
        /// use tokio::fs::File;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     let mut f = File::open("foo.txt").await?;
        ///     let mut buffer = Vec::new();
        ///
        ///     // 读取整个文件。
        ///     f.read_to_end(&mut buffer).await?;
        ///     Ok(())
        /// }
        /// # }
        /// ```
        ///
        /// 读取文件时也可以使用便捷函数 [`tokio::fs::read`]。
        ///
        /// [`tokio::fs::read`]: fn@crate::fs::read
        fn read_to_end<'a>(&'a mut self, buf: &'a mut Vec<u8>) -> ReadToEnd<'a, Self>
        where
            Self: Unpin,
        {
            read_to_end(self, buf)
        }

        /// 从当前数据源持续读取到 EOF，并把内容作为 `UTF-8` 字符串追加到 `buf`。
        ///
        /// 等价形式如下：
        ///
        /// ```ignore
        /// async fn read_to_string(&mut self, buf: &mut String) -> io::Result<usize>;
        /// ```
        ///
        /// 成功时，返回本次调用读取并追加到 `buf` 的字节数。该计数是字节数，而不是
        /// Unicode 标量值或字符数。
        ///
        /// # 错误
        ///
        /// 如果流中的数据不是有效 `UTF-8`，会返回错误且 `buf` 保持不变。该方法会先验证
        /// 新读取的数据，再一次性提交到目标字符串，避免留下半个无效字符串状态。
        ///
        /// 其他 I/O 错误语义参见 [`read_to_end`][AsyncReadExt::read_to_end]。
        ///
        /// # 示例
        ///
        /// [`File`][crate::fs::File] 实现了 `Read`：
        ///
        /// ```no_run
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::io::{self, AsyncReadExt};
        /// use tokio::fs::File;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     let mut f = File::open("foo.txt").await?;
        ///     let mut buffer = String::new();
        ///
        ///     f.read_to_string(&mut buffer).await?;
        ///     Ok(())
        /// }
        /// # }
        /// ```
        ///
        /// 读取文件为字符串时也可以使用便捷函数 [`crate::fs::read_to_string`]。
        ///
        /// [`crate::fs::read_to_string`]: fn@crate::fs::read_to_string
        fn read_to_string<'a>(&'a mut self, dst: &'a mut String) -> ReadToString<'a, Self>
        where
            Self: Unpin,
        {
            read_to_string(self, dst)
        }

        /// 创建一个适配器，最多从当前读取器读取 `limit` 个字节。
        ///
        /// 返回的 `AsyncRead` 实例会把可读取总量限制在 `limit` 字节以内；达到限制后，
        /// 后续读取始终返回 EOF（`Ok(0)`）。读取错误不会计入已读取字节数，因此错误后的
        /// 后续 [`read()`] 调用仍可能成功，直到累计读取量达到限制。
        ///
        /// [`read()`]: fn@crate::io::AsyncReadExt::read
        ///
        /// [read]: AsyncReadExt::read
        ///
        /// # 示例
        ///
        /// [`File`][crate::fs::File] 实现了 `Read`：
        ///
        /// ```no_run
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::io::{self, AsyncReadExt};
        /// use tokio::fs::File;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     let f = File::open("foo.txt").await?;
        ///     let mut buffer = [0; 5];
        ///
        ///     // 最多读取五个字节。
        ///     let mut handle = f.take(5);
        ///
        ///     handle.read(&mut buffer).await?;
        ///     Ok(())
        /// }
        /// # }
        /// ```
        fn take(self, limit: u64) -> Take<Self>
        where
            Self: Sized,
        {
            take(self, limit)
        }
    }
}

impl<R: AsyncRead + ?Sized> AsyncReadExt for R {}
