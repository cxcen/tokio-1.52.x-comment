use crate::io::seek::{seek, Seek};
use crate::io::AsyncSeek;
use std::io::SeekFrom;

cfg_io_util! {
    /// 为 [`AsyncSeek`] 类型补充便捷方法的扩展 trait。
    ///
    /// 这些方法把底层的轮询式定位操作包装成 `Future`，调用方可以在 `async`
    /// 上下文中顺序表达文件位置移动，同时仍保留 `AsyncSeek` 原有的状态机语义：
    /// 定位请求会先提交给对象，完成后再返回新的流位置。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::io::{self, Cursor, SeekFrom};
    /// use tokio::io::{AsyncSeekExt, AsyncReadExt};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> io::Result<()> {
    /// let mut cursor = Cursor::new(b"abcdefg");
    ///
    /// // `seek` 方法由这个扩展 trait 提供。
    /// cursor.seek(SeekFrom::Start(3)).await?;
    ///
    /// let mut buf = [0; 1];
    /// let n = cursor.read(&mut buf).await?;
    /// assert_eq!(n, 1);
    /// assert_eq!(buf, [b'd']);
    ///
    /// Ok(())
    /// # }
    /// ```
    ///
    /// 更多异步 I/O 约定请参阅 [`crate::io`] 模块文档。
    ///
    /// [`AsyncSeek`]: AsyncSeek
    pub trait AsyncSeekExt: AsyncSeek {
        /// 创建一个 `Future`，把 I/O 对象定位到 `pos`，完成后返回新的流位置。
        ///
        /// 等价形式如下：
        ///
        /// ```ignore
        /// async fn seek(&mut self, pos: SeekFrom) -> io::Result<u64>;
        /// ```
        ///
        /// 如果底层定位失败，返回值只携带错误；已经提交到对象内部的定位状态由该对象
        /// 自己维护，调用方不能假设当前位置仍停留在调用前。对需要恢复位置的协议，
        /// 应在错误路径显式重新定位或丢弃该对象。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// use tokio::fs::File;
        /// use tokio::io::{AsyncSeekExt, AsyncReadExt};
        ///
        /// use std::io::SeekFrom;
        ///
        /// # async fn dox() -> std::io::Result<()> {
        /// let mut file = File::open("foo.txt").await?;
        /// file.seek(SeekFrom::Start(6)).await?;
        ///
        /// let mut contents = vec![0u8; 10];
        /// file.read_exact(&mut contents).await?;
        /// # Ok(())
        /// # }
        /// # }
        /// ```
        fn seek(&mut self, pos: SeekFrom) -> Seek<'_, Self>
        where
            Self: Unpin,
        {
            seek(self, pos)
        }

        /// 创建一个 `Future`，把流位置重新移动到起点。
        ///
        /// 这是 `self.seek(SeekFrom::Start(0))` 的便捷封装。语义上它会经过
        /// 与 [`seek`](Self::seek) 相同的异步定位状态机，因此错误处理和取消后的
        /// 对象状态也与普通定位调用保持一致。
        fn rewind(&mut self) -> Seek<'_, Self>
        where
            Self: Unpin,
        {
            self.seek(SeekFrom::Start(0))
        }

        /// 创建一个 `Future`，返回当前流位置相对于起点的偏移量。
        ///
        /// 这等价于 `self.seek(SeekFrom::Current(0))`。底层对象仍可能需要一次真实
        /// 的定位查询，因此调用方应把它视为异步 I/O 操作，而不是纯内存字段读取。
        fn stream_position(&mut self) -> Seek<'_, Self>
        where
            Self: Unpin,
        {
            self.seek(SeekFrom::Current(0))
        }
    }
}

impl<S: AsyncSeek + ?Sized> AsyncSeekExt for S {}
