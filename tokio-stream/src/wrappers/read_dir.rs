use crate::Stream;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::fs::{DirEntry, ReadDir};

/// 将 [`tokio::fs::ReadDir`] 适配为 [`Stream`] 的包装器。
///
/// 把目录遍历器的 `next_entry().await` 封装成 `Stream`，逐个产出目录项
/// `io::Result<DirEntry>`。遍历到目录末尾返回 `None`，流结束。
///
/// 不保证目录项的返回顺序（取决于底层文件系统），也不会递归进入子目录。
/// `poll_next` 内部用 `Result::transpose` 把 `Result<Option<_>>` 转成
/// `Option<Result<_>>` 以契合 `Stream` 约定。
///
/// # Example
///
/// ```
/// use tokio::fs::read_dir;
/// use tokio_stream::{StreamExt, wrappers::ReadDirStream};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
/// let dirs = read_dir(".").await?;
/// let mut dirs = ReadDirStream::new(dirs);
/// while let Some(dir) = dirs.next().await {
///     let dir = dir?;
///     println!("{}", dir.path().display());
/// }
/// # Ok(())
/// # }
/// ```
///
/// [`tokio::fs::ReadDir`]: struct@tokio::fs::ReadDir
/// [`Stream`]: trait@crate::Stream
#[derive(Debug)]
#[cfg_attr(docsrs, doc(cfg(feature = "fs")))]
pub struct ReadDirStream {
    inner: ReadDir,
}

impl ReadDirStream {
    /// 创建一个 `ReadDirStream`。
    pub fn new(read_dir: ReadDir) -> Self {
        Self { inner: read_dir }
    }

    /// 取回内部的 `ReadDir`。
    pub fn into_inner(self) -> ReadDir {
        self.inner
    }
}

impl Stream for ReadDirStream {
    type Item = io::Result<DirEntry>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.poll_next_entry(cx).map(Result::transpose)
    }
}

impl AsRef<ReadDir> for ReadDirStream {
    fn as_ref(&self) -> &ReadDir {
        &self.inner
    }
}

impl AsMut<ReadDir> for ReadDirStream {
    fn as_mut(&mut self) -> &mut ReadDir {
        &mut self.inner
    }
}
