use crate::fs::asyncify;

use std::collections::VecDeque;
use std::ffi::OsString;
use std::fs::{FileType, Metadata};
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

#[cfg(test)]
use super::mocks::spawn_blocking;
#[cfg(test)]
use super::mocks::JoinHandle;
#[cfg(not(test))]
use crate::blocking::spawn_blocking;
#[cfg(not(test))]
use crate::blocking::JoinHandle;

const CHUNK_SIZE: usize = 32;

/// 返回一个遍历目录项的异步流。
///
/// 这是 [`std::fs::read_dir`] 的异步版本。
///
/// 该操作通过 [`spawn_blocking`] 在线程池中分批运行等价的阻塞目录读取。内部一次最多缓存
/// `CHUNK_SIZE` 个目录项，避免每个条目都单独提交阻塞任务。
///
/// [`spawn_blocking`]: crate::task::spawn_blocking
pub async fn read_dir(path: impl AsRef<Path>) -> io::Result<ReadDir> {
    let path = path.as_ref().to_owned();
    asyncify(|| -> io::Result<ReadDir> {
        let mut std = std::fs::read_dir(path)?;
        let mut buf = VecDeque::with_capacity(CHUNK_SIZE);
        let remain = ReadDir::next_chunk(&mut buf, &mut std);

        Ok(ReadDir(State::Idle(Some((buf, std, remain)))))
    })
    .await
}

/// 按批次读取目录中的条目。
///
/// 该结构体由本模块的 [`read_dir`] 函数返回，并逐个产出 [`DirEntry`]。通过 [`DirEntry`]
/// 可以获取条目的路径、文件名、文件类型和平台相关元数据。
///
/// `ReadDir` 可以通过 [`ReadDirStream`] 转换为实现 `Stream` 的包装器。
///
/// [`ReadDirStream`]: https://docs.rs/tokio-stream/0.1/tokio_stream/wrappers/struct.ReadDirStream.html
///
/// # 错误
///
/// 如果遍历过程中底层目录迭代器返回间歇性 I/O 错误，该流会把对应条目返回为 [`Err`]。
///
/// [`read_dir`]: read_dir
/// [`DirEntry`]: DirEntry
/// [`Err`]: std::result::Result::Err
#[derive(Debug)]
#[must_use = "streams do nothing unless polled"]
pub struct ReadDir(State);

#[derive(Debug)]
enum State {
    Idle(Option<(VecDeque<io::Result<DirEntry>>, std::fs::ReadDir, bool)>),
    Pending(JoinHandle<(VecDeque<io::Result<DirEntry>>, std::fs::ReadDir, bool)>),
}

impl ReadDir {
    /// 返回目录流中的下一个条目。
    ///
    /// # 取消安全性
    ///
    /// 该方法是取消安全的。取消等待不会丢失已经缓存的目录项；下一次调用会继续从当前
    /// `ReadDir` 状态产出。
    pub async fn next_entry(&mut self) -> io::Result<Option<DirEntry>> {
        use std::future::poll_fn;
        poll_fn(|cx| self.poll_next_entry(cx)).await
    }

    /// 轮询目录流中的下一个条目。
    ///
    /// 该方法可能返回：
    ///
    /// * `Poll::Pending`：下一批目录项尚未从阻塞线程返回。
    /// * `Poll::Ready(Ok(Some(entry)))`：已经取得下一个目录项。
    /// * `Poll::Ready(Ok(None))`：目录流已经耗尽。
    /// * `Poll::Ready(Err(err))`：读取下一个目录项时发生 I/O 错误。
    ///
    /// 返回 `Poll::Pending` 时，传入 `Context` 中的 `Waker` 会在阻塞任务完成、下一批目录项
    /// 可用后被唤醒。
    ///
    /// 如果多次调用 `poll_next_entry`，只有最近一次调用传入的 `Context` 中的 `Waker` 会被
    /// 保留用于后续唤醒。
    pub fn poll_next_entry(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<DirEntry>>> {
        loop {
            match self.0 {
                State::Idle(ref mut data) => {
                    let (buf, _, ref remain) = data.as_mut().unwrap();

                    if let Some(ent) = buf.pop_front() {
                        return Poll::Ready(ent.map(Some));
                    } else if !remain {
                        return Poll::Ready(Ok(None));
                    }

                    let (mut buf, mut std, _) = data.take().unwrap();

                    self.0 = State::Pending(spawn_blocking(move || {
                        let remain = ReadDir::next_chunk(&mut buf, &mut std);
                        (buf, std, remain)
                    }));
                }
                State::Pending(ref mut rx) => {
                    self.0 = State::Idle(Some(ready!(Pin::new(rx).poll(cx))?));
                }
            }
        }
    }

    fn next_chunk(buf: &mut VecDeque<io::Result<DirEntry>>, std: &mut std::fs::ReadDir) -> bool {
        for _ in 0..CHUNK_SIZE {
            let ret = match std.next() {
                Some(ret) => ret,
                None => return false,
            };

            let success = ret.is_ok();

            buf.push_back(ret.map(|std| DirEntry {
                #[cfg(not(any(
                    target_os = "solaris",
                    target_os = "illumos",
                    target_os = "haiku",
                    target_os = "vxworks",
                    target_os = "aix",
                    target_os = "nto",
                    target_os = "vita",
                )))]
                file_type: std.file_type().ok(),
                std: Arc::new(std),
            }));

            if !success {
                break;
            }
        }

        true
    }
}

feature! {
    #![unix]

    use std::os::unix::fs::DirEntryExt;

    impl DirEntry {
        /// 返回底层 `dirent` 结构中的 `d_ino` 字段。
        ///
        /// # 示例
        ///
        /// ```
        /// use tokio::fs;
        ///
        /// # #[tokio::main]
        /// # async fn main() -> std::io::Result<()> {
        /// let mut entries = fs::read_dir(".").await?;
        /// while let Some(entry) = entries.next_entry().await? {
        ///     // 此处的 `entry` 是一个 `DirEntry`。
        ///     println!("{:?}: {}", entry.file_name(), entry.ino());
        /// }
        /// # Ok(())
        /// # }
        /// ```
        pub fn ino(&self) -> u64 {
            self.as_inner().ino()
        }
    }
}

/// [`ReadDir`] 流返回的目录项。
///
/// [`ReadDir`]: struct@ReadDir
///
/// 这是 [`std::fs::DirEntry`] 面向 Tokio 运行时的异步封装。
///
/// 一个 `DirEntry` 表示文件系统目录中的一个条目。调用方可以通过方法查询完整路径、文件名、
/// 文件类型，或通过平台扩展 trait 获取更多元数据。
#[derive(Debug)]
pub struct DirEntry {
    #[cfg(not(any(
        target_os = "solaris",
        target_os = "illumos",
        target_os = "haiku",
        target_os = "vxworks",
        target_os = "aix",
        target_os = "nto",
        target_os = "vita",
    )))]
    file_type: Option<FileType>,
    std: Arc<std::fs::DirEntry>,
}

impl DirEntry {
    /// 返回该目录项代表文件的完整路径。
    ///
    /// 完整路径由传给 `read_dir` 的原始目录路径与该条目的文件名拼接而成；它不保证是规范化
    /// 绝对路径。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let mut entries = fs::read_dir(".").await?;
    ///
    /// while let Some(entry) = entries.next_entry().await? {
    ///     println!("{:?}", entry.path());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// 输出类似：
    ///
    /// ```text
    /// "./whatever.txt"
    /// "./foo.html"
    /// "./hello_world.rs"
    /// ```
    ///
    /// 实际文本取决于当前目录 `.` 中的文件。
    pub fn path(&self) -> PathBuf {
        self.std.path()
    }

    /// 返回该目录项的裸文件名，不包含任何前置路径组件。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::fs;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let mut entries = fs::read_dir(".").await?;
    ///
    /// while let Some(entry) = entries.next_entry().await? {
    ///     println!("{:?}", entry.file_name());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn file_name(&self) -> OsString {
        self.std.file_name()
    }

    /// 返回该目录项指向文件的元数据。
    ///
    /// 如果该目录项本身是符号链接，该函数不会继续跟随链接目标。
    ///
    /// # 平台特定行为
    ///
    /// 在 Windows 上，该函数通常很便宜，不需要额外系统调用；在 Unix 平台上，它等价于对
    /// 路径调用 `symlink_metadata`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::fs;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let mut entries = fs::read_dir(".").await?;
    ///
    /// while let Some(entry) = entries.next_entry().await? {
    ///     if let Ok(metadata) = entry.metadata().await {
    ///         // 展示该目录项的权限。
    ///         println!("{:?}: {:?}", entry.path(), metadata.permissions());
    ///     } else {
    ///         println!("无法获取文件类型：{:?}", entry.path());
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn metadata(&self) -> io::Result<Metadata> {
        let std = self.std.clone();
        asyncify(move || std.metadata()).await
    }

    /// 返回该目录项指向文件的文件类型。
    ///
    /// 如果该目录项本身是符号链接，该函数不会继续跟随链接目标。
    ///
    /// # 平台特定行为
    ///
    /// 在 Windows 和多数 Unix 平台上，该函数不需要额外系统调用；某些 Unix 平台可能需要
    /// 等价调用 `symlink_metadata` 才能得知目标文件类型。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::fs;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let mut entries = fs::read_dir(".").await?;
    ///
    /// while let Some(entry) = entries.next_entry().await? {
    ///     if let Ok(file_type) = entry.file_type().await {
    ///         // 展示该目录项的文件类型。
    ///         println!("{:?}: {:?}", entry.path(), file_type);
    ///     } else {
    ///         println!("无法获取文件类型：{:?}", entry.path());
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn file_type(&self) -> io::Result<FileType> {
        #[cfg(not(any(
            target_os = "solaris",
            target_os = "illumos",
            target_os = "haiku",
            target_os = "vxworks",
            target_os = "aix",
            target_os = "nto",
            target_os = "vita",
        )))]
        if let Some(file_type) = self.file_type {
            return Ok(file_type);
        }

        let std = self.std.clone();
        asyncify(move || std.file_type()).await
    }

    /// 返回底层 `std::fs::DirEntry` 的引用，供 Unix 扩展方法读取平台字段。
    #[cfg(unix)]
    pub(super) fn as_inner(&self) -> &std::fs::DirEntry {
        &self.std
    }
}
