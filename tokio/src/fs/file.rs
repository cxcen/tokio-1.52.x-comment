//! 与 [`File`] 相关的文件句柄类型。
//!
//! [`File`]: File

use crate::fs::{asyncify, OpenOptions};
use crate::io::blocking::{Buf, DEFAULT_MAX_BUF_SIZE};
use crate::io::{AsyncRead, AsyncSeek, AsyncWrite, ReadBuf};
use crate::sync::Mutex;

use std::cmp;
use std::fmt;
use std::fs::{Metadata, Permissions};
use std::future::Future;
use std::io::{self, Seek, SeekFrom};
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

#[cfg(test)]
use super::mocks::JoinHandle;
#[cfg(test)]
use super::mocks::MockFile as StdFile;
#[cfg(test)]
use super::mocks::{spawn_blocking, spawn_mandatory_blocking};
#[cfg(not(test))]
use crate::blocking::JoinHandle;
#[cfg(not(test))]
use crate::blocking::{spawn_blocking, spawn_mandatory_blocking};
#[cfg(not(test))]
use std::fs::File as StdFile;

cfg_io_uring! {
    #[cfg(not(test))]
    use crate::spawn;
}

/// 指向文件系统中一个已打开文件的异步句柄。
///
/// 这是 [`std::fs::File`] 面向 Tokio 运行时的封装。公开接口表现为异步 I/O，但多数平台
/// 的文件系统 API 本身仍是阻塞的，因此实际读写通常会被提交到阻塞线程池；启用
/// io-uring 的 Linux 配置下，读取路径可以走 io-uring。
///
/// `File` 是否可读或可写取决于打开时使用的选项。它也实现 [`AsyncSeek`]，用于移动文件
/// 内部维护的逻辑游标；未完成的读写和 seek 会通过内部状态机串行化。
///
/// 如果仍有未完成的 I/O 操作，`File` 离开作用域时不会保证底层文件立即关闭。若需要在丢弃
/// 前等待已提交写入完成，应先调用 [`flush`]。注意，`flush` 只等待 Tokio 内部后台写入完成，
/// 不保证数据已经落盘；操作系统仍可能把修改保留在内存缓冲区中。需要要求 OS 写入磁盘时，
/// 请使用 [`sync_all`]。
///
/// 读写 `File` 通常通过 [`AsyncReadExt`] 和 [`AsyncWriteExt`] 上的便捷方法完成。
///
/// [`AsyncSeek`]: trait@crate::io::AsyncSeek
/// [`flush`]: fn@crate::io::AsyncWriteExt::flush
/// [`sync_all`]: fn@crate::fs::File::sync_all
/// [`AsyncReadExt`]: trait@crate::io::AsyncReadExt
/// [`AsyncWriteExt`]: trait@crate::io::AsyncWriteExt
///
/// # 示例
///
/// 创建新文件并异步写入字节：
///
/// ```no_run
/// use tokio::fs::File;
/// use tokio::io::AsyncWriteExt; // 提供 write_all()
///
/// # async fn dox() -> std::io::Result<()> {
/// let mut file = File::create("foo.txt").await?;
/// file.write_all(b"hello, world!").await?;
/// # Ok(())
/// # }
/// ```
///
/// 将文件内容读取到缓冲区：
///
/// ```no_run
/// use tokio::fs::File;
/// use tokio::io::AsyncReadExt; // 提供 read_to_end()
///
/// # async fn dox() -> std::io::Result<()> {
/// let mut file = File::open("foo.txt").await?;
///
/// let mut contents = vec![];
/// file.read_to_end(&mut contents).await?;
///
/// println!("len = {}", contents.len());
/// # Ok(())
/// # }
/// ```
pub struct File {
    std: Arc<StdFile>,
    inner: Mutex<Inner>,
    max_buf_size: usize,
}

struct Inner {
    state: State,

    /// 写入或刷新产生的错误会在后续写入/刷新调用中返回。如果读路径在等待先前写入完成时
    /// 观察到写错误，会先保存错误类型，直到下一次写入或刷新时再暴露给调用方。
    last_write_err: Option<io::ErrorKind>,

    pos: u64,
}

#[derive(Debug)]
enum State {
    Idle(Option<Buf>),
    Busy(JoinHandle<(Operation, Buf)>),
}

#[derive(Debug)]
enum Operation {
    Read(io::Result<usize>),
    Write(io::Result<()>),
    Seek(io::Result<u64>),
}

impl File {
    /// 尝试以只读模式打开文件。
    ///
    /// 更多打开选项和错误语义请参阅 [`OpenOptions`]。
    ///
    /// # 错误
    ///
    /// 如果在 Tokio 运行时外调用，或路径不存在，该函数会返回错误。其他错误遵循
    /// `OpenOptions::open` 的平台打开语义。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::File;
    /// use tokio::io::AsyncReadExt;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let mut file = File::open("foo.txt").await?;
    ///
    /// let mut contents = vec![];
    /// file.read_to_end(&mut contents).await?;
    ///
    /// println!("len = {}", contents.len());
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`read_to_end`] 方法由 [`AsyncReadExt`] trait 提供。
    ///
    /// [`read_to_end`]: fn@crate::io::AsyncReadExt::read_to_end
    /// [`AsyncReadExt`]: trait@crate::io::AsyncReadExt
    pub async fn open(path: impl AsRef<Path>) -> io::Result<File> {
        Self::options().read(true).open(path).await
    }

    /// 以只写模式打开文件。
    ///
    /// 如果文件不存在会创建文件；如果文件已经存在，会先把文件截断为 0 长度。
    ///
    /// 更多打开选项和平台差异请参阅 [`OpenOptions`]。
    ///
    /// # 错误
    ///
    /// 如果在 Tokio 运行时外调用，或底层 [`create`] 调用返回错误，该函数会返回错误。
    ///
    /// [`create`]: std::fs::File::create
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::File;
    /// use tokio::io::AsyncWriteExt;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let mut file = File::create("foo.txt").await?;
    /// file.write_all(b"hello, world!").await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`write_all`] 方法由 [`AsyncWriteExt`] trait 提供。
    ///
    /// [`write_all`]: fn@crate::io::AsyncWriteExt::write_all
    /// [`AsyncWriteExt`]: trait@crate::io::AsyncWriteExt
    pub async fn create(path: impl AsRef<Path>) -> io::Result<File> {
        Self::options()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
            .await
    }

    /// 以读写模式创建一个新文件。
    ///
    /// 如果文件不存在，该函数会创建它；如果文件已经存在，则返回错误。因此，只要调用成功，
    /// 返回的文件句柄就保证指向本次新建的文件。
    ///
    /// 该选项的价值在于原子性：如果先检查文件是否存在再创建文件，另一个进程可能在检查和
    /// 创建之间抢先创建目标文件，形成 TOCTOU 竞态或攻击面。
    ///
    /// 也可以用 `File::options().read(true).write(true).create_new(true).open(...)` 表达同一语义。
    ///
    /// 更多打开选项和平台差异请参阅 [`OpenOptions`]。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::File;
    /// use tokio::io::AsyncWriteExt;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let mut file = File::create_new("foo.txt").await?;
    /// file.write_all(b"hello, world!").await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`write_all`] 方法由 [`AsyncWriteExt`] trait 提供。
    ///
    /// [`write_all`]: fn@crate::io::AsyncWriteExt::write_all
    /// [`AsyncWriteExt`]: trait@crate::io::AsyncWriteExt
    pub async fn create_new<P: AsRef<Path>>(path: P) -> std::io::Result<File> {
        Self::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)
            .await
    }

    /// 返回一个新的 [`OpenOptions`] 对象。
    ///
    /// 当 [`open`](Self::open) 或 [`create`](Self::create) 的固定组合不适合时，可以使用
    /// 该对象配置更细粒度的打开模式。
    ///
    /// 它等价于 `OpenOptions::new()`，但写法更贴近 `File`：可以写成
    /// `File::options().append(true).open("example.log")`，同时避免额外导入 `OpenOptions`。
    ///
    /// 更多细节请参阅 [`OpenOptions::new`]。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::File;
    /// use tokio::io::AsyncWriteExt;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let mut f = File::options().append(true).open("example.log").await?;
    /// f.write_all(b"new line\n").await?;
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn options() -> OpenOptions {
        OpenOptions::new()
    }

    /// 将 [`std::fs::File`] 转换为 [`tokio::fs::File`](File)。
    ///
    /// 该函数不执行阻塞 I/O，只把已有标准库文件句柄放入 Tokio 的文件状态机中。之后的
    /// 异步读写会按照 Tokio 的后台任务或 io-uring 路径执行。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// // 这一行可能阻塞，不建议在 Tokio 运行时工作线程上直接执行。
    /// let std_file = std::fs::File::open("foo.txt").unwrap();
    /// let file = tokio::fs::File::from_std(std_file);
    /// ```
    pub fn from_std(std: StdFile) -> File {
        File {
            std: Arc::new(std),
            inner: Mutex::new(Inner {
                state: State::Idle(Some(Buf::with_capacity(0))),
                last_write_err: None,
                pos: 0,
            }),
            max_buf_size: DEFAULT_MAX_BUF_SIZE,
        }
    }

    /// 尝试把 OS 内部维护的文件数据和元数据都同步到磁盘。
    ///
    /// 调用前会先等待 Tokio 内部正在进行的文件操作完成，然后调用底层文件句柄的同步接口。
    /// 成功返回表示操作系统已经尽力把文件内容和元数据提交到底层文件系统。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::File;
    /// use tokio::io::AsyncWriteExt;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let mut file = File::create("foo.txt").await?;
    /// file.write_all(b"hello, world!").await?;
    /// file.sync_all().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`write_all`] 方法由 [`AsyncWriteExt`] trait 提供。
    ///
    /// [`write_all`]: fn@crate::io::AsyncWriteExt::write_all
    /// [`AsyncWriteExt`]: trait@crate::io::AsyncWriteExt
    pub async fn sync_all(&self) -> io::Result<()> {
        let mut inner = self.inner.lock().await;
        inner.complete_inflight().await;

        let std = self.std.clone();
        asyncify(move || std.sync_all()).await
    }

    /// 与 `sync_all` 类似，但可以不把文件元数据同步到文件系统。
    ///
    /// 该方法适合只要求内容持久化、但不要求元数据立即落盘的场景，目标是减少磁盘操作。
    ///
    /// 某些平台可能直接用 `sync_all` 实现该方法，因此实际成本可能与完整同步相同。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::File;
    /// use tokio::io::AsyncWriteExt;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let mut file = File::create("foo.txt").await?;
    /// file.write_all(b"hello, world!").await?;
    /// file.sync_data().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`write_all`] 方法由 [`AsyncWriteExt`] trait 提供。
    ///
    /// [`write_all`]: fn@crate::io::AsyncWriteExt::write_all
    /// [`AsyncWriteExt`]: trait@crate::io::AsyncWriteExt
    pub async fn sync_data(&self) -> io::Result<()> {
        let mut inner = self.inner.lock().await;
        inner.complete_inflight().await;

        let std = self.std.clone();
        asyncify(move || std.sync_data()).await
    }

    /// 截断或扩展底层文件，把文件长度设置为 `size`。
    ///
    /// 如果 `size` 小于当前文件长度，文件会被截短；如果大于当前长度，文件会扩展到该大小，
    /// 中间新增的数据按平台文件系统规则填充为 0。调用前会先处理内部未读缓冲区，确保文件
    /// 游标位置与底层句柄一致。
    ///
    /// # 错误
    ///
    /// 如果文件不是以可写方式打开，该函数会返回错误。底层文件系统也可能返回权限、空间或
    /// 其他平台相关错误。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::File;
    /// use tokio::io::AsyncWriteExt;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let mut file = File::create("foo.txt").await?;
    /// file.write_all(b"hello, world!").await?;
    /// file.set_len(10).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`write_all`] 方法由 [`AsyncWriteExt`] trait 提供。
    ///
    /// [`write_all`]: fn@crate::io::AsyncWriteExt::write_all
    /// [`AsyncWriteExt`]: trait@crate::io::AsyncWriteExt
    pub async fn set_len(&self, size: u64) -> io::Result<()> {
        let mut inner = self.inner.lock().await;
        inner.complete_inflight().await;

        let mut buf = match inner.state {
            State::Idle(ref mut buf_cell) => buf_cell.take().unwrap(),
            _ => unreachable!(),
        };

        let seek = if !buf.is_empty() {
            Some(SeekFrom::Current(buf.discard_read()))
        } else {
            None
        };

        let std = self.std.clone();

        inner.state = State::Busy(spawn_blocking(move || {
            let res = if let Some(seek) = seek {
                (&*std).seek(seek).and_then(|_| std.set_len(size))
            } else {
                std.set_len(size)
            }
            .map(|()| 0); // 该值稍后只用于更新位置，具体数值会被丢弃。

            // 以 seek 结果返回，复用后续统一的状态恢复路径。
            (Operation::Seek(res), buf)
        }));

        let (op, buf) = match inner.state {
            State::Idle(_) => unreachable!(),
            State::Busy(ref mut rx) => rx.await?,
        };

        inner.state = State::Idle(Some(buf));

        match op {
            Operation::Seek(res) => res.map(|pos| {
                inner.pos = pos;
            }),
            _ => unreachable!(),
        }
    }

    /// 查询底层文件的元数据。
    ///
    /// 该方法通过底层句柄查询当前文件状态，不需要路径重新解析。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::File;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let file = File::open("foo.txt").await?;
    /// let metadata = file.metadata().await?;
    ///
    /// println!("{:?}", metadata);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn metadata(&self) -> io::Result<Metadata> {
        let std = self.std.clone();
        asyncify(move || std.metadata()).await
    }

    /// 创建一个新的 `File` 实例，与当前实例共享同一个底层文件句柄。
    ///
    /// 两个 `File` 的读、写和 seek 都会影响同一个底层文件位置。克隆前会先等待当前实例中
    /// 已提交但未完成的操作完成，避免把未决状态复制到新句柄中。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::File;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let file = File::open("foo.txt").await?;
    /// let file_clone = file.try_clone().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn try_clone(&self) -> io::Result<File> {
        self.inner.lock().await.complete_inflight().await;
        let std = self.std.clone();
        let std_file = asyncify(move || std.try_clone()).await?;
        let mut file = File::from_std(std_file);
        file.set_max_buf_size(self.max_buf_size);
        Ok(file)
    }

    /// 将 `File` 拆解回 [`std::fs::File`]。
    ///
    /// 该函数是异步的，因为它会先等待所有正在进行的操作完成。若只想立即尝试转换并在有
    /// 未决操作时取回原 `File`，请使用 [`File::try_into_std`]。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::File;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let tokio_file = File::open("foo.txt").await?;
    /// let std_file = tokio_file.into_std().await;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn into_std(mut self) -> StdFile {
        self.inner.get_mut().complete_inflight().await;
        Arc::try_unwrap(self.std).expect("Arc::try_unwrap failed")
    }

    /// 立即尝试把 `File` 拆解回 [`std::fs::File`]。
    ///
    /// # 错误
    ///
    /// 如果仍有共享引用或正在进行的操作，函数会返回包含原 `File` 的错误值；调用方可以稍后
    /// 再次尝试或改用 [`File::into_std`] 等待完成。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::File;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let tokio_file = File::open("foo.txt").await?;
    /// let std_file = tokio_file.try_into_std().unwrap();
    /// # Ok(())
    /// # }
    /// ```
    #[allow(clippy::result_large_err)]
    pub fn try_into_std(mut self) -> Result<StdFile, Self> {
        match Arc::try_unwrap(self.std) {
            Ok(file) => Ok(file),
            Err(std_file_arc) => {
                self.std = std_file_arc;
                Err(self)
            }
        }
    }

    /// 修改底层文件的权限。
    ///
    /// # 平台特定行为
    ///
    /// 当前该函数在 Unix 上对应 `fchmod`，在 Windows 上对应 `SetFileInformationByHandle`。
    /// 这些底层调用关系是实现细节，[未来可能调整][changes]。
    ///
    /// [changes]: https://doc.rust-lang.org/std/io/index.html#platform-specific-behavior
    ///
    /// # 错误
    ///
    /// 如果用户没有修改底层文件属性的权限，该函数会返回错误。平台也可能在其他未明确列出
    /// 的情况下返回 OS 特定错误。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::File;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let file = File::open("foo.txt").await?;
    /// let mut perms = file.metadata().await?.permissions();
    /// perms.set_readonly(true);
    /// file.set_permissions(perms).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn set_permissions(&self, perm: Permissions) -> io::Result<()> {
        let std = self.std.clone();
        asyncify(move || std.set_permissions(perm)).await
    }

    /// 设置底层 [`AsyncRead`] / [`AsyncWrite`] 操作使用的最大缓冲区大小。
    ///
    /// Tokio 默认使用一个通用上限，但不同工作负载可能需要调节它：较大的值可以减少大文件
    /// 读写的后台任务次数，较小的值可以限制单个文件操作占用的内存。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::File;
    /// use tokio::io::AsyncWriteExt;
    ///
    /// # async fn dox() -> std::io::Result<()> {
    /// let mut file = File::open("foo.txt").await?;
    ///
    /// // 将最大缓冲区大小设置为 8 MiB。
    /// file.set_max_buf_size(8 * 1024 * 1024);
    ///
    /// let mut buf = vec![1; 1024 * 1024 * 1024];
    ///
    /// // 以每块最多 8 MiB 的方式写入 1 GiB 缓冲区。
    /// file.write_all(&mut buf).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn set_max_buf_size(&mut self, max_buf_size: usize) {
        self.max_buf_size = max_buf_size;
    }

    /// 获取底层 [`AsyncRead`] / [`AsyncWrite`] 操作使用的最大缓冲区大小。
    pub fn max_buf_size(&self) -> usize {
        self.max_buf_size
    }
}

impl AsyncRead for File {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        dst: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        ready!(crate::trace::trace_leaf(cx));

        let me = self.get_mut();
        let inner = me.inner.get_mut();

        loop {
            match inner.state {
                State::Idle(ref mut buf_cell) => {
                    let mut buf = buf_cell.take().unwrap();

                    if !buf.is_empty() || dst.remaining() == 0 {
                        buf.copy_to(dst);
                        *buf_cell = Some(buf);
                        return Poll::Ready(Ok(()));
                    }

                    let std = me.std.clone();

                    let max_buf_size = cmp::min(dst.remaining(), me.max_buf_size);
                    inner.state = State::Busy(Inner::poll_read_inner(std, buf, max_buf_size)?);
                }
                State::Busy(ref mut rx) => {
                    let (op, mut buf) = ready!(Pin::new(rx).poll(cx))?;

                    match op {
                        Operation::Read(Ok(_)) => {
                            buf.copy_to(dst);
                            inner.state = State::Idle(Some(buf));
                            return Poll::Ready(Ok(()));
                        }
                        Operation::Read(Err(e)) => {
                            assert!(buf.is_empty());

                            inner.state = State::Idle(Some(buf));
                            return Poll::Ready(Err(e));
                        }
                        Operation::Write(Ok(())) => {
                            assert!(buf.is_empty());
                            inner.state = State::Idle(Some(buf));
                            continue;
                        }
                        Operation::Write(Err(e)) => {
                            assert!(inner.last_write_err.is_none());
                            inner.last_write_err = Some(e.kind());
                            inner.state = State::Idle(Some(buf));
                        }
                        Operation::Seek(result) => {
                            assert!(buf.is_empty());
                            inner.state = State::Idle(Some(buf));
                            if let Ok(pos) = result {
                                inner.pos = pos;
                            }
                            continue;
                        }
                    }
                }
            }
        }
    }
}

impl AsyncSeek for File {
    fn start_seek(self: Pin<&mut Self>, mut pos: SeekFrom) -> io::Result<()> {
        let me = self.get_mut();
        let inner = me.inner.get_mut();

        match inner.state {
            State::Busy(_) => Err(io::Error::new(
                io::ErrorKind::Other,
                "other file operation is pending, call poll_complete before start_seek",
            )),
            State::Idle(ref mut buf_cell) => {
                let mut buf = buf_cell.take().unwrap();

                // 把内部读缓冲区中尚未消费的数据折算进 seek 偏移，确保底层文件位置与调用方
                // 看到的逻辑位置一致。
                if !buf.is_empty() {
                    let n = buf.discard_read();

                    if let SeekFrom::Current(ref mut offset) = pos {
                        *offset += n;
                    }
                }

                let std = me.std.clone();

                inner.state = State::Busy(spawn_blocking(move || {
                    let res = (&*std).seek(pos);
                    (Operation::Seek(res), buf)
                }));
                Ok(())
            }
        }
    }

    fn poll_complete(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        ready!(crate::trace::trace_leaf(cx));
        let inner = self.inner.get_mut();

        loop {
            match inner.state {
                State::Idle(_) => return Poll::Ready(Ok(inner.pos)),
                State::Busy(ref mut rx) => {
                    let (op, buf) = ready!(Pin::new(rx).poll(cx))?;
                    inner.state = State::Idle(Some(buf));

                    match op {
                        Operation::Read(_) => {}
                        Operation::Write(Err(e)) => {
                            assert!(inner.last_write_err.is_none());
                            inner.last_write_err = Some(e.kind());
                        }
                        Operation::Write(_) => {}
                        Operation::Seek(res) => {
                            if let Ok(pos) = res {
                                inner.pos = pos;
                            }
                            return Poll::Ready(res);
                        }
                    }
                }
            }
        }
    }
}

impl AsyncWrite for File {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        src: &[u8],
    ) -> Poll<io::Result<usize>> {
        ready!(crate::trace::trace_leaf(cx));
        let me = self.get_mut();
        let inner = me.inner.get_mut();

        if let Some(e) = inner.last_write_err.take() {
            return Poll::Ready(Err(e.into()));
        }

        loop {
            match inner.state {
                State::Idle(ref mut buf_cell) => {
                    let mut buf = buf_cell.take().unwrap();

                    let seek = if !buf.is_empty() {
                        Some(SeekFrom::Current(buf.discard_read()))
                    } else {
                        None
                    };

                    let n = buf.copy_from(src, me.max_buf_size);
                    let std = me.std.clone();

                    let blocking_task_join_handle = spawn_mandatory_blocking(move || {
                        let res = if let Some(seek) = seek {
                            (&*std).seek(seek).and_then(|_| buf.write_to(&mut &*std))
                        } else {
                            buf.write_to(&mut &*std)
                        };

                        (Operation::Write(res), buf)
                    })
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::Other, "background task failed")
                    })?;

                    inner.state = State::Busy(blocking_task_join_handle);

                    return Poll::Ready(Ok(n));
                }
                State::Busy(ref mut rx) => {
                    let (op, buf) = ready!(Pin::new(rx).poll(cx))?;
                    inner.state = State::Idle(Some(buf));

                    match op {
                        Operation::Read(_) => {
                            // 这里不关心读操作的结果；只要底层游标已经推进，下一轮循环就会在
                            // 新位置上继续处理写入。
                            continue;
                        }
                        Operation::Write(res) => {
                            // 先前写入成功则继续；失败则把错误返回给当前写调用。
                            res?;
                            continue;
                        }
                        Operation::Seek(_) => {
                            // 写入前只需要等待 seek 完成，具体返回位置由 seek 路径维护。
                            continue;
                        }
                    }
                }
            }
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<Result<usize, io::Error>> {
        ready!(crate::trace::trace_leaf(cx));
        let me = self.get_mut();
        let inner = me.inner.get_mut();

        if let Some(e) = inner.last_write_err.take() {
            return Poll::Ready(Err(e.into()));
        }

        loop {
            match inner.state {
                State::Idle(ref mut buf_cell) => {
                    let mut buf = buf_cell.take().unwrap();

                    let seek = if !buf.is_empty() {
                        Some(SeekFrom::Current(buf.discard_read()))
                    } else {
                        None
                    };

                    let n = buf.copy_from_bufs(bufs, me.max_buf_size);
                    let std = me.std.clone();

                    let blocking_task_join_handle = spawn_mandatory_blocking(move || {
                        let res = if let Some(seek) = seek {
                            (&*std).seek(seek).and_then(|_| buf.write_to(&mut &*std))
                        } else {
                            buf.write_to(&mut &*std)
                        };

                        (Operation::Write(res), buf)
                    })
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::Other, "background task failed")
                    })?;

                    inner.state = State::Busy(blocking_task_join_handle);

                    return Poll::Ready(Ok(n));
                }
                State::Busy(ref mut rx) => {
                    let (op, buf) = ready!(Pin::new(rx).poll(cx))?;
                    inner.state = State::Idle(Some(buf));

                    match op {
                        Operation::Read(_) => {
                            // 这里不关心读操作的结果；只要底层游标已经推进，下一轮循环就会在
                            // 新位置上继续处理向量写入。
                            continue;
                        }
                        Operation::Write(res) => {
                            // 先前写入成功则继续；失败则把错误返回给当前写调用。
                            res?;
                            continue;
                        }
                        Operation::Seek(_) => {
                            // 写入前只需要等待 seek 完成，具体返回位置由 seek 路径维护。
                            continue;
                        }
                    }
                }
            }
        }
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        ready!(crate::trace::trace_leaf(cx));
        let inner = self.inner.get_mut();
        inner.poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        ready!(crate::trace::trace_leaf(cx));
        self.poll_flush(cx)
    }
}

impl From<StdFile> for File {
    fn from(std: StdFile) -> Self {
        Self::from_std(std)
    }
}

impl fmt::Debug for File {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("tokio::fs::File")
            .field("std", &self.std)
            .finish()
    }
}

#[cfg(unix)]
impl std::os::unix::io::AsRawFd for File {
    fn as_raw_fd(&self) -> std::os::unix::io::RawFd {
        self.std.as_raw_fd()
    }
}

#[cfg(unix)]
impl std::os::unix::io::AsFd for File {
    fn as_fd(&self) -> std::os::unix::io::BorrowedFd<'_> {
        unsafe {
            std::os::unix::io::BorrowedFd::borrow_raw(std::os::unix::io::AsRawFd::as_raw_fd(self))
        }
    }
}

#[cfg(unix)]
impl std::os::unix::io::FromRawFd for File {
    unsafe fn from_raw_fd(fd: std::os::unix::io::RawFd) -> Self {
        // 安全性：与 `std::os::unix::io::FromRawFd::from_raw_fd` 完全相同。调用方必须保证
        // `fd` 是一个有效且唯一拥有的文件描述符，且之后不会再通过其他所有者关闭它。
        unsafe { StdFile::from_raw_fd(fd).into() }
    }
}

cfg_windows! {
    use crate::os::windows::io::{AsRawHandle, FromRawHandle, RawHandle, AsHandle, BorrowedHandle};

    impl AsRawHandle for File {
        fn as_raw_handle(&self) -> RawHandle {
            self.std.as_raw_handle()
        }
    }

    impl AsHandle for File {
        fn as_handle(&self) -> BorrowedHandle<'_> {
            unsafe {
                BorrowedHandle::borrow_raw(
                    AsRawHandle::as_raw_handle(self),
                )
            }
        }
    }

    impl FromRawHandle for File {
        unsafe fn from_raw_handle(handle: RawHandle) -> Self {
            // 安全性：与 `FromRawHandle::from_raw_handle` 完全相同。调用方必须保证
            // `handle` 是有效且唯一拥有的原始句柄，且之后不会再通过其他所有者关闭它。
            unsafe { StdFile::from_raw_handle(handle).into() }
        }
    }
}

impl Inner {
    fn poll_read_inner(
        std: Arc<StdFile>,
        buf: Buf,
        max_buf_size: usize,
    ) -> io::Result<JoinHandle<(Operation, Buf)>> {
        // 单元测试使用 `MockFile` 和模拟 `spawn_blocking` 基础设施，无法驱动真实 io-uring
        // 操作。io-uring 读取路径通过 `tests/fs_uring_file_read.rs` 集成测试覆盖。
        #[cfg(all(
            not(test),
            tokio_unstable,
            feature = "io-uring",
            feature = "rt",
            feature = "fs",
            target_os = "linux",
        ))]
        {
            if let Ok(handle) = crate::runtime::Handle::try_current() {
                let driver_handle = handle.inner.driver().io();

                if driver_handle.is_uring_ready(io_uring::opcode::Read::CODE) {
                    // 快路径：uring 已经初始化，并且当前内核支持 `Read` 操作。
                    let fd: crate::io::uring::utils::ArcFd = std;
                    return Ok(spawn(Self::uring_read(fd, buf, max_buf_size)));
                }

                if !driver_handle.is_uring_probed() {
                    // 尚未探测：在异步任务中延迟初始化，使 `File::from_std()` 生成的句柄也能
                    // 在运行时可用时走 io-uring 读取路径。
                    return Ok(spawn(Self::lazy_init_read(std, buf, max_buf_size)));
                }
                // 已探测但不支持：回落到 `spawn_blocking`。
            }
        }

        // 兜底路径：使用 `spawn_blocking` 执行阻塞读取。
        let join = Self::spawn_blocking_read(buf, std, max_buf_size);
        Ok(join)
    }

    /// 执行一次带 `Interrupted` 重试的 io-uring 读取。
    #[cfg(all(
        not(test),
        tokio_unstable,
        feature = "io-uring",
        feature = "rt",
        feature = "fs",
        target_os = "linux",
    ))]
    async fn uring_read(
        mut fd: crate::io::uring::utils::ArcFd,
        mut buf: Buf,
        max_buf_size: usize,
    ) -> (Operation, Buf) {
        use crate::runtime::driver::op::Op;

        loop {
            let (res, r_fd, r_buf) =
                // `u64::MAX` 表示使用并推进文件当前偏移，而不是固定位置读取。
                Op::read_at(fd, buf, max_buf_size, u64::MAX).await;
            match res {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                    buf = r_buf;
                    fd = r_fd;
                    continue;
                }
                Err(e) => break (Operation::Read(Err(e)), r_buf),
                Ok(n) => break (Operation::Read(Ok(n as usize)), r_buf),
            }
        }
    }

    /// 尝试延迟初始化 io-uring，然后走 uring 读取；初始化失败或不支持时回落到阻塞读取。
    ///
    /// 该路径覆盖 `File::from_std()`：这种文件句柄没有经过 `OpenOptions::open`，因此此前
    /// 可能尚未调用过 `check_and_init()`。
    #[cfg(all(
        not(test),
        tokio_unstable,
        feature = "io-uring",
        feature = "rt",
        feature = "fs",
        target_os = "linux",
    ))]
    async fn lazy_init_read(std: Arc<StdFile>, buf: Buf, max_buf_size: usize) -> (Operation, Buf) {
        let handle = crate::runtime::Handle::current();
        let driver_handle = handle.inner.driver().io();
        if driver_handle
            .check_and_init(io_uring::opcode::Read::CODE)
            .await
            .unwrap_or(false)
        {
            let fd: crate::io::uring::utils::ArcFd = std;
            Self::uring_read(fd, buf, max_buf_size).await
        } else {
            match Self::spawn_blocking_read(buf, std, max_buf_size).await {
                Ok(result) => result,
                Err(e) => (
                    Operation::Read(Err(io::Error::new(io::ErrorKind::Other, e))),
                    Buf::with_capacity(0),
                ),
            }
        }
    }

    fn spawn_blocking_read(
        buf: Buf,
        std: Arc<StdFile>,
        max_buf_size: usize,
    ) -> JoinHandle<(Operation, Buf)> {
        spawn_blocking(move || {
            let mut buf = buf;
            // 安全性：标准库 `Read` 实现不会读取借入缓冲区中的旧内容，并且会正确报告写入
            // 缓冲区的数据长度；`Buf::read_from` 会只把这部分长度标记为已初始化/已填充。
            let res = unsafe { buf.read_from(&mut &*std, max_buf_size) };
            (Operation::Read(res), buf)
        })
    }

    async fn complete_inflight(&mut self) {
        use std::future::poll_fn;

        poll_fn(|cx| self.poll_complete_inflight(cx)).await;
    }

    fn poll_complete_inflight(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        ready!(crate::trace::trace_leaf(cx));
        match self.poll_flush(cx) {
            Poll::Ready(Err(e)) => {
                self.last_write_err = Some(e.kind());
                Poll::Ready(())
            }
            Poll::Ready(Ok(())) => Poll::Ready(()),
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        if let Some(e) = self.last_write_err.take() {
            return Poll::Ready(Err(e.into()));
        }

        let (op, buf) = match self.state {
            State::Idle(_) => return Poll::Ready(Ok(())),
            State::Busy(ref mut rx) => ready!(Pin::new(rx).poll(cx))?,
        };

        // flush 只关心后台操作是否完成及其错误结果，缓冲区本身放回空闲状态即可。
        self.state = State::Idle(Some(buf));

        match op {
            Operation::Read(_) => Poll::Ready(Ok(())),
            Operation::Write(res) => Poll::Ready(res),
            Operation::Seek(_) => Poll::Ready(Ok(())),
        }
    }
}

#[cfg(test)]
mod tests;
