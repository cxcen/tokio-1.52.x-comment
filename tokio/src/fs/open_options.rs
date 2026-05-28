use crate::fs::{asyncify, File};

use std::io;
use std::path::Path;

cfg_io_uring! {
    mod uring_open_options;
    pub(crate) use uring_open_options::UringOpenOptions;
    use crate::runtime::driver::op::Op;
}

#[cfg(test)]
mod mock_open_options;
#[cfg(test)]
use mock_open_options::MockOpenOptions as StdOpenOptions;
#[cfg(not(test))]
use std::fs::OpenOptions as StdOpenOptions;

#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
#[cfg(windows)]
use std::os::windows::fs::OpenOptionsExt;

/// 配置文件打开方式的选项和平台标志。
///
/// 该构造器用于配置 [`File`] 如何打开，以及打开后的文件允许哪些操作。[`File::open`] 和
/// [`File::create`] 是基于该构造器的常用选项组合别名。
///
/// 通常使用 `OpenOptions` 时，先调用 [`new`] 创建空配置，再链式调用方法设置各项选项，
/// 最后把目标路径传给 [`open`]。成功后会得到包含 [`File`] 的 [`io::Result`]，后续读写
/// 都在该文件句柄上进行。
///
/// 这是 [`std::fs::OpenOptions`] 面向 Tokio 运行时的封装。默认路径会把打开操作提交到
/// 阻塞线程池；在满足 Linux io-uring 配置时，打开操作可以尝试走 io-uring。
///
/// 如果需要这里未直接暴露的高级配置，可以通过 `From<std::fs::OpenOptions>` 注入标准库的
/// `OpenOptions`。
///
/// [`new`]: OpenOptions::new
/// [`open`]: OpenOptions::open
/// [`File`]: File
/// [`File::open`]: File::open
/// [`File::create`]: File::create
///
/// # 示例
///
/// 以只读方式打开文件：
///
/// ```no_run
/// use tokio::fs::OpenOptions;
/// use std::io;
///
/// #[tokio::main]
/// async fn main() -> io::Result<()> {
///     let file = OpenOptions::new()
///         .read(true)
///         .open("foo.txt")
///         .await?;
///
///     Ok(())
/// }
/// ```
///
/// 以读写方式打开文件，并在文件不存在时创建：
///
/// ```no_run
/// use tokio::fs::OpenOptions;
/// use std::io;
///
/// #[tokio::main]
/// async fn main() -> io::Result<()> {
///     let file = OpenOptions::new()
///         .read(true)
///         .write(true)
///         .create(true)
///         .open("foo.txt")
///         .await?;
///
///     Ok(())
/// }
/// ```
#[derive(Clone, Debug)]
pub struct OpenOptions {
    inner: Kind,
}

#[derive(Debug, Clone)]
enum Kind {
    Std(StdOpenOptions),
    #[cfg(all(
        tokio_unstable,
        feature = "io-uring",
        feature = "rt",
        feature = "fs",
        target_os = "linux"
    ))]
    Uring(UringOpenOptions),
}

impl OpenOptions {
    /// 创建一组空白的打开选项，等待后续配置。
    ///
    /// 所有布尔选项初始值均为 `false`，因此直接调用 [`open`](Self::open) 通常会得到无效输入错误。
    ///
    /// 这是 [`std::fs::OpenOptions::new`][std] 的异步封装入口。
    ///
    /// [std]: std::fs::OpenOptions::new
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::OpenOptions;
    ///
    /// let mut options = OpenOptions::new();
    /// let future = options.read(true).open("foo.txt");
    /// ```
    pub fn new() -> OpenOptions {
        #[cfg(all(
            tokio_unstable,
            feature = "io-uring",
            feature = "rt",
            feature = "fs",
            target_os = "linux"
        ))]
        let inner = Kind::Uring(UringOpenOptions::new());
        #[cfg(not(all(
            tokio_unstable,
            feature = "io-uring",
            feature = "rt",
            feature = "fs",
            target_os = "linux"
        )))]
        let inner = Kind::Std(StdOpenOptions::new());

        OpenOptions { inner }
    }

    /// 设置是否请求读权限。
    ///
    /// 当该选项为 `true` 时，成功打开的文件应允许读取。是否能实际获得权限仍取决于文件系统、
    /// 路径权限和平台规则。
    ///
    /// 这是 [`std::fs::OpenOptions::read`][std] 的异步封装。
    ///
    /// [std]: std::fs::OpenOptions::read
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::OpenOptions;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let file = OpenOptions::new()
    ///         .read(true)
    ///         .open("foo.txt")
    ///         .await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn read(&mut self, read: bool) -> &mut OpenOptions {
        match &mut self.inner {
            Kind::Std(opts) => {
                opts.read(read);
            }
            #[cfg(all(
                tokio_unstable,
                feature = "io-uring",
                feature = "rt",
                feature = "fs",
                target_os = "linux"
            ))]
            Kind::Uring(opts) => {
                opts.read(read);
            }
        }
        self
    }

    /// 设置是否请求写权限。
    ///
    /// 当该选项为 `true` 时，成功打开的文件应允许写入。写权限也会影响 `truncate`、`create`
    /// 和 `create_new` 等选项是否有效。
    ///
    /// 这是 [`std::fs::OpenOptions::write`][std] 的异步封装。
    ///
    /// [std]: std::fs::OpenOptions::write
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::OpenOptions;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let file = OpenOptions::new()
    ///         .write(true)
    ///         .open("foo.txt")
    ///         .await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn write(&mut self, write: bool) -> &mut OpenOptions {
        match &mut self.inner {
            Kind::Std(opts) => {
                opts.write(write);
            }
            #[cfg(all(
                tokio_unstable,
                feature = "io-uring",
                feature = "rt",
                feature = "fs",
                target_os = "linux"
            ))]
            Kind::Uring(opts) => {
                opts.write(write);
            }
        }
        self
    }

    /// 设置是否使用追加写入模式。
    ///
    /// 当该选项为 `true` 时，写入会追加到文件末尾，而不是覆盖当前位置的内容。设置
    /// `.write(true).append(true)` 与只设置 `.append(true)` 效果相同。
    ///
    /// 对大多数文件系统，操作系统会保证每次写入以追加方式原子提交：不会因为其他进程同时
    /// 追加写入而把单次写入的字节交错在一起。
    ///
    /// 使用追加模式时，应确保属于同一条记录的数据在一次操作中写出。可以先拼接字符串再传给
    /// [`write()`]，或使用足够大的缓冲写入器，并在消息完整后调用 [`flush()`]。
    ///
    /// 如果文件同时以读和追加方式打开，需要注意：打开后以及每次写入后，读取位置可能位于
    /// 文件末尾。因此在写入前如果还要继续从原位置读取，应先用
    /// [`seek`]`(`[`SeekFrom`]`::`[`Current`]`(0))` 保存当前位置，并在下一次读取前恢复。
    ///
    /// 这是 [`std::fs::OpenOptions::append`][std] 的异步封装。
    ///
    /// [std]: std::fs::OpenOptions::append
    ///
    /// ## 注意
    ///
    /// 如果文件不存在，该选项本身不会创建文件；需要创建时请同时使用 [`create`]。
    ///
    /// [`write()`]: crate::io::AsyncWriteExt::write
    /// [`flush()`]: crate::io::AsyncWriteExt::flush
    /// [`seek`]: crate::io::AsyncSeekExt::seek
    /// [`SeekFrom`]: std::io::SeekFrom
    /// [`Current`]: std::io::SeekFrom::Current
    /// [`create`]: OpenOptions::create
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::OpenOptions;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let file = OpenOptions::new()
    ///         .append(true)
    ///         .open("foo.txt")
    ///         .await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn append(&mut self, append: bool) -> &mut OpenOptions {
        match &mut self.inner {
            Kind::Std(opts) => {
                opts.append(append);
            }
            #[cfg(all(
                tokio_unstable,
                feature = "io-uring",
                feature = "rt",
                feature = "fs",
                target_os = "linux"
            ))]
            Kind::Uring(opts) => {
                opts.append(append);
            }
        }
        self
    }

    /// 设置是否在成功打开既有文件后截断文件内容。
    ///
    /// 如果文件成功打开且该选项为 `true`，既有文件会被截断为 0 长度。
    ///
    /// 截断需要写权限；未启用写权限时组合通常会被视为无效输入。
    ///
    /// 这是 [`std::fs::OpenOptions::truncate`][std] 的异步封装。
    ///
    /// [std]: std::fs::OpenOptions::truncate
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::OpenOptions;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let file = OpenOptions::new()
    ///         .write(true)
    ///         .truncate(true)
    ///         .open("foo.txt")
    ///         .await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn truncate(&mut self, truncate: bool) -> &mut OpenOptions {
        match &mut self.inner {
            Kind::Std(opts) => {
                opts.truncate(truncate);
            }
            #[cfg(all(
                tokio_unstable,
                feature = "io-uring",
                feature = "rt",
                feature = "fs",
                target_os = "linux"
            ))]
            Kind::Uring(opts) => {
                opts.truncate(truncate);
            }
        }
        self
    }

    /// 设置是否在文件不存在时创建新文件。
    ///
    /// 当该选项为 `true` 且目标文件不存在时，打开操作会创建新文件；如果文件已经存在，则
    /// 按其他选项继续打开。
    ///
    /// 创建文件需要同时启用 [`write`] 或 [`append`] 权限。
    ///
    /// 这是 [`std::fs::OpenOptions::create`][std] 的异步封装。
    ///
    /// [std]: std::fs::OpenOptions::create
    /// [`write`]: OpenOptions::write
    /// [`append`]: OpenOptions::append
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::OpenOptions;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let file = OpenOptions::new()
    ///         .write(true)
    ///         .create(true)
    ///         .open("foo.txt")
    ///         .await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn create(&mut self, create: bool) -> &mut OpenOptions {
        match &mut self.inner {
            Kind::Std(opts) => {
                opts.create(create);
            }
            #[cfg(all(
                tokio_unstable,
                feature = "io-uring",
                feature = "rt",
                feature = "fs",
                target_os = "linux"
            ))]
            Kind::Uring(opts) => {
                opts.create(create);
            }
        }
        self
    }

    /// 设置是否必须创建全新的文件。
    ///
    /// 当该选项为 `true` 时，目标位置必须不存在任何文件，也不能存在悬空符号链接。只有目标
    /// 完全不存在时才会创建新文件。
    ///
    /// 该选项的价值在于原子性：如果先检查文件是否存在再创建，另一个进程可能在检查和创建
    /// 之间抢先创建目标文件，形成 TOCTOU 竞态或攻击面。
    ///
    /// 如果设置 `.create_new(true)`，[`.create()`] 和 [`.truncate()`] 会被忽略。
    ///
    /// 创建新文件需要同时启用写入或追加权限。
    ///
    /// 这是 [`std::fs::OpenOptions::create_new`][std] 的异步封装。
    ///
    /// [std]: std::fs::OpenOptions::create_new
    /// [`.create()`]: OpenOptions::create
    /// [`.truncate()`]: OpenOptions::truncate
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::OpenOptions;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let file = OpenOptions::new()
    ///         .write(true)
    ///         .create_new(true)
    ///         .open("foo.txt")
    ///         .await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    pub fn create_new(&mut self, create_new: bool) -> &mut OpenOptions {
        match &mut self.inner {
            Kind::Std(opts) => {
                opts.create_new(create_new);
            }
            #[cfg(all(
                tokio_unstable,
                feature = "io-uring",
                feature = "rt",
                feature = "fs",
                target_os = "linux"
            ))]
            Kind::Uring(opts) => {
                opts.create_new(create_new);
            }
        }
        self
    }

    /// 使用当前选项打开 `path` 指向的文件。
    ///
    /// 这是 [`std::fs::OpenOptions::open`][std] 的异步版本。默认路径会在线程池中执行阻塞
    /// 打开操作；满足 io-uring 条件时，会先尝试 io-uring `OpenAt`。
    ///
    /// [std]: std::fs::OpenOptions::open
    ///
    /// # 错误
    ///
    /// 该函数可能在多种情况下返回错误。下面列出部分错误及其 [`ErrorKind`]；错误到
    /// `ErrorKind` 的映射不属于稳定兼容性契约，尤其是 `Other` 未来可能细分为更具体的错误。
    ///
    /// * [`NotFound`]：指定文件不存在，且没有设置 `create` 或 `create_new`。
    /// * [`NotFound`]：文件路径中的某个目录组件不存在。
    /// * [`PermissionDenied`]：用户没有取得指定文件访问权限的权限。
    /// * [`PermissionDenied`]：用户没有打开指定路径中某个目录组件的权限。
    /// * [`AlreadyExists`]：指定了 `create_new`，但文件已经存在。
    /// * [`InvalidInput`]：打开选项组合无效，例如没有写权限却要求截断，或没有设置任何访问模式。
    /// * [`Other`]：指定文件路径中的某个目录组件实际上不是目录。
    /// * [`Other`]：文件系统层面的错误，例如磁盘已满、只读文件系统上请求写权限、超出磁盘配额、
    ///   打开文件过多、文件名过长，或路径中符号链接过多（类 Unix 系统）等。
    ///
    /// # io_uring 支持
    ///
    /// 在 Linux 上，也可以使用 `io_uring` 执行打开文件系统调用。启用该路径需要在编译时指定
    /// `--cfg tokio_unstable`，启用 `io-uring` cargo feature，并设置运行时选项
    /// `Builder::enable_io_uring`。
    ///
    /// `io_uring` 支持当前仍是实验性质，行为未来可能调整，甚至可能在后续版本中移除。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::OpenOptions;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let file = OpenOptions::new().open("foo.txt").await?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// [`ErrorKind`]: std::io::ErrorKind
    /// [`AlreadyExists`]: std::io::ErrorKind::AlreadyExists
    /// [`InvalidInput`]: std::io::ErrorKind::InvalidInput
    /// [`NotFound`]: std::io::ErrorKind::NotFound
    /// [`Other`]: std::io::ErrorKind::Other
    /// [`PermissionDenied`]: std::io::ErrorKind::PermissionDenied
    pub async fn open(&self, path: impl AsRef<Path>) -> io::Result<File> {
        match &self.inner {
            Kind::Std(opts) => Self::std_open(opts, path).await,
            #[cfg(all(
                tokio_unstable,
                feature = "io-uring",
                feature = "rt",
                feature = "fs",
                target_os = "linux"
            ))]
            Kind::Uring(opts) => {
                let handle = crate::runtime::Handle::current();
                let driver_handle = handle.inner.driver().io();

                if driver_handle
                    .check_and_init(io_uring::opcode::OpenAt::CODE)
                    .await?
                {
                    Op::open(path.as_ref(), opts)?.await
                } else {
                    let opts = opts.clone().into();
                    Self::std_open(&opts, path).await
                }
            }
        }
    }

    async fn std_open(opts: &StdOpenOptions, path: impl AsRef<Path>) -> io::Result<File> {
        let path = path.as_ref().to_owned();
        let opts = opts.clone();

        let std = asyncify(move || opts.open(path)).await?;
        Ok(File::from_std(std))
    }

    #[cfg(windows)]
    pub(super) fn as_inner_mut(&mut self) -> &mut StdOpenOptions {
        match &mut self.inner {
            Kind::Std(ref mut opts) => opts,
        }
    }
}

feature! {
    #![unix]

    impl OpenOptions {
        /// 设置新建文件时使用的 Unix mode bits。
        ///
        /// 如果 `OpenOptions::open` 调用期间创建了新文件，这里指定的 `mode` 会作为新文件的
        /// 权限位。未设置时默认使用 `0o666`。操作系统还会用进程的 `umask` 屏蔽部分位，
        /// 最终权限以屏蔽后的结果为准。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::fs::OpenOptions;
        /// use std::io;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     let mut options = OpenOptions::new();
        ///     options.mode(0o644); // 所有者可读写，其他用户只读。
        ///     let file = options.open("foo.txt").await?;
        ///
        ///     Ok(())
        /// }
        /// ```
        pub fn mode(&mut self, mode: u32) -> &mut OpenOptions {
            match &mut self.inner {
                Kind::Std(opts) => {
                    opts.mode(mode);
                }
                #[cfg(all(
                    tokio_unstable,
                    feature = "io-uring",
                    feature = "rt",
                    feature = "fs",
                    target_os = "linux"
                ))]
                Kind::Uring(opts) => {
                    opts.mode(mode);
                }
            }
            self
        }

        /// 把自定义标志传给 `open` 的 `flags` 参数。
        ///
        /// 表示访问模式的位会用 `O_ACCMODE` 屏蔽掉，避免它们干扰 Rust 打开选项已经设置的
        /// 读写/追加访问模式。
        ///
        /// 自定义标志只能增加标志，不能移除 Rust 选项已经设置的标志。再次调用会覆盖先前设置的
        /// 自定义标志。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::fs::OpenOptions;
        /// use std::io;
        ///
        /// #[tokio::main]
        /// async fn main() -> io::Result<()> {
        ///     let mut options = OpenOptions::new();
        ///     options.write(true);
        ///     if cfg!(unix) {
        ///         options.custom_flags(libc::O_NOFOLLOW);
        ///     }
        ///     let file = options.open("foo.txt").await?;
        ///
        ///     Ok(())
        /// }
        /// ```
        pub fn custom_flags(&mut self, flags: i32) -> &mut OpenOptions {
            match &mut self.inner {
                Kind::Std(opts) => {
                    opts.custom_flags(flags);
                }
                #[cfg(all(
                    tokio_unstable,
                    feature = "io-uring",
                    feature = "rt",
                    feature = "fs",
                    target_os = "linux"
                ))]
                Kind::Uring(opts) => {
                    opts.custom_flags(flags);
                }
            }
            self
        }
    }
}

cfg_windows! {
    impl OpenOptions {
        /// 用指定值覆盖 [`CreateFile`] 调用中的 `dwDesiredAccess` 参数。
        ///
        /// 该方法会覆盖 `OpenOptions` 结构上的 `read`、`write` 和 `append` 标志。它用于精细
        /// 控制读取、写入、追加、访问属性（如隐藏/系统属性）以及扩展属性的权限。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::fs::OpenOptions;
        ///
        /// # #[tokio::main]
        /// # async fn main() -> std::io::Result<()> {
        /// // 不请求读写权限打开文件，例如只需要对文件调用 `stat`。
        /// let file = OpenOptions::new().access_mode(0).open("foo.txt").await?;
        /// # Ok(())
        /// # }
        /// ```
        ///
        /// [`CreateFile`]: https://docs.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfilea
        pub fn access_mode(&mut self, access: u32) -> &mut OpenOptions {
            self.as_inner_mut().access_mode(access);
            self
        }

        /// 用指定值覆盖 [`CreateFile`] 调用中的 `dwShareMode` 参数。
        ///
        /// 默认 `share_mode` 设置为 `FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE`，
        /// 允许其他进程在本句柄保持打开时读取、写入、删除或重命名同一个文件。移除其中任意
        /// 标志，会阻止其他进程在本文件句柄关闭前执行对应操作。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use tokio::fs::OpenOptions;
        ///
        /// # #[tokio::main]
        /// # async fn main() -> std::io::Result<()> {
        /// // 本进程以写方式持有文件期间，不允许其他进程读取或修改它。
        /// let file = OpenOptions::new()
        ///     .write(true)
        ///     .share_mode(0)
        ///     .open("foo.txt").await?;
        /// # Ok(())
        /// # }
        /// ```
        ///
        /// [`CreateFile`]: https://docs.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfilea
        pub fn share_mode(&mut self, share: u32) -> &mut OpenOptions {
            self.as_inner_mut().share_mode(share);
            self
        }

        /// 设置传给 [`CreateFile2`] 的 `dwFileFlags` 额外标志；在使用 [`CreateFile`] 时，
        /// 这些标志会与 `attributes` 和 `security_qos_flags` 合并为 `dwFlagsAndAttributes`。
        ///
        /// 自定义标志只能增加标志，不能移除 Rust 选项已经设置的标志。再次调用会覆盖先前设置的
        /// 自定义标志。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_DELETE_ON_CLOSE;
        /// use tokio::fs::OpenOptions;
        ///
        /// # #[tokio::main]
        /// # async fn main() -> std::io::Result<()> {
        /// let file = OpenOptions::new()
        ///     .create(true)
        ///     .write(true)
        ///     .custom_flags(FILE_FLAG_DELETE_ON_CLOSE)
        ///     .open("foo.txt").await?;
        /// # Ok(())
        /// # }
        /// ```
        ///
        /// [`CreateFile`]: https://docs.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfilea
        /// [`CreateFile2`]: https://docs.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfile2
        pub fn custom_flags(&mut self, flags: u32) -> &mut OpenOptions {
            self.as_inner_mut().custom_flags(flags);
            self
        }

        /// 设置传给 [`CreateFile2`] 的 `dwFileAttributes`；在使用 [`CreateFile`] 时，它会与
        /// `custom_flags` 和 `security_qos_flags` 合并为 `dwFlagsAndAttributes`。
        ///
        /// 如果由于文件不存在且指定了 `.create(true)` 或 `.create_new(true)` 而创建新文件，
        /// 新文件会带上 `.attributes()` 声明的属性。
        ///
        /// 如果以 `.create(true).truncate(true)` 打开既有文件，既有属性会被保留，并与
        /// `.attributes()` 声明的属性合并。
        ///
        /// 其他情况下，传入的属性会被忽略。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_HIDDEN;
        /// use tokio::fs::OpenOptions;
        ///
        /// # #[tokio::main]
        /// # async fn main() -> std::io::Result<()> {
        /// let file = OpenOptions::new()
        ///     .write(true)
        ///     .create(true)
        ///     .attributes(FILE_ATTRIBUTE_HIDDEN)
        ///     .open("foo.txt").await?;
        /// # Ok(())
        /// # }
        /// ```
        ///
        /// [`CreateFile`]: https://docs.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfilea
        /// [`CreateFile2`]: https://docs.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfile2
        pub fn attributes(&mut self, attributes: u32) -> &mut OpenOptions {
            self.as_inner_mut().attributes(attributes);
            self
        }

        /// 设置传给 [`CreateFile2`] 的 `dwSecurityQosFlags`；在使用 [`CreateFile`] 时，它会与
        /// `custom_flags` 和 `attributes` 合并为 `dwFlagsAndAttributes`。
        ///
        /// 默认不会设置 `security_qos_flags`。打开命名管道时应显式指定它，用于控制服务端
        /// 进程能够在多大程度上代表客户端进程操作（安全模拟级别）。
        ///
        /// 如果没有设置 `security_qos_flags`，特权 Rust 进程在允许打开用户指定路径时，可能被
        /// 恶意程序诱导去打开命名管道，从而让对方获得该进程的提升权限。因此，在打开任意路径
        /// 时也可以考虑设置该标志；但这些位可能与其他标志冲突，特别是
        /// `FILE_FLAG_OPEN_NO_RECALL`。
        ///
        /// 可用取值参见 Windows Dev Center 上的 [Impersonation Levels]。使用该方法时会自动
        /// 设置 `SECURITY_SQOS_PRESENT` 标志。
        ///
        /// # 示例
        ///
        /// ```no_run
        /// use windows_sys::Win32::Storage::FileSystem::SECURITY_IDENTIFICATION;
        /// use tokio::fs::OpenOptions;
        ///
        /// # #[tokio::main]
        /// # async fn main() -> std::io::Result<()> {
        /// let file = OpenOptions::new()
        ///     .write(true)
        ///     .create(true)
        ///
        ///     // 将标志值设置为 `SecurityIdentification`。
        ///     .security_qos_flags(SECURITY_IDENTIFICATION)
        ///
        ///     .open(r"\\.\pipe\MyPipe").await?;
        /// # Ok(())
        /// # }
        /// ```
        ///
        /// [`CreateFile`]: https://docs.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfilea
        /// [`CreateFile2`]: https://docs.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfile2
        /// [Impersonation Levels]:
        ///     https://docs.microsoft.com/en-us/windows/win32/api/winnt/ne-winnt-security_impersonation_level
        pub fn security_qos_flags(&mut self, flags: u32) -> &mut OpenOptions {
            self.as_inner_mut().security_qos_flags(flags);
            self
        }
    }
}

impl From<StdOpenOptions> for OpenOptions {
    fn from(options: StdOpenOptions) -> OpenOptions {
        OpenOptions {
            inner: Kind::Std(options),
            // TODO：用户启用 `io-uring` cargo feature 时，支持从 `StdOpenOptions` 转换为
            // `UringOpenOptions`。目前受以下问题阻塞：
            // * https://github.com/rust-lang/rust/issues/74943
            // * https://github.com/rust-lang/rust/issues/76801
        }
    }
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self::new()
    }
}
