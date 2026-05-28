use crate::fs::asyncify;

use std::io;
use std::path::Path;

/// 用于按不同选项创建目录的构造器。
///
/// 这是 [`std::fs::DirBuilder`] 面向 Tokio 运行时的异步封装。配置阶段只记录选项，
/// 真正的目录创建会在 [`create`](Self::create) 中交给阻塞线程池执行。
#[derive(Debug, Default)]
pub struct DirBuilder {
    /// 是否在父目录缺失时递归创建父级组件。
    recursive: bool,

    /// Unix 平台中新建目录使用的权限位；未设置时使用标准库默认值。
    #[cfg(unix)]
    pub(super) mode: Option<u32>,
}

impl DirBuilder {
    /// 创建一组新的目录创建选项，使用平台默认权限/安全设置，并默认不递归创建父目录。
    ///
    /// 这是 [`std::fs::DirBuilder::new`] 的异步封装入口；它本身不执行任何 I/O。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::DirBuilder;
    ///
    /// let builder = DirBuilder::new();
    /// ```
    pub fn new() -> Self {
        DirBuilder::default()
    }

    /// 设置是否递归创建目录，包括所有缺失的父目录。
    ///
    /// 缺失的父目录会使用同一组安全和权限设置创建，因此调用方需要在调用 [`create`](Self::create)
    /// 前完成权限配置。
    ///
    /// 该选项默认值为 `false`。
    ///
    /// 这是 [`std::fs::DirBuilder::recursive`] 的异步封装。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::DirBuilder;
    ///
    /// let mut builder = DirBuilder::new();
    /// builder.recursive(true);
    /// ```
    pub fn recursive(&mut self, recursive: bool) -> &mut Self {
        self.recursive = recursive;
        self
    }

    /// 使用当前配置创建指定目录。
    ///
    /// 除非启用了递归模式，否则目标目录已存在会被视为错误。递归模式下，缺失的父目录会
    /// 与最终目录一起创建。
    ///
    /// 这是 [`std::fs::DirBuilder::create`] 的异步版本；实际阻塞文件系统操作会在线程池中执行。
    ///
    /// # 错误
    ///
    /// 以下情况会返回错误：
    ///
    /// * 路径已经指向一个现有文件。
    /// * 路径已经指向一个现有目录，且当前不是递归模式。
    /// * 调用进程没有创建目录或缺失父目录的权限。
    /// * 底层文件系统返回其他 I/O 错误。
    ///
    /// # 示例
    ///
    /// ```no_run
    /// use tokio::fs::DirBuilder;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     DirBuilder::new()
    ///         .recursive(true)
    ///         .create("/tmp/foo/bar/baz")
    ///         .await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    pub async fn create(&self, path: impl AsRef<Path>) -> io::Result<()> {
        let path = path.as_ref().to_owned();
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(self.recursive);

        #[cfg(unix)]
        {
            if let Some(mode) = self.mode {
                std::os::unix::fs::DirBuilderExt::mode(&mut builder, mode);
            }
        }

        asyncify(move || builder.create(path)).await
    }
}

feature! {
    #![unix]

    impl DirBuilder {
        /// 设置新建目录时使用的 Unix mode。
        ///
        /// 该选项默认值为 `0o777`，最终权限仍会受到进程 `umask` 影响。
        ///
        /// # 示例
        ///
        ///
        /// ```no_run
        /// use tokio::fs::DirBuilder;
        ///
        /// let mut builder = DirBuilder::new();
        /// builder.mode(0o775);
        /// ```
        pub fn mode(&mut self, mode: u32) -> &mut Self {
            self.mode = Some(mode);
            self
        }
    }
}
