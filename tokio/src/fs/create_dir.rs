use crate::fs::asyncify;

use std::io;
use std::path::Path;

/// 在指定路径创建一个新的空目录。
///
/// 这是 [`std::fs::create_dir`] 的异步版本。它只创建最后一级目录；父目录必须已经存在。
///
/// # 平台特定行为
///
/// 当前该函数在 Unix 上对应 `mkdir`，在 Windows 上对应 `CreateDirectory`。这些底层
/// 调用关系是实现细节，[未来可能调整][changes]。
///
/// [changes]: https://doc.rust-lang.org/std/io/index.html#platform-specific-behavior
///
/// **注意：** 如果给定路径的父目录不存在，该函数会返回错误。若需要同时创建目录及所有
/// 缺失的父目录，请使用 [`create_dir_all`]。
///
/// # 错误
///
/// 该函数可能在以下情况返回错误，但错误来源不限于这些情况：
///
/// * 调用进程没有在 `path` 创建目录的权限。
/// * 给定路径的父目录不存在；需要递归创建时请使用 [`create_dir_all`]。
/// * `path` 已经存在。
///
/// [`create_dir_all`]: super::create_dir_all()
///
/// # 示例
///
/// ```no_run
/// use tokio::fs;
/// use std::io;
///
/// #[tokio::main]
/// async fn main() -> io::Result<()> {
///     fs::create_dir("/some/dir").await?;
///     Ok(())
/// }
/// ```
pub async fn create_dir(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::create_dir(path)).await
}
