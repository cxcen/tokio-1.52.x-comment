use crate::fs::asyncify;

use std::fs::Metadata;
use std::io;
use std::path::Path;

/// 根据路径查询文件系统元数据，例如文件、目录或其他实体的信息。
///
/// 这是 [`std::fs::metadata`] 的异步版本。
///
/// 该函数会跟随符号链接并查询其目标。如果需要查询符号链接自身的元数据，请使用
/// [`crate::fs::symlink_metadata`]。
///
/// # 平台特定行为
///
/// 当前该函数在 Unix 上对应 `stat`，在 Windows 上对应 `GetFileAttributesEx`。这些
/// 底层调用关系是实现细节，[未来可能调整][changes]。
///
/// [changes]: https://doc.rust-lang.org/std/io/index.html#platform-specific-behavior
///
/// # 错误
///
/// 该函数可能在以下情况返回错误，但错误来源不限于这些情况：
///
/// * 调用方没有对 `path` 执行 `metadata` 查询的权限。
/// * `path` 不存在。
///
/// # 示例
///
/// ```rust,no_run
/// use tokio::fs;
///
/// #[tokio::main]
/// async fn main() -> std::io::Result<()> {
///     let attr = fs::metadata("/some/file/path.txt").await?;
///     // 检查查询到的属性。
///     Ok(())
/// }
/// ```
pub async fn metadata(path: impl AsRef<Path>) -> io::Result<Metadata> {
    let path = path.as_ref().to_owned();
    asyncify(|| std::fs::metadata(path)).await
}
