use crate::fs::asyncify;

use std::io;
use std::path::Path;

/// 递归创建目录，并在缺少父目录时一并创建所有父级组件。
///
/// 这是 [`std::fs::create_dir_all`] 的异步版本。它适合创建完整目录树；若只希望创建
/// 单层目录并在父目录缺失时报错，请使用 [`crate::fs::create_dir`]。
///
/// # 平台特定行为
///
/// 当前该函数在 Unix 上对应 `mkdir`，在 Windows 上对应 `CreateDirectory`。这些底层
/// 调用关系是实现细节，[未来可能调整][changes]。
///
/// [changes]: https://doc.rust-lang.org/std/io/index.html#platform-specific-behavior
///
/// # 错误
///
/// 该函数可能在以下情况返回错误，但错误来源不限于这些情况：
///
/// * `path` 中某个目录组件不存在，且无法创建。确认组件缺失后的具体创建错误与
///   [`fs::create_dir`] 描述的错误一致。
///
/// 一个重要例外是并发创建同一路径：如果某个目录组件在本函数尝试创建时已被其他线程或
/// 进程创建，该情况会被视为成功。因此，多个线程或进程并发调用 `create_dir_all` 创建
/// 同一目录树，不会因为彼此之间的竞态而失败。
///
/// [`fs::create_dir`]: std::fs::create_dir
///
/// # 示例
///
/// ```no_run
/// use tokio::fs;
///
/// #[tokio::main]
/// async fn main() -> std::io::Result<()> {
///     fs::create_dir_all("/some/dir").await?;
///     Ok(())
/// }
/// ```
pub async fn create_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::create_dir_all(path)).await
}
