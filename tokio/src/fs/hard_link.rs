use crate::fs::asyncify;

use std::io;
use std::path::Path;

/// 在文件系统中创建一个新的硬链接。
///
/// 这是 [`std::fs::hard_link`] 的异步版本。
///
/// `link` 路径会成为指向 `original` 同一底层文件的目录项。许多系统要求这两个路径位于
/// 同一个文件系统内，并且通常只能对普通文件创建硬链接。
///
/// # 平台特定行为
///
/// 当前该函数在 Unix 上对应 `link`，在 Windows 上对应 `CreateHardLink`。这些底层调用
/// 关系是实现细节，[未来可能调整][changes]。
///
/// [changes]: https://doc.rust-lang.org/std/io/index.html#platform-specific-behavior
///
/// # 错误
///
/// 该函数可能在以下情况返回错误，但错误来源不限于这些情况：
///
/// * `original` 不是文件，或该路径不存在。
///
/// # 示例
///
/// ```no_run
/// use tokio::fs;
///
/// #[tokio::main]
/// async fn main() -> std::io::Result<()> {
///     fs::hard_link("a.txt", "b.txt").await?; // 让 b.txt 成为 a.txt 的硬链接。
///     Ok(())
/// }
/// ```
pub async fn hard_link(original: impl AsRef<Path>, link: impl AsRef<Path>) -> io::Result<()> {
    let original = original.as_ref().to_owned();
    let link = link.as_ref().to_owned();

    asyncify(move || std::fs::hard_link(original, link)).await
}
