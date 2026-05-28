use crate::fs::asyncify;

use std::io;
use std::path::{Path, PathBuf};

/// 返回路径的规范化绝对形式，并解析中间组件和符号链接。
///
/// 这是 [`std::fs::canonicalize`] 的异步版本。它适合把用户输入路径转换为系统可比较的
/// 真实路径，但返回格式仍受平台路径规则影响。
///
/// # 平台特定行为
///
/// 当前该函数在 Unix 上对应 `realpath`，在 Windows 上对应 `CreateFile` 与
/// `GetFinalPathNameByHandle`。这些底层调用关系是实现细节，[未来可能调整][changes]。
///
/// 在 Windows 上，该函数会把路径转换为[扩展长度路径][path]语法。这样可以支持更长的
/// 路径名，但后续只能拼接反斜杠分隔的路径片段；如果把该路径传给其他程序或写入其他
/// 程序会读取的文件，可能存在兼容性问题。
///
/// [changes]: https://doc.rust-lang.org/std/io/index.html#platform-specific-behavior
/// [path]: https://msdn.microsoft.com/en-us/library/windows/desktop/aa365247(v=vs.85).aspx#maxpath
///
/// # 错误
///
/// 该函数可能在以下情况返回错误，但错误来源不限于这些情况：
///
/// * `path` 不存在。
/// * `path` 中的某个非末尾组件不是目录。
///
/// # 示例
///
/// ```no_run
/// use tokio::fs;
/// use std::io;
///
/// #[tokio::main]
/// async fn main() -> io::Result<()> {
///     let path = fs::canonicalize("../a/../foo.txt").await?;
///     Ok(())
/// }
/// ```
pub async fn canonicalize(path: impl AsRef<Path>) -> io::Result<PathBuf> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::canonicalize(path)).await
}
