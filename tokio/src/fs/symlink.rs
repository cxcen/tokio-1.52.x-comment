use crate::fs::asyncify;

use std::io;
use std::path::Path;

/// 在文件系统中创建一个新的符号链接。
///
/// `link` 路径会成为指向 `original` 的符号链接。Unix 符号链接不要求目标在创建时已经
/// 存在；后续解析时是否有效由文件系统状态决定。
///
/// 这是 [`std::os::unix::fs::symlink`] 的异步版本。
pub async fn symlink(original: impl AsRef<Path>, link: impl AsRef<Path>) -> io::Result<()> {
    let original = original.as_ref().to_owned();
    let link = link.as_ref().to_owned();

    asyncify(move || std::os::unix::fs::symlink(original, link)).await
}
