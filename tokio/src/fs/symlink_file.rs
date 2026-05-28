use crate::fs::asyncify;

use std::io;
use std::path::Path;

/// 在文件系统中创建一个新的文件符号链接。
///
/// `link` 路径会成为指向 `original` 的文件符号链接。Windows 会把文件链接和目录链接
/// 区分为不同 API，因此这里明确使用文件链接语义。
///
/// 这是 [`std::os::windows::fs::symlink_file`][std] 的异步版本。
///
/// [std]: https://doc.rust-lang.org/std/os/windows/fs/fn.symlink_file.html
pub async fn symlink_file(original: impl AsRef<Path>, link: impl AsRef<Path>) -> io::Result<()> {
    let original = original.as_ref().to_owned();
    let link = link.as_ref().to_owned();

    asyncify(move || std::os::windows::fs::symlink_file(original, link)).await
}
