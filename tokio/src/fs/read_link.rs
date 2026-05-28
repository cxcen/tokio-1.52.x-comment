use crate::fs::asyncify;

use std::io;
use std::path::{Path, PathBuf};

/// 读取符号链接本身，并返回该链接指向的路径。
///
/// 这是 [`std::fs::read_link`] 的异步版本。返回值是链接中存储的目标路径，不会继续跟随
/// 该目标解析最终文件。
pub async fn read_link(path: impl AsRef<Path>) -> io::Result<PathBuf> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::read_link(path)).await
}
