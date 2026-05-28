use crate::fs::asyncify;

use std::fs::Metadata;
use std::io;
use std::path::Path;

/// 查询路径本身的文件系统元数据。
///
/// 这是 [`std::fs::symlink_metadata`][std] 的异步版本。与 [`crate::fs::metadata`]
/// 不同，如果 `path` 是符号链接，该函数返回链接自身的元数据，而不是目标的元数据。
///
/// [std]: fn@std::fs::symlink_metadata
pub async fn symlink_metadata(path: impl AsRef<Path>) -> io::Result<Metadata> {
    let path = path.as_ref().to_owned();
    asyncify(|| std::fs::symlink_metadata(path)).await
}
