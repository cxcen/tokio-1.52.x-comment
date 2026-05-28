use crate::fs::asyncify;

use std::io;
use std::path::Path;

/// 将文件或目录重命名到新路径；如果 `to` 已存在，按平台规则替换目标文件。
///
/// 如果新旧路径位于不同挂载点，该操作通常无法完成，因为底层 `rename` 语义要求在同一
/// 文件系统内移动目录项。
///
/// 这是 [`std::fs::rename`] 的异步版本；实际操作在线程池中执行。
pub async fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    let from = from.as_ref().to_owned();
    let to = to.as_ref().to_owned();

    asyncify(move || std::fs::rename(from, to)).await
}
