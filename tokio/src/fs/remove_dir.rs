use crate::fs::asyncify;

use std::io;
use std::path::Path;

/// 删除一个已经存在且为空的目录。
///
/// 这是 [`std::fs::remove_dir`] 的异步版本。非空目录会返回错误；需要递归删除时请使用
/// [`crate::fs::remove_dir_all`]。
pub async fn remove_dir(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::remove_dir(path)).await
}
