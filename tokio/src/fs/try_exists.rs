use crate::fs::asyncify;

use std::io;
use std::path::Path;

/// 如果 `path` 指向已经存在的文件系统实体，返回 `Ok(true)`。
///
/// 该函数会跟随符号链接并查询其目标；如果符号链接已经断开，返回 `Ok(false)`。与简单
/// 地把所有错误映射为“不存在”不同，权限错误等无法可靠判断存在性的情况仍会以错误返回。
///
/// 这是 [`std::path::Path::try_exists`][std] 的异步版本。
///
/// [std]: fn@std::path::Path::try_exists
///
/// # 示例
///
/// ```no_run
/// use tokio::fs;
///
/// # async fn dox() -> std::io::Result<()> {
/// fs::try_exists("foo.txt").await?;
/// # Ok(())
/// # }
/// ```
pub async fn try_exists(path: impl AsRef<Path>) -> io::Result<bool> {
    let path = path.as_ref().to_owned();
    asyncify(move || path.try_exists()).await
}
