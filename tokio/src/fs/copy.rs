use crate::fs::asyncify;
use std::path::Path;

/// 将一个文件的内容复制到另一个文件，并把源文件的权限位复制到目标文件。
///
/// 如果目标路径已经存在，该函数会覆盖目标文件的内容。返回值表示复制的字节数；具体的
/// 权限复制和覆盖语义与 [`std::fs::copy`] 保持一致。
///
/// # 示例
///
/// ```no_run
/// use tokio::fs;
///
/// # async fn dox() -> std::io::Result<()> {
/// fs::copy("foo.txt", "bar.txt").await?;
/// # Ok(())
/// # }
/// ```
pub async fn copy(from: impl AsRef<Path>, to: impl AsRef<Path>) -> Result<u64, std::io::Error> {
    let from = from.as_ref().to_owned();
    let to = to.as_ref().to_owned();
    asyncify(|| std::fs::copy(from, to)).await
}
