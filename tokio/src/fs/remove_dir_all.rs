use crate::fs::asyncify;

use std::io;
use std::path::Path;

/// 递归删除 `path` 指向的目录以及目录中的全部内容。
///
/// 这是 [`std::fs::remove_dir_all`][std] 的异步版本。实际删除工作会在线程池中执行，
/// 因此调用方需要把它视为不可回滚的文件系统操作：一旦底层阻塞任务开始运行，取消
/// `Future` 不会保证已经删除的路径被恢复。
///
/// [std]: fn@std::fs::remove_dir_all
pub async fn remove_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::remove_dir_all(path)).await
}
