use crate::fs::asyncify;

use std::io;
use std::path::Path;

/// 从文件系统中删除 `path` 指向的文件名。
///
/// 这会移除目录项，但不保证文件内容会立即从系统中消失。例如在部分平台上，其他仍打开
/// 的文件描述符可能让底层对象延迟到最后一个句柄关闭后才真正释放。
///
/// 这是 [`std::fs::remove_file`] 的异步版本；取消等待不会撤销已经提交给阻塞线程的删除。
pub async fn remove_file(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::remove_file(path)).await
}
