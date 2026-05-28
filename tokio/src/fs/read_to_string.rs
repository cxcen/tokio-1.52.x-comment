use crate::fs::asyncify;

use std::{io, path::Path};

/// 创建一个 `Future`，打开文件并把全部内容读取为 `String`。
///
/// 这是 [`std::fs::read_to_string`][std] 的异步等价接口。读取到的字节必须是有效
/// `UTF-8`；否则会返回错误且不会产出部分字符串。
///
/// 该操作通过 [`spawn_blocking`] 在线程池中运行等价的阻塞操作。取消等待不会中止已经
/// 开始运行的阻塞文件读取。
///
/// [`spawn_blocking`]: crate::task::spawn_blocking
/// [std]: fn@std::fs::read_to_string
///
/// # 示例
///
/// ```no_run
/// use tokio::fs;
///
/// # async fn dox() -> std::io::Result<()> {
/// let contents = fs::read_to_string("foo.txt").await?;
/// println!("foo.txt contains {} bytes", contents.len());
/// # Ok(())
/// # }
/// ```
pub async fn read_to_string(path: impl AsRef<Path>) -> io::Result<String> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::read_to_string(path)).await
}
