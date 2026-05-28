use crate::fs::asyncify;

use std::{io, path::Path};

/// 将文件的全部内容读取到字节向量中。
///
/// 这是 [`std::fs::read`] 的异步版本。
///
/// 这是 [`File::open`] 与 [`read_to_end`] 的便捷封装，可以减少导入和中间变量。可用时，
/// 它会根据文件大小预分配缓冲区，因此通常比手动向 `Vec::new()` 追加读取更高效。
///
/// 默认实现会通过 [`spawn_blocking`] 在线程池中运行等价的阻塞操作；在 Linux 且启用
/// `io-uring` 相关配置时，会优先尝试 io-uring 路径。
///
/// [`File::open`]: super::File::open
/// [`read_to_end`]: crate::io::AsyncReadExt::read_to_end
/// [`spawn_blocking`]: crate::task::spawn_blocking
///
/// # 错误
///
/// 如果 `path` 不存在，该函数会返回错误。其他打开错误遵循 [`OpenOptions::open`] 的语义。
///
/// [`OpenOptions::open`]: super::OpenOptions::open
///
/// 读取过程中如果遇到 [`ErrorKind::Interrupted`] 之外的错误，也会返回错误；
/// `Interrupted` 会被内部重试逻辑处理。
///
/// [`ErrorKind::Interrupted`]: std::io::ErrorKind::Interrupted
///
/// # io_uring 支持
///
/// 在 Linux 上，也可以使用 io_uring 执行文件读取系统调用。启用该路径需要在编译时指定
/// `--cfg tokio_unstable`，启用 `io-uring` cargo feature，并设置运行时选项
/// `Builder::enable_io_uring`。
///
/// io_uring 支持当前仍是实验性质，行为未来可能调整，甚至可能在后续版本中移除。
///
/// # 示例
///
/// ```no_run
/// use tokio::fs;
/// use std::net::SocketAddr;
///
/// #[tokio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error + 'static>> {
///     let contents = fs::read("address.txt").await?;
///     let foo: SocketAddr = String::from_utf8_lossy(&contents).parse()?;
///     Ok(())
/// }
/// ```
pub async fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    let path = path.as_ref().to_owned();

    #[cfg(all(
        tokio_unstable,
        feature = "io-uring",
        feature = "rt",
        feature = "fs",
        target_os = "linux"
    ))]
    {
        use crate::fs::read_uring;

        let handle = crate::runtime::Handle::current();
        let driver_handle = handle.inner.driver().io();
        if driver_handle
            .check_and_init(io_uring::opcode::Read::CODE)
            .await?
        {
            return read_uring(&path).await;
        }
    }

    asyncify(move || std::fs::read(path)).await
}
