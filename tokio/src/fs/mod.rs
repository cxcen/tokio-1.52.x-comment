#![cfg(not(loom))]

//! 异步文件系统工具。
//!
//! 本模块提供以异步接口使用文件系统的工具，包括读写普通文件、遍历目录、创建/删除目录、
//! 查询元数据和处理链接。
//!
//! 需要注意的是，大多数操作系统并不提供真正异步的通用文件系统 API。因此 Tokio 通常会在
//! 内部使用普通阻塞文件操作，并通过 [`spawn_blocking`] 线程池把这些操作放到后台执行。
//! 这意味着文件 I/O 的取消语义和 socket I/O 不同：一旦阻塞任务已经开始运行，取消等待
//! 并不一定能停止底层文件系统操作。
//!
//! `tokio::fs` 应只用于普通文件。把它用于特殊文件（例如 Linux 命名管道）可能导致意外行为，
//! 例如运行时关闭时挂起。处理特殊文件时，应改用专用类型，例如
//! [`tokio::net::unix::pipe`] 或 [`AsyncFd`]。
//!
//! 当前稳定路径会在各平台使用 [`spawn_blocking`]；在部分不稳定配置中，Tokio 也可能尝试
//! io_uring 等异步文件系统 API。未来实现细节仍可能变化。
//!
//! # 用法
//!
//! 最简单的用法是调用面向整个文件的便捷函数：
//!
//!  * [`tokio::fs::read`](fn@crate::fs::read)
//!  * [`tokio::fs::read_to_string`](fn@crate::fs::read_to_string)
//!  * [`tokio::fs::write`](fn@crate::fs::write)
//!
//! 两个 `read` 函数会读取整个文件并返回内容；`write` 函数会把给定内容写入文件，并在目标
//! 文件已存在时覆盖它。
//!
//! 例如，读取文件：
//!
//! ```
//! # async fn dox() -> std::io::Result<()> {
//! let contents = tokio::fs::read_to_string("my_file.txt").await?;
//!
//! println!("文件共有 {} 行。", contents.lines().count());
//! # Ok(())
//! # }
//! ```
//!
//! 覆盖文件：
//!
//! ```
//! # async fn dox() -> std::io::Result<()> {
//! let contents = "First line.\nSecond line.\nThird line.\n";
//!
//! tokio::fs::write("my_file.txt", contents.as_bytes()).await?;
//! # Ok(())
//! # }
//! ```
//!
//! ## 使用 `File`
//!
//! 与文件交互的主要类型是 [`File`]。它通过 [`AsyncRead`] 和 [`AsyncWrite`] trait 进行读取
//! 和写入。相比一次性读写整个文件，`File` 更适合分块处理、seek、与缓冲适配器组合等
//! 更复杂的场景。
//!
//! **注意：** 向 Tokio [`File`] 写入后，调用 [`flush`] 很重要。`write` 可能在后台写入完成前
//! 就返回，而 [`flush`] 会等待这些写入完成。即使不调用 `flush`，写入仍会发生，只是可能
//! 延后到后台任务完成。这一点与 [`std::fs::File`] 不同，原因是 Tokio 的 `File` 在内部使用
//! `spawn_blocking`。
//!
//! 例如，在不把整个文件加载到内存的情况下统计行数：
//!
//! ```no_run
//! use tokio::fs::File;
//! use tokio::io::AsyncReadExt;
//!
//! # async fn dox() -> std::io::Result<()> {
//! let mut file = File::open("my_file.txt").await?;
//!
//! let mut chunk = vec![0; 4096];
//! let mut number_of_lines = 0;
//! loop {
//!     let len = file.read(&mut chunk).await?;
//!     if len == 0 {
//!         // 长度为 0 表示到达文件末尾。
//!         break;
//!     }
//!     for &b in &chunk[..len] {
//!         if b == b'\n' {
//!             number_of_lines += 1;
//!         }
//!     }
//! }
//!
//! println!("文件共有 {} 行。", number_of_lines);
//! # Ok(())
//! # }
//! ```
//!
//! 例如，逐行写入文件：
//!
//! ```no_run
//! use tokio::fs::File;
//! use tokio::io::AsyncWriteExt;
//!
//! # async fn dox() -> std::io::Result<()> {
//! let mut file = File::create("my_file.txt").await?;
//!
//! file.write_all(b"First line.\n").await?;
//! file.write_all(b"Second line.\n").await?;
//! file.write_all(b"Third line.\n").await?;
//!
//! // 写入后记得调用 `flush`。
//! file.flush().await?;
//! # Ok(())
//! # }
//! ```
//!
//! ## 调整文件 I/O 性能
//!
//! Tokio 文件 I/O 背后使用 [`spawn_blocking`]，这会带来明显的性能影响。为了获得更好的
//! 文件 I/O 性能，建议尽量把操作批处理成更少的 `spawn_blocking` 调用。
//!
//! 对比上面的两个读取示例可以看到这种差异：第一个示例使用 [`tokio::fs::read`]，会在一次
//! `spawn_blocking` 调用中读取整个文件并返回；第二个示例分块读取文件，可能产生多次
//! `spawn_blocking` 调用。因此面对大文件时，第二种方式通常更昂贵。当然，对于无法放入
//! 内存的超大文件，分块读取仍然是必要的。
//!
//! 下面是几种常见策略：
//!
//! 创建文件时，可以先把数据写入 `String` 或 `Vec<u8>`，再用 `tokio::fs::write` 在单次
//! `spawn_blocking` 调用中写完整个文件。
//!
//! ```no_run
//! # async fn dox() -> std::io::Result<()> {
//! let mut contents = String::new();
//!
//! contents.push_str("First line.\n");
//! contents.push_str("Second line.\n");
//! contents.push_str("Third line.\n");
//!
//! tokio::fs::write("my_file.txt", contents.as_bytes()).await?;
//! # Ok(())
//! # }
//! ```
//!
//! 使用 [`BufReader`] 和 [`BufWriter`] 将大量小读写合并为少量大读写。下面示例大概率只会
//! 执行一次 `spawn_blocking` 调用。
//!
//! ```no_run
//! use tokio::fs::File;
//! use tokio::io::{AsyncWriteExt, BufWriter};
//!
//! # async fn dox() -> std::io::Result<()> {
//! let mut file = BufWriter::new(File::create("my_file.txt").await?);
//!
//! file.write_all(b"First line.\n").await?;
//! file.write_all(b"Second line.\n").await?;
//! file.write_all(b"Third line.\n").await?;
//!
//! // 因为使用了 `BufWriter`，实际写入和 `spawn_blocking` 调用会在 flush 时发生。
//! file.flush().await?;
//! # Ok(())
//! # }
//! ```
//!
//! 也可以在 [`spawn_blocking`] 中手动使用 [`std::fs`]。
//!
//! ```no_run
//! use std::fs::File;
//! use std::io::{self, Write};
//! use tokio::task::spawn_blocking;
//!
//! # async fn dox() -> std::io::Result<()> {
//! spawn_blocking(move || {
//!     let mut file = File::create("my_file.txt")?;
//!
//!     file.write_all(b"First line.\n")?;
//!     file.write_all(b"Second line.\n")?;
//!     file.write_all(b"Third line.\n")?;
//!
//!     // 与 Tokio 的文件不同，std::fs 文件不需要额外 flush。
//!
//!     io::Result::Ok(())
//! }).await.unwrap()?;
//! # Ok(())
//! # }
//! ```
//!
//! 还需要了解 [`File::set_max_buf_size`]：它控制 Tokio [`File`] 在单次 [`spawn_blocking`]
//! 调用中最多读取或写入的字节数。默认值是 2 MiB，但未来可能调整。
//!
//! [`spawn_blocking`]: fn@crate::task::spawn_blocking
//! [`AsyncRead`]: trait@crate::io::AsyncRead
//! [`AsyncWrite`]: trait@crate::io::AsyncWrite
//! [`BufReader`]: struct@crate::io::BufReader
//! [`BufWriter`]: struct@crate::io::BufWriter
//! [`tokio::net::unix::pipe`]: crate::net::unix::pipe
//! [`AsyncFd`]: crate::io::unix::AsyncFd
//! [`flush`]: crate::io::AsyncWriteExt::flush
//! [`tokio::fs::read`]: fn@crate::fs::read

mod canonicalize;
pub use self::canonicalize::canonicalize;

mod create_dir;
pub use self::create_dir::create_dir;

mod create_dir_all;
pub use self::create_dir_all::create_dir_all;

mod dir_builder;
pub use self::dir_builder::DirBuilder;

mod file;
pub use self::file::File;

mod hard_link;
pub use self::hard_link::hard_link;

mod metadata;
pub use self::metadata::metadata;

mod open_options;
pub use self::open_options::OpenOptions;

mod read;
pub use self::read::read;

mod read_dir;
pub use self::read_dir::{read_dir, DirEntry, ReadDir};

mod read_link;
pub use self::read_link::read_link;

mod read_to_string;
pub use self::read_to_string::read_to_string;

mod remove_dir;
pub use self::remove_dir::remove_dir;

mod remove_dir_all;
pub use self::remove_dir_all::remove_dir_all;

mod remove_file;
pub use self::remove_file::remove_file;

mod rename;
pub use self::rename::rename;

mod set_permissions;
pub use self::set_permissions::set_permissions;

mod symlink_metadata;
pub use self::symlink_metadata::symlink_metadata;

mod write;
pub use self::write::write;

mod copy;
pub use self::copy::copy;

mod try_exists;
pub use self::try_exists::try_exists;

#[cfg(test)]
mod mocks;

feature! {
    #![unix]

    mod symlink;
    pub use self::symlink::symlink;
}

cfg_windows! {
    mod symlink_dir;
    pub use self::symlink_dir::symlink_dir;

    mod symlink_file;
    pub use self::symlink_file::symlink_file;
}

cfg_io_uring! {
    pub(crate) mod read_uring;
    pub(crate) use self::read_uring::read_uring;

    pub(crate) use self::open_options::UringOpenOptions;
}

use std::io;

#[cfg(not(test))]
use crate::blocking::spawn_blocking;
#[cfg(test)]
use mocks::spawn_blocking;

pub(crate) async fn asyncify<F, T>(f: F) -> io::Result<T>
where
    F: FnOnce() -> io::Result<T> + Send + 'static,
    T: Send + 'static,
{
    match spawn_blocking(f).await {
        Ok(res) => res,
        Err(_) => Err(io::Error::new(
            io::ErrorKind::Other,
            "background task failed",
        )),
    }
}
