use std::io::{BufRead, Read, Seek, Write};
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncSeek, AsyncSeekExt, AsyncWrite,
    AsyncWriteExt,
};

/// 把一个 [`tokio::io::AsyncRead`] 当作同步的 [`std::io::Read`] 来用，或把一个
/// [`tokio::io::AsyncWrite`] 当作同步的 [`std::io::Write`] 来用。
///
/// 它内部持有数据源 `src` 与一个运行时句柄 `rt`。每个同步 I/O 方法都通过
/// `rt.block_on(...)` 在**当前线程**上阻塞，直到底层的异步操作完成——也就是用
/// 「阻塞一整个线程」的代价换取一个同步接口。正因如此，它**必须**运行在异步运行时
/// 之外的独立线程上（典型做法是 [`tokio::task::spawn_blocking`]），否则在异步执行
/// 上下文中调用 `block_on` 会 panic。
///
/// # Alternatives（替代方案）
///
/// 很多场景下都有比 `SyncIoBridge` 更好的选择，尤其是当你想避免阻塞异步运行时的时候。
/// 请考虑以下几种情况：
///
/// 在做数据哈希时，使用 `SyncIoBridge` 可能导致性能欠佳，也无法充分发挥系统的异步能力。
///
/// ### Why It Matters（为什么这很重要）:
///
/// `SyncIoBridge` 让你能在同步上下文中、通过阻塞当前线程来使用异步 I/O 操作。但这往往
/// 是低效的，原因有三：
/// - **资源利用低效**：`SyncIoBridge` 会独占一整个 OS 线程，这远不如「能在单线程上复用
///   大量任务」的异步代码高效。
/// - **线程池饱和**：过度使用 `SyncIoBridge` 可能耗尽异步运行时的线程池，使可供其他任务
///   使用的线程减少，拖累整体性能。
/// - **错失并发收益**：通过 `SyncIoBridge` 改用同步操作，你就失去了高效交错执行多个任务
///   的能力，而这正是异步编程的关键优势。
///
/// ## Example 1: Hashing Data（示例 1：哈希数据）
///
/// 哈希数据时无需使用 `SyncIoBridge`。你可以异步地把数据读入内存再处理，从而避免阻塞
/// 异步运行时。
///
/// 避免在哈希时使用 `SyncIoBridge` 有两种策略。当数据能装进内存时，最简单的办法是把数据
/// 读进一个 `Vec<u8>` 再哈希：
///
/// 说明：本示例演示如何异步地把数据从 reader 读入内存，再用同步的哈希函数对其哈希。
/// 这里避开了 `SyncIoBridge`，从而保证异步运行时不被阻塞。
/// ```rust
/// use tokio::io::AsyncReadExt;
/// use tokio::io::AsyncRead;
/// use std::io::Cursor;
/// # mod blake3 { pub fn hash(_: &[u8]) {} }
///
/// async fn hash_contents(mut reader: impl AsyncRead + Unpin) -> Result<(), std::io::Error> {
///    // Read all data from the reader into a Vec<u8>.
///    let mut data = Vec::new();
///    reader.read_to_end(&mut data).await?;
///
///    // Hash the data using the blake3 hashing function.
///    let hash = blake3::hash(&data);
///
///    Ok(hash)
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), std::io::Error> {
/// // Example: In-memory data.
/// let data = b"Hello, world!"; // A byte slice.
/// let reader = Cursor::new(data); // Create an in-memory AsyncRead.
/// hash_contents(reader).await
/// # }
/// ```
///
/// 当数据装不进内存时，哈希库通常会提供一个 `hasher`，你可以反复对它调用 `update`，
/// 一次处理一块数据。
///
/// 说明：本示例演示如何异步地分块流式处理数据以做哈希。每一块都异步读取，并增量地
/// 更新哈希值。相比使用 `SyncIoBridge`，这样既避免了阻塞，又提升了性能。
///
/// ```rust
/// use tokio::io::AsyncReadExt;
/// use tokio::io::AsyncRead;
/// use std::io::Cursor;
/// # struct Hasher;
/// # impl Hasher { pub fn update(&mut self, _: &[u8]) {} pub fn finalize(&self) {} }
///
/// /// Asynchronously streams data from an async reader, processes it in chunks,
/// /// and hashes the data incrementally.
/// async fn hash_stream(mut reader: impl AsyncRead + Unpin, mut hasher: Hasher) -> Result<(), std::io::Error> {
///    // Create a buffer to read data into, sized for performance.
///    let mut data = vec![0; 16 * 1024];
///    loop {
///        // Read data from the reader into the buffer.
///        let len = reader.read(&mut data).await?;
///        if len == 0 { break; } // Exit loop if no more data.
///
///        // Update the hash with the data read.
///        hasher.update(&data[..len]);
///    }
///
///    // Finalize the hash after all data has been processed.
///    let hash = hasher.finalize();
///
///    Ok(hash)
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), std::io::Error> {
/// // Example: In-memory data.
/// let data = b"Hello, world!"; // A byte slice.
/// let reader = Cursor::new(data); // Create an in-memory AsyncRead.
/// let hasher = Hasher;
/// hash_stream(reader, hasher).await
/// # }
/// ```
///
///
/// ## Example 2: Compressing Data（示例 2：压缩数据）
///
/// 压缩数据时也无需使用 `SyncIoBridge`，否则会引入阻塞与低效代码。你可以改用异步压缩库
/// （例如 [`async-compression`](https://docs.rs/async-compression/latest/async_compression/)
/// crate），它专为高效处理异步数据流而设计。
///
/// 说明：本示例展示如何使用异步压缩库来异步地压缩数据。通过异步读写，它避免了阻塞，
/// 比「`SyncIoBridge` + 非异步压缩库」的组合更高效。
///
/// ```ignore
/// use async_compression::tokio::write::GzipEncoder;
/// use std::io::Cursor;
/// use tokio::io::AsyncRead;
///
/// /// Asynchronously compresses data from an async reader using Gzip and an async encoder.
/// async fn compress_data(mut reader: impl AsyncRead + Unpin) -> Result<(), std::io::Error> {
///    let writer = tokio::io::sink();
///
///    // Create a Gzip encoder that wraps the writer.
///    let mut encoder = GzipEncoder::new(writer);
///
///    // Copy data from the reader to the encoder, compressing it.
///    tokio::io::copy(&mut reader, &mut encoder).await?;
///
///    Ok(())
///}
///
/// #[tokio::main]
/// async fn main() -> Result<(), std::io::Error> {
///     // Example: In-memory data.
///     let data = b"Hello, world!"; // A byte slice.
///     let reader = Cursor::new(data); // Create an in-memory AsyncRead.
///     compress_data(reader).await?;
///
///   Ok(())
/// }
/// ```
///
///
/// ## Example 3: Parsing Data Formats（示例 3：解析数据格式）
///
///
/// 解析 `JSON` 之类的数据格式时同样不宜使用 `SyncIoBridge`，因为它会阻塞异步操作。
/// 更高效的做法是异步地把数据读入内存，然后再 `deserialize`，从而避免不必要的同步开销。
///
/// 说明：本示例展示如何异步地把数据读入内存，再把它解析为 `JSON`。通过避开
/// `SyncIoBridge`，异步运行时保持不被阻塞，从而在处理异步 I/O 流时获得更好的性能。
///
/// ```rust,no_run
/// use tokio::io::AsyncRead;
/// use tokio::io::AsyncReadExt;
/// use std::io::Cursor;
/// # mod serde {
/// #     pub trait DeserializeOwned: 'static {}
/// #     impl<T: 'static> DeserializeOwned for T {}
/// # }
/// # mod serde_json {
/// #     use super::serde::DeserializeOwned;
/// #     pub fn from_slice<T: DeserializeOwned>(_: &[u8]) -> Result<T, std::io::Error> {
/// #         unimplemented!()
/// #     }
/// # }
/// # #[derive(Debug)] struct MyStruct;
///
///
/// async fn parse_json(mut reader: impl AsyncRead + Unpin) -> Result<MyStruct, std::io::Error> {
///    // Read all data from the reader into a Vec<u8>.
///    let mut data = Vec::new();
///    reader.read_to_end(&mut data).await?;
///
///    // Deserialize the data from the Vec<u8> into a MyStruct instance.
///    let value: MyStruct = serde_json::from_slice(&data)?;
///
///    Ok(value)
///}
///
/// #[tokio::main]
/// async fn main() -> Result<(), std::io::Error> {
///     // Example: In-memory data.
///     let data = b"Hello, world!"; // A byte slice.
///     let reader = Cursor::new(data); // Create an in-memory AsyncRead.
///     parse_json(reader).await?;
///     Ok(())
/// }
/// ```
///
/// ## Correct Usage of `SyncIoBridge` inside `spawn_blocking`（在 `spawn_blocking` 中正确使用 `SyncIoBridge`）
///
/// `SyncIoBridge` 的主要用武之地是：你需要在异步上下文中对接只提供同步接口的库。
///
/// 说明：本示例展示如何在 `spawn_blocking` 任务中使用 `SyncIoBridge`，从而安全地执行
/// 同步 I/O 而不阻塞异步运行时。`spawn_blocking` 会把同步代码卸载到专门的阻塞线程池上，
/// 防止它干扰异步任务的执行。
///
/// ```rust
/// # #[cfg(not(target_family = "wasm"))]
/// # {
/// use tokio::task::spawn_blocking;
/// use tokio_util::io::SyncIoBridge;
/// use tokio::io::AsyncRead;
/// use std::marker::Unpin;
/// use std::io::Cursor;
///
/// /// Wraps an async reader with `SyncIoBridge` and performs synchronous I/O operations in a blocking task.
/// async fn process_sync_io(reader: impl AsyncRead + Unpin + Send + 'static) -> Result<Vec<u8>, std::io::Error> {
///    // Wrap the async reader with `SyncIoBridge` to allow synchronous reading.
///    let mut sync_reader = SyncIoBridge::new(reader);
///
///    // Spawn a blocking task to perform synchronous I/O operations.
///    let result = spawn_blocking(move || {
///        // Create an in-memory buffer to hold the copied data.
///        let mut buffer = Vec::new();
///        // Copy data from the sync_reader to the buffer.
///        std::io::copy(&mut sync_reader, &mut buffer)?;
///        // Return the buffer containing the copied data.
///        Ok::<_, std::io::Error>(buffer)
///    })
///    .await??;
///
///    // Return the result from the blocking task.
///    Ok(result)
///}
///
/// #[tokio::main]
/// async fn main() -> Result<(), std::io::Error> {
///     // Example: In-memory data.
///     let data = b"Hello, world!"; // A byte slice.
///     let reader = Cursor::new(data); // Create an in-memory AsyncRead.
///     let result = process_sync_io(reader).await?;
///
///     // You can use `result` here as needed.
///
///     Ok(())
/// }
/// # }
/// ```
///
#[derive(Debug)]
pub struct SyncIoBridge<T> {
    src: T,
    rt: tokio::runtime::Handle,
}

// 各同步 trait（BufRead / Read / Write / Seek）的实现都遵循同一套路：取得对底层
// 异步源的可变借用，再用持有的运行时句柄 `block_on` 阻塞驱动对应的异步扩展方法
// （AsyncBufReadExt / AsyncReadExt 等），把异步结果同步返回。因此每个调用都会阻塞
// 当前线程，必须运行在异步运行时之外的线程上。
impl<T: AsyncBufRead + Unpin> BufRead for SyncIoBridge<T> {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        let src = &mut self.src;
        self.rt.block_on(AsyncBufReadExt::fill_buf(src))
    }

    fn consume(&mut self, amt: usize) {
        let src = &mut self.src;
        // consume 不是异步操作，无需 block_on。
        AsyncBufReadExt::consume(src, amt)
    }

    fn read_until(&mut self, byte: u8, buf: &mut Vec<u8>) -> std::io::Result<usize> {
        let src = &mut self.src;
        self.rt
            .block_on(AsyncBufReadExt::read_until(src, byte, buf))
    }
    fn read_line(&mut self, buf: &mut String) -> std::io::Result<usize> {
        let src = &mut self.src;
        self.rt.block_on(AsyncBufReadExt::read_line(src, buf))
    }
}

impl<T: AsyncRead + Unpin> Read for SyncIoBridge<T> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let src = &mut self.src;
        self.rt.block_on(AsyncReadExt::read(src, buf))
    }

    fn read_to_end(&mut self, buf: &mut Vec<u8>) -> std::io::Result<usize> {
        let src = &mut self.src;
        self.rt.block_on(src.read_to_end(buf))
    }

    fn read_to_string(&mut self, buf: &mut String) -> std::io::Result<usize> {
        let src = &mut self.src;
        self.rt.block_on(src.read_to_string(buf))
    }

    fn read_exact(&mut self, buf: &mut [u8]) -> std::io::Result<()> {
        let src = &mut self.src;
        // 异步版 read_exact 返回读取的字节数，而同步版返回 ()，这里丢弃计数。
        let _n = self.rt.block_on(src.read_exact(buf))?;
        Ok(())
    }
}

impl<T: AsyncWrite + Unpin> Write for SyncIoBridge<T> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let src = &mut self.src;
        self.rt.block_on(src.write(buf))
    }

    fn flush(&mut self) -> std::io::Result<()> {
        let src = &mut self.src;
        self.rt.block_on(src.flush())
    }

    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        let src = &mut self.src;
        self.rt.block_on(src.write_all(buf))
    }

    fn write_vectored(&mut self, bufs: &[std::io::IoSlice<'_>]) -> std::io::Result<usize> {
        let src = &mut self.src;
        self.rt.block_on(src.write_vectored(bufs))
    }
}

impl<T: AsyncSeek + Unpin> Seek for SyncIoBridge<T> {
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        let src = &mut self.src;
        self.rt.block_on(AsyncSeekExt::seek(src, pos))
    }
}

// 由于 https://doc.rust-lang.org/std/io/trait.Write.html#method.is_write_vectored 在撰写
// 本注释时仍是 unstable，这里把它作为一个独立方法暴露出来。
impl<T: AsyncWrite> SyncIoBridge<T> {
    /// 判断底层的 [`tokio::io::AsyncWrite`] 目标是否支持高效的向量化写入。
    ///
    /// 见 [`tokio::io::AsyncWrite::is_write_vectored`]。
    pub fn is_write_vectored(&self) -> bool {
        self.src.is_write_vectored()
    }
}

impl<T: AsyncWrite + Unpin> SyncIoBridge<T> {
    /// 关闭（shutdown）这个 writer。本方法提供了一种途径，用来调用底层
    /// [`tokio::io::AsyncWrite`] 实例的 [`AsyncWriteExt::shutdown`] 方法。
    ///
    /// # Errors
    ///
    /// 本方法返回与 [`AsyncWriteExt::shutdown`] 相同的错误。
    ///
    /// [`AsyncWriteExt::shutdown`]: tokio::io::AsyncWriteExt::shutdown
    pub fn shutdown(&mut self) -> std::io::Result<()> {
        let src = &mut self.src;
        self.rt.block_on(src.shutdown())
    }
}

impl<T: Unpin> SyncIoBridge<T> {
    /// 把一个 [`tokio::io::AsyncRead`] 当作同步的 [`std::io::Read`] 来用，或把一个
    /// [`tokio::io::AsyncWrite`] 当作 [`std::io::Write`] 来用。
    ///
    /// 创建本结构体时，它会用 [`tokio::runtime::Handle::current`] 捕获当前线程所属运行时的
    /// 句柄。因此把它移动到运行时之外的另一个线程（例如由 [`tokio::task::spawn_blocking`]
    /// 创建的线程）是完全可以的。
    ///
    /// 更强调一点：要真正用上这个桥接器，你**必须**把它移动到运行时之外的独立线程。同步
    /// I/O 会借助持有的句柄、通过 [`tokio::runtime::Handle::block_on`] 阻塞在背后的异步源上；
    /// 正如该函数文档所述，从异步执行上下文中调用 `block_on` 会 panic。
    ///
    /// # Wrapping `!Unpin` types（包裹 `!Unpin` 类型）
    ///
    /// 用诸如 `SyncIoBridge::new(Box::pin(src))` 的写法即可。
    ///
    /// # Panics
    ///
    /// 若在 Tokio 运行时上下文之外调用，本方法会 panic。
    #[track_caller]
    pub fn new(src: T) -> Self {
        Self::new_with_handle(src, tokio::runtime::Handle::current())
    }

    /// 把一个 [`tokio::io::AsyncRead`] 当作同步的 [`std::io::Read`] 来用，或把一个
    /// [`tokio::io::AsyncWrite`] 当作 [`std::io::Write`] 来用。
    ///
    /// 与 [`SyncIoBridge::new`] 相同，但允许传入任意的运行时句柄，因而可以在异步上下文之外
    /// 完成初始化（不要求调用时身处运行时中）。
    pub fn new_with_handle(src: T, rt: tokio::runtime::Handle) -> Self {
        Self { src, rt }
    }

    /// 消费这个桥接器，取回底层的数据源。
    pub fn into_inner(self) -> T {
        self.src
    }
}

impl<T> AsMut<T> for SyncIoBridge<T> {
    fn as_mut(&mut self) -> &mut T {
        &mut self.src
    }
}

impl<T> AsRef<T> for SyncIoBridge<T> {
    fn as_ref(&self) -> &T {
        &self.src
    }
}
