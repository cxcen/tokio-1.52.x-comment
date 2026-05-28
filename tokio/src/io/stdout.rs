use crate::io::blocking::Blocking;
use crate::io::stdio_common::SplitByUtf8BoundaryIfWindows;
use crate::io::AsyncWrite;
use std::io;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;

cfg_io_std! {
    /// 当前进程标准输出流的异步句柄。
    ///
    /// 并发写入 stdout 时需要谨慎：只有单次 [`AsyncWrite`] 写调用自身保证不会被拆开。
    /// 尤其要注意，[`write_all`] 不保证对应底层一次写操作；多个线程同时使用
    /// [`write_all`] 时，输出可能交错。
    ///
    /// 由 [`stdout`] 函数创建。
    ///
    /// [`stdout`]: stdout()
    /// [`AsyncWrite`]: AsyncWrite
    /// [`write_all`]: crate::io::AsyncWriteExt::write_all()
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::io::{self, AsyncWriteExt};
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let mut stdout = io::stdout();
    ///     stdout.write_all(b"Hello world!").await?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// 下面展示在循环中使用 `stdio` 的推荐方式。
    ///
    /// ```
    /// use tokio::io::{self, AsyncWriteExt};
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let messages = vec!["hello", " world\n"];
    ///
    ///     // 在循环中使用 `stdio` 时，建议在循环外创建一个句柄，
    ///     // 每次迭代都复用这个句柄执行写入。
    ///     //
    ///     // 如果在循环内反复创建 `stdout` 并写入，每次写操作可能由不同阻塞线程处理，
    ///     // 从而导致输出顺序混乱。
    ///     let mut stdout = io::stdout();
    ///
    ///     for message in &messages {
    ///         stdout.write_all(message.as_bytes()).await.unwrap();
    ///         stdout.flush().await.unwrap();
    ///     }
    /// }
    /// ```
    #[derive(Debug)]
    pub struct Stdout {
        std: SplitByUtf8BoundaryIfWindows<Blocking<std::io::Stdout>>,
    }

    /// 构造当前进程标准输出的新句柄。
    ///
    /// 返回的句柄允许在 Tokio 运行时中写入标准输出。实际写入通过阻塞线程池完成，
    /// 避免标准输出的同步 I/O 阻塞异步工作线程。
    ///
    /// 并发写入 stdout 时需要谨慎：只有单次 [`AsyncWrite`] 写调用自身保证不会被拆开。
    /// [`write_all`] 可能拆成多次写操作，因此多个线程同时写入时输出可能交错。
    ///
    /// 注意：不同于 [`std::io::stdout`]，每次调用此 `stdout()` 都会产生新的写入器。
    /// 因此下面的程序**不会**刷新第一次写入使用的 stdout 句柄：
    ///
    /// ```no_run
    /// # use tokio::io::AsyncWriteExt;
    /// # #[tokio::main]
    /// # async fn main() -> std::io::Result<()> {
    /// tokio::io::stdout().write_all(b"aa").await?;
    /// tokio::io::stdout().flush().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`std::io::stdout`]: std::io::stdout
    /// [`AsyncWrite`]: AsyncWrite
    /// [`write_all`]: crate::io::AsyncWriteExt::write_all()
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::io::{self, AsyncWriteExt};
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     let mut stdout = io::stdout();
    ///     stdout.write_all(b"Hello world!").await?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// 下面展示在循环中使用 `stdio` 的推荐方式。
    ///
    /// ```
    /// use tokio::io::{self, AsyncWriteExt};
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let messages = vec!["hello", " world\n"];
    ///
    ///     // 在循环中使用 `stdio` 时，建议在循环外创建一个句柄，
    ///     // 每次迭代都复用这个句柄执行写入。
    ///     //
    ///     // 如果在循环内反复创建 `stdout` 并写入，每次写操作可能由不同阻塞线程处理，
    ///     // 从而导致输出顺序混乱。
    ///     let mut stdout = io::stdout();
    ///
    ///     for message in &messages {
    ///         stdout.write_all(message.as_bytes()).await.unwrap();
    ///         stdout.flush().await.unwrap();
    ///     }
    /// }
    /// ```
    pub fn stdout() -> Stdout {
        let std = io::stdout();
        // 安全性：标准输出虽然只用于写路径，但 `Blocking::new` 统一要求底层 `Read`
        // 不读取未初始化缓冲区。`std::io::Stdout` 不实现 `Read`，因此该前置条件不会被触发；
        // 写路径只使用已初始化的内部缓冲区。
        let blocking = unsafe { Blocking::new(std) };
        Stdout {
            std: SplitByUtf8BoundaryIfWindows::new(blocking),
        }
    }
}

#[cfg(unix)]
mod sys {
    use std::os::unix::io::{AsFd, AsRawFd, BorrowedFd, RawFd};

    use super::Stdout;

    impl AsRawFd for Stdout {
        fn as_raw_fd(&self) -> RawFd {
            std::io::stdout().as_raw_fd()
        }
    }

    impl AsFd for Stdout {
        fn as_fd(&self) -> BorrowedFd<'_> {
            unsafe { BorrowedFd::borrow_raw(self.as_raw_fd()) }
        }
    }
}

cfg_windows! {
    use crate::os::windows::io::{AsHandle, BorrowedHandle, AsRawHandle, RawHandle};

    impl AsRawHandle for Stdout {
        fn as_raw_handle(&self) -> RawHandle {
            std::io::stdout().as_raw_handle()
        }
    }

    impl AsHandle for Stdout {
        fn as_handle(&self) -> BorrowedHandle<'_> {
            unsafe { BorrowedHandle::borrow_raw(self.as_raw_handle()) }
        }
    }
}

impl AsyncWrite for Stdout {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.std).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        Pin::new(&mut self.std).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        Pin::new(&mut self.std).poll_shutdown(cx)
    }
}
