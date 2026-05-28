use crate::io::blocking::Blocking;
use crate::io::{AsyncRead, ReadBuf};

use std::io;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;

cfg_io_std! {
    /// 当前进程标准输入流的异步句柄。
    ///
    /// 该句柄实现 [`AsyncRead`]，但并发读取 `Stdin` 时需要谨慎：底层标准输入是进程级资源，
    /// 多个读取者会竞争同一输入流。
    ///
    /// 该句柄最适合非交互式场景，例如把文件通过管道传入应用。
    /// 出于实现限制，`stdin` 会在独立线程上执行普通阻塞读，且无法取消该读操作。
    /// 因此运行时关闭可能一直等待，直到用户按下回车或输入流结束。
    ///
    /// 对于交互式输入，建议创建专用线程处理用户输入，并在该线程中直接使用阻塞 I/O。
    ///
    /// 由 [`stdin`] 函数创建。
    ///
    /// [`stdin`]: fn@stdin
    /// [`AsyncRead`]: trait@AsyncRead
    #[derive(Debug)]
    pub struct Stdin {
        std: Blocking<std::io::Stdin>,
    }

    /// 构造当前进程标准输入的新句柄。
    ///
    /// 该句柄最适合非交互式场景，例如把文件通过管道传入应用。
    /// 它内部使用独立线程上的普通阻塞读，读操作一旦开始无法取消。
    /// 因此运行时关闭可能等待标准输入继续产生数据或结束。
    ///
    /// 对于交互式输入，建议创建专用线程处理用户输入，并在该线程中直接使用阻塞 I/O。
    pub fn stdin() -> Stdin {
        let std = io::stdin();
        // 安全性：标准输入的 `Read` 实现只会向借入缓冲区写入数据，不会读取其中旧内容，
        // 并会正确报告写入长度，满足 `Blocking::new` 的初始化边界要求。
        let std = unsafe { Blocking::new(std) };
        Stdin {
            std,
        }
    }
}

#[cfg(unix)]
mod sys {
    use std::os::unix::io::{AsFd, AsRawFd, BorrowedFd, RawFd};

    use super::Stdin;

    impl AsRawFd for Stdin {
        fn as_raw_fd(&self) -> RawFd {
            std::io::stdin().as_raw_fd()
        }
    }

    impl AsFd for Stdin {
        fn as_fd(&self) -> BorrowedFd<'_> {
            unsafe { BorrowedFd::borrow_raw(self.as_raw_fd()) }
        }
    }
}

cfg_windows! {
    use crate::os::windows::io::{AsHandle, BorrowedHandle, AsRawHandle, RawHandle};

    impl AsRawHandle for Stdin {
        fn as_raw_handle(&self) -> RawHandle {
            std::io::stdin().as_raw_handle()
        }
    }

    impl AsHandle for Stdin {
        fn as_handle(&self) -> BorrowedHandle<'_> {
            unsafe { BorrowedHandle::borrow_raw(self.as_raw_handle()) }
        }
    }
}

impl AsyncRead for Stdin {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.std).poll_read(cx, buf)
    }
}
