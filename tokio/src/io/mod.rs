//! 异步 I/O 的特征、辅助工具和类型定义。
//!
//! 该模块可以看作 `std::io` 的异步版本。它最核心的两个特征是 [`AsyncRead`]
//! 和 [`AsyncWrite`]，分别对应标准库中的 [`Read`] 和 [`Write`]。
//!
//! # `AsyncRead` 与 `AsyncWrite`
//!
//! 与标准库的 [`Read`] 和 [`Write`] 类似，[`AsyncRead`] 与 [`AsyncWrite`]
//! 提供最通用的输入/输出读写接口。不同之处在于它们是_异步_接口：
//! 当 I/O 尚未就绪时，`tokio::io` 类型会把执行权让回 Tokio 调度器，而不是阻塞当前线程。
//! 因此，等待 I/O 就绪期间，运行时仍可调度其它任务。
//!
//! 另一个区别是：`AsyncRead` 和 `AsyncWrite` 只包含实现异步读写所需的核心 poll 方法。
//! `read_to_end`、`write_all`、`flush` 等便捷方法定义在 [`AsyncReadExt`] 和
//! [`AsyncWriteExt`] 扩展特征中；所有实现了 `AsyncRead` / `AsyncWrite`
//! 的类型都会自动获得这些扩展方法。
//!
//! 普通使用者通常不会直接手写这些特征的 poll 方法，而是通过扩展特征提供的异步函数操作。
//! 库作者则通过实现 `AsyncRead` 和 `AsyncWrite`，让自定义类型表现为异步字节流。
//!
//! 尽管内部依赖 poll/wake 语义，Tokio 的 `AsyncRead` / `AsyncWrite` 使用方式仍与标准库的
//! `Read` / `Write` 很接近。标准库中许多实现 `Read` 和 `Write` 的类型，在 Tokio 中都有
//! 对应的异步版本，例如 [`File`] 和 [`TcpStream`]。
//!
//! 例如，标准库文档通过[示例][std_example]展示如何从 [`std::fs::File`] 读取字节。
//! 使用 [`tokio::fs::File`][`File`] 可以写出同样结构的异步代码：
//!
//! ```no_run
//! # #[cfg(not(target_family = "wasm"))]
//! # {
//! use tokio::io::{self, AsyncReadExt};
//! use tokio::fs::File;
//!
//! #[tokio::main]
//! async fn main() -> io::Result<()> {
//!     let mut f = File::open("foo.txt").await?;
//!     let mut buffer = [0; 10];
//!
//!     // 最多读取 10 个字节。
//!     let n = f.read(&mut buffer).await?;
//!
//!     println!("The bytes: {:?}", &buffer[..n]);
//!     Ok(())
//! }
//! # }
//! ```
//!
//! [`File`]: crate::fs::File
//! [`TcpStream`]: crate::net::TcpStream
//! [`std::fs::File`]: std::fs::File
//! [std_example]: std::io#read-and-write
//!
//! ## 缓冲读写器
//!
//! 直接以字节为单位调用系统 I/O 往往不方便，也可能因为频繁进入操作系统而效率较低。
//! 标准库 `std::io` 提供了[缓冲 reader/writer][stdbuf]；`tokio::io` 也提供对应异步版本。
//!
//! Tokio 提供 [`std::io::BufRead`] 的异步版本 [`AsyncBufRead`]，以及包装读写器的
//! [`BufReader`] 和 [`BufWriter`]。这些包装器通过内部缓冲区减少底层调用次数，
//! 并提供更适合按行或批量处理数据的方法。
//!
//! 例如，[`BufReader`] 结合 [`AsyncBufRead`]，可以为任意异步 reader 增加按行读取能力：
//!
//! ```no_run
//! # #[cfg(not(target_family = "wasm"))]
//! # {
//! use tokio::io::{self, BufReader, AsyncBufReadExt};
//! use tokio::fs::File;
//!
//! #[tokio::main]
//! async fn main() -> io::Result<()> {
//!     let f = File::open("foo.txt").await?;
//!     let mut reader = BufReader::new(f);
//!     let mut buffer = String::new();
//!
//!     // 读取一行文本到 buffer。
//!     reader.read_line(&mut buffer).await?;
//!
//!     println!("{}", buffer);
//!     Ok(())
//! }
//! # }
//! ```
//!
//! [`BufWriter`] 不会引入新的写入语义，只是缓冲每次
//! [`write`](crate::io::AsyncWriteExt::write) 调用。调用方**必须**刷新
//! [`BufWriter`]，才能确保缓冲数据写到底层对象。
//!
//! ```no_run
//! # #[cfg(not(target_family = "wasm"))]
//! # {
//! use tokio::io::{self, BufWriter, AsyncWriteExt};
//! use tokio::fs::File;
//!
//! #[tokio::main]
//! async fn main() -> io::Result<()> {
//!     let f = File::create("foo.txt").await?;
//!     {
//!         let mut writer = BufWriter::new(f);
//!
//!         // 写入一个字节到缓冲区。
//!         writer.write(&[42u8]).await?;
//!
//!         // 在 writer 离开作用域前刷新缓冲区。
//!         writer.flush().await?;
//!
//!     } // 如果没有 flush 或 shutdown，缓冲区内容会在 drop 时被丢弃。
//!
//!     Ok(())
//! }
//! # }
//! ```
//!
//! [stdbuf]: std::io#bufreader-and-bufwriter
//! [`std::io::BufRead`]: std::io::BufRead
//! [`AsyncBufRead`]: crate::io::AsyncBufRead
//! [`BufReader`]: crate::io::BufReader
//! [`BufWriter`]: crate::io::BufWriter
//!
//! ## 实现 `AsyncRead` 和 `AsyncWrite`
//!
//! 由于它们是特征，库作者也可以为自定义类型实现 [`AsyncRead`] 和 [`AsyncWrite`]。
//! 需要注意：这些特征只能实现给已经接入 `Future`/`poll` 模型的非阻塞 I/O 类型。
//! 换句话说，实现不应阻塞线程；当 I/O 资源就绪时，应通过唤醒器通知当前任务继续 poll。
//!
//! ## 与 Stream/Sink 相互转换
//!
//! 有时把字节读写封装成数据 [`Stream`] 或 [`Sink`] 更方便。
//!
//! [tokio-util] crate 提供了在 [`AsyncRead`] 与 [`Stream`] 之间转换的简单包装器，
//! 见 [`ReaderStream`] 和 [`StreamReader`]。
//!
//! [tokio-util::codec] 模块还提供 [`Decoder`] 和 [`Encoder`]。
//! 它们封装编解码时所需的异步缓冲逻辑，便于把实现 [`AsyncRead`] / [`AsyncWrite`]
//! 的字节流转换为结构化数据的 [`Stream`] / [`Sink`]。
//!
//! [tokio-util]: https://docs.rs/tokio-util
//! [tokio-util::codec]: https://docs.rs/tokio-util/latest/tokio_util/codec/index.html
//!
//! # 标准输入和输出
//!
//! Tokio 为标准[输入][input]、[输出][output]和[错误][error]提供异步 API。
//! 这些 API 与 `std` 的对应函数类似，但额外实现 [`AsyncRead`] 和 [`AsyncWrite`]。
//!
//! 注意：标准输入/输出 API **必须**在 Tokio 运行时上下文中使用，因为它们依赖 Tokio
//! 的阻塞线程池和唤醒机制。脱离 Tokio 运行时调用这些函数会 panic。
//!
//! [input]: fn@stdin
//! [output]: fn@stdout
//! [error]: fn@stderr
//!
//! # `std` 重新导出
//!
//! 为了便于使用，本模块还从 `std::io` 重新导出 [`Error`]、[`ErrorKind`]、
//! [`Result`] 和 [`SeekFrom`]。
//!
//! [`AsyncRead`]: trait@AsyncRead
//! [`AsyncWrite`]: trait@AsyncWrite
//! [`AsyncReadExt`]: trait@AsyncReadExt
//! [`AsyncWriteExt`]: trait@AsyncWriteExt
//! ["codec"]: https://docs.rs/tokio-util/latest/tokio_util/codec/index.html
//! [`Encoder`]: https://docs.rs/tokio-util/latest/tokio_util/codec/trait.Encoder.html
//! [`Decoder`]: https://docs.rs/tokio-util/latest/tokio_util/codec/trait.Decoder.html
//! [`ReaderStream`]: https://docs.rs/tokio-util/latest/tokio_util/io/struct.ReaderStream.html
//! [`StreamReader`]: https://docs.rs/tokio-util/latest/tokio_util/io/struct.StreamReader.html
//! [`Error`]: struct@Error
//! [`ErrorKind`]: enum@ErrorKind
//! [`Result`]: type@Result
//! [`Read`]: std::io::Read
//! [`SeekFrom`]: enum@SeekFrom
//! [`Sink`]: https://docs.rs/futures/0.3/futures/sink/trait.Sink.html
//! [`Stream`]: https://docs.rs/futures/0.3/futures/stream/trait.Stream.html
//! [`Write`]: std::io::Write

#![cfg_attr(
    not(all(feature = "rt", feature = "net")),
    allow(dead_code, unused_imports)
)]

cfg_io_blocking! {
    pub(crate) mod blocking;
}

mod async_buf_read;
pub use self::async_buf_read::AsyncBufRead;

mod async_read;
pub use self::async_read::AsyncRead;

mod async_seek;
pub use self::async_seek::AsyncSeek;

mod async_write;
pub use self::async_write::AsyncWrite;

mod read_buf;
pub use self::read_buf::ReadBuf;

// 重新导出部分 `std::io` 类型，避免用户同时 `use tokio::io` 与 `std::io` 时处理名称冲突。
#[doc(no_inline)]
pub use std::io::{Error, ErrorKind, Result, SeekFrom};

cfg_io_driver_impl! {
    pub(crate) mod interest;
    pub(crate) mod ready;

    cfg_net_or_uring! {
        pub use interest::Interest;
        pub use ready::Ready;
    }

    #[cfg_attr(target_os = "wasi", allow(unused_imports))]
    mod poll_evented;

    #[cfg(not(loom))]
    #[cfg_attr(target_os = "wasi", allow(unused_imports))]
    pub(crate) use poll_evented::PollEvented;
}

// BSD 模块不能在 Windows 上构建；即使生成文档时也完全忽略它。
#[cfg(unix)]
cfg_aio! {
        /// BSD 专用 I/O 类型。
    pub mod bsd {
        mod poll_aio;

        pub use poll_aio::{Aio, AioEvent, AioSource};
    }
}

cfg_net_unix! {
    mod async_fd;

    pub mod unix {
        //! 类 Unix 操作系统专用的异步 I/O 结构。
        pub use super::async_fd::{AsyncFd, AsyncFdTryNewError, AsyncFdReadyGuard, AsyncFdReadyMutGuard, TryIoError};
    }
}

cfg_io_std! {
    mod stdio_common;

    mod stderr;
    pub use stderr::{stderr, Stderr};

    mod stdin;
    pub use stdin::{stdin, Stdin};

    mod stdout;
    pub use stdout::{stdout, Stdout};
}

cfg_io_util! {
    mod split;
    pub use split::{split, ReadHalf, WriteHalf};
    mod join;
    pub use join::{join, Join};

    pub(crate) mod seek;
    pub(crate) mod util;
    pub use util::{
        copy, copy_bidirectional, copy_bidirectional_with_sizes, copy_buf, duplex, empty, repeat, sink, simplex, AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, AsyncWriteExt,
        BufReader, BufStream, BufWriter, Chain, DuplexStream, Empty, Lines, Repeat, Sink, Split, Take, SimplexStream,
    };
}

cfg_not_io_util! {
    cfg_process! {
        pub(crate) mod util;
    }
}

cfg_io_blocking! {
    /// 该模块中的类型可在测试中替换成 mock 实现。
    mod sys {
        // TODO: 避免这里的重命名，让阻塞运行入口更直观。
        pub(crate) use crate::blocking::spawn_blocking as run;
        pub(crate) use crate::blocking::JoinHandle as Blocking;
    }
}

cfg_io_uring! {
    pub(crate) mod uring;
}
