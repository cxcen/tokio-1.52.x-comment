//! `tokio::io` 与 `futures-io` 两套 `AsyncRead` / `AsyncWrite` trait 之间的兼容层。
//!
//! Rust 异步生态里存在两套互不相同的 I/O trait：`tokio::io` 的一套和 `futures-io` 的一套。
//! 它们形状相似但**互不兼容**——尤其是读取接口的差异（见下文 `Compat::poll_read` 的说明）。
//! 本模块用 [`Compat`] 把一套 trait 的实现者「翻译」成另一套 trait 的实现者，双向皆可。
//!
//! ## 用 `compat()` 在 Tokio 与 Futures 的 I/O 之间架桥
//!
//! [`compat()`] 函数提供了一个兼容层：让实现了 [`tokio::io::AsyncRead`] 或
//! [`tokio::io::AsyncWrite`] 的类型可以当作对应的 [`futures::io::AsyncRead`] /
//! [`futures::io::AsyncWrite`] 使用——反之亦然。
//!
//! 当你使用的库期望某一套生态（通常是 `futures`）的 I/O 类型，而你手头持有的是另一套
//! （通常是 `tokio`）的类型时，这一层尤其有用。
//!
//! ## 兼容关系一览
//!
//! 包裹后 `Compat<T>` 实现的 trait 取决于内部类型 `T` 实现了哪一套：
//!
//! | 内部类型 `T` 实现……         | `Compat<T>` 则实现……        |
//! |-----------------------------|-----------------------------|
//! | [`tokio::io::AsyncRead`]    | [`futures::io::AsyncRead`]  |
//! | [`futures::io::AsyncRead`]  | [`tokio::io::AsyncRead`]    |
//! | [`tokio::io::AsyncWrite`]   | [`futures::io::AsyncWrite`] |
//! | [`futures::io::AsyncWrite`] | [`tokio::io::AsyncWrite`]   |
//!
//! ## Feature Flag
//!
//! 该功能需启用 `compat` feature：
//!
//! ```toml
//! tokio-util = { version = "...", features = ["compat"] }
//! ```
//!
//! ## 示例 1：Tokio -> Futures（`AsyncRead`）
//!
//! 本例通过 [`tokio::net::TcpStream`] 发送数据，再用 `futures` crate 的
//! [`futures::io::AsyncReadExt::read`] 读取它——读取前先用 [`compat()`] 适配流。
//!
//! ```no_run
//! # #[cfg(not(target_family = "wasm"))]
//! # {
//! use tokio::net::{TcpListener, TcpStream};
//! use tokio::io::AsyncWriteExt;
//! use tokio_util::compat::TokioAsyncReadCompatExt;
//! use futures::io::AsyncReadExt;
//!
//! #[tokio::main]
//! async fn main() -> std::io::Result<()> {
//!     let listener = TcpListener::bind("127.0.0.1:8081").await?;
//!
//!     tokio::spawn(async {
//!         let mut client = TcpStream::connect("127.0.0.1:8081").await.unwrap();
//!         client.write_all(b"Hello World").await.unwrap();
//!     });
//!
//!     let (stream, _) = listener.accept().await?;
//!
//!     // 适配 `tokio::TcpStream`，使其可配合 `futures::io::AsyncReadExt` 使用
//!     let mut compat_stream = stream.compat();
//!     let mut buffer = [0; 20];
//!     let n = compat_stream.read(&mut buffer).await?;
//!     println!("Received: {}", String::from_utf8_lossy(&buffer[..n]));
//!
//!     Ok(())
//! }
//! # }
//! ```
//!
//! ## 示例 2：Futures -> Tokio（`AsyncRead`）
//!
//! 反方向同样可行：可以拿一个 [`futures::io::AsyncRead`]（例如一个 cursor），把它适配成
//! 能配合 [`tokio::io::AsyncReadExt::read_to_end`] 使用。
//!
//! ```
//! # #[cfg(not(target_family = "wasm"))]
//! # {
//! use futures::io::Cursor;
//! use tokio_util::compat::FuturesAsyncReadCompatExt;
//! use tokio::io::AsyncReadExt;
//!
//! fn main() {
//!     let future = async {
//!         let reader = Cursor::new(b"Hello from futures");
//!         let mut compat_reader = reader.compat();
//!         let mut buf = Vec::new();
//!         compat_reader.read_to_end(&mut buf).await.unwrap();
//!         assert_eq!(&buf, b"Hello from futures");
//!     };
//!
//!     // 在 Tokio 运行时内执行该 future
//!     tokio::runtime::Runtime::new().unwrap().block_on(future);
//! }
//! # }
//! ```
//!
//! ## 常见用例
//!
//! - 把 `tokio` 的套接字喂给 `async-tungstenite`、`async-compression` 或其他基于 `futures-rs`
//!   的库。
//! - 在混用两套生态的库之间打通 I/O 接口。
//! - 避免在异步环境里重写或重复实现 I/O 代码。
//!
//! ## 另见
//!
//! - [`Compat`] 类型
//! - [`TokioAsyncReadCompatExt`]
//! - [`FuturesAsyncReadCompatExt`]
//! - [`tokio::io`]
//! - [`futures::io`]
//!
//! [`futures::io`]: https://docs.rs/futures/latest/futures/io/
//! [`futures::io::AsyncRead`]: https://docs.rs/futures/latest/futures/io/trait.AsyncRead.html
//! [`futures::io::AsyncWrite`]: https://docs.rs/futures/latest/futures/io/trait.AsyncWrite.html
//! [`futures::io::AsyncReadExt::read`]: https://docs.rs/futures/latest/futures/io/trait.AsyncReadExt.html#method.read
//! [`compat()`]: TokioAsyncReadCompatExt::compat

use pin_project_lite::pin_project;
use std::io;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

pin_project! {
    /// 兼容层包装器：在 `tokio::io` 与 `futures-io` 两套 `AsyncRead`/`AsyncWrite` trait
    /// 之间互相转换。
    ///
    /// 内部除了被包裹的 `inner`，还保存一个 `seek_pos`，用于跨两套 `AsyncSeek` 接口语义
    /// 差异时缓存「待执行的 seek 目标」（详见两个 `AsyncSeek` 实现的说明）。
    #[derive(Copy, Clone, Debug)]
    pub struct Compat<T> {
        #[pin]
        inner: T,
        seek_pos: Option<io::SeekFrom>,
    }
}

/// 扩展 trait：把实现了 `futures_io::AsyncRead` 的类型转换为实现 `tokio::io::AsyncRead`。
pub trait FuturesAsyncReadCompatExt: futures_io::AsyncRead {
    /// 用兼容层包裹 `self`，得到一个实现 `tokio::io::AsyncRead` 的类型。
    fn compat(self) -> Compat<Self>
    where
        Self: Sized,
    {
        Compat::new(self)
    }
}

impl<T: futures_io::AsyncRead> FuturesAsyncReadCompatExt for T {}

/// 扩展 trait：把实现了 `futures_io::AsyncWrite` 的类型转换为实现 `tokio::io::AsyncWrite`。
pub trait FuturesAsyncWriteCompatExt: futures_io::AsyncWrite {
    /// 用兼容层包裹 `self`，得到一个实现 `tokio::io::AsyncWrite` 的类型。
    fn compat_write(self) -> Compat<Self>
    where
        Self: Sized,
    {
        Compat::new(self)
    }
}

impl<T: futures_io::AsyncWrite> FuturesAsyncWriteCompatExt for T {}

/// 扩展 trait：把实现了 `tokio::io::AsyncRead` 的类型转换为实现 `futures_io::AsyncRead`。
pub trait TokioAsyncReadCompatExt: tokio::io::AsyncRead {
    /// 用兼容层包裹 `self`，得到一个实现 `futures_io::AsyncRead` 的类型。
    fn compat(self) -> Compat<Self>
    where
        Self: Sized,
    {
        Compat::new(self)
    }
}

impl<T: tokio::io::AsyncRead> TokioAsyncReadCompatExt for T {}

/// 扩展 trait：把实现了 `tokio::io::AsyncWrite` 的类型转换为实现 `futures_io::AsyncWrite`。
pub trait TokioAsyncWriteCompatExt: tokio::io::AsyncWrite {
    /// 用兼容层包裹 `self`，得到一个实现 `futures_io::AsyncWrite` 的类型。
    fn compat_write(self) -> Compat<Self>
    where
        Self: Sized,
    {
        Compat::new(self)
    }
}

impl<T: tokio::io::AsyncWrite> TokioAsyncWriteCompatExt for T {}

// === impl Compat ===

impl<T> Compat<T> {
    fn new(inner: T) -> Self {
        Self {
            inner,
            seek_pos: None,
        }
    }

    /// 获取被包裹的 `Future`、`Stream`、`AsyncRead` 或 `AsyncWrite` 对象的引用。
    pub fn get_ref(&self) -> &T {
        &self.inner
    }

    /// 获取被包裹的 `Future`、`Stream`、`AsyncRead` 或 `AsyncWrite` 对象的可变引用。
    pub fn get_mut(&mut self) -> &mut T {
        &mut self.inner
    }

    /// 取回被包裹的内部对象。
    pub fn into_inner(self) -> T {
        self.inner
    }
}

impl<T> tokio::io::AsyncRead for Compat<T>
where
    T: futures_io::AsyncRead,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        // 两套读接口的关键差异：`tokio::io::AsyncRead` 用 `ReadBuf` 跟踪「已初始化」与
        // 「已填充」区间，允许把未初始化内存交给读取方；而 `futures_io::AsyncRead` 只接受
        // 一个普通 `&mut [u8]`。我们无法假设内部的 futures reader 不会去**读取**（窥探）
        // 这块缓冲，因此必须先把未填充区间初始化为零，再以初始化后的切片交给它，避免暴露
        // 未初始化内存（UB）。
        let slice = buf.initialize_unfilled();
        let n = ready!(futures_io::AsyncRead::poll_read(
            self.project().inner,
            cx,
            slice
        ))?;
        buf.advance(n);
        Poll::Ready(Ok(()))
    }
}

impl<T> futures_io::AsyncRead for Compat<T>
where
    T: tokio::io::AsyncRead,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        slice: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        // 反方向：把 futures 提供的 `&mut [u8]` 包成 tokio 的 `ReadBuf`。由于这块切片本就
        // 已初始化，`ReadBuf::new` 把它整体视为已初始化区间，没有未初始化内存问题。读完后
        // 返回新填充的字节数。
        let mut buf = tokio::io::ReadBuf::new(slice);
        ready!(tokio::io::AsyncRead::poll_read(
            self.project().inner,
            cx,
            &mut buf
        ))?;
        Poll::Ready(Ok(buf.filled().len()))
    }
}

impl<T> tokio::io::AsyncBufRead for Compat<T>
where
    T: futures_io::AsyncBufRead,
{
    fn poll_fill_buf<'a>(
        self: Pin<&'a mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<&'a [u8]>> {
        futures_io::AsyncBufRead::poll_fill_buf(self.project().inner, cx)
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        futures_io::AsyncBufRead::consume(self.project().inner, amt)
    }
}

impl<T> futures_io::AsyncBufRead for Compat<T>
where
    T: tokio::io::AsyncBufRead,
{
    fn poll_fill_buf<'a>(
        self: Pin<&'a mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<&'a [u8]>> {
        tokio::io::AsyncBufRead::poll_fill_buf(self.project().inner, cx)
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        tokio::io::AsyncBufRead::consume(self.project().inner, amt)
    }
}

impl<T> tokio::io::AsyncWrite for Compat<T>
where
    T: futures_io::AsyncWrite,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        futures_io::AsyncWrite::poll_write(self.project().inner, cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures_io::AsyncWrite::poll_flush(self.project().inner, cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // 语义映射：tokio 的 `poll_shutdown`（关闭写半边）对应 futures 的 `poll_close`。
        futures_io::AsyncWrite::poll_close(self.project().inner, cx)
    }
}

impl<T> futures_io::AsyncWrite for Compat<T>
where
    T: tokio::io::AsyncWrite,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        tokio::io::AsyncWrite::poll_write(self.project().inner, cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        tokio::io::AsyncWrite::poll_flush(self.project().inner, cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // 语义映射：futures 的 `poll_close` 对应 tokio 的 `poll_shutdown`。
        tokio::io::AsyncWrite::poll_shutdown(self.project().inner, cx)
    }
}

// === AsyncSeek 适配 ===
//
// 两套 seek 接口的模型不同：
// * `futures_io::AsyncSeek` 只有一个 `poll_seek(pos)`，把「发起 seek」与「等待完成」
//   合并在一次轮询里，且每次调用都带上目标位置。
// * `tokio::io::AsyncSeek` 拆成两步：先 `start_seek(pos)` 发起（同步、不阻塞），再
//   `poll_complete` 反复轮询直到完成并返回最终偏移。
//
// 因此互相适配时需要用 `seek_pos` 这个字段缓存「待处理/进行中的目标位置」，在两种模型间
// 做状态转换。

// 用 tokio 的两步式 `AsyncSeek` 去实现 futures 的单步式 `poll_seek`。
impl<T: tokio::io::AsyncSeek> futures_io::AsyncSeek for Compat<T> {
    fn poll_seek(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        pos: io::SeekFrom,
    ) -> Poll<io::Result<u64>> {
        // `seek_pos` 记录「当前正在进行的 seek 目标」。仅当请求的 `pos` 与之不同时，才认为
        // 这是一次新的 seek：
        if self.seek_pos != Some(pos) {
            // 先把上一次尚未完成的 seek 跑完，避免在前一次 seek 进行中又叠加新的 seek。
            ready!(self.as_mut().project().inner.poll_complete(cx))?;
            self.as_mut().project().inner.start_seek(pos)?;
            *self.as_mut().project().seek_pos = Some(pos);
        }
        // 轮询直到本次 seek 完成；完成后清空缓存的目标位置，使后续相同 `pos` 也会被当作
        // 一次全新的 seek 重新发起。
        let res = ready!(self.as_mut().project().inner.poll_complete(cx));
        *self.as_mut().project().seek_pos = None;
        Poll::Ready(res)
    }
}

// 用 futures 的单步式 `poll_seek` 去实现 tokio 的两步式 `AsyncSeek`。
impl<T: futures_io::AsyncSeek> tokio::io::AsyncSeek for Compat<T> {
    fn start_seek(mut self: Pin<&mut Self>, pos: io::SeekFrom) -> io::Result<()> {
        // futures 接口没有「发起」这一独立步骤，所以这里只把目标位置暂存起来，真正的 seek
        // 推迟到 `poll_complete` 里调用 `poll_seek` 时才执行。
        *self.as_mut().project().seek_pos = Some(pos);
        Ok(())
    }

    fn poll_complete(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        let pos = match self.seek_pos {
            None => {
                // tokio 1.x 的 `AsyncSeek` 约定可以在 `start_seek` 之前调用 `poll_complete`。
                // 没有待处理的 seek 时（`start_seek` 还未被调用），我们无需保证返回值正确，
                // 直接返回 0。
                return Poll::Ready(Ok(0));
            }
            Some(pos) => pos,
        };
        // 把暂存的目标位置交给 futures 的单步 `poll_seek` 真正执行；完成后清空缓存。
        let res = ready!(self.as_mut().project().inner.poll_seek(cx, pos));
        *self.as_mut().project().seek_pos = None;
        Poll::Ready(res)
    }
}

// 透传底层文件描述符（Unix）：仅当内部类型本身暴露 `AsRawFd` 时才实现，方便把适配后的
// 类型继续用于需要原始 fd 的系统调用。
#[cfg(unix)]
impl<T: std::os::unix::io::AsRawFd> std::os::unix::io::AsRawFd for Compat<T> {
    fn as_raw_fd(&self) -> std::os::unix::io::RawFd {
        self.inner.as_raw_fd()
    }
}

// 透传底层句柄（Windows）：与上面的 Unix 版本对应。
#[cfg(windows)]
impl<T: std::os::windows::io::AsRawHandle> std::os::windows::io::AsRawHandle for Compat<T> {
    fn as_raw_handle(&self) -> std::os::windows::io::RawHandle {
        self.inner.as_raw_handle()
    }
}
