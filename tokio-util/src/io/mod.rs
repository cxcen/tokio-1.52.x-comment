//! I/O 相关任务的辅助工具集合。
//!
//! 本模块提供一组「适配器」，在 Tokio 的异步 I/O 抽象（[`AsyncRead`] /
//! `AsyncWrite`）与其他常见的字节抽象之间相互转换，主要分为几类：
//!
//! - **Stream 与 AsyncRead 的互转**：[`ReaderStream`] 把一个 [`AsyncRead`]
//!   拆成一连串字节块的 `Stream<Item = Result<Bytes, _>>`；[`StreamReader`]
//!   则做相反方向的转换，把字节块 `Stream` 重新拼回 [`AsyncRead`]。这两个
//!   类型常与 hyper、reqwest 搭配使用，因为它们能在 hyper 的 [`Body`]
//!   和 [`AsyncRead`] 之间架桥。
//! - **Sink 与 AsyncWrite 的互转**：[`SinkWriter`] 把一个接收字节切片的
//!   [`Sink`] 包装成 [`AsyncWrite`]；[`CopyToBytes`] 则把 `Sink<Bytes>`
//!   适配成 `Sink<&[u8]>`，方便与前者配合。
//! - **观测适配器**：[`InspectReader`] / [`InspectWriter`] 在读写数据流经
//!   适配器时调用用户回调，常用于边读边算哈希等场景。
//! - **同步桥接**：[`SyncIoBridge`] 把异步 I/O 的世界转换到同步 I/O；当你
//!   需要在 [`tokio::task::spawn_blocking`] 中调用只接受同步 [`std::io::Read`] /
//!   [`std::io::Write`] 的库时，这个类型尤为有用。它内部持有运行时句柄，
//!   靠 `block_on` 在阻塞线程上驱动底层的异步操作。
//!
//! [`Body`]: https://docs.rs/hyper/0.13/hyper/struct.Body.html
//! [`AsyncRead`]: tokio::io::AsyncRead
//! [`Sink`]: futures_sink::Sink

mod copy_to_bytes;
mod inspect;
mod read_buf;
mod reader_stream;
pub mod simplex;
mod sink_writer;
mod stream_reader;
mod write_all_vectored;

cfg_io_util! {
    mod read_arc;
    pub use self::read_arc::read_exact_arc;

    mod sync_bridge;
    pub use self::sync_bridge::SyncIoBridge;
}

pub use self::copy_to_bytes::CopyToBytes;
pub use self::inspect::{InspectReader, InspectWriter};
pub use self::read_buf::read_buf;
pub use self::reader_stream::ReaderStream;
pub use self::sink_writer::SinkWriter;
pub use self::stream_reader::StreamReader;
pub use self::write_all_vectored::{write_all_vectored, WriteAllVectored};
pub use crate::util::{poll_read_buf, poll_write_buf};
