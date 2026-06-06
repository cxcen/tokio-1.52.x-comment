//! 把 `AsyncRead`/`AsyncWrite` 适配为 Stream/Sink 的工具。
//!
//! 裸 I/O 对象以字节序列为单位工作，而上层代码通常希望把这些字节归整为有意义的块——
//! 即「帧」(frames)。
//!
//! 本模块提供一组适配器，将字节流 [`AsyncRead`]、[`AsyncWrite`] 转换为实现了
//! [`Sink`] 与 [`Stream`] 的分帧流。这类分帧流也被称为「传输」(transports)。
//!
//! # 使用 `LinesCodec` 编码的示例
//!
//! 下例演示如何用 [`LinesCodec`] 这样的编解码器来写出分帧数据，借助 [`FramedWrite`]
//! 完成：送入 [`FramedWrite`] 的数据会先按指定编解码器分帧，再写入某个 [`AsyncWrite`]
//! 实现。
//!
//! ```
//! use futures::sink::SinkExt;
//! use tokio_util::codec::LinesCodec;
//! use tokio_util::codec::FramedWrite;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let buffer = Vec::new();
//! let messages = vec!["Hello", "World"];
//! let encoder = LinesCodec::new();
//!
//! // FramedWrite 是一个 sink，可以异步地把值发送进去。
//! let mut writer = FramedWrite::new(buffer, encoder);
//!
//! // 要向 FramedWrite 发送值，需要把 `SinkExt` trait 引入作用域。
//! writer.send(messages[0]).await.unwrap();
//! writer.send(messages[1]).await.unwrap();
//!
//! let buffer = writer.get_ref();
//!
//! assert_eq!(buffer.as_slice(), "Hello\nWorld\n".as_bytes());
//! # }
//!```
//!
//! # 使用 `LinesCodec` 解码的示例
//! 下例演示如何用 [`LinesCodec`] 这样的编解码器读取一段分帧数据流，借助 [`FramedRead`]
//! 完成。[`FramedRead`] 会持续从 [`AsyncRead`] 实现中读取，直到按编解码器规则能解析出
//! 一个完整帧为止。
//!
//!```
//! use tokio_stream::StreamExt;
//! use tokio_util::codec::LinesCodec;
//! use tokio_util::codec::FramedRead;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let message = "Hello\nWorld".as_bytes();
//! let decoder = LinesCodec::new();
//!
//! // FramedRead 可用于读取按编解码器分帧的值流。FramedRead 会从其输入（这里是
//! // `buffer`）持续读取，直到能解析出一个完整帧。
//! let mut reader = FramedRead::new(message, decoder);
//!
//! // 要从 FramedRead 读取值，需要把 `StreamExt` trait 引入作用域。
//! let frame1 = reader.next().await.unwrap().unwrap();
//! let frame2 = reader.next().await.unwrap().unwrap();
//!
//! assert!(reader.next().await.is_none());
//! assert_eq!(frame1, "Hello");
//! assert_eq!(frame2, "World");
//! # }
//! ```
//!
//! # Decoder trait
//!
//! [`Decoder`] 与 [`FramedRead`] 或 [`Framed`] 配合，把 [`AsyncRead`] 转换为
//! [`Stream`]。解码器 trait 的职责是规定「字节序列如何变成帧序列」、并确定帧与帧之间的
//! 边界在哪里。而 `FramedRead` 的职责是反复地在「从 I/O 资源读取更多数据」与「询问
//! 解码器是否已收到足够数据以再解码出一帧」之间切换。
//!
//! `Decoder` trait 上的主方法是 [`decode`]。它以「迄今为止已读入的数据」为参数；被调用时，
//! 缓冲区会处于以下三种情形之一：
//!
//!  1. 缓冲区中不足一个完整帧。
//!  2. 缓冲区中恰好是一个完整帧。
//!  3. 缓冲区中多于一个完整帧。
//!
//! 第一种情形下，解码器应返回 `Ok(None)`。
//!
//! 第二种情形下，解码器应清空所提供的缓冲区，并返回 `Ok(Some(the_decoded_frame))`。
//!
//! 第三种情形下，解码器应使用诸如 [`split_to`] 或 [`advance`] 之类的方法修改缓冲区，
//! 使得该帧被移除、但该帧之后的数据仍保留在缓冲区中；同样返回
//! `Ok(Some(the_decoded_frame))`。
//!
//! 最后，若数据以某种方式无效，解码器可以返回错误。但**不应**仅仅因为「尚未收到完整帧」
//! 就返回错误。
//!
//! 有一条重要保证：从一次 `decode` 调用到下一次，所提供的缓冲区会包含与之前**完全相同**
//! 的数据，唯一的区别是——若期间又从 I/O 资源读到了更多数据，这些新数据会被**追加**到
//! 缓冲区末尾。这意味着，从 `FramedRead` 读取帧，本质上等价于下面这个循环：
//!
//! ```no_run
//! use tokio::io::AsyncReadExt;
//! # // This uses async_stream to create an example that compiles.
//! # fn foo() -> impl futures_core::Stream<Item = std::io::Result<bytes::BytesMut>> { async_stream::try_stream! {
//! # use tokio_util::codec::Decoder;
//! # let mut decoder = tokio_util::codec::BytesCodec::new();
//! # let io_resource = &mut &[0u8, 1, 2, 3][..];
//!
//! let mut buf = bytes::BytesMut::new();
//! loop {
//!     // read_buf 会把数据追加到 buf，而不会覆盖已有数据。
//!     let len = io_resource.read_buf(&mut buf).await?;
//!
//!     if len == 0 {
//!         while let Some(frame) = decoder.decode_eof(&mut buf)? {
//!             yield frame;
//!         }
//!         break;
//!     }
//!
//!     while let Some(frame) = decoder.decode(&mut buf)? {
//!         yield frame;
//!     }
//! }
//! # }}
//! ```
//! 上例中每当 `Stream` 产出一项时就使用 `yield`。
//!
//! ## 解码器示例
//!
//! 举例来说，考虑这样一个协议：用它发送字符串，每个帧由一个 4 字节整数（表示该帧的长度）
//! 打头，后跟相应字节数的字符串数据。若字符串数据不是合法 UTF-8 或过长，解码器以错误失败。
//!
//! 这样的解码器可以这样写：
//! ```
//! use tokio_util::codec::Decoder;
//! use bytes::{BytesMut, Buf};
//!
//! struct MyStringDecoder {}
//!
//! const MAX: usize = 8 * 1024 * 1024;
//!
//! impl Decoder for MyStringDecoder {
//!     type Item = String;
//!     type Error = std::io::Error;
//!
//!     fn decode(
//!         &mut self,
//!         src: &mut BytesMut
//!     ) -> Result<Option<Self::Item>, Self::Error> {
//!         if src.len() < 4 {
//!             // 数据不足以读出长度标记。
//!             return Ok(None);
//!         }
//!
//!         // 读出长度标记。
//!         let mut length_bytes = [0u8; 4];
//!         length_bytes.copy_from_slice(&src[..4]);
//!         let length = u32::from_le_bytes(length_bytes) as usize;
//!
//!         // 校验长度不要过大，以避免「服务端因耗尽内存而拒绝服务」的攻击。
//!         if length > MAX {
//!             return Err(std::io::Error::new(
//!                 std::io::ErrorKind::InvalidData,
//!                 format!("Frame of length {} is too large.", length)
//!             ));
//!         }
//!
//!         if src.len() < 4 + length {
//!             // 完整字符串尚未到达。
//!             //
//!             // 这里为缓冲区预留更多空间。这并非严格必需，但对性能有益。
//!             src.reserve(4 + length - src.len());
//!
//!             // 告知 Framed：还需要更多字节才能组成下一帧。
//!             return Ok(None);
//!         }
//!
//!         // 用 advance 修改 src，使其不再包含本帧。
//!         let data = src[4..4 + length].to_vec();
//!         src.advance(4 + length);
//!
//!         // 把数据转成字符串；若非合法 UTF-8 则失败。
//!         match String::from_utf8(data) {
//!             Ok(string) => Ok(Some(string)),
//!             Err(utf8_error) => {
//!                 Err(std::io::Error::new(
//!                     std::io::ErrorKind::InvalidData,
//!                     utf8_error.utf8_error(),
//!                 ))
//!             },
//!         }
//!     }
//! }
//! ```
//!
//! # Encoder trait
//!
//! [`Encoder`] 与 [`FramedWrite`] 或 [`Framed`] 配合，把 [`AsyncWrite`] 转换为
//! [`Sink`]。编码器 trait 的职责是规定「帧如何变成字节序列」。而 `FramedWrite` 的职责是
//! 把得到的字节序列写入 I/O 资源。
//!
//! `Encoder` trait 上的主方法是 [`encode`]。它接收一个待写出的项，以及一个用于写入该项的
//! 缓冲区。该缓冲区中**可能已经包含数据**，此时编码器应把新帧**追加**到缓冲区，而不是
//! 覆盖已有数据。
//!
//! 有一条保证：从一次 `encode` 调用到下一次，所提供的缓冲区会包含与之前**完全相同**的
//! 数据，唯一的区别是——可能有一部分数据已经从缓冲区**头部**被移除（即已写出的部分）。
//! 向 `FramedWrite` 写入，本质上等价于下面这个循环：
//!
//! ```no_run
//! use tokio::io::AsyncWriteExt;
//! use bytes::Buf; // for advance
//! # use tokio_util::codec::Encoder;
//! # async fn next_frame() -> bytes::Bytes { bytes::Bytes::new() }
//! # async fn no_more_frames() { }
//! # #[tokio::main] async fn main() -> std::io::Result<()> {
//! # let mut io_resource = tokio::io::sink();
//! # let mut encoder = tokio_util::codec::BytesCodec::new();
//!
//! const MAX: usize = 8192;
//!
//! let mut buf = bytes::BytesMut::new();
//! loop {
//!     tokio::select! {
//!         num_written = io_resource.write(&buf), if !buf.is_empty() => {
//!             buf.advance(num_written?);
//!         },
//!         frame = next_frame(), if buf.len() < MAX => {
//!             encoder.encode(frame, &mut buf)?;
//!         },
//!         _ = no_more_frames() => {
//!             io_resource.write_all(&buf).await?;
//!             io_resource.shutdown().await?;
//!             return Ok(());
//!         },
//!     }
//! }
//! # }
//! ```
//! 这里的 `next_frame` 方法对应你写入 `FramedWrite` 的任意帧；`no_more_frames` 方法
//! 则对应用 [`SinkExt::close`] 关闭 `FramedWrite`。
//!
//! ## 编码器示例
//!
//! 举例来说，考虑这样一个协议：用它发送字符串，每个帧由一个 4 字节整数（表示该帧的长度）
//! 打头，后跟相应字节数的字符串数据。若字符串过长，编码器将失败。
//!
//! 这样的编码器可以这样写：
//! ```
//! use tokio_util::codec::Encoder;
//! use bytes::BytesMut;
//!
//! struct MyStringEncoder {}
//!
//! const MAX: usize = 8 * 1024 * 1024;
//!
//! impl Encoder<String> for MyStringEncoder {
//!     type Error = std::io::Error;
//!
//!     fn encode(&mut self, item: String, dst: &mut BytesMut) -> Result<(), Self::Error> {
//!         // 若字符串比对端能接受的更长，则不发送。
//!         if item.len() > MAX {
//!             return Err(std::io::Error::new(
//!                 std::io::ErrorKind::InvalidData,
//!                 format!("Frame of length {} is too large.", item.len())
//!             ));
//!         }
//!
//!         // 把长度转成字节数组。
//!         // 由于上面的长度校验，转换为 u32 不会溢出。
//!         let len_slice = u32::to_le_bytes(item.len() as u32);
//!
//!         // 在缓冲区中预留空间。
//!         dst.reserve(4 + item.len());
//!
//!         // 把长度和字符串写入缓冲区。
//!         dst.extend_from_slice(&len_slice);
//!         dst.extend_from_slice(item.as_bytes());
//!         Ok(())
//!     }
//! }
//! ```
//!
//! [`AsyncRead`]: tokio::io::AsyncRead
//! [`AsyncWrite`]: tokio::io::AsyncWrite
//! [`Stream`]: futures_core::Stream
//! [`Sink`]: futures_sink::Sink
//! [`SinkExt`]: https://docs.rs/futures/0.3/futures/sink/trait.SinkExt.html
//! [`SinkExt::close`]: https://docs.rs/futures/0.3/futures/sink/trait.SinkExt.html#method.close
//! [`FramedRead`]: struct@crate::codec::FramedRead
//! [`FramedWrite`]: struct@crate::codec::FramedWrite
//! [`Framed`]: struct@crate::codec::Framed
//! [`Decoder`]: trait@crate::codec::Decoder
//! [`decode`]: fn@crate::codec::Decoder::decode
//! [`encode`]: fn@crate::codec::Encoder::encode
//! [`split_to`]: fn@bytes::BytesMut::split_to
//! [`advance`]: fn@bytes::Buf::advance

mod bytes_codec;
pub use self::bytes_codec::BytesCodec;

mod decoder;
pub use self::decoder::Decoder;

mod encoder;
pub use self::encoder::Encoder;

mod framed_impl;
#[allow(unused_imports)]
pub(crate) use self::framed_impl::{FramedImpl, RWFrames, ReadFrame, WriteFrame};

mod framed;
pub use self::framed::{Framed, FramedParts};

mod framed_read;
pub use self::framed_read::FramedRead;

mod framed_write;
pub use self::framed_write::FramedWrite;

pub mod length_delimited;
pub use self::length_delimited::{LengthDelimitedCodec, LengthDelimitedCodecError};

mod lines_codec;
pub use self::lines_codec::{LinesCodec, LinesCodecError};

mod any_delimiter_codec;
pub use self::any_delimiter_codec::{AnyDelimiterCodec, AnyDelimiterCodecError};
