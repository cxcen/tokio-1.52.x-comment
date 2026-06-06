use crate::codec::decoder::Decoder;
use crate::codec::encoder::Encoder;
use crate::codec::framed_impl::{FramedImpl, RWFrames, ReadFrame, WriteFrame};

use futures_core::Stream;
use tokio::io::{AsyncRead, AsyncWrite};

use bytes::BytesMut;
use futures_sink::Sink;
use pin_project_lite::pin_project;
use std::fmt;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

pin_project! {
    /// 在底层 I/O 对象之上，使用 `Encoder` 与 `Decoder` 编解码帧，提供统一的
    /// [`Stream`] + [`Sink`] 接口。
    ///
    /// 可以通过 [`Decoder::framed`] 适配器、或下方的 `new` 函数来创建 `Framed`。
    /// 它内部持有读、写两套缓冲与状态（见 `RWFrames`），因此同一个对象既能当作帧的
    /// 来源（Stream），又能当作帧的去处（Sink）。
    ///
    /// # 取消安全性（Cancellation safety）
    ///
    /// * [`futures_util::sink::SinkExt::send`]：若把 `send` 作为 `tokio::select!`
    /// 的一个分支、而其它分支先完成，则可以保证消息**没有被发送**，但该消息本身会丢失
    /// （已被 `start_send` 取走却未及刷出）。
    /// * [`tokio_stream::StreamExt::next`]：取消安全。返回的 future 只持有对底层流的
    /// 引用，因此丢弃它绝不会丢失任何值。
    ///
    /// [`Stream`]: futures_core::Stream
    /// [`Sink`]: futures_sink::Sink
    /// [`AsyncRead`]: tokio::io::AsyncRead
    /// [`Decoder::framed`]: crate::codec::Decoder::framed()
    /// [`futures_util::sink::SinkExt::send`]: futures_util::sink::SinkExt::send
    /// [`tokio_stream::StreamExt::next`]: https://docs.rs/tokio-stream/latest/tokio_stream/trait.StreamExt.html#method.next
    pub struct Framed<T, U> {
        #[pin]
        inner: FramedImpl<T, U, RWFrames>
    }
}

impl<T, U> Framed<T, U> {
    /// 在底层 I/O 对象之上叠加分帧，使用 [`Decoder`] / [`Encoder`] 编解码原始数据，
    /// 返回同时实现 [`Stream`] 与 [`Sink`] 的对象。
    ///
    /// 裸 I/O 以字节序列工作，而上层通常希望以「帧」为单位处理。本方法借助编解码 trait
    /// 完成消息帧的编解码；入站帧类型与出站帧类型可以互不相同。
    ///
    /// 返回**单个**同时是 [`Stream`] 和 [`Sink`] 的对象；把读写合并到一个对象上，在叠加
    /// gzip、TLS 这类「既读又写底层」的层时往往很方便。如需分开操作，可对返回值调用
    /// [`split`] 拆成独立的两部分。
    ///
    /// 注意：对某些字节源，即便流已返回 `None`（EOF），之后仍可能通过继续读取而恢复；
    /// 但在没有新数据可读时，重复尝试只会持续返回 `None`，不会再产生（收尾）帧。
    ///
    /// 读写缓冲区使用默认初始容量（8 KiB）。
    ///
    /// [`Stream`]: futures_core::Stream
    /// [`Sink`]: futures_sink::Sink
    /// [`Decode`]: crate::codec::Decoder
    /// [`Encoder`]: crate::codec::Encoder
    /// [`split`]: https://docs.rs/futures/0.3/futures/stream/trait.StreamExt.html#method.split
    pub fn new(inner: T, codec: U) -> Framed<T, U> {
        Framed {
            inner: FramedImpl {
                inner,
                codec,
                state: Default::default(),
            },
        }
    }

    /// 同 [`new`]，但额外指定读缓冲区的初始容量（写缓冲区与背压阈值也按 `capacity`
    /// 设置）。当帧大小已知时，预设合适的容量可减少早期重分配。
    ///
    /// 返回**单个**同时是 [`Stream`] 和 [`Sink`] 的对象，适合在其上叠加 gzip/TLS 等。
    /// 如需分开操作，可对返回值调用 [`split`]。
    ///
    /// [`new`]: crate::codec::Framed::new
    /// [`Stream`]: futures_core::Stream
    /// [`Sink`]: futures_sink::Sink
    /// [`Decode`]: crate::codec::Decoder
    /// [`Encoder`]: crate::codec::Encoder
    /// [`split`]: https://docs.rs/futures/0.3/futures/stream/trait.StreamExt.html#method.split
    pub fn with_capacity(inner: T, codec: U, capacity: usize) -> Framed<T, U> {
        Framed {
            inner: FramedImpl {
                inner,
                codec,
                state: RWFrames {
                    read: ReadFrame {
                        eof: false,
                        is_readable: false,
                        buffer: BytesMut::with_capacity(capacity),
                        has_errored: false,
                    },
                    write: WriteFrame {
                        buffer: BytesMut::with_capacity(capacity),
                        backpressure_boundary: capacity,
                    },
                },
            },
        }
    }

    /// 从一组 [`FramedParts`] 重建 `Framed`，提供 [`Stream`] + [`Sink`] 接口。
    ///
    /// 这是 [`into_parts`] 的逆操作：`FramedParts` 携带底层传输、编解码器，以及已有的
    /// 读、写缓冲区。借此可以在保留缓冲内容的前提下，用一个不同的 codec 重新组装 `Framed`
    /// （例如协议升级、切换编解码方式）。
    ///
    /// 如需分开操作流与汇，可对返回值调用 [`split`]。
    ///
    /// [`Stream`]: futures_core::Stream
    /// [`Sink`]: futures_sink::Sink
    /// [`Decoder`]: crate::codec::Decoder
    /// [`Encoder`]: crate::codec::Encoder
    /// [`into_parts`]: crate::codec::Framed::into_parts()
    /// [`split`]: https://docs.rs/futures/0.3/futures/stream/trait.StreamExt.html#method.split
    pub fn from_parts(parts: FramedParts<T, U>) -> Framed<T, U> {
        Framed {
            inner: FramedImpl {
                inner: parts.io,
                codec: parts.codec,
                state: RWFrames {
                    read: parts.read_buf.into(),
                    write: parts.write_buf.into(),
                },
            },
        }
    }

    /// 返回 `Framed` 所包裹的底层 I/O 流的共享引用。
    ///
    /// 注意：应小心不要直接摆弄底层数据流，否则可能破坏正在处理的帧序列。
    pub fn get_ref(&self) -> &T {
        &self.inner.inner
    }

    /// 返回 `Framed` 所包裹的底层 I/O 流的可变引用。
    ///
    /// 注意：应小心不要直接摆弄底层数据流，否则可能破坏正在处理的帧序列。
    pub fn get_mut(&mut self) -> &mut T {
        &mut self.inner.inner
    }

    /// 返回 `Framed` 所包裹的底层 I/O 流的 pinned 可变引用。
    ///
    /// 注意：应小心不要直接摆弄底层数据流，否则可能破坏正在处理的帧序列。
    pub fn get_pin_mut(self: Pin<&mut Self>) -> Pin<&mut T> {
        self.project().inner.project().inner
    }

    /// 返回 `Framed` 所包裹的底层编解码器的共享引用。
    ///
    /// 注意：应小心不要直接摆弄底层编解码器，否则可能破坏正在处理的帧序列。
    pub fn codec(&self) -> &U {
        &self.inner.codec
    }

    /// 返回 `Framed` 所包裹的底层编解码器的可变引用。
    ///
    /// 注意：应小心不要直接摆弄底层编解码器，否则可能破坏正在处理的帧序列。
    pub fn codec_mut(&mut self) -> &mut U {
        &mut self.inner.codec
    }

    /// 把编解码器从类型 `U` 映射为 `C`，并保留 `Framed` 当前的读、写缓冲区。
    ///
    /// 常用于在不丢弃已缓冲数据的情况下切换编解码器实现。注意：应小心不要直接摆弄
    /// 底层编解码器，否则可能破坏正在处理的帧序列。
    pub fn map_codec<C, F>(self, map: F) -> Framed<T, C>
    where
        F: FnOnce(U) -> C,
    {
        // 一旦 rust-lang/rust#86555 进入 stable，这里有望进一步简化。
        let parts = self.into_parts();
        Framed::from_parts(FramedParts {
            io: parts.io,
            codec: map(parts.codec),
            read_buf: parts.read_buf,
            write_buf: parts.write_buf,
            _priv: (),
        })
    }

    /// 返回 `Framed` 所包裹的底层编解码器的 pinned 可变引用。
    ///
    /// 注意：应小心不要直接摆弄底层编解码器，否则可能破坏正在处理的帧序列。
    pub fn codec_pin_mut(self: Pin<&mut Self>) -> &mut U {
        self.project().inner.project().codec
    }

    /// 返回读缓冲区的共享引用。
    pub fn read_buffer(&self) -> &BytesMut {
        &self.inner.state.read.buffer
    }

    /// 返回读缓冲区的可变引用。
    pub fn read_buffer_mut(&mut self) -> &mut BytesMut {
        &mut self.inner.state.read.buffer
    }

    /// 返回写缓冲区的共享引用。
    pub fn write_buffer(&self) -> &BytesMut {
        &self.inner.state.write.buffer
    }

    /// 返回写缓冲区的可变引用。
    pub fn write_buffer_mut(&mut self) -> &mut BytesMut {
        &mut self.inner.state.write.buffer
    }

    /// 返回当前的背压阈值（写缓冲区达到该长度即触发刷出）。
    pub fn backpressure_boundary(&self) -> usize {
        self.inner.state.write.backpressure_boundary
    }

    /// 更新背压阈值。
    pub fn set_backpressure_boundary(&mut self, boundary: usize) {
        self.inner.state.write.backpressure_boundary = boundary;
    }

    /// 消费 `Framed`，归还其底层 I/O 流。
    ///
    /// 注意：底层数据流中可能残留尚未处理的字节（它们会随 `Framed` 一并丢弃）；
    /// 应小心不要直接摆弄底层数据流，否则可能破坏正在处理的帧序列。
    pub fn into_inner(self) -> T {
        self.inner.inner
    }

    /// 消费 `Framed`，归还其底层 I/O 流、含未处理数据的缓冲区，以及编解码器。
    ///
    /// 返回的 [`FramedParts`] 可用于（配合不同 codec）通过 [`from_parts`] 重建 `Framed`。
    /// 注意：应小心不要直接摆弄底层数据流，否则可能破坏正在处理的帧序列。
    ///
    /// [`from_parts`]: crate::codec::Framed::from_parts()
    pub fn into_parts(self) -> FramedParts<T, U> {
        FramedParts {
            io: self.inner.inner,
            codec: self.inner.codec,
            read_buf: self.inner.state.read.buffer,
            write_buf: self.inner.state.write.buffer,
            _priv: (),
        }
    }
}

// 此 impl 仅把调用转发给底层的 FramedImpl
impl<T, U> Stream for Framed<T, U>
where
    T: AsyncRead,
    U: Decoder,
{
    type Item = Result<U::Item, U::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().inner.poll_next(cx)
    }
}

// 此 impl 仅把调用转发给底层的 FramedImpl
impl<T, I, U> Sink<I> for Framed<T, U>
where
    T: AsyncWrite,
    U: Encoder<I>,
    U::Error: From<io::Error>,
{
    type Error = U::Error;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.project().inner.poll_ready(cx)
    }

    fn start_send(self: Pin<&mut Self>, item: I) -> Result<(), Self::Error> {
        self.project().inner.start_send(item)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.project().inner.poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.project().inner.poll_close(cx)
    }
}

impl<T, U> fmt::Debug for Framed<T, U>
where
    T: fmt::Debug,
    U: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Framed")
            .field("io", self.get_ref())
            .field("codec", self.codec())
            .finish()
    }
}

/// `FramedParts` 是从一个 `Framed` 传输中导出的全部数据的载体。
/// 它包含底层传输以及当前的所有缓冲区，可用于（配合不同 codec）构造一个新的 [`Framed`]。
///
/// [`Framed`]: crate::codec::Framed
#[derive(Debug)]
#[allow(clippy::manual_non_exhaustive)]
pub struct FramedParts<T, U> {
    /// 用于读入字节、写出字节的底层传输。
    pub io: T,

    /// 编解码器。
    pub codec: U,

    /// 已读入但尚未处理的数据缓冲区。
    pub read_buf: BytesMut,

    /// 已编码但尚未写出的数据缓冲区。
    pub write_buf: BytesMut,

    /// 这个私有字段使我们日后能以向后兼容的方式新增字段。
    pub(crate) _priv: (),
}

impl<T, U> FramedParts<T, U> {
    /// 创建一个新的、默认的 `FramedParts`（读写缓冲区均为空）。
    pub fn new<I>(io: T, codec: U) -> FramedParts<T, U>
    where
        U: Encoder<I>,
    {
        FramedParts {
            io,
            codec,
            read_buf: BytesMut::new(),
            write_buf: BytesMut::new(),
            _priv: (),
        }
    }
}
