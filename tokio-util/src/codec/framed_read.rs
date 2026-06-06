use crate::codec::framed_impl::{FramedImpl, ReadFrame};
use crate::codec::Decoder;

use futures_core::Stream;
use tokio::io::AsyncRead;

use bytes::BytesMut;
use futures_sink::Sink;
use pin_project_lite::pin_project;
use std::fmt;
use std::pin::Pin;
use std::task::{Context, Poll};

use super::FramedParts;

pin_project! {
    /// 由一个 [`AsyncRead`] 解码而来的、产出帧消息的 [`Stream`]。
    ///
    /// `FramedRead` 只关心读侧：它持有一个 `Decoder`，反复在「向底层读更多字节」与
    /// 「请解码器尝试拆出一帧」之间切换。关于配合各种编解码器使用的示例，参见 [`codec`]
    /// 模块的文档。
    ///
    /// # 取消安全性（Cancellation safety）
    /// * [`tokio_stream::StreamExt::next`]：取消安全。返回的 future 只持有对底层流的
    /// 引用，因此丢弃它绝不会丢失任何值。
    ///
    /// [`Stream`]: futures_core::Stream
    /// [`AsyncRead`]: tokio::io::AsyncRead
    /// [`codec`]: crate::codec
    /// [`tokio_stream::StreamExt::next`]: https://docs.rs/tokio-stream/latest/tokio_stream/trait.StreamExt.html#method.next
    pub struct FramedRead<T, D> {
        #[pin]
        inner: FramedImpl<T, D, ReadFrame>,
    }
}

// ===== impl FramedRead =====

impl<T, D> FramedRead<T, D> {
    /// 用给定的 `decoder` 创建一个 `FramedRead`（读缓冲区使用默认初始容量）。
    pub fn new(inner: T, decoder: D) -> FramedRead<T, D> {
        FramedRead {
            inner: FramedImpl {
                inner,
                codec: decoder,
                state: Default::default(),
            },
        }
    }

    /// 用给定的 `decoder` 创建一个 `FramedRead`，并指定读缓冲区的初始容量。
    pub fn with_capacity(inner: T, decoder: D, capacity: usize) -> FramedRead<T, D> {
        FramedRead {
            inner: FramedImpl {
                inner,
                codec: decoder,
                state: ReadFrame {
                    eof: false,
                    is_readable: false,
                    buffer: BytesMut::with_capacity(capacity),
                    has_errored: false,
                },
            },
        }
    }

    /// 返回 `FramedRead` 所包裹的底层 I/O 流的共享引用。
    ///
    /// 注意：应小心不要直接摆弄底层数据流，否则可能破坏正在处理的帧序列。
    pub fn get_ref(&self) -> &T {
        &self.inner.inner
    }

    /// 返回 `FramedRead` 所包裹的底层 I/O 流的可变引用。
    ///
    /// 注意：应小心不要直接摆弄底层数据流，否则可能破坏正在处理的帧序列。
    pub fn get_mut(&mut self) -> &mut T {
        &mut self.inner.inner
    }

    /// 返回 `FramedRead` 所包裹的底层 I/O 流的 pinned 可变引用。
    ///
    /// 注意：应小心不要直接摆弄底层数据流，否则可能破坏正在处理的帧序列。
    pub fn get_pin_mut(self: Pin<&mut Self>) -> Pin<&mut T> {
        self.project().inner.project().inner
    }

    /// 消费 `FramedRead`，归还其底层 I/O 流。
    ///
    /// 注意：读缓冲区中可能残留尚未处理的字节（会随之一并丢弃）；应小心不要直接摆弄
    /// 底层数据流，否则可能破坏正在处理的帧序列。
    pub fn into_inner(self) -> T {
        self.inner.inner
    }

    /// 返回底层解码器的共享引用。
    pub fn decoder(&self) -> &D {
        &self.inner.codec
    }

    /// 返回底层解码器的可变引用。
    pub fn decoder_mut(&mut self) -> &mut D {
        &mut self.inner.codec
    }

    /// 把解码器从类型 `D` 映射为 `C`，并保留 `FramedRead` 当前的读缓冲区。
    pub fn map_decoder<C, F>(self, map: F) -> FramedRead<T, C>
    where
        F: FnOnce(D) -> C,
    {
        // 一旦 rust-lang/rust#86555 进入 stable，这里有望进一步简化。
        let FramedImpl {
            inner,
            state,
            codec,
        } = self.inner;
        FramedRead {
            inner: FramedImpl {
                inner,
                state,
                codec: map(codec),
            },
        }
    }

    /// 返回底层解码器的 pinned 可变引用。
    pub fn decoder_pin_mut(self: Pin<&mut Self>) -> &mut D {
        self.project().inner.project().codec
    }

    /// 返回读缓冲区的共享引用。
    pub fn read_buffer(&self) -> &BytesMut {
        &self.inner.state.buffer
    }

    /// 返回读缓冲区的可变引用。
    pub fn read_buffer_mut(&mut self) -> &mut BytesMut {
        &mut self.inner.state.buffer
    }

    /// 消费 `FramedRead`，归还其底层 I/O 流、含未处理数据的读缓冲区，以及编解码器。
    /// （写缓冲区为空。）
    pub fn into_parts(self) -> FramedParts<T, D> {
        FramedParts {
            io: self.inner.inner,
            codec: self.inner.codec,
            read_buf: self.inner.state.buffer,
            write_buf: BytesMut::new(),
            _priv: (),
        }
    }
}

// 此 impl 仅把调用转发给底层的 FramedImpl
impl<T, D> Stream for FramedRead<T, D>
where
    T: AsyncRead,
    D: Decoder,
{
    type Item = Result<D::Item, D::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().inner.poll_next(cx)
    }
}

// 此 impl 仅把调用转发给底层的 `T: Sink`（即当 FramedRead 包裹的 I/O 本身也是 Sink 时，
// 透传写侧能力，便于把读写两端拼接使用）
impl<T, I, D> Sink<I> for FramedRead<T, D>
where
    T: Sink<I>,
{
    type Error = T::Error;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.project().inner.project().inner.poll_ready(cx)
    }

    fn start_send(self: Pin<&mut Self>, item: I) -> Result<(), Self::Error> {
        self.project().inner.project().inner.start_send(item)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.project().inner.project().inner.poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.project().inner.project().inner.poll_close(cx)
    }
}

impl<T, D> fmt::Debug for FramedRead<T, D>
where
    T: fmt::Debug,
    D: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FramedRead")
            .field("inner", &self.get_ref())
            .field("decoder", &self.decoder())
            .field("eof", &self.inner.state.eof)
            .field("is_readable", &self.inner.state.is_readable)
            .field("buffer", &self.read_buffer())
            .finish()
    }
}
