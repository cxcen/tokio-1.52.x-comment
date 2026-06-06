use crate::codec::encoder::Encoder;
use crate::codec::framed_impl::{FramedImpl, WriteFrame};

use futures_core::Stream;
use tokio::io::AsyncWrite;

use bytes::BytesMut;
use futures_sink::Sink;
use pin_project_lite::pin_project;
use std::fmt;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use super::FramedParts;

pin_project! {
    /// 把帧编码后写入 `AsyncWrite` 的 [`Sink`]。
    ///
    /// `FramedWrite` 只关心写侧：它持有一个 `Encoder`，`start_send` 先把帧编码进内部
    /// 写缓冲区，再由 `poll_flush` 把缓冲区中的字节写出到底层 I/O。关于配合各种编解码器
    /// 使用的示例，参见 [`codec`] 模块的文档。
    ///
    /// # 取消安全性（Cancellation safety）
    ///
    /// * [`futures_util::sink::SinkExt::send`]：若把 `send` 作为 `tokio::select!`
    /// 的一个分支、而其它分支先完成，则可以保证消息**没有被发送**，但该消息本身会丢失。
    ///
    /// [`Sink`]: futures_sink::Sink
    /// [`codec`]: crate::codec
    /// [`futures_util::sink::SinkExt::send`]: futures_util::sink::SinkExt::send
    pub struct FramedWrite<T, E> {
        #[pin]
        inner: FramedImpl<T, E, WriteFrame>,
    }
}

impl<T, E> FramedWrite<T, E> {
    /// 用给定的 `encoder` 创建一个 `FramedWrite`（写缓冲区使用默认初始容量）。
    pub fn new(inner: T, encoder: E) -> FramedWrite<T, E> {
        FramedWrite {
            inner: FramedImpl {
                inner,
                codec: encoder,
                state: WriteFrame::default(),
            },
        }
    }

    /// 用给定的 `encoder` 创建一个 `FramedWrite`，并指定写缓冲区的初始容量
    /// （背压阈值也设为 `capacity`）。
    pub fn with_capacity(inner: T, encoder: E, capacity: usize) -> FramedWrite<T, E> {
        FramedWrite {
            inner: FramedImpl {
                inner,
                codec: encoder,
                state: WriteFrame {
                    buffer: BytesMut::with_capacity(capacity),
                    backpressure_boundary: capacity,
                },
            },
        }
    }

    /// 返回 `FramedWrite` 所包裹的底层 I/O 流的共享引用。
    ///
    /// 注意：应小心不要直接摆弄底层数据流，否则可能破坏正在处理的帧序列。
    pub fn get_ref(&self) -> &T {
        &self.inner.inner
    }

    /// 返回 `FramedWrite` 所包裹的底层 I/O 流的可变引用。
    ///
    /// 注意：应小心不要直接摆弄底层数据流，否则可能破坏正在处理的帧序列。
    pub fn get_mut(&mut self) -> &mut T {
        &mut self.inner.inner
    }

    /// 返回 `FramedWrite` 所包裹的底层 I/O 流的 pinned 可变引用。
    ///
    /// 注意：应小心不要直接摆弄底层数据流，否则可能破坏正在处理的帧序列。
    pub fn get_pin_mut(self: Pin<&mut Self>) -> Pin<&mut T> {
        self.project().inner.project().inner
    }

    /// 消费 `FramedWrite`，归还其底层 I/O 流。
    ///
    /// 注意：写缓冲区中可能残留尚未写出的字节（会随之一并丢弃，即未刷出的数据将丢失）；
    /// 应小心不要直接摆弄底层数据流，否则可能破坏正在处理的帧序列。
    pub fn into_inner(self) -> T {
        self.inner.inner
    }

    /// 返回底层编码器的共享引用。
    pub fn encoder(&self) -> &E {
        &self.inner.codec
    }

    /// 返回底层编码器的可变引用。
    pub fn encoder_mut(&mut self) -> &mut E {
        &mut self.inner.codec
    }

    /// 把编码器从类型 `E` 映射为 `C`，并保留 `FramedWrite` 当前的写缓冲区。
    pub fn map_encoder<C, F>(self, map: F) -> FramedWrite<T, C>
    where
        F: FnOnce(E) -> C,
    {
        // 一旦 rust-lang/rust#86555 进入 stable，这里有望进一步简化。
        let FramedImpl {
            inner,
            state,
            codec,
        } = self.inner;
        FramedWrite {
            inner: FramedImpl {
                inner,
                state,
                codec: map(codec),
            },
        }
    }

    /// 返回底层编码器的 pinned 可变引用。
    pub fn encoder_pin_mut(self: Pin<&mut Self>) -> &mut E {
        self.project().inner.project().codec
    }

    /// 返回写缓冲区的共享引用。
    pub fn write_buffer(&self) -> &BytesMut {
        &self.inner.state.buffer
    }

    /// 返回写缓冲区的可变引用。
    pub fn write_buffer_mut(&mut self) -> &mut BytesMut {
        &mut self.inner.state.buffer
    }

    /// 返回当前的背压阈值（写缓冲区达到该长度即触发刷出）。
    pub fn backpressure_boundary(&self) -> usize {
        self.inner.state.backpressure_boundary
    }

    /// 更新背压阈值。
    pub fn set_backpressure_boundary(&mut self, boundary: usize) {
        self.inner.state.backpressure_boundary = boundary;
    }

    /// 消费 `FramedWrite`，归还其底层 I/O 流、含未写出数据的写缓冲区，以及编解码器。
    /// （读缓冲区为空。）
    pub fn into_parts(self) -> FramedParts<T, E> {
        FramedParts {
            io: self.inner.inner,
            codec: self.inner.codec,
            read_buf: BytesMut::new(),
            write_buf: self.inner.state.buffer,
            _priv: (),
        }
    }
}

// 此 impl 仅把调用转发给底层的 FramedImpl
impl<T, I, E> Sink<I> for FramedWrite<T, E>
where
    T: AsyncWrite,
    E: Encoder<I>,
    E::Error: From<io::Error>,
{
    type Error = E::Error;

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

// 此 impl 仅把调用转发给底层的 `T: Stream`（即当 FramedWrite 包裹的 I/O 本身也是
// Stream 时，透传读侧能力，便于把读写两端拼接使用）
impl<T, D> Stream for FramedWrite<T, D>
where
    T: Stream,
{
    type Item = T::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().inner.project().inner.poll_next(cx)
    }
}

impl<T, U> fmt::Debug for FramedWrite<T, U>
where
    T: fmt::Debug,
    U: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FramedWrite")
            .field("inner", &self.get_ref())
            .field("encoder", &self.encoder())
            .field("buffer", &self.inner.state.buffer)
            .finish()
    }
}
