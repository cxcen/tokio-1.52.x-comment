use bytes::Bytes;
use futures_core::stream::Stream;
use futures_sink::Sink;
use pin_project_lite::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

pin_project! {
    /// 一个包裹 [`Sink`]`<`[`Bytes`]`>` 的辅助适配器，把它转换成
    /// [`Sink`]`<&'a [u8]>`：在 `start_send` 时把传入的字节切片复制进一个
    /// 拥有所有权的 [`Bytes`]，再转交给内部 sink。
    ///
    /// 这里之所以需要「复制」，是因为 `&[u8]` 只是借用，而内部 sink 接收的
    /// `Bytes` 需要自有所有权；`Bytes::copy_from_slice` 会分配一块新内存并拷贝
    /// 数据。其余 sink 协议方法（`poll_ready` / `poll_flush` / `poll_close`）
    /// 都原样转发给内部 sink，不引入额外缓冲或状态。
    ///
    /// 用法示例见 [`SinkWriter`] 的文档。
    ///
    /// [`Bytes`]: bytes::Bytes
    /// [`SinkWriter`]: crate::io::SinkWriter
    /// [`Sink`]: futures_sink::Sink
    #[derive(Debug)]
    pub struct CopyToBytes<S> {
        #[pin]
        inner: S,
    }
}

impl<S> CopyToBytes<S> {
    /// 新建一个 [`CopyToBytes`]。
    pub fn new(inner: S) -> Self {
        Self { inner }
    }

    /// 获取底层 sink 的共享引用。
    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    /// 获取底层 sink 的可变引用。
    pub fn get_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    /// 消费该 [`CopyToBytes`]，取回底层 sink。
    pub fn into_inner(self) -> S {
        self.inner
    }
}

impl<'a, S> Sink<&'a [u8]> for CopyToBytes<S>
where
    S: Sink<Bytes>,
{
    type Error = S::Error;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.project().inner.poll_ready(cx)
    }

    fn start_send(self: Pin<&mut Self>, item: &'a [u8]) -> Result<(), Self::Error> {
        self.project()
            .inner
            .start_send(Bytes::copy_from_slice(item))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.project().inner.poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.project().inner.poll_close(cx)
    }
}

impl<S: Stream> Stream for CopyToBytes<S> {
    type Item = S::Item;
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().inner.poll_next(cx)
    }
}
