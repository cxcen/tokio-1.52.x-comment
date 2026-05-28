use crate::io::util::read_line::finish_string_read;
use crate::io::util::read_to_end::read_to_end_internal;
use crate::io::util::vec_with_initialized::VecWithInitialized;
use crate::io::AsyncRead;

use pin_project_lite::pin_project;
use std::future::Future;
use std::marker::PhantomPinned;
use std::pin::Pin;
use std::task::{ready, Context, Poll};
use std::{io, mem};

pin_project! {
    /// [`read_to_string`](super::AsyncReadExt::read_to_string) 方法返回的异步值。
    ///
    /// 该异步值先把输入完整读取到字节缓冲区，再一次性进行 UTF-8 校验；如果校验失败，
    /// 会恢复原始字符串内容并返回 `InvalidData`。
    #[derive(Debug)]
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct ReadToString<'a, R: ?Sized> {
        reader: &'a mut R,
        // 调用方提供的输出字符串。读取期间会被临时替换为空字符串，
        // 把 UTF-8 处理推迟到全部读取完成之后。
        output: &'a mut String,
        // 字符串原有分配会移动到这里，以字节形式承接读取结果。
        buf: VecWithInitialized<Vec<u8>>,
        // 本次操作追加到 `buf` 的字节数；如果调用开始前字符串已有内容，
        // 该值会小于 `buf.len()`。
        read: usize,
        // 让该异步值保持 `!Unpin`，与异步特征方法生成的 `Future` 行为兼容。
        #[pin]
        _pin: PhantomPinned,
    }
}

pub(crate) fn read_to_string<'a, R>(
    reader: &'a mut R,
    string: &'a mut String,
) -> ReadToString<'a, R>
where
    R: AsyncRead + ?Sized + Unpin,
{
    let buf = mem::take(string).into_bytes();
    ReadToString {
        reader,
        buf: VecWithInitialized::new(buf),
        output: string,
        read: 0,
        _pin: PhantomPinned,
    }
}

fn read_to_string_internal<R: AsyncRead + ?Sized>(
    reader: Pin<&mut R>,
    output: &mut String,
    buf: &mut VecWithInitialized<Vec<u8>>,
    read: &mut usize,
    cx: &mut Context<'_>,
) -> Poll<io::Result<usize>> {
    let io_res = ready!(read_to_end_internal(buf, reader, read, cx));
    let utf8_res = String::from_utf8(buf.take());

    // 此时 `buf` 与 `output` 都为空；实际分配已经移动到 `utf8_res` 中。

    debug_assert!(buf.is_empty());
    debug_assert!(output.is_empty());
    finish_string_read(io_res, utf8_res, *read, output, true)
}

impl<A> Future for ReadToString<'_, A>
where
    A: AsyncRead + ?Sized + Unpin,
{
    type Output = io::Result<usize>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let me = self.project();

        read_to_string_internal(Pin::new(*me.reader), me.output, me.buf, me.read, cx)
    }
}
