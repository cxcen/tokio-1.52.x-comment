use crate::io::util::vec_with_initialized::{into_read_buf_parts, VecU8, VecWithInitialized};
use crate::io::{AsyncRead, ReadBuf};

use pin_project_lite::pin_project;
use std::future::Future;
use std::io;
use std::marker::PhantomPinned;
use std::mem::{self, MaybeUninit};
use std::pin::Pin;
use std::task::{ready, Context, Poll};

pin_project! {
    #[derive(Debug)]
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct ReadToEnd<'a, R: ?Sized> {
        reader: &'a mut R,
        buf: VecWithInitialized<&'a mut Vec<u8>>,
        // 本次操作追加到 `buf` 的字节数；如果调用开始前 `buf` 已有内容，
        // 该值会小于 `buf.len()`。
        read: usize,
        // 让该异步值保持 `!Unpin`，与异步特征方法生成的 `Future` 行为兼容。
        #[pin]
        _pin: PhantomPinned,
    }
}

pub(crate) fn read_to_end<'a, R>(reader: &'a mut R, buffer: &'a mut Vec<u8>) -> ReadToEnd<'a, R>
where
    R: AsyncRead + Unpin + ?Sized,
{
    ReadToEnd {
        reader,
        buf: VecWithInitialized::new(buffer),
        read: 0,
        _pin: PhantomPinned,
    }
}

pub(super) fn read_to_end_internal<V: VecU8, R: AsyncRead + ?Sized>(
    buf: &mut VecWithInitialized<V>,
    mut reader: Pin<&mut R>,
    num_read: &mut usize,
    cx: &mut Context<'_>,
) -> Poll<io::Result<usize>> {
    loop {
        let ret = ready!(poll_read_to_end(buf, reader.as_mut(), cx));
        match ret {
            Err(err) => return Poll::Ready(Err(err)),
            Ok(0) => return Poll::Ready(Ok(mem::replace(num_read, 0))),
            Ok(num) => {
                *num_read += num;
            }
        }
    }
}

/// 尝试从给定 [`AsyncRead`] 读取更多数据。
///
/// 读取成功时，缓冲区长度会按实际读取字节数增长；即使本轮返回 `Pending`，
/// 也会保留底层 `poll_read` 可能已经初始化过的备用容量信息。
fn poll_read_to_end<V: VecU8, R: AsyncRead + ?Sized>(
    buf: &mut VecWithInitialized<V>,
    read: Pin<&mut R>,
    cx: &mut Context<'_>,
) -> Poll<io::Result<usize>> {
    // 这里使用自适应扩容策略。目标是在读取端只有很少数据时，避免为了探测 EOF
    // 分配并清零大块内存；同时在读取端确实有大量数据时，仍能进行大块读取。
    // 如果每次简单追加 DEFAULT_BUF_SIZE，在小输入场景下会显著变慢。
    // 当 Vec 已填满且容量足够时，先读入小栈缓冲区以判断是否已到 EOF；
    // 只有确实还有数据时才扩容 Vec，避免读入 Vec 之前的无谓分配。

    const NUM_BYTES: usize = 32;
    let try_small_read = buf.try_small_read_first(NUM_BYTES);

    // 构造指向 Vec 备用容量的 ReadBuf。
    let mut read_buf;
    let poll_result;

    let n = if try_small_read {
        // 先用小缓冲区做一次探测读取。
        let mut small_buf: [MaybeUninit<u8>; NUM_BYTES] = [MaybeUninit::uninit(); NUM_BYTES];
        let mut small_read_buf = ReadBuf::uninit(&mut small_buf);
        poll_result = read.poll_read(cx, &mut small_read_buf);
        let to_write = small_read_buf.filled();

        // 确保 Vec 有足够空间接收刚刚探测读到的字节。
        read_buf = buf.get_read_buf();
        if to_write.len() > read_buf.remaining() {
            buf.reserve(NUM_BYTES);
            read_buf = buf.get_read_buf();
        }
        read_buf.put_slice(to_write);

        to_write.len()
    } else {
        // 确保 Vec 有足够备用容量可供底层读取端写入。
        buf.reserve(NUM_BYTES);
        read_buf = buf.get_read_buf();

        // 直接读入 Vec 的备用容量。
        let filled_before = read_buf.filled().len();
        poll_result = read.poll_read(cx, &mut read_buf);

        // 根据 filled 长度增量计算本轮读取字节数。
        read_buf.filled().len() - filled_before
    };

    // 根据 poll_read 后的 ReadBuf 状态更新 Vec 长度和已初始化边界。
    let read_buf_parts = into_read_buf_parts(read_buf);
    buf.apply_read_buf(read_buf_parts);

    match poll_result {
        Poll::Pending => {
            // Pending 分支不应读取任何字节；仍然更新 Vec 状态，是为了保留
            // poll_read 可能初始化过但尚未填充的备用容量信息。
            debug_assert_eq!(n, 0);
            Poll::Pending
        }
        Poll::Ready(Err(err)) => {
            debug_assert_eq!(n, 0);
            Poll::Ready(Err(err))
        }
        Poll::Ready(Ok(())) => Poll::Ready(Ok(n)),
    }
}

impl<A> Future for ReadToEnd<'_, A>
where
    A: AsyncRead + ?Sized + Unpin,
{
    type Output = io::Result<usize>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let me = self.project();

        read_to_end_internal(me.buf, Pin::new(*me.reader), me.read, cx)
    }
}
