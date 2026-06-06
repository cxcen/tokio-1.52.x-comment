use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use bytes::{Buf, BufMut};
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// 尝试从一个 `AsyncRead` 读取数据，写入某个实现了 [`BufMut`] trait 的缓冲。
///
/// 该函数把 `AsyncRead::poll_read` 与 `bytes` 的 `BufMut` 缓冲对接起来：直接读进缓冲
/// 尚未使用的写入区间，省去中转切片与额外拷贝。注意它**只调用一次** `poll_read`，因此可能
/// 只读到部分数据；典型用法是在循环里反复调用直到返回 `0`（EOF）。
///
/// [`BufMut`]: bytes::Buf
///
/// # Example
///
/// ```
/// use bytes::{Bytes, BytesMut};
/// use tokio_stream as stream;
/// use tokio::io::Result;
/// use tokio_util::io::{StreamReader, poll_read_buf};
/// use std::future::poll_fn;
/// use std::pin::Pin;
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
///
/// // Create a reader from an iterator. This particular reader will always be
/// // ready.
/// let mut read = StreamReader::new(stream::iter(vec![Result::Ok(Bytes::from_static(&[0, 1, 2, 3]))]));
///
/// let mut buf = BytesMut::new();
/// let mut reads = 0;
///
/// loop {
///     reads += 1;
///     let n = poll_fn(|cx| poll_read_buf(Pin::new(&mut read), cx, &mut buf)).await?;
///
///     if n == 0 {
///         break;
///     }
/// }
///
/// // one or more reads might be necessary.
/// assert!(reads >= 1);
/// assert_eq!(&buf[..], &[0, 1, 2, 3]);
/// # Ok(())
/// # }
/// ```
#[cfg_attr(not(feature = "io"), allow(unreachable_pub))]
pub fn poll_read_buf<T: AsyncRead + ?Sized, B: BufMut>(
    io: Pin<&mut T>,
    cx: &mut Context<'_>,
    buf: &mut B,
) -> Poll<io::Result<usize>> {
    // 缓冲已无可写空间时直接返回 0，避免无谓的 poll_read。
    if !buf.has_remaining_mut() {
        return Poll::Ready(Ok(0));
    }

    let n = {
        let dst = buf.chunk_mut();

        // 安全性：`chunk_mut()` 返回 `&mut UninitSlice`，而 `UninitSlice` 是
        // `[MaybeUninit<u8>]` 的透明包装，因此可安全地把它重解释为未初始化字节切片，交给
        // `ReadBuf::uninit`——后者只写入、不读取这块内存，不会触碰未初始化字节。
        let dst = unsafe { dst.as_uninit_slice_mut() };
        let mut buf = ReadBuf::uninit(dst);
        let ptr = buf.filled().as_ptr();
        ready!(io.poll_read(cx, &mut buf)?);

        // 确认底层未在我们手下替换缓冲指针，否则下面按 `filled` 推进字节数将指向错误内存。
        assert_eq!(ptr, buf.filled().as_ptr());
        buf.filled().len()
    };

    // 安全性：根据 `ReadBuf::filled` 的不变量，`n` 必为已初始化且已读入的字节数，因此可安全
    // 地把缓冲的已初始化长度前移 `n`。
    unsafe {
        buf.advance_mut(n);
    }

    Poll::Ready(Ok(n))
}

/// 尝试把某个实现了 [`Buf`] trait 的缓冲中的数据写入一个 [`AsyncWrite`]，并推进该缓冲的
/// 内部游标。
///
/// 当 [`AsyncWrite`] 支持[向量化写][vectored writes]时，本函数会使用向量化写一次提交多段
/// 内存块（最多 `MAX_BUFS = 64` 段），减少系统调用次数。同样地，它**只调用一次**写操作，
/// 可能只写出部分数据，需要时应循环调用直至 `buf` 耗尽。
///
/// # Examples
///
/// [`File`] implements [`AsyncWrite`] and [`Cursor<&[u8]>`] implements
/// [`Buf`]:
///
/// ```no_run
/// use tokio_util::io::poll_write_buf;
/// use tokio::io;
/// use tokio::fs::File;
///
/// use bytes::Buf;
/// use std::future::poll_fn;
/// use std::io::Cursor;
/// use std::pin::Pin;
///
/// #[tokio::main]
/// async fn main() -> io::Result<()> {
///     let mut file = File::create("foo.txt").await?;
///     let mut buf = Cursor::new(b"data to write");
///
///     // Loop until the entire contents of the buffer are written to
///     // the file.
///     while buf.has_remaining() {
///         poll_fn(|cx| poll_write_buf(Pin::new(&mut file), cx, &mut buf)).await?;
///     }
///
///     Ok(())
/// }
/// ```
///
/// [`Buf`]: bytes::Buf
/// [`AsyncWrite`]: tokio::io::AsyncWrite
/// [`File`]: tokio::fs::File
/// [vectored writes]: tokio::io::AsyncWrite::poll_write_vectored
#[cfg_attr(not(feature = "io"), allow(unreachable_pub))]
pub fn poll_write_buf<T: AsyncWrite + ?Sized, B: Buf>(
    io: Pin<&mut T>,
    cx: &mut Context<'_>,
    buf: &mut B,
) -> Poll<io::Result<usize>> {
    // 向量化写一次最多提交的内存块段数。
    const MAX_BUFS: usize = 64;

    // 无待写数据时直接返回 0。
    if !buf.has_remaining() {
        return Poll::Ready(Ok(0));
    }

    let n = if io.is_write_vectored() {
        // 底层支持向量化写：把 `Buf` 的多段非连续内存收集成至多 `MAX_BUFS` 个 `IoSlice`，
        // 一次性提交，减少 syscall。
        let mut slices = [IoSlice::new(&[]); MAX_BUFS];
        let cnt = buf.chunks_vectored(&mut slices);
        ready!(io.poll_write_vectored(cx, &slices[..cnt]))?
    } else {
        // 不支持向量化写：退化为写出当前这一段连续内存块。
        ready!(io.poll_write(cx, buf.chunk()))?
    };

    // 按实际写出的字节数推进缓冲游标。
    buf.advance(n);

    Poll::Ready(Ok(n))
}
