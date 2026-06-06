use bytes::BufMut;
use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use tokio::io::AsyncRead;

/// 从一个 `AsyncRead` 中读取数据，填充到任意实现了 [`BufMut`] trait 的目标里。
///
/// 与 `read(&mut [u8])` 不同，这里的写入目标是 `BufMut`（例如 `BytesMut` 或
/// `Vec<u8>`），数据会被追加到 `buf` 当前的写入位置，并自动推进其长度——你无需
/// 预先把缓冲区清零或调整大小。返回值是本次读入的字节数；返回 `0` 表示到达
/// EOF（或 `buf` 已无剩余可写空间）。
///
/// 本函数对 reader 只要求 `Unpin`，内部通过 `poll_fn` 驱动一次
/// `poll_read_buf` 完成读取。它不会循环读满，单次调用可能只读到一部分数据，
/// 因此典型用法是放在循环里反复调用直到返回 `0`。
///
/// [`BufMut`]: bytes::BufMut
///
/// # Example
///
/// ```
/// use bytes::{Bytes, BytesMut};
/// use tokio_stream as stream;
/// use tokio::io::Result;
/// use tokio_util::io::{StreamReader, read_buf};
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
///     let n = read_buf(&mut read, &mut buf).await?;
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
pub async fn read_buf<R, B>(read: &mut R, buf: &mut B) -> io::Result<usize>
where
    R: AsyncRead + Unpin,
    B: BufMut,
{
    poll_fn(|cx| crate::util::poll_read_buf(Pin::new(read), cx, buf)).await
}
