use tokio::io::AsyncWrite;

use pin_project_lite::pin_project;
use std::marker::PhantomPinned;
use std::pin::Pin;
use std::task::{ready, Context, Poll};
use std::{future::Future, io::IoSlice};
use std::{io, mem};

pin_project! {
    /// 一个把多个缓冲区中的全部数据写入某个 writer 的 future。
    ///
    /// 它借用 writer 与一组 `IoSlice` 切片，被 `poll` 推进直到所有缓冲区写空。
    /// 内含一个 `PhantomPinned` 使该 future 成为 `!Unpin`，以便与异步 trait 方法兼容。
    #[derive(Debug)]
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct WriteAllVectored<'a, 'b, W: ?Sized> {
        writer: &'a mut W,
        bufs: &'a mut [IoSlice<'b>],
        // Make this future `!Unpin` for compatibility with async trait methods.
        #[pin]
        _pin: PhantomPinned,
    }
}
/// 类似 [`write_all`]，但把**多个**（可能不连续的）缓冲区中的全部数据写入 writer。
///
/// 它借助 `writev` 系统调用，有机会在一次系统调用里写出多个缓冲区。函数会循环推进，
/// 直到所有缓冲区都被写空；每轮先跳过开头的空缓冲区，再做一次向量化写入，并据返回的
/// 字节数推进各切片的游标。若某次向量化写入返回 0 字节（writer 已无法接收更多数据），
/// 返回 [`io::ErrorKind::WriteZero`]。
///
/// 等价于：
///
/// ```ignore
/// async fn write_all_vectored<W: AsyncWrite + Unpin + ?Sized>(
///     writer: &mut W,
///     mut bufs: &mut [IoSlice<'_>]
/// ) -> io::Result<()> {
///     while !bufs.is_empty() {
///         let n = write_vectored(writer, bufs).await?;
///         if n == 0 {
///             return Err(io::ErrorKind::WriteZero.into());
///         }
///         IoSlice::advance_slices(&mut bufs, n);
///     }
///     Ok(())
/// }
/// ```
///
/// # Cancel safety（取消安全性）
///
/// 本方法**不是**取消安全的。如果在 `tokio::select!` 中把它作为一个分支，而另一个分支
/// 先完成导致它被取消，那么传入的缓冲区可能已经被**部分写出**；而由于推进游标的状态保存在
/// 这个 future 内部、随取消一同丢弃，后续再调用 `write_all_vectored` 将无法接续之前的进度
/// （已丢失在缓冲区中的位置）。
///
/// # Examples
///
/// ```rust
/// use tokio_util::io::write_all_vectored;
/// use std::io::IoSlice;
///
/// #[tokio::main(flavor = "current_thread")]
/// async fn main() -> std::io::Result<()> {
///
///     let mut writer = Vec::new();
///     let bufs = &mut [
///         IoSlice::new(&[1]),
///         IoSlice::new(&[2, 3]),
///         IoSlice::new(&[4, 5, 6]),
///     ];
///
///     write_all_vectored(&mut writer, bufs).await?;
///
///     // Note: `bufs` has been modified by `IoSlice::advance_slices` and should not be reused.
///     assert_eq!(writer, &[1, 2, 3, 4, 5, 6]);
///     Ok(())
/// }
/// ```
///
/// # Notes
///
/// 详见 std 的 [`Write::write_all_vectored`] 文档。调用本函数后，缓冲区切片可能已被推进
/// （游标已移动），不应再被复用。
///
/// [`Write::write_all_vectored`]: std::io::Write::write_all_vectored
/// [`write_all`]: tokio::io::AsyncWriteExt::write_all
/// [`writev`]: https://man7.org/linux/man-pages/man3/writev.3p.html
pub fn write_all_vectored<'a, 'b, W>(
    writer: &'a mut W,
    bufs: &'a mut [IoSlice<'b>],
) -> WriteAllVectored<'a, 'b, W>
where
    W: AsyncWrite + Unpin + ?Sized,
{
    WriteAllVectored {
        writer,
        bufs,
        _pin: PhantomPinned,
    }
}

impl<W> Future for WriteAllVectored<'_, '_, W>
where
    W: AsyncWrite + Unpin + ?Sized,
{
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let me = self.project();
        while !me.bufs.is_empty() {
            // 找到第一个非空缓冲区的下标；若全为空，说明已写完，返回 Ok。
            let non_empty = match me.bufs.iter().position(|b| !b.is_empty()) {
                Some(pos) => pos,
                None => return Poll::Ready(Ok(())),
            };

            // 丢弃开头的空缓冲区，让切片从第一个非空缓冲区开始。
            *me.bufs = &mut mem::take(me.bufs)[non_empty..];

            let n = ready!(Pin::new(&mut *me.writer).poll_write_vectored(cx, me.bufs))?;
            // 写出 0 字节意味着 writer 无法再接收数据，按约定报 WriteZero 错误。
            if n == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            // 按已写出的 n 字节推进各缓冲区游标，下一轮从未写完处继续。
            self::advance_slices(me.bufs, n);
        }

        Poll::Ready(Ok(()))
    }
}

// 拷贝自 `std::IoSlice::advance_slices`，待 MSRV 提升到 1.81.0 后可改用该标准库方法。
//
// 按已写出的 `n` 字节推进缓冲区切片：先整段丢弃前面被完全写出的若干个 `IoSlice`，
// 再把跨在边界上的那个 `IoSlice` 截短为剩余未写部分。
fn advance_slices<'a>(bufs: &mut &mut [IoSlice<'a>], n: usize) {
    // 需要整段移除的缓冲区个数。
    let mut remove = 0;
    // 到达 n 之前尚未抵扣的长度。这里逐个累减、而非把各切片长度先累加再比较，
    // 是为了避免溢出：`bufs` 中的切片可能彼此别名（aliased），若它们足够大，
    // 累加后的总长可能溢出 `usize`。
    let mut left = n;
    for buf in bufs.iter() {
        if let Some(remainder) = left.checked_sub(buf.len()) {
            left = remainder;
            remove += 1;
        } else {
            break;
        }
    }

    *bufs = &mut std::mem::take(bufs)[remove..];
    if let Some(first) = bufs.first_mut() {
        let buf = &first[..left];
        // 出于借用检查器的限制才需要这一步 transmute；当 tokio MSRV 达到 1.81.0 后，
        // 整个函数都可以替换为 `IoSlice::advance_slices`。
        //
        // 安全性：把 `IoSlice<'a>` 的一个子切片重新转回生命周期 `'a`。这是安全的，因为
        // 底层内存本就保证存活至少 `'a`，我们持有的是共享访问，且没有把底层数据重解释
        // 为其他类型——仅仅是恢复被借用检查器缩短了的生命周期标注。
        unsafe {
            *first = IoSlice::new(std::mem::transmute::<&[u8], &'a [u8]>(buf));
        }
    } else {
        assert!(left == 0, "advancing io slices beyond their length");
    }
}
