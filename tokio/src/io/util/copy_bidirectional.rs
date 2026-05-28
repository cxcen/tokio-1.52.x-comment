use super::copy::CopyBuffer;

use crate::io::{AsyncRead, AsyncWrite};

use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

enum TransferState {
    Running(CopyBuffer),
    ShuttingDown(u64),
    Done(u64),
}

fn transfer_one_direction<A, B>(
    cx: &mut Context<'_>,
    state: &mut TransferState,
    r: &mut A,
    w: &mut B,
) -> Poll<io::Result<u64>>
where
    A: AsyncRead + AsyncWrite + Unpin + ?Sized,
    B: AsyncRead + AsyncWrite + Unpin + ?Sized,
{
    let mut r = Pin::new(r);
    let mut w = Pin::new(w);

    loop {
        match state {
            TransferState::Running(buf) => {
                let count = ready!(buf.poll_copy(cx, r.as_mut(), w.as_mut()))?;
                *state = TransferState::ShuttingDown(count);
            }
            TransferState::ShuttingDown(count) => {
                ready!(w.as_mut().poll_shutdown(cx))?;

                *state = TransferState::Done(*count);
            }
            TransferState::Done(count) => return Poll::Ready(Ok(*count)),
        }
    }
}
/// 在 `a` 和 `b` 之间双向复制数据。
///
/// 返回的异步值会同时从两个流读取，并把每个方向读到的数据写入对端。
/// 两个方向在同一个 poll 循环中交替推进，任一方向等待时不会阻止另一个方向继续复制。
///
/// 如果某一端读到 EOF，会对对端调用 [`shutdown()`]，并停止该方向的继续读取；
/// 反方向的数据复制仍会继续，直到它也完成关闭。
///
/// 当两个方向都完成通信关闭后，该异步值成功完成。返回值依次是从 `a` 到 `b`
/// 复制的字节数，以及从 `b` 到 `a` 复制的字节数。
///
/// 默认使用两个 8 KB 缓冲区分别承载两个方向的数据。需要自定义缓冲区大小时，
/// 请使用 [`copy_bidirectional_with_sizes()`]。
///
/// [`shutdown()`]: crate::io::AsyncWriteExt::shutdown
///
/// # 错误
///
/// 如果 `a` 或 `b` 上的任意 I/O 操作返回错误，该异步值会立即返回错误。
/// 此时某一端已经读出但尚未写入对端的数据可能丢失。
///
/// # 返回值
///
/// 返回 `(a_to_b, b_to_a)`，分别表示两个方向成功复制的字节数。
#[cfg_attr(docsrs, doc(cfg(feature = "io-util")))]
pub async fn copy_bidirectional<A, B>(a: &mut A, b: &mut B) -> io::Result<(u64, u64)>
where
    A: AsyncRead + AsyncWrite + Unpin + ?Sized,
    B: AsyncRead + AsyncWrite + Unpin + ?Sized,
{
    copy_bidirectional_impl(
        a,
        b,
        CopyBuffer::new(super::DEFAULT_BUF_SIZE),
        CopyBuffer::new(super::DEFAULT_BUF_SIZE),
    )
    .await
}

/// 使用指定大小的缓冲区，在 `a` 和 `b` 之间双向复制数据。
///
/// 该方法与 [`copy_bidirectional()`] 的语义相同，只是允许分别设置两个方向内部
/// 缓冲区的容量。缓冲区越大，单次系统调用可能搬运更多数据；缓冲区越小，
/// 每个连接占用的堆内存越少。
#[cfg_attr(docsrs, doc(cfg(feature = "io-util")))]
pub async fn copy_bidirectional_with_sizes<A, B>(
    a: &mut A,
    b: &mut B,
    a_to_b_buf_size: usize,
    b_to_a_buf_size: usize,
) -> io::Result<(u64, u64)>
where
    A: AsyncRead + AsyncWrite + Unpin + ?Sized,
    B: AsyncRead + AsyncWrite + Unpin + ?Sized,
{
    copy_bidirectional_impl(
        a,
        b,
        CopyBuffer::new(a_to_b_buf_size),
        CopyBuffer::new(b_to_a_buf_size),
    )
    .await
}

async fn copy_bidirectional_impl<A, B>(
    a: &mut A,
    b: &mut B,
    a_to_b_buffer: CopyBuffer,
    b_to_a_buffer: CopyBuffer,
) -> io::Result<(u64, u64)>
where
    A: AsyncRead + AsyncWrite + Unpin + ?Sized,
    B: AsyncRead + AsyncWrite + Unpin + ?Sized,
{
    let mut a_to_b = TransferState::Running(a_to_b_buffer);
    let mut b_to_a = TransferState::Running(b_to_a_buffer);
    poll_fn(|cx| {
        let a_to_b = transfer_one_direction(cx, &mut a_to_b, a, b)?;
        let b_to_a = transfer_one_direction(cx, &mut b_to_a, b, a)?;

        // 即使第一个 ready! 提前返回也没有问题：已经完成的方向会在后续 poll 中
        // 持续返回 TransferState::Done(count)，不会丢失完成计数。
        let a_to_b = ready!(a_to_b);
        let b_to_a = ready!(b_to_a);

        Poll::Ready(Ok((a_to_b, b_to_a)))
    })
    .await
}
