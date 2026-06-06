//! 单向的、面向字节的内存管道（simplex channel）。
//!
//! 该模块提供一对 [`Sender`] / [`Receiver`]：写半边实现 [`AsyncWrite`]，读半边
//! 实现 [`AsyncRead`]，二者共享同一个受 `Mutex` 保护的内部缓冲区 `Inner`。它本质上
//! 是一个进程内的、有容量上限的字节队列：
//!
//! - **背压**：缓冲区已用量达到 `capacity`（即 `backpressure_boundary`）时，写入
//!   返回 [`Poll::Pending`]，直到读端消费出空间；读端在缓冲区为空时同样
//!   返回 `Pending`，直到写端写入或通道关闭。
//! - **唤醒机制**：两端各登记一个 `Waker`。一端推进了对方关心的状态（写入了数据 /
//!   腾出了空间 / 关闭了通道）后，会取出并唤醒对方的 `Waker`。所有唤醒都遵循
//!   「先释放锁、再唤醒」的次序，避免被唤醒方立刻抢锁却抢不到。
//! - **关闭语义**：任意一端关闭（drop 或 `poll_shutdown`）都会把 `is_closed`
//!   置真并唤醒对方。关闭后写入返回 `BrokenPipe`；但读端仍可把缓冲区里**残留的
//!   数据**读完，读空后才返回 EOF。

use crate::util::poll_proceed;

use bytes::Buf;
use bytes::BytesMut;
use futures_core::ready;
use std::io::Error as IoError;
use std::io::ErrorKind as IoErrorKind;
use std::io::IoSlice;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

type IoResult<T> = Result<T, IoError>;

const CLOSED_ERROR_MSG: &str = "simplex has been closed";

#[derive(Debug)]
struct Inner {
    /// 背压边界：缓冲区已用字节达到该上限时，`poll_write` 返回 [`Poll::Pending`]。
    backpressure_boundary: usize,

    /// 标记 [`Sender`] 或 [`Receiver`] 任一端是否已关闭。
    is_closed: bool,

    /// 用于唤醒 [`Receiver`] 的 waker（读端因缓冲区为空而挂起时登记）。
    receiver_waker: Option<Waker>,

    /// 用于唤醒 [`Sender`] 的 waker（写端因缓冲区已满而挂起时登记）。
    sender_waker: Option<Waker>,

    /// 读写共用的数据缓冲区。
    buf: BytesMut,
}

impl Inner {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            backpressure_boundary: capacity,
            is_closed: false,
            receiver_waker: None,
            sender_waker: None,
            buf: BytesMut::with_capacity(capacity),
        }
    }

    /// 登记读端的 waker。若已登记的 waker 与新 waker 等价（`will_wake`），则不更新、
    /// 返回 `None`；否则替换并返回被替换出的旧 waker，交由调用方在解锁后再 drop。
    fn register_receiver_waker(&mut self, waker: &Waker) -> Option<Waker> {
        match self.receiver_waker.as_mut() {
            Some(old) if old.will_wake(waker) => None,
            _ => self.receiver_waker.replace(waker.clone()),
        }
    }

    /// 登记写端的 waker，语义同 [`register_receiver_waker`](Self::register_receiver_waker)。
    fn register_sender_waker(&mut self, waker: &Waker) -> Option<Waker> {
        match self.sender_waker.as_mut() {
            Some(old) if old.will_wake(waker) => None,
            _ => self.sender_waker.replace(waker.clone()),
        }
    }

    fn take_receiver_waker(&mut self) -> Option<Waker> {
        self.receiver_waker.take()
    }

    fn take_sender_waker(&mut self) -> Option<Waker> {
        self.sender_waker.take()
    }

    fn is_closed(&self) -> bool {
        self.is_closed
    }

    /// 关闭读端：置 `is_closed`，并取出写端 waker 以便唤醒它（让阻塞中的写端感知到
    /// 通道已断开、从而返回 `BrokenPipe`）。
    fn close_receiver(&mut self) -> Option<Waker> {
        self.is_closed = true;
        self.take_sender_waker()
    }

    /// 关闭写端：置 `is_closed`，并取出读端 waker 以便唤醒它（让阻塞中的读端感知到
    /// 不会再有新数据、读空残留后即可返回 EOF）。
    fn close_sender(&mut self) -> Option<Waker> {
        self.is_closed = true;
        self.take_receiver_waker()
    }
}

/// simplex 通道的接收端（读半边）。
///
/// 实现了 [`AsyncRead`]：从共享缓冲区中读取由 [`Sender`] 写入的字节。
///
/// # Cancellation safety（取消安全性）
///
/// `Receiver` 是取消安全的。如果在 [`tokio::select!`] 中把对它的读取作为一个分支，
/// 而另一个分支先完成导致本次读取被取消，可以保证**本通道上没有任何字节被消费**
/// （只有真正把数据拷入用户缓冲区后才会推进内部读位置）。
///
/// 即便写半边已经被丢弃，你仍然可以把缓冲区里残留的数据读完。
/// 详见 [`Sender::poll_shutdown`] 与 [`Sender::drop`]。
///
/// [`tokio::select!`]: https://docs.rs/tokio/latest/tokio/macro.select.html
#[derive(Debug)]
pub struct Receiver {
    inner: Arc<Mutex<Inner>>,
}

impl Drop for Receiver {
    /// 丢弃读端时关闭通道，并顺带唤醒可能正在等待的 [`Sender`]。
    fn drop(&mut self) {
        let maybe_waker = {
            let mut inner = self.inner.lock().unwrap();
            inner.close_receiver()
        };

        if let Some(waker) = maybe_waker {
            waker.wake();
        }
    }
}

impl AsyncRead for Receiver {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<IoResult<()>> {
        // 先向运行时申请协作式调度配额；配额耗尽时让出（返回 Pending）以免饿死其他任务。
        let coop = ready!(poll_proceed(cx));

        let mut inner = self.inner.lock().unwrap();

        // 本次最多能搬运的字节数 = 用户缓冲区剩余空间与通道内现有数据量的较小值。
        let to_read = buf.remaining().min(inner.buf.remaining());
        if to_read == 0 {
            // 没有可搬运的数据。两种情况可直接返回 Ready(Ok(()))（即对外表现为 EOF 或空读）：
            // 通道已关闭（不会再有新数据），或用户缓冲区本就没有剩余空间。
            if inner.is_closed() || buf.remaining() == 0 {
                return Poll::Ready(Ok(()));
            }

            // 否则说明只是暂时没数据：登记读端 waker 等待写端写入，并顺手唤醒写端
            // （它此刻可能正等着把数据写进来）。
            let old_waker = inner.register_receiver_waker(cx.waker());
            let maybe_waker = inner.take_sender_waker();

            // 先解锁，再 drop 旧 waker 和唤醒对方，避免「持锁唤醒」导致被唤醒方抢锁失败而空转。
            drop(inner);
            drop(old_waker);
            if let Some(waker) = maybe_waker {
                waker.wake();
            }
            return Poll::Pending;
        }

        // 确实搬运了数据，记一次 made_progress，避免在协作式调度下饿死其他任务。
        coop.made_progress();

        // 把数据拷入用户缓冲区，并从通道缓冲区前沿推进 to_read 字节（消费掉）。
        buf.put_slice(&inner.buf[..to_read]);
        inner.buf.advance(to_read);

        // 腾出了空间，唤醒可能因背压而挂起的写端。
        let waker = inner.take_sender_waker();
        drop(inner); // 唤醒前先解锁
        if let Some(waker) = waker {
            waker.wake();
        }

        Poll::Ready(Ok(()))
    }
}

/// simplex 通道的发送端（写半边）。
///
/// 实现了 [`AsyncWrite`]：把字节写入与 [`Receiver`] 共享的缓冲区。
///
/// # Cancellation safety（取消安全性）
///
/// `Sender` 是取消安全的。如果在 [`tokio::select!`] 中把对它的写入作为一个分支，
/// 而另一个分支先完成导致本次写入被取消，可以保证**本通道上没有任何字节被写入**。
///
/// # Shutdown（关闭）
///
/// 详见 [`Sender::poll_shutdown`]。
///
/// [`tokio::select!`]: https://docs.rs/tokio/latest/tokio/macro.select.html
#[derive(Debug)]
pub struct Sender {
    inner: Arc<Mutex<Inner>>,
}

impl Drop for Sender {
    /// 丢弃写端时关闭通道，并顺带唤醒可能正在等待的 [`Receiver`]。
    fn drop(&mut self) {
        let maybe_waker = {
            let mut inner = self.inner.lock().unwrap();
            inner.close_sender()
        };

        if let Some(waker) = maybe_waker {
            waker.wake();
        }
    }
}

impl AsyncWrite for Sender {
    /// # Errors
    ///
    /// 若通道已关闭，本方法返回 [`IoErrorKind::BrokenPipe`]。
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<IoResult<usize>> {
        // 协作式调度配额，耗尽则让出。
        let coop = ready!(poll_proceed(cx));

        let mut inner = self.inner.lock().unwrap();

        if inner.is_closed() {
            return Poll::Ready(Err(IoError::new(IoErrorKind::BrokenPipe, CLOSED_ERROR_MSG)));
        }

        // 计算当前可写入的空闲字节数 = 背压上限减去已用量。理论上 buf.len() 不会超过
        // 上限，故用 checked_sub 防御性地捕获不变量被破坏的情况（溢出即 panic）。
        let free = inner
            .backpressure_boundary
            .checked_sub(inner.buf.len())
            .expect("backpressure boundary overflow");
        let to_write = buf.len().min(free);
        if to_write == 0 {
            // 没有空间可写。若调用方本就给了空 buf，则视为成功写入 0 字节直接返回。
            if buf.is_empty() {
                return Poll::Ready(Ok(0));
            }

            // 否则因背压挂起：登记写端 waker，并唤醒读端（促使其尽快消费、腾出空间）。
            let old_waker = inner.register_sender_waker(cx.waker());
            let waker = inner.take_receiver_waker();

            // 先解锁，再 drop 旧 waker 和唤醒读端，避免持锁唤醒。
            drop(inner);
            drop(old_waker);
            if let Some(waker) = waker {
                waker.wake();
            }

            return Poll::Pending;
        }

        // 确实写入了数据，记一次进度，避免饿死其他任务。
        coop.made_progress();

        inner.buf.extend_from_slice(&buf[..to_write]);

        // 有了新数据，唤醒可能因缓冲区为空而挂起的读端。
        let waker = inner.take_receiver_waker();
        drop(inner); // 唤醒前先解锁
        if let Some(waker) = waker {
            waker.wake();
        }

        Poll::Ready(Ok(to_write))
    }

    /// # Errors
    ///
    /// 若通道已关闭，本方法返回 [`IoErrorKind::BrokenPipe`]。
    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<IoResult<()>> {
        // flush 是空操作：数据写入即对读端可见，无需额外刷新。只需在通道已关闭时报错。
        let inner = self.inner.lock().unwrap();
        if inner.is_closed() {
            Poll::Ready(Err(IoError::new(IoErrorKind::BrokenPipe, CLOSED_ERROR_MSG)))
        } else {
            Poll::Ready(Ok(()))
        }
    }

    /// 关闭写端。返回 [`Poll::Ready`] 之后，后续对 [`Sender::poll_write`] 和
    /// [`Sender::poll_flush`] 的调用都会返回错误。
    ///
    /// 关闭后 [`Receiver`] 仍可继续读取缓冲区中残留的数据，直到把所有字节消费完为止。
    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<IoResult<()>> {
        // 关闭通道并取出读端 waker，唤醒它以便它能尽快读完残留数据并感知到 EOF。
        let maybe_waker = {
            let mut inner = self.inner.lock().unwrap();
            inner.close_sender()
        };

        if let Some(waker) = maybe_waker {
            waker.wake();
        }

        Poll::Ready(Ok(()))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<Result<usize, IoError>> {
        let coop = ready!(poll_proceed(cx));

        let mut inner = self.inner.lock().unwrap();
        if inner.is_closed() {
            return Poll::Ready(Err(IoError::new(IoErrorKind::BrokenPipe, CLOSED_ERROR_MSG)));
        }

        let free = inner
            .backpressure_boundary
            .checked_sub(inner.buf.len())
            .expect("backpressure boundary overflow");
        // 向量化写入下，只要还有任何空闲空间就尽量填；free == 0 才因背压挂起。
        if free == 0 {
            let old_waker = inner.register_sender_waker(cx.waker());
            let maybe_waker = inner.take_receiver_waker();

            // 先解锁，再 drop 旧 waker 和唤醒读端，避免持锁唤醒。
            drop(inner);
            drop(old_waker);
            if let Some(waker) = maybe_waker {
                waker.wake();
            }

            return Poll::Pending;
        }

        // 确实搬运了数据，记一次 made_progress，避免在协作式调度下饿死其他任务。
        coop.made_progress();

        // 在 free 字节的预算内依次写入各个 IoSlice，写满预算即停。rem 跟踪剩余预算。
        let mut rem = free;
        for buf in bufs {
            if rem == 0 {
                break;
            }

            let to_write = buf.len().min(rem);
            if to_write == 0 {
                // rem 非零却仍取到 0，只可能是这个 IoSlice 本身为空，跳过即可。
                assert_ne!(rem, 0);
                assert_eq!(buf.len(), 0);
                continue;
            }

            inner.buf.extend_from_slice(&buf[..to_write]);
            rem -= to_write;
        }

        let waker = inner.take_receiver_waker();
        drop(inner); // 唤醒前先解锁
        if let Some(waker) = waker {
            waker.wake();
        }

        // 实际写入量 = 预算 free 减去未用完的 rem。
        Poll::Ready(Ok(free - rem))
    }
}

/// 创建一个 simplex 通道，返回 ([`Sender`], [`Receiver`]) 一对。
///
/// `capacity` 指定在不让 [`Sender::poll_write`] 返回 [`Poll::Pending`]（即触发背压）
/// 的前提下，通道内最多可缓存的字节数。
///
/// # Panics
///
/// 当 `capacity` 为零时，本函数会 panic。
pub fn new(capacity: usize) -> (Sender, Receiver) {
    assert_ne!(capacity, 0, "capacity must be greater than zero");

    let inner = Arc::new(Mutex::new(Inner::with_capacity(capacity)));
    let tx = Sender {
        inner: Arc::clone(&inner),
    };
    let rx = Receiver { inner };
    (tx, rx)
}
