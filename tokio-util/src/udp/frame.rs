use crate::codec::{Decoder, Encoder};

use futures_core::Stream;
use tokio::{io::ReadBuf, net::UdpSocket};

use bytes::{BufMut, BytesMut};
use futures_sink::Sink;
use std::io;
use std::pin::Pin;
use std::task::{ready, Context, Poll};
use std::{
    borrow::Borrow,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
};

/// 一个把底层 `UdpSocket` 统一暴露为 [`Stream`] + [`Sink`] 的接口，借助 `Encoder` 与
/// `Decoder` trait 完成帧的编码与解码。
///
/// 原始 UDP 套接字以「数据报」为单位收发，而上层代码通常希望把字节流组织成有意义的
/// 「帧」。`UdpFramed` 在套接字之上叠加帧化层：用 `Decoder` 解码收到的数据报、用 `Encoder`
/// 编码待发送的数据报。注意进出两个方向的帧类型可以不同。
///
/// 与按字节流工作的 `Framed` 不同，UDP 是**面向数据报**的：每次接收对应一个完整数据报，
/// 解码器在数据报边界上工作（见下方 `poll_next` 的实现说明）。
///
/// 该函数返回**单个**同时是 [`Stream`] 又是 [`Sink`] 的对象；把读写合并到一个对象里，
/// 在需要对底层同时进行读写访问的分层场景中往往很有用。
///
/// 如果你希望更直接地分别操作流与汇，可对本方法返回的 `UdpFramed` 调用 [`split`]，将其
/// 拆成相互独立的两个对象，便于各自使用。
///
/// [`Stream`]: futures_core::Stream
/// [`Sink`]: futures_sink::Sink
/// [`split`]: https://docs.rs/futures/0.3/futures/stream/trait.StreamExt.html#method.split
#[must_use = "sinks do nothing unless polled"]
#[derive(Debug)]
pub struct UdpFramed<C, T = UdpSocket> {
    socket: T,
    codec: C,
    // 读缓冲：存放从套接字收到、尚待解码的字节。
    rd: BytesMut,
    // 写缓冲：存放已编码、尚待发送的字节。
    wr: BytesMut,
    // 当前待发送数据报的目标地址（由 `start_send` 设置）。
    out_addr: SocketAddr,
    // 写缓冲是否已全部刷出。`true` 表示无待发送数据。
    flushed: bool,
    // 读缓冲中是否还有「可能可解码」的数据。控制 `poll_next` 是先尝试解码还是先去收新数据报。
    is_readable: bool,
    // 最近一次成功接收的数据报的来源地址，与解码出的帧一起返回给上层。
    current_addr: Option<SocketAddr>,
}

// 读、写缓冲的初始容量。
const INITIAL_RD_CAPACITY: usize = 64 * 1024;
const INITIAL_WR_CAPACITY: usize = 8 * 1024;

impl<C, T> Unpin for UdpFramed<C, T> {}

impl<C, T> Stream for UdpFramed<C, T>
where
    T: Borrow<UdpSocket>,
    C: Decoder,
{
    type Item = Result<(C::Item, SocketAddr), C::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let pin = self.get_mut();

        pin.rd.reserve(INITIAL_RD_CAPACITY);

        loop {
            // 读缓冲里是否还有待解码的字节？
            if pin.is_readable {
                // UDP 是面向数据报的：一个数据报对应一帧，故这里用 `decode_eof`（而非 `decode`），
                // 表示「这段数据已到达边界、不会再有后续字节拼接进来」。
                if let Some(frame) = pin.codec.decode_eof(&mut pin.rd)? {
                    let current_addr = pin
                        .current_addr
                        .expect("will always be set before this line is called");

                    return Poll::Ready(Some(Ok((frame, current_addr))));
                }

                // 走到这里说明 decode 返回了 `None`：当前数据报已无更多帧可解。清空读缓冲并
                // 标记为不可读，下一轮循环去接收新的数据报。
                pin.is_readable = false;
                pin.rd.clear();
            }

            // 数据已耗尽，尝试再收取一个数据报来解码。
            let addr = {
                // 安全性：`chunk_mut()` 返回 `&mut UninitSlice`，而 `UninitSlice` 是
                // `[MaybeUninit<u8>]` 的透明包装，因此可安全地将其重解释为未初始化字节切片，
                // 交给 `ReadBuf::uninit` 在不读取未初始化内存的前提下写入。
                let buf = unsafe { pin.rd.chunk_mut().as_uninit_slice_mut() };
                let mut read = ReadBuf::uninit(buf);
                let ptr = read.filled().as_ptr();
                let res = ready!(pin.socket.borrow().poll_recv_from(cx, &mut read));

                // 断言底层未替换缓冲指针，确保下面据 `filled` 推进的字节确实写在 `rd` 内。
                assert_eq!(ptr, read.filled().as_ptr());
                let addr = res?;

                let filled = read.filled().len();
                // 安全性：根据 `ReadBuf::filled` 的不变量，`filled` 必为已初始化且已写入的
                // 字节数，因此可安全地把 `rd` 的已初始化长度前移这么多。
                unsafe { pin.rd.advance_mut(filled) };

                addr
            };

            // 记录来源地址并标记缓冲可读，回到循环开头进行解码。
            pin.current_addr = Some(addr);
            pin.is_readable = true;
        }
    }
}

impl<I, C, T> Sink<(I, SocketAddr)> for UdpFramed<C, T>
where
    T: Borrow<UdpSocket>,
    C: Encoder<I>,
{
    type Error = C::Error;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // UDP 的 sink 一次只缓存一个待发送数据报：在接收新 item 前必须先把上一个刷出去，
        // 因此 `poll_ready` 实际就是「确保已 flush」。
        if !self.flushed {
            match self.poll_flush(cx)? {
                Poll::Ready(()) => {}
                Poll::Pending => return Poll::Pending,
            }
        }

        Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, item: (I, SocketAddr)) -> Result<(), Self::Error> {
        let (frame, out_addr) = item;

        let pin = self.get_mut();

        // 把帧编码进写缓冲并记录目标地址；标记为未刷出，等待后续 `poll_flush` 真正发送。
        pin.codec.encode(frame, &mut pin.wr)?;
        pin.out_addr = out_addr;
        pin.flushed = false;

        Ok(())
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if self.flushed {
            return Poll::Ready(Ok(()));
        }

        let Self {
            ref socket,
            ref mut out_addr,
            ref mut wr,
            ..
        } = *self;

        let n = ready!(socket.borrow().poll_send_to(cx, wr, *out_addr))?;

        // UDP 语义上一个数据报要么整体发出、要么不发；若发出的字节数不等于缓冲长度，说明
        // 这个数据报没能被完整写入，视为错误。无论成功与否都清空写缓冲并标记已刷出——
        // 部分发送的数据报无法续传，重试只会发出错误的内容。
        let wrote_all = n == self.wr.len();
        self.wr.clear();
        self.flushed = true;

        let res = if wrote_all {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::Other,
                "failed to write entire datagram to socket",
            )
            .into())
        };

        Poll::Ready(res)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // UDP 无连接，关闭即「把尚未发送的数据刷干净」即可。
        ready!(self.poll_flush(cx))?;
        Poll::Ready(Ok(()))
    }
}

impl<C, T> UdpFramed<C, T>
where
    T: Borrow<UdpSocket>,
{
    /// 用给定的套接字与编解码器创建一个新的 `UdpFramed`。
    ///
    /// 详见类型级文档。初始状态下 `flushed = true`（无待发送数据）、`is_readable = false`
    /// （读缓冲尚无数据），`out_addr` 占位为 `0.0.0.0:0`，会在首次 `start_send` 时被覆盖。
    pub fn new(socket: T, codec: C) -> UdpFramed<C, T> {
        Self {
            socket,
            codec,
            out_addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), 0)),
            rd: BytesMut::with_capacity(INITIAL_RD_CAPACITY),
            wr: BytesMut::with_capacity(INITIAL_WR_CAPACITY),
            flushed: true,
            is_readable: false,
            current_addr: None,
        }
    }

    /// 返回对底层被包裹 I/O 套接字的引用。
    ///
    /// # Note
    ///
    /// 应避免直接改动底层数据流，否则可能破坏正在处理的帧序列。
    pub fn get_ref(&self) -> &T {
        &self.socket
    }

    /// 返回对底层被包裹 I/O 套接字的可变引用。
    ///
    /// # Note
    ///
    /// 应避免直接改动底层数据流，否则可能破坏正在处理的帧序列。
    pub fn get_mut(&mut self) -> &mut T {
        &mut self.socket
    }

    /// 返回对底层被包裹编解码器的引用。
    ///
    /// 注意：应避免直接改动底层编解码器，否则可能破坏正在处理的帧序列。
    pub fn codec(&self) -> &C {
        &self.codec
    }

    /// 返回对底层被包裹编解码器的可变引用。
    ///
    /// 注意：应避免直接改动底层编解码器，否则可能破坏正在处理的帧序列。
    pub fn codec_mut(&mut self) -> &mut C {
        &mut self.codec
    }

    /// 返回对读缓冲的引用。
    pub fn read_buffer(&self) -> &BytesMut {
        &self.rd
    }

    /// 返回对读缓冲的可变引用。
    pub fn read_buffer_mut(&mut self) -> &mut BytesMut {
        &mut self.rd
    }

    /// 消耗 `UdpFramed`，取回其底层的 I/O 套接字。
    pub fn into_inner(self) -> T {
        self.socket
    }
}
