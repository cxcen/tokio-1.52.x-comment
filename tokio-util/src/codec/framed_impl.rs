use crate::codec::decoder::Decoder;
use crate::codec::encoder::Encoder;

use futures_core::Stream;
use tokio::io::{AsyncRead, AsyncWrite};

use bytes::BytesMut;
use futures_sink::Sink;
use pin_project_lite::pin_project;
use std::borrow::{Borrow, BorrowMut};
use std::io;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

pin_project! {
    // 所有 Framed / FramedRead / FramedWrite 的共享内部实现。
    //
    // `T` 是底层 I/O（AsyncRead / AsyncWrite），`U` 是编解码器，`State` 是分帧状态：
    // - FramedRead  使用 `ReadFrame`（只读状态）；
    // - FramedWrite 使用 `WriteFrame`（只写状态）；
    // - Framed      使用 `RWFrames`（读写状态合一）。
    // Stream / Sink 的实现通过 `Borrow<ReadFrame>` / `Borrow<WriteFrame>` 约束来按需
    // 借用各自关心的那一半状态，从而让三种包装类型复用同一份 poll 逻辑。
    #[derive(Debug)]
    pub(crate) struct FramedImpl<T, U, State> {
        #[pin]
        pub(crate) inner: T,
        pub(crate) state: State,
        pub(crate) codec: U,
    }
}

// 读写缓冲区的默认初始容量：8 KiB。
const INITIAL_CAPACITY: usize = 8 * 1024;

// 读侧分帧状态。
#[derive(Debug)]
pub(crate) struct ReadFrame {
    // 底层 I/O 是否已读到 EOF（0 字节）。注意 EOF 对可恢复数据源可能只是暂时的。
    pub(crate) eof: bool,
    // 缓冲区是否「可能含有可解析的帧」，决定下一步是去解码还是去读更多数据。
    pub(crate) is_readable: bool,
    // 已读入但尚未解析成帧的字节。
    pub(crate) buffer: BytesMut,
    // 解码器是否刚刚返回过错误（见 issue #3976：出错后需先返回一次 None 再结束）。
    pub(crate) has_errored: bool,
}

// 写侧分帧状态。
pub(crate) struct WriteFrame {
    // 已编码但尚未写出到底层 I/O 的字节。
    pub(crate) buffer: BytesMut,
    // 背压阈值：当写缓冲区长度达到该值时，`poll_ready` 会先尝试刷出而不是立即接收新帧。
    pub(crate) backpressure_boundary: usize,
}

// 读写合一状态，供同时充当 Stream + Sink 的 `Framed` 使用。
#[derive(Default)]
pub(crate) struct RWFrames {
    pub(crate) read: ReadFrame,
    pub(crate) write: WriteFrame,
}

impl Default for ReadFrame {
    fn default() -> Self {
        Self {
            eof: false,
            is_readable: false,
            buffer: BytesMut::with_capacity(INITIAL_CAPACITY),
            has_errored: false,
        }
    }
}

impl Default for WriteFrame {
    fn default() -> Self {
        Self {
            buffer: BytesMut::with_capacity(INITIAL_CAPACITY),
            backpressure_boundary: INITIAL_CAPACITY,
        }
    }
}

impl From<BytesMut> for ReadFrame {
    fn from(mut buffer: BytesMut) -> Self {
        // 从一段现有缓冲区重建读状态（如 `Framed::from_parts`）。若其中已有数据，则
        // 直接标记为可读，以便首次 poll 就尝试解码这些遗留字节。
        let is_readable = !buffer.is_empty();
        let size = buffer.capacity();
        // 至少把容量补足到 INITIAL_CAPACITY，保证后续读取有足够空间、减少早期重分配。
        if size < INITIAL_CAPACITY {
            buffer.reserve(INITIAL_CAPACITY - size);
        }

        Self {
            buffer,
            is_readable,
            eof: false,
            has_errored: false,
        }
    }
}

impl From<BytesMut> for WriteFrame {
    fn from(mut buffer: BytesMut) -> Self {
        // 从一段现有缓冲区重建写状态；同样把容量补足到 INITIAL_CAPACITY。
        let size = buffer.capacity();
        if size < INITIAL_CAPACITY {
            buffer.reserve(INITIAL_CAPACITY - size);
        }

        Self {
            buffer,
            backpressure_boundary: INITIAL_CAPACITY,
        }
    }
}

// 下面四个 Borrow / BorrowMut 实现让 `RWFrames` 既能被当作 `ReadFrame` 借用、也能被
// 当作 `WriteFrame` 借用。正是这一层抽象使得 Stream 实现（只需 `BorrowMut<ReadFrame>`）
// 与 Sink 实现（只需 `BorrowMut<WriteFrame>`）可以同时作用于 `RWFrames`，而对
// `FramedRead` / `FramedWrite` 又能分别只持有单侧状态。
impl Borrow<ReadFrame> for RWFrames {
    fn borrow(&self) -> &ReadFrame {
        &self.read
    }
}
impl BorrowMut<ReadFrame> for RWFrames {
    fn borrow_mut(&mut self) -> &mut ReadFrame {
        &mut self.read
    }
}
impl Borrow<WriteFrame> for RWFrames {
    fn borrow(&self) -> &WriteFrame {
        &self.write
    }
}
impl BorrowMut<WriteFrame> for RWFrames {
    fn borrow_mut(&mut self) -> &mut WriteFrame {
        &mut self.write
    }
}
impl<T, U, R> Stream for FramedImpl<T, U, R>
where
    T: AsyncRead,
    U: Decoder,
    R: BorrowMut<ReadFrame>,
{
    type Item = Result<U::Item, U::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        use crate::util::poll_read_buf;

        let mut pinned = self.project();
        let state: &mut ReadFrame = pinned.state.borrow_mut();
        // 下面的循环实现了一个状态机，每个状态对应 `is_readable` / `eof` / `has_errored`
        // 三个标志的某种组合。状态在循环各次进入之间持续保留，大多数状态转移发生在
        // 「return 的同时」。
        //
        // 初始状态为 `reading`（读取中）。
        //
        // | 状态    | eof   | is_readable | has_errored |
        // |---------|-------|-------------|-------------|
        // | reading | false | false       | false       |
        // | framing | false | true        | false       |
        // | pausing | true  | true        | false       |
        // | paused  | true  | false       | false       |
        // | errored | <任意> | <任意>      | true        |
        //
        // 各状态含义：
        // - reading（读取中）：缓冲区里没有现成可解析的帧，需向底层读更多数据。
        // - framing（分帧中）：读到了 n>0 字节，反复调用 `decode` 把缓冲区拆成帧。
        // - pausing（暂停中）：底层已 EOF，但仍可能有「收尾帧」，反复调用 `decode_eof`。
        // - paused（已暂停）：EOF 且收尾帧已全部吐出；可恢复源若再读到数据会重新转入 framing。
        // - errored（出错）：解码或读取返回了 Err；先返回该错误，下次再返回一个 None。
        //                                                       `decode_eof` returns Err
        //                                          ┌────────────────────────────────────────────────────────┐
        //                   `decode_eof` returns   │                                                        │
        //                             `Ok(Some)`   │                                                        │
        //                                 ┌─────┐  │     `decode_eof` returns               After returning │
        //                Read 0 bytes     ├─────▼──┴┐    `Ok(None)`          ┌────────┐ ◄───┐ `None`    ┌───▼─────┐
        //               ┌────────────────►│ Pausing ├───────────────────────►│ Paused ├─┐   └───────────┤ Errored │
        //               │                 └─────────┘                        └─┬──▲───┘ │               └───▲───▲─┘
        // Pending read  │                                                      │  │     │                   │   │
        //     ┌──────┐  │            `decode` returns `Some`                   │  └─────┘                   │   │
        //     │      │  │                   ┌──────┐                           │  Pending                   │   │
        //     │ ┌────▼──┴─┐ Read n>0 bytes ┌┴──────▼─┐     read n>0 bytes      │  read                      │   │
        //     └─┤ Reading ├───────────────►│ Framing │◄────────────────────────┘                            │   │
        //       └──┬─▲────┘                └─────┬──┬┘                                                      │   │
        //          │ │                           │  │                 `decode` returns Err                  │   │
        //          │ └───decode` returns `None`──┘  └───────────────────────────────────────────────────────┘   │
        //          │                             read returns Err                                               │
        //          └────────────────────────────────────────────────────────────────────────────────────────────┘
        loop {
            // 如果底层解码器之前返回过错误，则在此返回 `None` 并复位标志。
            // 这样做是为了让出错后的 Stream 表现为「正常结束」而非反复触发错误。
            // 详见：https://github.com/tokio-rs/tokio/issues/3976
            if state.has_errored {
                // 状态转移：has_errored -> paused
                trace!("Returning None and setting paused");
                state.is_readable = false;
                state.has_errored = false;
                return Poll::Ready(None);
            }

            // 当缓冲区「可读」（可能含有可作为帧或收尾帧消费的数据）时，反复调用
            // `decode` 或 `decode_eof`。两者都以返回 `None` 来表示「暂无这样的数据」。
            //
            // 若 `decode` 取不出帧、且上游已返回 EOF，则改由 `decode_eof` 尝试把剩余
            // 字节解码为收尾帧。
            //
            // 若底层 AsyncRead 是可恢复的，我们允许在 EOF 后继续读取，但必须先把本次
            // EOF 关联的所有 `decode_eof` 帧吐完；并且，在 EOF 之后的重试读取里，除非
            // 真的又读到了新数据，否则不再发出任何 `decode_eof` 帧。
            if state.is_readable {
                // pausing 或 framing
                if state.eof {
                    // pausing：已 EOF，调用 decode_eof 收尾。
                    let frame = pinned.codec.decode_eof(&mut state.buffer).map_err(|err| {
                        trace!("Got an error, going to errored state");
                        state.has_errored = true;
                        err
                    })?;
                    if frame.is_none() {
                        state.is_readable = false; // 准备 pausing -> paused
                    }
                    // 隐式 pausing -> pausing（还有收尾帧）或 pausing -> paused（已吐完）
                    return Poll::Ready(frame.map(Ok));
                }

                // framing：尚未 EOF，正常解码一帧。
                trace!("attempting to decode a frame");

                if let Some(frame) = pinned.codec.decode(&mut state.buffer).map_err(|op| {
                    trace!("Got an error, going to errored state");
                    state.has_errored = true;
                    op
                })? {
                    trace!("frame decoded from buffer");
                    // 隐式 framing -> framing：成功产出一帧，下次 poll 仍从 framing 进入。
                    return Poll::Ready(Some(Ok(frame)));
                }

                // 缓冲区里暂时凑不出帧：framing -> reading，转去读更多数据。
                state.is_readable = false;
            }
            // reading 或 paused
            // 还无法组装出帧，于是尝试读取更多数据后重试。
            // 先确保缓冲区至少有 1 字节空间可写——否则 `read_buf` 可能因「无空间」而返回
            // 读到 0 字节，被误判为 EOF。
            state.buffer.reserve(1);
            #[allow(clippy::blocks_in_conditions)]
            let bytect = match poll_read_buf(pinned.inner.as_mut(), cx, &mut state.buffer).map_err(
                |err| {
                    trace!("Got an error, going to errored state");
                    state.has_errored = true;
                    err
                },
            )? {
                Poll::Ready(ct) => ct,
                // 隐式 reading -> reading 或 paused -> paused：底层尚无数据，向上传播 Pending。
                Poll::Pending => return Poll::Pending,
            };
            if bytect == 0 {
                if state.eof {
                    // 我们本就处于 EOF，且能走到这条路径说明 is_readable 已为 false，
                    // 即 `decode_eof` 收尾也已完成，因此直接返回 `None`。
                    // 隐式 paused -> paused
                    return Poll::Ready(None);
                }
                // 首次读到 0 字节：准备 reading -> paused（标记 EOF）。
                state.eof = true;
            } else {
                // 读到了 n>0 字节：准备 paused -> framing，或在 reading 内 noop 后转 framing。
                state.eof = false;
            }

            // paused -> framing，或 reading -> framing，或 reading -> pausing。
            state.is_readable = true;
        }
    }
}

impl<T, I, U, W> Sink<I> for FramedImpl<T, U, W>
where
    T: AsyncWrite,
    U: Encoder<I>,
    U::Error: From<io::Error>,
    W: BorrowMut<WriteFrame>,
{
    type Error = U::Error;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // 背压：仅当写缓冲区已堆积到 backpressure_boundary 时才先尝试刷出，迫使调用方
        // 在底层写就绪前无法继续塞入新帧；否则立即就绪，允许继续 start_send。
        if self.state.borrow().buffer.len() >= self.state.borrow().backpressure_boundary {
            self.as_mut().poll_flush(cx)
        } else {
            Poll::Ready(Ok(()))
        }
    }

    fn start_send(self: Pin<&mut Self>, item: I) -> Result<(), Self::Error> {
        // 仅把帧编码进写缓冲区，并不立即写出底层 I/O；真正的写出发生在 poll_flush。
        let pinned = self.project();
        pinned
            .codec
            .encode(item, &mut pinned.state.borrow_mut().buffer)?;
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        use crate::util::poll_write_buf;
        trace!("flushing framed transport");
        let mut pinned = self.project();

        // 循环把写缓冲区中的字节写入底层 I/O，直到缓冲区清空。poll_write_buf 在底层
        // 写入后会自行 advance 已写出的部分，因此每轮重新检查 is_empty 即可。
        while !pinned.state.borrow_mut().buffer.is_empty() {
            let WriteFrame { buffer, .. } = pinned.state.borrow_mut();
            trace!(remaining = buffer.len(), "writing;");

            let n = ready!(poll_write_buf(pinned.inner.as_mut(), cx, buffer))?;

            // 底层报告写出 0 字节却仍有数据待写，说明无法继续推进，按 WriteZero 处理，
            // 避免陷入空转死循环。
            if n == 0 {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "failed to \
                     write frame to transport",
                )
                .into()));
            }
        }

        // 缓冲区已排空，再请求底层 I/O 自身 flush（例如清空其内部缓冲）。
        ready!(pinned.inner.poll_flush(cx))?;

        trace!("framed transport flushed");
        Poll::Ready(Ok(()))
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // 关闭前先把所有缓冲数据刷出，再关闭（shutdown）底层写半边。
        ready!(self.as_mut().poll_flush(cx))?;
        ready!(self.project().inner.poll_shutdown(cx))?;

        Poll::Ready(Ok(()))
    }
}
