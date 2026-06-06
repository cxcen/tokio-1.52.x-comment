use crate::codec::Framed;

use tokio::io::{AsyncRead, AsyncWrite};

use bytes::BytesMut;
use std::io;

/// 基于缓冲区的帧解码器 trait。
///
/// 在构造 [`Framed`] 或 [`FramedRead`] 时使用本 trait。`Decoder` 的实现从一个
/// 已经缓冲在 `src` 中的字节序列里，把数据解析为一连串 `Self::Item` 帧。它的核心
/// 职责是**确定帧边界**：判断缓冲区里目前是否已经攒够了一个完整帧，以及帧到哪里结束。
///
/// 实现可以在 `self` 上保存状态，从而实现有状态的流式解析器（例如长度前缀协议需要
/// 记住「当前正在等待多少字节的负载」）。但很多情况下解码器只是一个无字段的单元结构体
/// （如 `struct HttpDecoder`）。
///
/// # EOF 与可恢复数据源
///
/// 对某些底层数据源——典型的是文件和 FIFO——读到 0 字节（EOF）可能只是**暂时的**：
/// 之后仍可能有新数据写入并被读到。
///
/// 在到达 EOF 后，框架会反复调用 `decode_eof`，直到它通过返回 `Ok(None)` 表示
/// 「所有收尾帧都已吐出」。此后，只要没有真正读到新数据，对 [`Framed`] /
/// [`FramedRead`] 的重复读取都不会再调用 `decode` 或 `decode_eof`；只有在某次重试中
/// 底层确实读到了新数据，才会恢复调用。
///
/// 是否、以及如何处理「EOF 之后又恢复」这一事件，完全由解码器自己决定，例如：允许帧
/// 跨越 EOF 边界、在恢复后重新发出起始帧、或者干脆重置全部内部状态。
///
/// [`Framed`]: crate::codec::Framed
/// [`FramedRead`]: crate::codec::FramedRead
pub trait Decoder {
    /// 解码得到的帧类型。
    type Item;

    /// 不可恢复的帧解码错误类型。
    ///
    /// 注意区分：如果只是**单条消息**格式有误、但可以忽略它而不影响后续消息的处理，
    /// 那么把这次失败作为一个 `Item`（而非 `Error`）返回往往更合适——返回 `Error`
    /// 会被框架视为整条流损坏并就此终止。
    ///
    /// 要求实现 `From<io::Error>` 有两个原因：一是让本类型可以直接从 [`FramedRead`]
    /// 向上返回（底层读 I/O 会产生 `io::Error`）；二是让 `decode_eof` 的默认实现能在
    /// 「解码器未能消费完所有剩余数据」时构造并返回一个 `io::Error`。
    ///
    /// 若实现者不需要自定义错误，直接令 `type Error = io::Error` 即可。
    ///
    /// [`FramedRead`]: crate::codec::FramedRead
    type Error: From<io::Error>;

    /// 尝试从给定的字节缓冲区中解码出一个帧。
    ///
    /// [`FramedRead`] 在「有新字节就绪、可供解析」时调用本方法。`src` 是迄今为止
    /// 已读入的全部字节，实现据此判断缓冲区里是否已包含一个完整帧、并可将其取出返回。
    ///
    /// 三种典型情形：
    ///
    /// - **缓冲区中已有完整帧**：实现应把这些字节从 `src` 中移除并作为解码帧返回。
    ///   注意从 `BytesMut` 中移除字节（如 [`split_to`] / [`advance`]）通常并不真正
    ///   拷贝数据（`Bytes`/`BytesMut` 共享底层分配），所以多数情况下这是个高效操作。
    /// - **字节合法但帧尚未完整**：返回 `Ok(None)`，告诉 [`Framed`] 还需要读取更多
    ///   字节后再次调用本方法。
    /// - **字节非法/损坏**：返回 `Err(...)`，这会通知 [`Framed`] 该流已损坏、应当终止。
    ///   切勿仅仅因为「还没收齐一个完整帧」就返回错误——那种情况应返回 `Ok(None)`。
    ///
    /// 另外，传入的 `src` 可能为空：如果上一次 `decode` 把缓冲区里的字节全部消费完了，
    /// 框架仍会继续调用 `decode`，直到它返回 `Ok(None)`，以此确认确实需要再读更多字节。
    ///
    /// [`Framed`]: crate::codec::Framed
    /// [`FramedRead`]: crate::codec::FramedRead
    ///
    /// # 缓冲区容量管理
    ///
    /// 在返回之前，实现应当为后续的 `decode` 调用预先准备好足够的缓冲区容量；否则会
    /// 因频繁重分配而损失性能。
    ///
    /// 例如，当帧长度固定、或当前帧长度已可从帧头得知时，一种可行的容量管理策略是：
    ///
    /// ```no_run
    /// # use std::io;
    /// #
    /// # use bytes::BytesMut;
    /// # use tokio_util::codec::Decoder;
    /// #
    /// # struct MyCodec;
    /// #
    /// impl Decoder for MyCodec {
    ///     // ...
    ///     # type Item = BytesMut;
    ///     # type Error = io::Error;
    ///
    ///     fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
    ///         // ...
    ///
    ///         // 预留足够空间以读完当前帧。
    ///         let current_frame_len: usize = 1000; // 示例值。
    ///         // 以及读取下一帧帧头所需的空间。
    ///         let next_frame_header_len: usize = 10; // 示例值。
    ///         src.reserve(current_frame_len + next_frame_header_len);
    ///
    ///         return Ok(None);
    ///     }
    /// }
    /// ```
    ///
    /// 理想的容量管理策略应同时最小化「重分配次数」和「过度分配」。
    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error>;

    /// 当底层 I/O 已无更多字节可读（EOF）时调用的方法，带默认实现。
    ///
    /// 默认实现先调用一次 `decode`；如果 `decode` 在 `buf` 中**仍有未消费数据**的情况下
    /// 返回了 `Ok(None)`，默认实现会返回一个 `io::Error`（"bytes remaining on stream"），
    /// 因为到达流末尾后还残留无法解析的字节通常意味着出现了截断的半个帧。
    ///
    /// 通常无需重写本方法，除非：协议在流末尾的分帧规则不同；或者你需要在可恢复的数据源上
    /// 构造**跨越 EOF 边界**的帧。
    ///
    /// 与 `decode` 类似，`buf` 可能为空：若上一次 `decode_eof` 消费完了全部字节，框架仍会
    /// 反复调用 `decode_eof`，直到它返回 `None` 表示再无帧可吐出。该行为支持返回那些
    /// 「并非由入站数据驱动」的收尾帧（finalization frames）。
    ///
    /// 一旦返回了 `None`，在「尝试恢复流且底层确实读到了新数据」之前，`decode_eof`
    /// 不会再被调用。
    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        match self.decode(buf)? {
            Some(frame) => Ok(Some(frame)),
            None => {
                if buf.is_empty() {
                    Ok(None)
                } else {
                    Err(io::Error::new(io::ErrorKind::Other, "bytes remaining on stream").into())
                }
            }
        }
    }

    /// 为该 `Io` 对象提供 [`Stream`] 与 [`Sink`] 接口，使用 `Decoder` 解码读入、
    /// 用 `Encoder` 编码写出原始数据。
    ///
    /// 裸 I/O 对象以字节序列为单位工作，而上层代码通常希望把字节归整为有意义的块——
    /// 即「帧」。本方法在 I/O 对象之上叠加一层分帧逻辑，借助编解码 trait 完成消息帧的
    /// 编码与解码。注意入站帧类型与出站帧类型可以互不相同。
    ///
    /// 本函数返回**同时**实现 [`Stream`] 和 [`Sink`] 的单个对象；把读写合并到一个对象上，
    /// 在叠加诸如 gzip 或 TLS 这类「既要读又要写底层」的层时往往很方便。
    ///
    /// 如果你更希望分别操作流和汇，可以对返回的 [`Framed`] 调用 `split`，将其拆成
    /// 独立的两个对象，从而更容易各自交互。
    ///
    /// [`Stream`]: futures_core::Stream
    /// [`Sink`]: futures_sink::Sink
    /// [`Framed`]: crate::codec::Framed
    fn framed<T: AsyncRead + AsyncWrite + Sized>(self, io: T) -> Framed<T, Self>
    where
        Self: Sized,
    {
        Framed::new(io, self)
    }
}
