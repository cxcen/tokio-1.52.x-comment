use bytes::BytesMut;
use std::io;

/// 将消息（帧）序列化为字节的编码器 trait，与 [`FramedWrite`] 配合使用。
///
/// `Encoder<Item>` 描述「如何把一个 `Item` 追加写入字节缓冲区」。它是 `Decoder`
/// 的对偶：`Decoder` 负责把字节流拆成帧，`Encoder` 负责把帧拼回字节流。
///
/// 注意 trait 在 `Item` 上泛型，因此同一个编码器类型可以为多种不同的输入类型
/// 分别实现 `Encoder`（例如 `BytesCodec` 同时实现了 `Encoder<Bytes>` 和
/// `Encoder<BytesMut>`）。编码器也可以在 `self` 上保存状态，实现有状态的流式编码。
///
/// [`FramedWrite`]: crate::codec::FramedWrite
pub trait Encoder<Item> {
    /// 编码过程中产生的错误类型。
    ///
    /// 要求实现 `From<io::Error>`：[`FramedWrite`] 在向底层 I/O 写出缓冲区时
    /// 会产生 `io::Error`，约束 `From<io::Error>` 让它可以把这些 I/O 错误统一
    /// 转换为本类型并直接向上返回，无需额外包装。若实现者不需要自定义错误，
    /// 可直接令 `type Error = io::Error`。
    ///
    /// [`FramedWrite`]: crate::codec::FramedWrite
    type Error: From<io::Error>;

    /// 将一个帧编码并追加写入到给定缓冲区中。
    ///
    /// 本方法把 `item` 编码后写入 `dst`。`dst` 是 [`FramedWrite`] 内部持有的写缓冲区，
    /// 其中的内容会在底层 I/O 可写时被陆续刷出。
    ///
    /// 关键约定：`dst` 中**可能已经包含尚未写出的数据**（来自之前编码但还没刷完的帧），
    /// 因此实现必须把新帧**追加**到已有内容之后，绝不能覆盖或清空 `dst`。
    /// 实现通常应先 `dst.reserve(...)` 预留足够容量以减少重分配，再写入帧头与负载。
    ///
    /// [`FramedWrite`]: crate::codec::FramedWrite
    fn encode(&mut self, item: Item, dst: &mut BytesMut) -> Result<(), Self::Error>;
}
