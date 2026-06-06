use crate::codec::decoder::Decoder;
use crate::codec::encoder::Encoder;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::{cmp, fmt, io, str};

const DEFAULT_SEEK_DELIMITERS: &[u8] = b",;\n\r";
const DEFAULT_SEQUENCE_WRITER: &[u8] = b",";
/// 一个 [`Decoder`] / [`Encoder`] 实现：按「给定分隔符集合中的任意一个字符」把数据切分成块。
///
/// 与 `LinesCodec` 只认 `\n` 不同，本编解码器接受**一组**分隔符——只要遇到其中任意一个字节，
/// 就在该处断开一块。解码产出的是 [`Bytes`]（不强制 UTF-8 校验）。编码时则在每块之后追加
/// 一段固定的「序列写出分隔符」(`sequence_writer`)。
///
/// [`Decoder`]: crate::codec::Decoder
/// [`Encoder`]: crate::codec::Encoder
///
/// # 示例
/// 解码一段包含多种不同分隔符的字节串。
///
/// [`BytesMut`]: bytes::BytesMut
/// [`Error`]: std::io::Error
///
/// ```
/// use tokio_util::codec::{AnyDelimiterCodec, Decoder};
/// use bytes::{BufMut, BytesMut};
///
/// #
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), std::io::Error> {
/// let mut codec = AnyDelimiterCodec::new(b",;\r\n".to_vec(),b";".to_vec());
/// let buf = &mut BytesMut::new();
/// buf.reserve(200);
/// buf.put_slice(b"chunk 1,chunk 2;chunk 3\n\r");
/// assert_eq!("chunk 1", codec.decode(buf).unwrap().unwrap());
/// assert_eq!("chunk 2", codec.decode(buf).unwrap().unwrap());
/// assert_eq!("chunk 3", codec.decode(buf).unwrap().unwrap());
/// assert_eq!("", codec.decode(buf).unwrap().unwrap());
/// assert_eq!(None, codec.decode(buf).unwrap());
/// # Ok(())
/// # }
/// ```
///
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct AnyDelimiterCodec {
    // 下次搜索分隔符时应从缓冲区的哪个下标开始检查（搜索优化用）。
    // 例如：若以 `abc` 调用 `decode` 而分隔符是 `{}`，这里会记成 `3`，因为下标 3
    // 是下一个待检查的位置。等下次以 `abcde}` 调用时，方法只需检查 `de}`，
    // 不必重新扫描已看过的 `abc`。
    next_index: usize,

    /// 单块允许的最大长度。若为 `usize::MAX`，则一直读到遇见分隔符为止（无上限）。
    max_length: usize,

    /// 当前是否正处于「丢弃一块剩余部分」的状态——即某块已超过长度上限，正在把它
    /// 余下的字节一直丢弃到下一个分隔符为止。
    is_discarding: bool,

    /// 解码时用于搜索的分隔符字节集合；命中其中任意一个字节即视为块边界。
    seek_delimiters: Vec<u8>,

    /// 编码时追加在每块之后的分隔符字节序列。
    sequence_writer: Vec<u8>,
}

impl AnyDelimiterCodec {
    /// 返回一个用于按分隔符切块的 `AnyDelimiterCodec`。
    ///
    /// # 注意
    ///
    /// 这样构造出的 `AnyDelimiterCodec` 对单块缓冲长度**没有上限**。关于为何这可能
    /// 是安全隐患，参见 [`new_with_max_length`] 的文档。
    ///
    /// [`new_with_max_length`]: crate::codec::AnyDelimiterCodec::new_with_max_length()
    pub fn new(seek_delimiters: Vec<u8>, sequence_writer: Vec<u8>) -> AnyDelimiterCodec {
        AnyDelimiterCodec {
            next_index: 0,
            max_length: usize::MAX,
            is_discarding: false,
            seek_delimiters,
            sequence_writer,
        }
    }

    /// 返回一个带「单块最大长度」限制的 `AnyDelimiterCodec`。
    ///
    /// 设置该限制后，当某一块超过长度上限时，`AnyDelimiterCodec::decode` 会返回
    /// [`AnyDelimiterCodecError`]。其后的若干次调用会从该块中持续丢弃至多 `limit`
    /// 字节，直到遇到分隔符；在「超限的那一块」被完整丢弃之前，这些调用一律返回
    /// `None`。该块被丢尽之后，`decode` 恢复正常工作。
    ///
    /// # 注意
    ///
    /// 凡是会接触不可信输入的 `AnyDelimiterCodec`，都强烈建议设置长度上限。否则，存放
    /// 「当前正在读取的块」的缓冲区大小是无界的：攻击者可以持续发送不含任何分隔符的数据，
    /// 迫使内存无限增长（拒绝服务）。
    ///
    /// [`AnyDelimiterCodecError`]: crate::codec::AnyDelimiterCodecError
    pub fn new_with_max_length(
        seek_delimiters: Vec<u8>,
        sequence_writer: Vec<u8>,
        max_length: usize,
    ) -> Self {
        AnyDelimiterCodec {
            max_length,
            ..AnyDelimiterCodec::new(seek_delimiters, sequence_writer)
        }
    }

    /// 返回解码时的单块最大长度。
    ///
    /// ```
    /// use std::usize;
    /// use tokio_util::codec::AnyDelimiterCodec;
    ///
    /// let codec = AnyDelimiterCodec::new(b",;\n".to_vec(), b";".to_vec());
    /// assert_eq!(codec.max_length(), usize::MAX);
    /// ```
    /// ```
    /// use tokio_util::codec::AnyDelimiterCodec;
    ///
    /// let codec = AnyDelimiterCodec::new_with_max_length(b",;\n".to_vec(), b";".to_vec(), 256);
    /// assert_eq!(codec.max_length(), 256);
    /// ```
    pub fn max_length(&self) -> usize {
        self.max_length
    }
}

impl Decoder for AnyDelimiterCodec {
    type Item = Bytes;
    type Error = AnyDelimiterCodecError;

    fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<Bytes>, AnyDelimiterCodecError> {
        loop {
            // 确定本次在缓冲区中搜索分隔符的上界：若设置了 max_length，则最多搜索到
            // `max_length + 1`（多看一位以便检测「超限」），否则搜索到缓冲区末尾。
            let read_to = cmp::min(self.max_length.saturating_add(1), buf.len());

            let new_chunk_offset = buf[self.next_index..read_to]
                .iter()
                .position(|b| self.seek_delimiters.contains(b));

            match (self.is_discarding, new_chunk_offset) {
                (true, Some(offset)) => {
                    // 处于丢弃状态且找到了分隔符：把直到该分隔符（含）的字节全部丢弃，
                    // 然后退出丢弃状态。下一轮循环将恢复正常读取一块。
                    buf.advance(offset + self.next_index + 1);
                    self.is_discarding = false;
                    self.next_index = 0;
                }
                (true, None) => {
                    // 处于丢弃状态但没找到分隔符：把已检查过的字节全部丢弃。下一轮继续
                    // 丢弃（至多 max_len 字节），直到找到分隔符为止。
                    buf.advance(read_to);
                    self.next_index = 0;
                    if buf.is_empty() {
                        return Ok(None);
                    }
                }
                (false, Some(offset)) => {
                    // 找到了一块！
                    let new_chunk_index = offset + self.next_index;
                    self.next_index = 0;
                    // split_to 取出含分隔符在内的这一块，再 truncate 掉末尾的分隔符字节，
                    // 然后 freeze 成不可变的 `Bytes` 返回（零拷贝，共享底层分配）。
                    let mut chunk = buf.split_to(new_chunk_index + 1);
                    chunk.truncate(chunk.len() - 1);
                    let chunk = chunk.freeze();
                    return Ok(Some(chunk));
                }
                (false, None) if buf.len() > self.max_length => {
                    // 已读到长度上限仍未发现分隔符：返回错误，并在下一次调用时进入丢弃
                    // 状态，把这条超长块的剩余部分丢弃掉。
                    self.is_discarding = true;
                    return Err(AnyDelimiterCodecError::MaxChunkLengthExceeded);
                }
                (false, None) => {
                    // 既没凑齐一块也没到长度上限：记下当前进度，下次调用从这里继续搜索，
                    // 并返回 None 以请求更多数据。
                    self.next_index = read_to;
                    return Ok(None);
                }
            }
        }
    }

    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Bytes>, AnyDelimiterCodecError> {
        Ok(match self.decode(buf)? {
            Some(frame) => Some(frame),
            None => {
                // 流已结束、却没有以分隔符收尾：把缓冲区中剩余的数据作为最后一块返回。
                if buf.is_empty() {
                    None
                } else {
                    let chunk = buf.split_to(buf.len());
                    self.next_index = 0;
                    Some(chunk.freeze())
                }
            }
        })
    }
}

impl<T> Encoder<T> for AnyDelimiterCodec
where
    T: AsRef<str>,
{
    type Error = AnyDelimiterCodecError;

    fn encode(&mut self, chunk: T, buf: &mut BytesMut) -> Result<(), AnyDelimiterCodecError> {
        let chunk = chunk.as_ref();
        // 预留「块内容 + 序列写出分隔符」的空间，避免两次写入各触发一次重分配。
        buf.reserve(chunk.len() + self.sequence_writer.len());
        buf.put(chunk.as_bytes());
        buf.put(self.sequence_writer.as_ref());

        Ok(())
    }
}

impl Default for AnyDelimiterCodec {
    fn default() -> Self {
        Self::new(
            DEFAULT_SEEK_DELIMITERS.to_vec(),
            DEFAULT_SEQUENCE_WRITER.to_vec(),
        )
    }
}

/// 编码或解码一块数据时发生的错误。
#[derive(Debug)]
pub enum AnyDelimiterCodecError {
    /// 超过了单块最大长度限制。
    MaxChunkLengthExceeded,
    /// 发生了底层 I/O 错误。
    Io(io::Error),
}

impl fmt::Display for AnyDelimiterCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AnyDelimiterCodecError::MaxChunkLengthExceeded => {
                write!(f, "max chunk length exceeded")
            }
            AnyDelimiterCodecError::Io(e) => write!(f, "{e}"),
        }
    }
}

impl From<io::Error> for AnyDelimiterCodecError {
    fn from(e: io::Error) -> AnyDelimiterCodecError {
        AnyDelimiterCodecError::Io(e)
    }
}

impl std::error::Error for AnyDelimiterCodecError {}
