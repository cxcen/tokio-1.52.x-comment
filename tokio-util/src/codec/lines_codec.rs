use crate::codec::decoder::Decoder;
use crate::codec::encoder::Encoder;

use bytes::{Buf, BufMut, BytesMut};
use std::{cmp, fmt, io, str};

/// 一个按「行」拆分数据的 [`Decoder`] / [`Encoder`] 实现。
///
/// 在所有平台上都以 `\n` 字符作为行结束符。解码时若行尾还带有 `\r`（即 `\r\n`），
/// 会一并去除尾部的 `\r`；解码结果要求是合法的 UTF-8，否则返回错误。
///
/// [`Decoder`]: crate::codec::Decoder
/// [`Encoder`]: crate::codec::Encoder
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct LinesCodec {
    // 下次搜索 `\n` 时应从缓冲区的哪个下标开始检查（搜索优化用）。
    // 例如：若上一次以 `abc` 调用 `decode` 但没找到换行，这里会记成 `3`，因为下标 3
    // 是下一个待检查的位置。等下次以 `abcde\n` 调用 `decode` 时，方法只需检查 `de\n`，
    // 不必重新扫描已经看过的 `abc`。
    next_index: usize,

    /// 单行允许的最大长度。若为 `usize::MAX`，则一直读到遇见 `\n` 为止（无上限）。
    max_length: usize,

    /// 当前是否正处于「丢弃一行剩余部分」的状态——即某行已超过长度上限，正在把它
    /// 余下的字节一直丢弃到下一个换行符为止。
    is_discarding: bool,
}

impl LinesCodec {
    /// 返回一个用于按行拆分数据的 `LinesCodec`。
    ///
    /// # 注意
    ///
    /// 这样构造出的 `LinesCodec` 对单行缓冲长度**没有上限**。关于为何这可能是安全隐患，
    /// 参见 [`new_with_max_length`] 的文档。
    ///
    /// [`new_with_max_length`]: crate::codec::LinesCodec::new_with_max_length()
    pub fn new() -> LinesCodec {
        LinesCodec {
            next_index: 0,
            max_length: usize::MAX,
            is_discarding: false,
        }
    }

    /// 返回一个带「单行最大长度」限制的 `LinesCodec`。
    ///
    /// 设置该限制后，当某一行超过长度上限时，`LinesCodec::decode` 会返回
    /// [`LinesCodecError`]。其后的若干次调用会从该行中持续丢弃字节，直到遇到换行符；
    /// 在「超限的那一行」被完整丢弃之前，这些调用一律返回 `None`。该行被丢尽之后，
    /// `decode` 恢复正常工作。
    ///
    /// # 注意
    ///
    /// 凡是会接触不可信输入的 `LinesCodec`，都强烈建议设置长度上限。否则，存放「当前
    /// 正在读取的行」的缓冲区大小是无界的：攻击者可以持续发送不含任何 `\n` 的数据，
    /// 迫使内存无限增长（拒绝服务）。
    ///
    /// [`LinesCodecError`]: crate::codec::LinesCodecError
    pub fn new_with_max_length(max_length: usize) -> Self {
        LinesCodec {
            max_length,
            ..LinesCodec::new()
        }
    }

    /// 返回解码时的单行最大长度。
    ///
    /// ```
    /// use std::usize;
    /// use tokio_util::codec::LinesCodec;
    ///
    /// let codec = LinesCodec::new();
    /// assert_eq!(codec.max_length(), usize::MAX);
    /// ```
    /// ```
    /// use tokio_util::codec::LinesCodec;
    ///
    /// let codec = LinesCodec::new_with_max_length(256);
    /// assert_eq!(codec.max_length(), 256);
    /// ```
    pub fn max_length(&self) -> usize {
        self.max_length
    }
}

// 把字节切片解释为 UTF-8 字符串；非法 UTF-8 时返回 `InvalidData` 错误。
fn utf8(buf: &[u8]) -> Result<&str, io::Error> {
    str::from_utf8(buf)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "Unable to decode input as UTF8"))
}

// 若切片以 `\r` 结尾，则去掉这个尾部回车（用于把 `\r\n` 行尾归一为 `\n`）；否则原样返回。
fn without_carriage_return(s: &[u8]) -> &[u8] {
    if let Some(&b'\r') = s.last() {
        &s[..s.len() - 1]
    } else {
        s
    }
}

impl Decoder for LinesCodec {
    type Item = String;
    type Error = LinesCodecError;

    fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<String>, LinesCodecError> {
        loop {
            // 确定本次在缓冲区中搜索换行符的上界：若设置了 max_length，则最多搜索到
            // `max_length + 1`（多看一位以便检测「超限」），否则搜索到缓冲区末尾。
            let read_to = cmp::min(self.max_length.saturating_add(1), buf.len());

            let newline_offset = buf[self.next_index..read_to]
                .iter()
                .position(|b| *b == b'\n');

            match (self.is_discarding, newline_offset) {
                (true, Some(offset)) => {
                    // 处于丢弃状态且找到了换行：把直到该换行（含）的字节全部丢弃，然后
                    // 退出丢弃状态。下一轮循环将恢复正常读取一行。
                    buf.advance(offset + self.next_index + 1);
                    self.is_discarding = false;
                    self.next_index = 0;
                }
                (true, None) => {
                    // 处于丢弃状态但没找到换行：把已检查过的字节全部丢弃。下一轮继续
                    // 丢弃（至多 max_len 字节），直到找到换行为止。
                    buf.advance(read_to);
                    self.next_index = 0;
                    if buf.is_empty() {
                        return Ok(None);
                    }
                }
                (false, Some(offset)) => {
                    // 找到了一整行！
                    let newline_index = offset + self.next_index;
                    self.next_index = 0;
                    // split_to 取出含换行符在内的这一行，随后切掉末尾的 `\n`，再去掉可能
                    // 存在的 `\r`，最后校验为合法 UTF-8 并转成 String。
                    let line = buf.split_to(newline_index + 1);
                    let line = &line[..line.len() - 1];
                    let line = without_carriage_return(line);
                    let line = utf8(line)?;
                    return Ok(Some(line.to_string()));
                }
                (false, None) if buf.len() > self.max_length => {
                    // 已读到长度上限仍未发现换行：返回错误，并在下一次调用时进入丢弃状态，
                    // 把这条超长行剩余部分丢弃掉。
                    self.is_discarding = true;
                    return Err(LinesCodecError::MaxLineLengthExceeded);
                }
                (false, None) => {
                    // 既没凑齐一行也没到长度上限：记下当前进度，下次调用从这里继续搜索，
                    // 并返回 None 以请求更多数据。
                    self.next_index = read_to;
                    return Ok(None);
                }
            }
        }
    }

    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<String>, LinesCodecError> {
        Ok(match self.decode(buf)? {
            Some(frame) => Some(frame),
            None => {
                self.next_index = 0;
                // 流已结束、却没有以换行符收尾：把缓冲区中剩余的数据作为最后一行返回。
                // 注意：若缓冲区为空、或仅剩一个孤立的 `\r`，则视为没有更多行，返回 None。
                if buf.is_empty() || buf == &b"\r"[..] {
                    None
                } else {
                    let line = buf.split_to(buf.len());
                    let line = without_carriage_return(&line);
                    let line = utf8(line)?;
                    Some(line.to_string())
                }
            }
        })
    }
}

impl<T> Encoder<T> for LinesCodec
where
    T: AsRef<str>,
{
    type Error = LinesCodecError;

    fn encode(&mut self, line: T, buf: &mut BytesMut) -> Result<(), LinesCodecError> {
        let line = line.as_ref();
        // 预留「行内容 + 1 字节换行符」的空间，避免两次写入各触发一次重分配。
        buf.reserve(line.len() + 1);
        buf.put(line.as_bytes());
        buf.put_u8(b'\n');
        Ok(())
    }
}

impl Default for LinesCodec {
    fn default() -> Self {
        Self::new()
    }
}

/// 编码或解码一行时发生的错误。
#[derive(Debug)]
pub enum LinesCodecError {
    /// 超过了单行最大长度限制。
    MaxLineLengthExceeded,
    /// 发生了底层 I/O 错误。
    Io(io::Error),
}

impl fmt::Display for LinesCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LinesCodecError::MaxLineLengthExceeded => write!(f, "max line length exceeded"),
            LinesCodecError::Io(e) => write!(f, "{e}"),
        }
    }
}

impl From<io::Error> for LinesCodecError {
    fn from(e: io::Error) -> LinesCodecError {
        LinesCodecError::Io(e)
    }
}

impl std::error::Error for LinesCodecError {}
