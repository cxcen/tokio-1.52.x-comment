//! 基于长度前缀对字节流进行分帧。
//!
//! 许多协议通过在帧数据前加一个「帧头」(frame head) 来界定帧边界，帧头指明该帧的长度。
//! `length_delimited` 模块提供处理这类「基于长度的分帧」的工具，让使用者可以直接以完整
//! 帧为单位工作，无需操心缓冲或其它分帧细节。
//!
//! # 入门
//!
//! 若要从零实现一个协议，使用长度分帧是一种轻松的起步方式。[`LengthDelimitedCodec::new()`]
//! 会返回一个采用默认配置的长度分帧编解码器，可据此构造一个分帧器，把一个全双工字节流
//! 适配成帧流。
//!
//! ```
//! use tokio::io::{AsyncRead, AsyncWrite};
//! use tokio_util::codec::{Framed, LengthDelimitedCodec};
//!
//! fn bind_transport<T: AsyncRead + AsyncWrite>(io: T)
//!     -> Framed<T, LengthDelimitedCodec>
//! {
//!     Framed::new(io, LengthDelimitedCodec::new())
//! }
//! # pub fn main() {}
//! ```
//!
//! 返回的传输对 `BytesMut` 实现了 `Sink + Stream`。它用一个大端 `u32` 帧头来表示帧
//! 负载的长度：
//!
//! ```text
//! +----------+--------------------------------+
//! | len: u32 |          frame payload         |
//! +----------+--------------------------------+
//! ```
//!
//! 具体而言，给定如下代码：
//!
//! ```
//! use tokio::io::{AsyncRead, AsyncWrite};
//! use tokio_util::codec::{Framed, LengthDelimitedCodec};
//!
//! use futures::SinkExt;
//! use bytes::Bytes;
//!
//! async fn write_frame<T>(io: T) -> Result<(), Box<dyn std::error::Error>>
//! where
//!     T: AsyncRead + AsyncWrite + Unpin,
//! {
//!     let mut transport = Framed::new(io, LengthDelimitedCodec::new());
//!     let frame = Bytes::from("hello world");
//!
//!     transport.send(frame).await?;
//!     Ok(())
//! }
//! ```
//!
//! 编码后的帧形如：
//!
//! ```text
//! +---- len: u32 ----+---- data ----+
//! | \x00\x00\x00\x0b |  hello world |
//! +------------------+--------------+
//! ```
//!
//! # 解码
//!
//! [`FramedRead`] 把一个 [`AsyncRead`] 适配为 [`BytesMut`] 的 `Stream`，使得每个产出的
//! [`BytesMut`] 值恰好包含一个完整帧的内容。它提供了众多配置参数，足以应对各类协议。
//! 下面通过若干示例从总体上介绍这些选项。
//!
//! ## 示例 1
//!
//! 下例在偏移 0 处解析一个 `u16` 长度字段，且在产出的 `BytesMut` 中**省略**帧头。
//!
//! ```
//! # use tokio_stream::StreamExt;
//! # use tokio_util::codec::LengthDelimitedCodec;
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! # let io: &[u8] = b"\x00\x0BHello world";
//! let mut reader = LengthDelimitedCodec::builder()
//!     .length_field_offset(0) // default value
//!     .length_field_type::<u16>()
//!     .length_adjustment(0)   // default value
//!     .new_read(io);
//! # let res = reader.next().await.unwrap().unwrap().to_vec();
//! # assert_eq!(res, b"Hello world");
//! # }
//! ```
//!
//! 下面这个帧会被这样解码：
//!
//! ```text
//!          INPUT                        DECODED
//! +-- len ---+--- Payload ---+     +--- Payload ---+
//! | \x00\x0B |  Hello world  | --> |  Hello world  |
//! +----------+---------------+     +---------------+
//! ```
//!
//! 长度字段的值是 11（`\x0B`），代表负载 `hello world` 的长度。默认情况下，
//! [`FramedRead`] 认为长度字段表示「长度字段**之后**的字节数」。因此整帧长度为 13：
//! 帧头 2 字节 + 负载 11 字节。
//!
//! ## 示例 2
//!
//! 下例在偏移 0 处解析一个 `u16` 长度字段，且在产出的 `BytesMut` 中**包含**帧头。
//!
//! ```
//! # use tokio_stream::StreamExt;
//! # use tokio_util::codec::LengthDelimitedCodec;
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! # let io: &[u8] = b"\x00\x0BHello world";
//! let mut reader = LengthDelimitedCodec::builder()
//!     .length_field_offset(0) // default value
//!     .length_field_type::<u16>()
//!     .length_adjustment(2)   // Add head size to length
//!     .num_skip(0)            // Do NOT skip the head
//!     .new_read(io);
//! # let res = reader.next().await.unwrap().unwrap().to_vec();
//! # assert_eq!(res, b"\x00\x0BHello world");
//! # }
//! ```
//!
//! 下面这个帧会被这样解码：
//!
//! ```text
//!          INPUT                           DECODED
//! +-- len ---+--- Payload ---+     +-- len ---+--- Payload ---+
//! | \x00\x0B |  Hello world  | --> | \x00\x0B |  Hello world  |
//! +----------+---------------+     +----------+---------------+
//! ```
//!
//! 这与第一个示例类似，唯一区别是产出的 `BytesMut` 值里**包含**了帧头。为此，我们用
//! `length_adjustment` 把帧头大小加到长度上，并把 `num_skip` 设为 `0` 以阻止跳过帧头。
//!
//! ## 示例 3
//!
//! 下例在偏移 0 处解析一个 `u16` 长度字段，且在产出的 `BytesMut` 中**省略**帧头。
//! 此情形下长度字段**包含**帧头的长度。
//!
//! ```
//! # use tokio_stream::StreamExt;
//! # use tokio_util::codec::LengthDelimitedCodec;
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! # let io: &[u8] = b"\x00\x0DHello world";
//! let mut reader = LengthDelimitedCodec::builder()
//!     .length_field_offset(0) // default value
//!     .length_field_type::<u16>()
//!     .length_adjustment(-2)  // size of head
//!     .new_read(io);
//! # let res = reader.next().await.unwrap().unwrap().to_vec();
//! # assert_eq!(res, b"Hello world");
//! # }
//! ```
//!
//! 下面这个帧会被这样解码：
//!
//! ```text
//!          INPUT                           DECODED
//! +-- len ---+--- Payload ---+     +--- Payload ---+
//! | \x00\x0D |  Hello world  | --> |  Hello world  |
//! +----------+---------------+     +---------------+
//! ```
//!
//! 多数情况下，长度字段只表示负载本身的长度（如前面的示例）。但在某些协议里，长度字段
//! 表示的是包含帧头在内的整帧长度。这种情况下，我们指定一个负的 `length_adjustment`，
//! 把帧头里给出的值调整为「负载长度」。
//!
//! ## 示例 4
//!
//! 下例在一个 5 字节的帧头中、偏移 0 处解析一个 3 字节长度字段，且在产出的 `BytesMut`
//! 中**包含**帧头。
//!
//! ```
//! # use tokio_stream::StreamExt;
//! # use tokio_util::codec::LengthDelimitedCodec;
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! # let io: &[u8] = b"\x00\x00\x0B\xCA\xFEHello world";
//! let mut reader = LengthDelimitedCodec::builder()
//!     .length_field_offset(0) // default value
//!     .length_field_length(3)
//!     .length_adjustment(3 + 2)  // len field and remaining head
//!     .num_skip(0)
//!     .new_read(io);
//! # let res = reader.next().await.unwrap().unwrap().to_vec();
//! # assert_eq!(res, b"\x00\x00\x0B\xCA\xFEHello world");
//! # }
//! ```
//!
//! 下面这个帧会被这样解码：
//!
//! ```text
//!                  INPUT
//! +---- len -----+- head -+--- Payload ---+
//! | \x00\x00\x0B | \xCAFE |  Hello world  |
//! +--------------+--------+---------------+
//!
//!                  DECODED
//! +---- len -----+- head -+--- Payload ---+
//! | \x00\x00\x0B | \xCAFE |  Hello world  |
//! +--------------+--------+---------------+
//! ```
//!
//! 这是个更进阶的例子，展示了「长度字段与负载之间还夹着额外帧头数据」的情形。这种情况下，
//! 通常希望把帧头作为产出 `BytesMut` 的一部分，让长度分帧器的使用者能按需处理帧头。
//!
//! 正的 `length_adjustment` 值让 `FramedRead` 在计算帧长度时把额外的帧头一并算进去。
//!
//! ## 示例 5
//!
//! 下例在一个 4 字节帧头中、偏移 1 处解析一个 `u16` 长度字段。产出的 `BytesMut` 中将
//! 省略首字节和长度字段，但保留帧头末尾的 2 个字节。
//!
//! ```
//! # use tokio_stream::StreamExt;
//! # use tokio_util::codec::LengthDelimitedCodec;
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! # let io: &[u8] = b"\xCA\x00\x0B\xFEHello world";
//! let mut reader = LengthDelimitedCodec::builder()
//!     .length_field_offset(1) // length of hdr1
//!     .length_field_type::<u16>()
//!     .length_adjustment(1)  // length of hdr2
//!     .num_skip(3) // length of hdr1 + LEN
//!     .new_read(io);
//! # let res = reader.next().await.unwrap().unwrap().to_vec();
//! # assert_eq!(res, b"\xFEHello world");
//! # }
//! ```
//!
//! 下面这个帧会被这样解码：
//!
//! ```text
//!                  INPUT
//! +- hdr1 -+-- len ---+- hdr2 -+--- Payload ---+
//! |  \xCA  | \x00\x0B |  \xFE  |  Hello world  |
//! +--------+----------+--------+---------------+
//!
//!          DECODED
//! +- hdr2 -+--- Payload ---+
//! |  \xFE  |  Hello world  |
//! +--------+---------------+
//! ```
//!
//! 长度字段位于帧头中间。此情形下，帧头首字节可能是版本号或其它无需处理的标识符；而帧头
//! 的后半部分则是需要保留的。
//!
//! `length_field_offset` 指明在开始读取长度字段前要跳过多少字节；`length_adjustment`
//! 是从长度字段末尾起要跳过的字节数——在本例中即帧头的后半部分。
//!
//! ## 示例 6
//!
//! 下例在一个 4 字节帧头中、偏移 1 处解析一个 `u16` 长度字段。产出的 `BytesMut` 中将
//! 省略首字节和长度字段，但保留帧头末尾的 2 个字节。此情形下长度字段**包含**帧头长度。
//!
//! ```
//! # use tokio_stream::StreamExt;
//! # use tokio_util::codec::LengthDelimitedCodec;
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! # let io: &[u8] = b"\xCA\x00\x0F\xFEHello world";
//! let mut reader = LengthDelimitedCodec::builder()
//!     .length_field_offset(1) // length of hdr1
//!     .length_field_type::<u16>()
//!     .length_adjustment(-3)  // length of hdr1 + LEN, negative
//!     .num_skip(3)
//!     .new_read(io);
//! # let res = reader.next().await.unwrap().unwrap().to_vec();
//! # assert_eq!(res, b"\xFEHello world");
//! # }
//! ```
//!
//! 下面这个帧会被这样解码：
//!
//! ```text
//!                  INPUT
//! +- hdr1 -+-- len ---+- hdr2 -+--- Payload ---+
//! |  \xCA  | \x00\x0F |  \xFE  |  Hello world  |
//! +--------+----------+--------+---------------+
//!
//!          DECODED
//! +- hdr2 -+--- Payload ---+
//! |  \xFE  |  Hello world  |
//! +--------+---------------+
//! ```
//!
//! 与上一个示例类似，区别在于长度字段表示的是整帧（而非仅负载）的长度。`hdr1` 与 `len`
//! 的长度都必须计入 `length_adjustment`。注意 `hdr2` 的长度无需在任何地方显式设置，
//! 因为它已经被算进从字节流读出的整帧长度里了。
//!
//! ## 示例 7
//!
//! 下例在一个 4 字节帧头中、偏移 0 处解析一个 3 字节长度字段，并把第 4 个字节从产出的
//! `BytesMut` 中排除。
//!
//! ```
//! # use tokio_stream::StreamExt;
//! # use tokio_util::codec::LengthDelimitedCodec;
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! # let io: &[u8] = b"\x00\x00\x0B\xFFHello world";
//! let mut reader = LengthDelimitedCodec::builder()
//!     .length_field_offset(0) // default value
//!     .length_field_length(3)
//!     .length_adjustment(0)  // default value
//!     .num_skip(4) // skip the first 4 bytes
//!     .new_read(io);
//! # let res = reader.next().await.unwrap().unwrap().to_vec();
//! # assert_eq!(res, b"Hello world");
//! # }
//! ```
//!
//! 下面这个帧会被这样解码：
//!
//! ```text
//!                  INPUT                       DECODED
//! +------- len ------+--- Payload ---+    +--- Payload ---+
//! | \x00\x00\x0B\xFF |  Hello world  | => |  Hello world  |
//! +------------------+---------------+    +---------------+
//! ```
//!
//! 一个简单示例：长度字段与负载之间有若干未使用的字节。
//!
//! # 编码
//!
//! [`FramedWrite`] 把一个 [`AsyncWrite`] 适配为 [`BytesMut`] 的 `Sink`，使得每个提交的
//! [`BytesMut`] 前面都被加上一个长度字段。相比 [`FramedRead`]，编码侧的配置项要少得多。
//! 对于帧头更复杂的协议，编码器最好用 [`Encoder`] 手写。
//!
//! 这里是一个简单示例，给定一个如下配置的 `FramedWrite`：
//!
//! ```
//! # use tokio::io::AsyncWrite;
//! # use tokio_util::codec::LengthDelimitedCodec;
//! # fn write_frame<T: AsyncWrite>(io: T) {
//! # let _ =
//! LengthDelimitedCodec::builder()
//!     .length_field_type::<u16>()
//!     .new_write(io);
//! # }
//! # pub fn main() {}
//! ```
//!
//! 负载 `hello world` 会被编码为：
//!
//! ```text
//! +- len: u16 -+---- data ----+
//! |  \x00\x0b  |  hello world |
//! +------------+--------------+
//! ```
//!
//! [`LengthDelimitedCodec::new()`]: method@LengthDelimitedCodec::new
//! [`FramedRead`]: struct@FramedRead
//! [`FramedWrite`]: struct@FramedWrite
//! [`AsyncRead`]: trait@tokio::io::AsyncRead
//! [`AsyncWrite`]: trait@tokio::io::AsyncWrite
//! [`Encoder`]: trait@Encoder
//! [`BytesMut`]: bytes::BytesMut

use crate::codec::{Decoder, Encoder, Framed, FramedRead, FramedWrite};

use tokio::io::{AsyncRead, AsyncWrite};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::error::Error as StdError;
use std::io::{self, Cursor};
use std::{cmp, fmt, mem};

/// 配置长度分帧编解码器 `LengthDelimitedCodec` 的构建器。
///
/// `Builder` 用于构造经过配置的长度分帧编解码器。注意并非所有配置项都同时影响编码与解码，
/// 具体见各方法的文档说明。
///
/// 另请注意：若 [`Builder::max_frame_length`] 的取值大于 [`Builder::length_field_length`]
/// 所能实际表示的最大值，它会被裁剪到该字段所能容纳的最大值。
#[derive(Debug, Clone, Copy)]
pub struct Builder {
    // 最大帧长度。
    max_frame_len: usize,

    // 表示长度字段所占的字节数。
    length_field_len: usize,

    // 长度字段之前的帧头字节数（偏移）。
    length_field_offset: usize,

    // 对帧头中读出的长度值施加的增量调整。
    length_adjustment: isize,

    // 读取负载前要跳过的总字节数；若未显式设置，则为
    // `length_field_len + length_field_offset`。
    num_skip: Option<usize>,

    // 长度字段的字节序（小端或大端）。
    length_field_is_big_endian: bool,
}

/// 当读取到的字节数超过最大帧长度时产生的错误。
pub struct LengthDelimitedCodecError {
    _priv: (),
}

/// 一个按「指明帧长度的帧头」来界定帧边界的编解码器。
///
/// 它让使用者可以直接以完整帧为单位工作，无需操心缓冲或其它分帧逻辑。
///
/// 更多细节见[模块级]文档。
///
/// [模块级]: index.html
#[derive(Debug, Clone)]
pub struct LengthDelimitedCodec {
    // 配置值。
    builder: Builder,

    // 读取状态。
    state: DecodeState,
}

// 解码状态机：要么在等待读取帧头，要么已知负载长度、正在等待读取该长度的数据体。
#[derive(Debug, Clone, Copy)]
enum DecodeState {
    Head,
    Data(usize),
}

// ===== impl LengthDelimitedCodec ======

impl LengthDelimitedCodec {
    /// 用默认配置值创建一个 `LengthDelimitedCodec`。
    pub fn new() -> Self {
        Self {
            builder: Builder::new(),
            state: DecodeState::Head,
        }
    }

    /// 用默认配置值创建一个长度分帧编解码器构建器。
    pub fn builder() -> Builder {
        Builder::new()
    }

    /// 返回当前的最大帧长度设置。
    ///
    /// 这是本编解码器能从线路上接受的最大帧大小；更大的帧会被拒绝。
    pub fn max_frame_length(&self) -> usize {
        self.builder.max_frame_len
    }

    /// 更新最大帧长度设置。
    ///
    /// 改动在下一次解码帧时生效。换言之，如果当前正有一帧在解码中、其帧大小大于 `val`
    /// 但小于「调用本函数前生效的最大帧长度」，那么该帧仍会被允许通过。
    pub fn set_max_frame_length(&mut self, val: usize) {
        self.builder.max_frame_length(val);
    }

    // 解码帧头：从缓冲区里读出长度字段、做边界与调整校验，返回负载长度 n。
    // 返回 Ok(None) 表示帧头尚未到齐，需要更多数据。
    fn decode_head(&mut self, src: &mut BytesMut) -> io::Result<Option<usize>> {
        let head_len = self.builder.num_head_bytes();
        let field_len = self.builder.length_field_len;

        if src.len() < head_len {
            // 数据不足，帧头还没到齐。
            return Ok(None);
        }

        let n = {
            // 用 Cursor 只读地遍历帧头，不直接消费 src（确认能完整解析后才推进）。
            let mut src = Cursor::new(&mut *src);

            // 跳过长度字段之前的偏移字节。
            src.advance(self.builder.length_field_offset);

            // 按配置的字节序读取长度字段。
            let n = if self.builder.length_field_is_big_endian {
                src.get_uint(field_len)
            } else {
                src.get_uint_le(field_len)
            };

            // 先按「调整前」的原始长度对照 max_frame_len 校验，超限即报错。
            if n > self.builder.max_frame_len as u64 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    LengthDelimitedCodecError { _priv: () },
                ));
            }

            // 上面的校验保证了这里转换为 usize 不会溢出。
            let n = n as usize;

            // 用带边界检查的方式对 n 施加 length_adjustment 调整。
            let n = if self.builder.length_adjustment < 0 {
                n.checked_sub(-self.builder.length_adjustment as usize)
            } else {
                n.checked_add(self.builder.length_adjustment as usize)
            };

            // 调整后若发生上溢/下溢，视为非法输入。
            match n {
                Some(n) => n,
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "provided length would overflow after adjustment",
                    ));
                }
            }
        };

        // 帧头解析成功，正式从 src 推进、跳过帧头部分（num_skip 字节）。
        src.advance(self.builder.get_num_skip());

        // 预留足够空间以容纳即将到来的负载，减少后续重分配。
        src.reserve(n.saturating_sub(src.len()));

        Ok(Some(n))
    }

    // 解码数据体：帧头解析阶段已预留好容量，这里只需在缓冲区攒够 n 字节后切出负载。
    fn decode_data(&self, n: usize, src: &mut BytesMut) -> Option<BytesMut> {
        // 此时缓冲区容量已经预留妥当，剩下的只是等数据读齐后读取。
        if src.len() < n {
            return None;
        }

        Some(src.split_to(n))
    }
}

impl Decoder for LengthDelimitedCodec {
    type Item = BytesMut;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> io::Result<Option<BytesMut>> {
        // 两阶段状态机：先在 Head 状态解析帧头得到负载长度 n，转入 Data(n) 状态；
        // 然后在 Data 状态等待负载攒齐后切出整帧，再回到 Head 状态等待下一帧。
        let n = match self.state {
            DecodeState::Head => match self.decode_head(src)? {
                Some(n) => {
                    self.state = DecodeState::Data(n);
                    n
                }
                None => return Ok(None),
            },
            DecodeState::Data(n) => n,
        };

        match self.decode_data(n, src) {
            Some(data) => {
                // 一帧已读完，复位为 Head 状态准备下一帧。
                self.state = DecodeState::Head;

                // 预留足够空间以读取下一帧的帧头。
                src.reserve(self.builder.num_head_bytes().saturating_sub(src.len()));

                Ok(Some(data))
            }
            None => Ok(None),
        }
    }
}

impl Encoder<Bytes> for LengthDelimitedCodec {
    type Error = io::Error;

    fn encode(&mut self, data: Bytes, dst: &mut BytesMut) -> Result<(), io::Error> {
        let n = data.len();

        // 编码时按「负载实际长度」对照 max_frame_len 校验，超限即报错。
        if n > self.builder.max_frame_len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                LengthDelimitedCodecError { _priv: () },
            ));
        }

        // 用带边界检查的方式对 n 施加 length_adjustment 调整（与解码相反方向）。
        let n = if self.builder.length_adjustment < 0 {
            n.checked_add(-self.builder.length_adjustment as usize)
        } else {
            n.checked_sub(self.builder.length_adjustment as usize)
        };

        let n = n.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "provided length would overflow after adjustment",
            )
        })?;

        // 预留容量以容纳长度字段与帧负载（含调整）。
        dst.reserve(self.builder.length_field_len + n);

        // 按配置的字节序写出长度字段。
        if self.builder.length_field_is_big_endian {
            dst.put_uint(n as u64, self.builder.length_field_len);
        } else {
            dst.put_uint_le(n as u64, self.builder.length_field_len);
        }

        // 把帧负载写入缓冲区。
        dst.extend_from_slice(&data[..]);

        Ok(())
    }
}

impl Default for LengthDelimitedCodec {
    fn default() -> Self {
        Self::new()
    }
}

// ===== impl Builder =====

mod builder {
    /// 可用于 `Builder::length_field_type` 的类型集合。
    ///
    /// 这是一个 sealed 风格的约束：只为受支持的无符号整型实现，从而把长度字段类型限制为
    /// `u8` / `u16` / `u32` / `u64`（以及 64 位以下平台上不会过宽的 `usize`）。
    pub trait LengthFieldType {}

    impl LengthFieldType for u8 {}
    impl LengthFieldType for u16 {}
    impl LengthFieldType for u32 {}
    impl LengthFieldType for u64 {}

    // 仅在指针宽度 ≤ 64 位的平台上为 `usize` 实现，确保它不会超出 u64 能表示的范围。
    #[cfg(any(
        target_pointer_width = "16",
        target_pointer_width = "32",
        target_pointer_width = "64",
    ))]
    impl LengthFieldType for usize {}
}

impl Builder {
    /// 用默认配置值创建一个长度分帧编解码器构建器。
    ///
    /// 默认值为：最大帧长度 8MB、长度字段 4 字节、长度字段偏移 0、长度调整 0、
    /// 大端（网络字节序）。
    ///
    /// # 示例
    ///
    /// ```
    /// # use tokio::io::AsyncRead;
    /// use tokio_util::codec::LengthDelimitedCodec;
    ///
    /// # fn bind_read<T: AsyncRead>(io: T) {
    /// LengthDelimitedCodec::builder()
    ///     .length_field_offset(0)
    ///     .length_field_type::<u16>()
    ///     .length_adjustment(0)
    ///     .num_skip(0)
    ///     .new_read(io);
    /// # }
    /// # pub fn main() {}
    /// ```
    pub fn new() -> Builder {
        Builder {
            // 默认最大帧长度 8MB。
            max_frame_len: 8 * 1_024 * 1_024,

            // 默认长度字段字节数为 4。
            length_field_len: 4,

            // 默认长度字段位于帧头起始处。
            length_field_offset: 0,

            length_adjustment: 0,

            // 读取负载前要跳过的总字节数；若未设置，则为
            // `length_field_len + length_field_offset`。
            num_skip: None,

            // 默认以网络字节序（大端）读取长度字段。
            length_field_is_big_endian: true,
        }
    }

    /// 以大端整数读取长度字段。
    ///
    /// 这是默认设置。
    ///
    /// 此配置项同时影响编码与解码。
    ///
    /// # Examples
    ///
    /// ```
    /// # use tokio::io::AsyncRead;
    /// use tokio_util::codec::LengthDelimitedCodec;
    ///
    /// # fn bind_read<T: AsyncRead>(io: T) {
    /// LengthDelimitedCodec::builder()
    ///     .big_endian()
    ///     .new_read(io);
    /// # }
    /// # pub fn main() {}
    /// ```
    pub fn big_endian(&mut self) -> &mut Self {
        self.length_field_is_big_endian = true;
        self
    }

    /// 以小端整数读取长度字段。
    ///
    /// 默认设置是大端。
    ///
    /// 此配置项同时影响编码与解码。
    ///
    /// # Examples
    ///
    /// ```
    /// # use tokio::io::AsyncRead;
    /// use tokio_util::codec::LengthDelimitedCodec;
    ///
    /// # fn bind_read<T: AsyncRead>(io: T) {
    /// LengthDelimitedCodec::builder()
    ///     .little_endian()
    ///     .new_read(io);
    /// # }
    /// # pub fn main() {}
    /// ```
    pub fn little_endian(&mut self) -> &mut Self {
        self.length_field_is_big_endian = false;
        self
    }

    /// 以本机字节序读取长度字段。
    ///
    /// 默认设置是大端。
    ///
    /// 此配置项同时影响编码与解码。
    ///
    /// # Examples
    ///
    /// ```
    /// # use tokio::io::AsyncRead;
    /// use tokio_util::codec::LengthDelimitedCodec;
    ///
    /// # fn bind_read<T: AsyncRead>(io: T) {
    /// LengthDelimitedCodec::builder()
    ///     .native_endian()
    ///     .new_read(io);
    /// # }
    /// # pub fn main() {}
    /// ```
    pub fn native_endian(&mut self) -> &mut Self {
        if cfg!(target_endian = "big") {
            self.big_endian()
        } else {
            self.little_endian()
        }
    }

    /// 设置最大帧长度（字节）。
    ///
    /// 此配置项同时影响编码与解码，默认值为 8MB。
    ///
    /// 解码时，从字节流读出的长度字段会在施加任何调整**之前**对照本设置校验；编码时，
    /// 则校验所提交负载的长度。
    ///
    /// 当帧超过最大长度时，会返回一个 `io::Error`，其自定义错误值为
    /// `LengthDelimitedCodecError` 类型。
    ///
    /// # Examples
    ///
    /// ```
    /// # use tokio::io::AsyncRead;
    /// use tokio_util::codec::LengthDelimitedCodec;
    ///
    /// # fn bind_read<T: AsyncRead>(io: T) {
    /// LengthDelimitedCodec::builder()
    ///     .max_frame_length(8 * 1024 * 1024)
    ///     .new_read(io);
    /// # }
    /// # pub fn main() {}
    /// ```
    pub fn max_frame_length(&mut self, val: usize) -> &mut Self {
        self.max_frame_len = val;
        self
    }

    /// 设置用于表示长度字段的无符号整数类型。
    ///
    /// 默认类型是 [`u32`]。最大可用类型是 [`u64`]（在 64 位目标上也可用 [`usize`]）。
    ///
    /// # 示例
    ///
    /// ```
    /// # use tokio::io::AsyncRead;
    /// use tokio_util::codec::LengthDelimitedCodec;
    ///
    /// # fn bind_read<T: AsyncRead>(io: T) {
    /// LengthDelimitedCodec::builder()
    ///     .length_field_type::<u32>()
    ///     .new_read(io);
    /// # }
    /// # pub fn main() {}
    /// ```
    ///
    /// 与 [`Builder::length_field_length`] 不同，本方法不会在运行时失败，而是在传入
    /// 不受支持的类型时产生编译错误：
    ///
    /// ```compile_fail
    /// # use tokio::io::AsyncRead;
    /// # use tokio_util::codec::LengthDelimitedCodec;
    /// # fn bind_read<T: AsyncRead>(io: T) {
    /// LengthDelimitedCodec::builder()
    ///     .length_field_type::<u128>()
    ///     .new_read(io);
    /// # }
    /// # pub fn main() {}
    /// ```
    pub fn length_field_type<T: builder::LengthFieldType>(&mut self) -> &mut Self {
        self.length_field_length(mem::size_of::<T>())
    }

    /// 设置用于表示长度字段的字节数。
    ///
    /// 默认值为 `4`，最大值为 `8`。
    ///
    /// 此配置项同时影响编码与解码。
    ///
    /// # Examples
    ///
    /// ```
    /// # use tokio::io::AsyncRead;
    /// use tokio_util::codec::LengthDelimitedCodec;
    ///
    /// # fn bind_read<T: AsyncRead>(io: T) {
    /// LengthDelimitedCodec::builder()
    ///     .length_field_length(4)
    ///     .new_read(io);
    /// # }
    /// # pub fn main() {}
    /// ```
    pub fn length_field_length(&mut self, val: usize) -> &mut Self {
        assert!(val > 0 && val <= 8, "invalid length field length");
        self.length_field_len = val;
        self
    }

    /// 设置长度字段之前的帧头字节数（偏移）。
    ///
    /// 此配置项**仅影响解码**。
    ///
    /// # Examples
    ///
    /// ```
    /// # use tokio::io::AsyncRead;
    /// use tokio_util::codec::LengthDelimitedCodec;
    ///
    /// # fn bind_read<T: AsyncRead>(io: T) {
    /// LengthDelimitedCodec::builder()
    ///     .length_field_offset(1)
    ///     .new_read(io);
    /// # }
    /// # pub fn main() {}
    /// ```
    pub fn length_field_offset(&mut self, val: usize) -> &mut Self {
        self.length_field_offset = val;
        self
    }

    /// 帧头中所标明的负载长度与真实负载长度之间的增量（delta）。
    ///
    /// 解码时把帧头读出的长度值加上本增量得到真实长度；编码时则反向（见 `encode`）。
    /// 当长度字段表示整帧（含帧头）长度时，常用负值来扣除帧头部分。
    ///
    /// # Examples
    ///
    /// ```
    /// # use tokio::io::AsyncRead;
    /// use tokio_util::codec::LengthDelimitedCodec;
    ///
    /// # fn bind_read<T: AsyncRead>(io: T) {
    /// LengthDelimitedCodec::builder()
    ///     .length_adjustment(-2)
    ///     .new_read(io);
    /// # }
    /// # pub fn main() {}
    /// ```
    pub fn length_adjustment(&mut self, val: isize) -> &mut Self {
        self.length_adjustment = val;
        self
    }

    /// 设置在读取负载前要跳过的字节数。
    ///
    /// 默认值为 `length_field_len + length_field_offset`。
    ///
    /// 此配置项**仅影响解码**。
    ///
    /// # Examples
    ///
    /// ```
    /// # use tokio::io::AsyncRead;
    /// use tokio_util::codec::LengthDelimitedCodec;
    ///
    /// # fn bind_read<T: AsyncRead>(io: T) {
    /// LengthDelimitedCodec::builder()
    ///     .num_skip(4)
    ///     .new_read(io);
    /// # }
    /// # pub fn main() {}
    /// ```
    pub fn num_skip(&mut self, val: usize) -> &mut Self {
        self.num_skip = Some(val);
        self
    }

    /// 创建一个配置好的长度分帧编解码器 `LengthDelimitedCodec`。
    ///
    /// 构造时会调用 `adjust_max_frame_len`，确保 `max_frame_len` 不超过
    /// `length_field_len` 所能表示的范围（必要时裁剪）。
    ///
    /// # Examples
    ///
    /// ```
    /// use tokio_util::codec::LengthDelimitedCodec;
    /// # pub fn main() {
    /// LengthDelimitedCodec::builder()
    ///     .length_field_offset(0)
    ///     .length_field_type::<u16>()
    ///     .length_adjustment(0)
    ///     .num_skip(0)
    ///     .new_codec();
    /// # }
    /// ```
    pub fn new_codec(&self) -> LengthDelimitedCodec {
        let mut builder = *self;

        builder.adjust_max_frame_len();

        LengthDelimitedCodec {
            builder,
            state: DecodeState::Head,
        }
    }

    /// 创建一个配置好的长度分帧 `FramedRead`。
    ///
    /// # Examples
    ///
    /// ```
    /// # use tokio::io::AsyncRead;
    /// use tokio_util::codec::LengthDelimitedCodec;
    ///
    /// # fn bind_read<T: AsyncRead>(io: T) {
    /// LengthDelimitedCodec::builder()
    ///     .length_field_offset(0)
    ///     .length_field_type::<u16>()
    ///     .length_adjustment(0)
    ///     .num_skip(0)
    ///     .new_read(io);
    /// # }
    /// # pub fn main() {}
    /// ```
    pub fn new_read<T>(&self, upstream: T) -> FramedRead<T, LengthDelimitedCodec>
    where
        T: AsyncRead,
    {
        FramedRead::new(upstream, self.new_codec())
    }

    /// 创建一个配置好的长度分帧 `FramedWrite`。
    ///
    /// # Examples
    ///
    /// ```
    /// # use tokio::io::AsyncWrite;
    /// # use tokio_util::codec::LengthDelimitedCodec;
    /// # fn write_frame<T: AsyncWrite>(io: T) {
    /// LengthDelimitedCodec::builder()
    ///     .length_field_type::<u16>()
    ///     .new_write(io);
    /// # }
    /// # pub fn main() {}
    /// ```
    pub fn new_write<T>(&self, inner: T) -> FramedWrite<T, LengthDelimitedCodec>
    where
        T: AsyncWrite,
    {
        FramedWrite::new(inner, self.new_codec())
    }

    /// 创建一个配置好的长度分帧 `Framed`。
    ///
    /// # Examples
    ///
    /// ```
    /// # use tokio::io::{AsyncRead, AsyncWrite};
    /// # use tokio_util::codec::LengthDelimitedCodec;
    /// # fn write_frame<T: AsyncRead + AsyncWrite>(io: T) {
    /// # let _ =
    /// LengthDelimitedCodec::builder()
    ///     .length_field_type::<u16>()
    ///     .new_framed(io);
    /// # }
    /// # pub fn main() {}
    /// ```
    pub fn new_framed<T>(&self, inner: T) -> Framed<T, LengthDelimitedCodec>
    where
        T: AsyncRead + AsyncWrite,
    {
        Framed::new(inner, self.new_codec())
    }

    // 解码时帧头所占的字节数：取「偏移 + 长度字段长度」与 num_skip 中的较大者，
    // 以保证在尝试解析长度字段前，缓冲区里已攒够覆盖整个帧头/跳过区的字节。
    fn num_head_bytes(&self) -> usize {
        let num = self.length_field_offset + self.length_field_len;
        cmp::max(num, self.num_skip.unwrap_or(0))
    }

    // 读取负载前要跳过的字节数：若未显式设置 num_skip，则默认跳过「偏移 + 长度字段」。
    fn get_num_skip(&self) -> usize {
        self.num_skip
            .unwrap_or(self.length_field_offset + self.length_field_len)
    }

    // 把 max_frame_len 裁剪到 length_field_len 所能表示的范围内。
    fn adjust_max_frame_len(&mut self) {
        // 计算用 `length_field_len` 个字节最大能表示的数值。
        // 1u64 << (8 * len) 在 len == 8 时会移出 u64 范围，此时 checked_shl 返回 None，
        // 退化为 u64::MAX。
        let max_number = match 1u64.checked_shl((8 * self.length_field_len) as u32) {
            Some(shl) => shl - 1,
            None => u64::MAX,
        };

        // 把 length_adjustment 计入后得到实际允许的最大长度（saturating 防止溢出）。
        let max_allowed_len = max_number.saturating_add_signed(self.length_adjustment as i64);

        // 若配置的 max_frame_len 超过了字段所能表示的上限，则裁剪到该上限。
        if self.max_frame_len as u64 > max_allowed_len {
            self.max_frame_len = usize::try_from(max_allowed_len).unwrap_or(usize::MAX);
        }
    }
}

impl Default for Builder {
    fn default() -> Self {
        Self::new()
    }
}

// ===== impl LengthDelimitedCodecError =====

impl fmt::Debug for LengthDelimitedCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LengthDelimitedCodecError").finish()
    }
}

impl fmt::Display for LengthDelimitedCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("frame size too big")
    }
}

impl StdError for LengthDelimitedCodecError {}
