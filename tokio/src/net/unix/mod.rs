//! Unix 平台专属网络类型。
// 该模块目前没有需要直接展示的公共 API，但历史上曾被意外定义为 public 模块。
// 为避免破坏兼容性，这里只从文档中隐藏它，而不是把模块改回私有。
#[doc(hidden)]
pub mod datagram;

pub(crate) mod listener;

pub(crate) mod socket;

mod split;
pub use split::{ReadHalf, WriteHalf};

mod split_owned;
pub use split_owned::{OwnedReadHalf, OwnedWriteHalf, ReuniteError};

mod socketaddr;
pub use socketaddr::SocketAddr;

pub(crate) mod stream;
pub(crate) use stream::UnixStream;

mod ucred;
pub use ucred::UCred;

pub mod pipe;

/// 表示用户 ID 的平台类型别名。
#[allow(non_camel_case_types)]
pub type uid_t = u32;

/// 表示组 ID 的平台类型别名。
#[allow(non_camel_case_types)]
pub type gid_t = u32;

/// 表示进程 ID 和进程组 ID 的平台类型别名。
#[allow(non_camel_case_types)]
pub type pid_t = i32;
