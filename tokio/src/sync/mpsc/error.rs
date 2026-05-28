//! `mpsc` 通道错误类型。
//!
//! # 语义说明
//!
//! 这些错误都会保留无法发送的原始值，便于调用方在接收端关闭、通道已满或发送超时后
//! 选择重试、记录或回收资源。

use std::error::Error;
use std::fmt;

/// [`Sender::send`](super::Sender::send) 返回的错误。
///
/// 仅在接收半部已经关闭或丢弃时产生，内部保存未发送出去的值。
#[derive(PartialEq, Eq, Clone, Copy)]
pub struct SendError<T>(pub T);

impl<T> fmt::Debug for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SendError").finish_non_exhaustive()
    }
}

impl<T> fmt::Display for SendError<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(fmt, "channel closed")
    }
}

impl<T> Error for SendError<T> {}

// ===== `TrySendError` =====

/// [`Sender::try_send`](super::Sender::try_send) 返回的错误。
#[derive(PartialEq, Eq, Clone, Copy)]
pub enum TrySendError<T> {
    /// 通道当前已满，发送该值需要等待容量。
    Full(T),

    /// 接收半部已经显式关闭或被丢弃。
    Closed(T),
}

impl<T> TrySendError<T> {
    /// 消费 `TrySendError`，取回未发送的值。
    pub fn into_inner(self) -> T {
        match self {
            TrySendError::Full(val) => val,
            TrySendError::Closed(val) => val,
        }
    }
}

impl<T> fmt::Debug for TrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            TrySendError::Full(..) => "Full(..)".fmt(f),
            TrySendError::Closed(..) => "Closed(..)".fmt(f),
        }
    }
}

impl<T> fmt::Display for TrySendError<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            fmt,
            "{}",
            match self {
                TrySendError::Full(..) => "no available capacity",
                TrySendError::Closed(..) => "channel closed",
            }
        )
    }
}

impl<T> Error for TrySendError<T> {}

impl<T> From<SendError<T>> for TrySendError<T> {
    fn from(src: SendError<T>) -> TrySendError<T> {
        TrySendError::Closed(src.0)
    }
}

// ===== `TryRecvError` =====

/// [`Receiver::try_recv`](super::Receiver::try_recv) 返回的错误。
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum TryRecvError {
    /// 通道当前为空，但发送端尚未全部断开，后续仍可能收到数据。
    Empty,
    /// 通道发送半部已经断开，后续不可能再收到数据。
    Disconnected,
}

impl fmt::Display for TryRecvError {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            TryRecvError::Empty => "receiving on an empty channel".fmt(fmt),
            TryRecvError::Disconnected => "receiving on a closed channel".fmt(fmt),
        }
    }
}

impl Error for TryRecvError {}

// ===== `RecvError` =====

/// `Receiver` 曾经使用的接收错误。
///
/// 当前 `recv` 返回 `Option`，因此该类型仅为兼容保留。
#[derive(Debug, Clone)]
#[doc(hidden)]
#[deprecated(note = "This type is unused because recv returns an Option.")]
pub struct RecvError(());

#[allow(deprecated)]
impl fmt::Display for RecvError {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(fmt, "channel closed")
    }
}

#[allow(deprecated)]
impl Error for RecvError {}

cfg_time! {
    // ===== `SendTimeoutError` =====

    #[derive(PartialEq, Eq, Clone, Copy)]
    /// [`Sender::send_timeout`](super::Sender::send_timeout) 返回的错误。
    pub enum SendTimeoutError<T> {
        /// 通道一直处于满载状态，等待发送容量的时间已经耗尽。
        Timeout(T),

        /// 接收半部已经显式关闭或被丢弃。
        Closed(T),
    }

    impl<T> SendTimeoutError<T> {
        /// 消费 `SendTimeoutError`，取回未发送的值。
        pub fn into_inner(self) -> T {
            match self {
                SendTimeoutError::Timeout(val) => val,
                SendTimeoutError::Closed(val) => val,
            }
        }
    }

    impl<T> fmt::Debug for SendTimeoutError<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match *self {
                SendTimeoutError::Timeout(..) => "Timeout(..)".fmt(f),
                SendTimeoutError::Closed(..) => "Closed(..)".fmt(f),
            }
        }
    }

    impl<T> fmt::Display for SendTimeoutError<T> {
        fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(
                fmt,
                "{}",
                match self {
                    SendTimeoutError::Timeout(..) => "timed out waiting on send operation",
                    SendTimeoutError::Closed(..) => "channel closed",
                }
            )
        }
    }

    impl<T> Error for SendTimeoutError<T> {}
}
