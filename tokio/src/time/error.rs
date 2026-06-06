//! 时间驱动相关错误类型。

use std::error;
use std::fmt;

/// 时间驱动实现可能遇到的错误。
///
/// # 错误种类
///
/// - `shutdown`：尝试执行 timer 操作时，对应的时间驱动实例已经被丢弃。此时该操作
///   永远无法完成，会返回 `shutdown` 错误。这是永久性错误；一旦观察到它，后续 timer
///   操作也不会再成功。
///
/// - `at_capacity`：尝试执行 timer 操作时，时间驱动已经持有最大数量的未完成
///   sleep 实例。此时当前操作无法立刻执行，会返回 `at_capacity`。这是临时性错误；
///   之后再次尝试可能成功。观察到该错误的调用方应尝试[负载削减][shed load]，
///   例如丢弃发起 timer 操作的 future。
///
/// [shed load]: https://en.wikipedia.org/wiki/Load_Shedding
#[derive(Debug, Copy, Clone)]
pub struct Error(Kind);

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum Kind {
    Shutdown = 1,
    AtCapacity = 2,
    Invalid = 3,
}

impl From<Kind> for Error {
    fn from(k: Kind) -> Self {
        Error(k)
    }
}

/// [`Timeout`](crate::time::Timeout) 返回的错误。
///
/// 当 timeout 的 deadline 先于内部 future 完成而到达时，会返回该错误。
#[derive(Debug, PartialEq, Eq)]
pub struct Elapsed(());

#[derive(Debug)]
pub(crate) enum InsertError {
    Elapsed,
}

// ## `Error` 实现

impl Error {
    /// 创建一个表示 timer 已关闭的错误。
    pub fn shutdown() -> Error {
        Error(Kind::Shutdown)
    }

    /// 如果错误由 timer 已关闭导致，则返回 `true`。
    pub fn is_shutdown(&self) -> bool {
        matches!(self.0, Kind::Shutdown)
    }

    /// 创建一个表示 timer 容量已满的错误。
    pub fn at_capacity() -> Error {
        Error(Kind::AtCapacity)
    }

    /// 如果错误由 timer 容量已满导致，则返回 `true`。
    pub fn is_at_capacity(&self) -> bool {
        matches!(self.0, Kind::AtCapacity)
    }

    /// 创建一个表示 timer 配置无效的错误。
    pub fn invalid() -> Error {
        Error(Kind::Invalid)
    }

    /// 如果错误由 timer 配置无效导致，则返回 `true`。
    pub fn is_invalid(&self) -> bool {
        matches!(self.0, Kind::Invalid)
    }
}

impl error::Error for Error {}

impl fmt::Display for Error {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        let descr = match self.0 {
            Kind::Shutdown => {
                "the timer is shutdown, must be called from the context of Tokio runtime"
            }
            Kind::AtCapacity => "timer is at capacity and cannot create a new entry",
            Kind::Invalid => "timer duration exceeds maximum duration",
        };
        write!(fmt, "{descr}")
    }
}

// ## `Elapsed` 实现

impl Elapsed {
    pub(crate) fn new() -> Self {
        Elapsed(())
    }
}

impl fmt::Display for Elapsed {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        "deadline has elapsed".fmt(fmt)
    }
}

impl std::error::Error for Elapsed {}

impl From<Elapsed> for std::io::Error {
    fn from(_err: Elapsed) -> std::io::Error {
        std::io::ErrorKind::TimedOut.into()
    }
}
