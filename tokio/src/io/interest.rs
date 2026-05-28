#![cfg_attr(not(feature = "net"), allow(dead_code, unreachable_pub))]

use crate::io::ready::Ready;

use std::fmt;
use std::ops;

// 这些 bit 必须唯一，并与 Mio 的兴趣位保持对应关系。
const READABLE: usize = 0b0001;
const WRITABLE: usize = 0b0010;
// 以下兴趣位不是所有平台都支持。
#[cfg(target_os = "freebsd")]
const AIO: usize = 0b0100;
#[cfg(target_os = "freebsd")]
const LIO: usize = 0b1000;
#[cfg(any(target_os = "linux", target_os = "android"))]
const PRIORITY: usize = 0b0001_0000;
// 错误事件在所有平台上都有概念，但行为依平台而异；Mio 本身没有单独的错误兴趣项。
const ERROR: usize = 0b0010_0000;

/// 调用方关注的就绪事件集合。
///
/// 等待 I/O 资源就绪时，`Interest` 指定调用方希望被哪些状态唤醒。
/// 它会被转换为 Mio 兴趣项，并在返回就绪结果时再用于过滤 Tokio 自己维护的就绪位。
#[cfg_attr(docsrs, doc(cfg(feature = "net")))]
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Interest(usize);

impl Interest {
    // 该块中非 FreeBSD 的定义只在构建文档时启用，用于展示跨平台 API 形状。
    cfg_aio! {
        /// POSIX AIO 事件兴趣。
        #[cfg(target_os = "freebsd")]
        pub const AIO: Interest = Interest(AIO);

        /// POSIX AIO 事件兴趣。
        #[cfg(not(target_os = "freebsd"))]
        pub const AIO: Interest = Interest(READABLE);

        /// POSIX AIO `lio_listio` 事件兴趣。
        #[cfg(target_os = "freebsd")]
        pub const LIO: Interest = Interest(LIO);

        /// POSIX AIO `lio_listio` 事件兴趣。
        #[cfg(not(target_os = "freebsd"))]
        pub const LIO: Interest = Interest(READABLE);
    }

    /// 关注所有可读事件。
    ///
    /// 可读兴趣也包含读半边关闭事件。
    pub const READABLE: Interest = Interest(READABLE);

    /// 关注所有可写事件。
    ///
    /// 可写兴趣也包含写半边关闭事件。
    pub const WRITABLE: Interest = Interest(WRITABLE);

    /// 关注错误事件。
    ///
    /// 错误兴趣会传递到底层 OS selector。不同平台行为不同，请以平台文档为准。
    pub const ERROR: Interest = Interest(ERROR);

    /// 返回表示 priority completion 的 `Interest` 集合。
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[cfg_attr(docsrs, doc(cfg(any(target_os = "linux", target_os = "android"))))]
    pub const PRIORITY: Interest = Interest(PRIORITY);

    /// 如果该值包含可读兴趣，则返回 `true`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::io::Interest;
    ///
    /// assert!(Interest::READABLE.is_readable());
    /// assert!(!Interest::WRITABLE.is_readable());
    ///
    /// let both = Interest::READABLE | Interest::WRITABLE;
    /// assert!(both.is_readable());
    /// ```
    pub const fn is_readable(self) -> bool {
        self.0 & READABLE != 0
    }

    /// 如果该值包含可写兴趣，则返回 `true`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::io::Interest;
    ///
    /// assert!(!Interest::READABLE.is_writable());
    /// assert!(Interest::WRITABLE.is_writable());
    ///
    /// let both = Interest::READABLE | Interest::WRITABLE;
    /// assert!(both.is_writable());
    /// ```
    pub const fn is_writable(self) -> bool {
        self.0 & WRITABLE != 0
    }

    /// 如果该值包含错误兴趣，则返回 `true`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::io::Interest;
    ///
    /// assert!(Interest::ERROR.is_error());
    /// assert!(!Interest::WRITABLE.is_error());
    ///
    /// let combined = Interest::READABLE | Interest::ERROR;
    /// assert!(combined.is_error());
    /// ```
    pub const fn is_error(self) -> bool {
        self.0 & ERROR != 0
    }

    #[cfg(target_os = "freebsd")]
    const fn is_aio(self) -> bool {
        self.0 & AIO != 0
    }

    #[cfg(target_os = "freebsd")]
    const fn is_lio(self) -> bool {
        self.0 & LIO != 0
    }

    /// 如果该值包含 priority 兴趣，则返回 `true`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::io::Interest;
    ///
    /// assert!(!Interest::READABLE.is_priority());
    /// assert!(Interest::PRIORITY.is_priority());
    ///
    /// let both = Interest::READABLE | Interest::PRIORITY;
    /// assert!(both.is_priority());
    /// ```
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[cfg_attr(docsrs, doc(cfg(any(target_os = "linux", target_os = "android"))))]
    pub const fn is_priority(self) -> bool {
        self.0 & PRIORITY != 0
    }

    /// 合并两个 `Interest` 值。
    ///
    /// 该函数可以在 `const` 上下文中调用。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::io::Interest;
    ///
    /// const BOTH: Interest = Interest::READABLE.add(Interest::WRITABLE);
    ///
    /// assert!(BOTH.is_readable());
    /// assert!(BOTH.is_writable());
    #[must_use = "this returns the result of the operation, without modifying the original"]
    pub const fn add(self, other: Interest) -> Interest {
        Self(self.0 | other.0)
    }

    /// 从 `self` 中移除 `other` 指定的兴趣位。
    ///
    /// `other` 中存在但 `self` 中不存在的兴趣位会被忽略。
    ///
    /// 如果移除后集合为空，则返回 `None`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::io::Interest;
    ///
    /// const RW_INTEREST: Interest = Interest::READABLE.add(Interest::WRITABLE);
    ///
    /// let w_interest = RW_INTEREST.remove(Interest::READABLE).unwrap();
    /// assert!(!w_interest.is_readable());
    /// assert!(w_interest.is_writable());
    ///
    /// // 从集合中移除全部兴趣位会返回 `None`。
    /// assert_eq!(w_interest.remove(Interest::WRITABLE), None);
    ///
    /// // 一次移除全部兴趣位。
    /// assert_eq!(RW_INTEREST.remove(RW_INTEREST), None);
    /// ```
    #[must_use = "this returns the result of the operation, without modifying the original"]
    pub fn remove(self, other: Interest) -> Option<Interest> {
        let value = self.0 & !other.0;

        if value != 0 {
            Some(Self(value))
        } else {
            None
        }
    }

    // 必须保持 crate-private，避免公开 API 暴露对 Mio 的依赖。
    pub(crate) fn to_mio(self) -> mio::Interest {
        fn mio_add(wrapped: &mut Option<mio::Interest>, add: mio::Interest) {
            match wrapped {
                Some(inner) => *inner |= add,
                None => *wrapped = Some(add),
            }
        }

        // Mio 不允许空兴趣项；这里用 `None` 表示尚未加入任何 Mio 兴趣项。
        let mut mio = None;

        if self.is_readable() {
            mio_add(&mut mio, mio::Interest::READABLE);
        }

        if self.is_writable() {
            mio_add(&mut mio, mio::Interest::WRITABLE);
        }

        #[cfg(any(target_os = "linux", target_os = "android"))]
        if self.is_priority() {
            mio_add(&mut mio, mio::Interest::PRIORITY);
        }

        #[cfg(target_os = "freebsd")]
        if self.is_aio() {
            mio_add(&mut mio, mio::Interest::AIO);
        }

        #[cfg(target_os = "freebsd")]
        if self.is_lio() {
            mio_add(&mut mio, mio::Interest::LIO);
        }

        if self.is_error() {
            // Mio 没有错误兴趣项，因为错误事件总会被报告。
            // 但 Mio 兴趣项不能为空，注册时仍需要放入一个实际兴趣项。
            //
            // 如果用户没有指定可读兴趣，可读就绪会在 `Interest::mask`
            // 或 `Ready::from_interest` 中被过滤掉。
            mio_add(&mut mio, mio::Interest::READABLE);
        }

        // 默认的 `mio::Interest::READABLE` 实际上不应被使用。到这里时应满足：
        //
        // - 至少使用了一个有 Mio 对应项的 Tokio 兴趣位；
        // - 或只指定了 Tokio 错误兴趣位，并在上面补入 READABLE。
        //
        // 两种情况下，`mio` 都应该已经是 `Some`。
        mio.unwrap_or(mio::Interest::READABLE)
    }

    pub(crate) fn mask(self) -> Ready {
        match self {
            Interest::READABLE => Ready::READABLE | Ready::READ_CLOSED,
            Interest::WRITABLE => Ready::WRITABLE | Ready::WRITE_CLOSED,
            #[cfg(any(target_os = "linux", target_os = "android"))]
            Interest::PRIORITY => Ready::PRIORITY | Ready::READ_CLOSED,
            Interest::ERROR => Ready::ERROR,
            _ => Ready::EMPTY,
        }
    }
}

impl ops::BitOr for Interest {
    type Output = Self;

    #[inline]
    fn bitor(self, other: Self) -> Self {
        self.add(other)
    }
}

impl ops::BitOrAssign for Interest {
    #[inline]
    fn bitor_assign(&mut self, other: Self) {
        *self = *self | other;
    }
}

impl fmt::Debug for Interest {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut separator = false;

        if self.is_readable() {
            if separator {
                write!(fmt, " | ")?;
            }
            write!(fmt, "READABLE")?;
            separator = true;
        }

        if self.is_writable() {
            if separator {
                write!(fmt, " | ")?;
            }
            write!(fmt, "WRITABLE")?;
            separator = true;
        }

        #[cfg(any(target_os = "linux", target_os = "android"))]
        if self.is_priority() {
            if separator {
                write!(fmt, " | ")?;
            }
            write!(fmt, "PRIORITY")?;
            separator = true;
        }

        #[cfg(target_os = "freebsd")]
        if self.is_aio() {
            if separator {
                write!(fmt, " | ")?;
            }
            write!(fmt, "AIO")?;
            separator = true;
        }

        #[cfg(target_os = "freebsd")]
        if self.is_lio() {
            if separator {
                write!(fmt, " | ")?;
            }
            write!(fmt, "LIO")?;
            separator = true;
        }

        if self.is_error() {
            if separator {
                write!(fmt, " | ")?;
            }
            write!(fmt, "ERROR")?;
            separator = true;
        }

        let _ = separator;

        Ok(())
    }
}
