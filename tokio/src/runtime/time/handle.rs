use crate::runtime::time::TimeSource;
use std::fmt;

/// 时间驱动句柄。
///
/// `Driver` 由 runtime 主循环持有，而 `Handle` 会被复制/分发到需要操作定时器的
/// 各条路径中。它本身不推进时间，只负责提供对 driver 内部共享状态的访问入口。
pub(crate) struct Handle {
    /// 时间源，负责在 `Instant/Duration` 与内部 tick 之间转换。
    pub(super) time_source: TimeSource,
    /// 时间驱动的共享内部状态。
    pub(super) inner: super::Inner,
}

impl Handle {
    /// 返回这个句柄绑定的时间源。
    ///
    /// 上层在注册定时器时，会先把 deadline 转成时间轮使用的 tick。
    pub(crate) fn time_source(&self) -> &TimeSource {
        &self.time_source
    }

    /// 判断时间驱动是否已经关闭。
    ///
    /// 这是热路径上的快速检查，因此委托到底层原子标志，避免先获取时间轮锁。
    pub(super) fn is_shutdown(&self) -> bool {
        self.inner.is_shutdown()
    }

    /// 记录一次“driver 被外部唤醒”的事实。
    ///
    /// 这个标志只在测试时钟暂停场景下使用，用来区分：
    ///
    /// - 本次 `park_timeout` 是因为真实超时结束
    /// - 还是因为 `yield_now` 等路径被显式打断
    pub(crate) fn unpark(&self) {
        #[cfg(feature = "test-util")]
        match self.inner {
            super::Inner::Traditional { ref did_wake, .. } => {
                did_wake.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
            super::Inner::Alternative { ref did_wake, .. } => {
                did_wake.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
    }
}

cfg_not_rt! {
    impl Handle {
        /// 获取当前上下文关联的时间驱动句柄。
        ///
        /// # Panic 条件
        ///
        /// 当前线程如果没有安装时间驱动上下文，这里会 panic。
        ///
        /// 常见原因有两类：
        ///
        /// - 构建 runtime 时没有启用 [`Builder::enable_time`] 或
        ///   [`Builder::enable_all`]。
        /// - 在 Tokio runtime 之外直接创建定时器。
        ///
        /// 例如：
        ///
        /// - `rt.block_on(sleep(...))` 会 panic，因为 `sleep(...)` 在进入 runtime
        ///   之前就已经执行，创建定时器时拿不到当前上下文。
        /// - `rt.block_on(async { sleep(...).await })` 则不会，因为 async 块是惰性
        ///   执行的，真正创建定时器时已经处在 runtime 内部。
        ///
        /// [`Builder::enable_time`]: crate::runtime::Builder::enable_time
        /// [`Builder::enable_all`]: crate::runtime::Builder::enable_all
        #[track_caller]
        pub(crate) fn current() -> Self {
            panic!("{}", crate::util::error::CONTEXT_MISSING_ERROR)
        }
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Handle")
    }
}
