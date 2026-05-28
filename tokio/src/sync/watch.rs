#![cfg_attr(not(feature = "sync"), allow(dead_code, unreachable_pub))]

//! 多生产者、多消费者通道，只保留*最后一次*发送的值。
//!
//! 该通道适合从代码中的多个位置观察某个值的变化，例如配置值更新。
//!
//! # 用法
//!
//! [`channel`] 返回一对 [`Sender`] / [`Receiver`]。它们分别是通道的生产者半边和消费者半边。
//! 通道创建时需要提供初始值。
//!
//! 每个 [`Receiver`] 都会独立跟踪其调用者最后一次*已看见*的值。
//!
//! 如需访问通道中存储的**当前**值，并把它标记为给定 [`Receiver`] 已看见，
//! 请使用 [`Receiver::borrow_and_update()`]。
//!
//! 如需访问当前值但**不**将其标记为已看见，请使用 [`Receiver::borrow()`]。
//! 如果该值已经标记为已看见，则 [`Receiver::borrow()`] 等价于
//! [`Receiver::borrow_and_update()`]。
//!
//! 关于何时使用这些方法，请参见
//! [`borrow_and_update` 与 `borrow`](#borrow_and_update-versus-borrow)。
//!
//! <a id="change-notifications"></a>
//! ## 变更通知
//!
//! [`Receiver`] 半边提供异步 [`changed`] 方法。当 [`Sender`] 半边发送一个新的、
//! *未看见*的值时，该方法变为就绪。
//!
//! * [`Receiver::changed()`] 返回：
//!     * 收到新值时返回 `Ok(())`。
//!     * 如果通道已经关闭**并且**当前值已看见，则返回
//!       `Err(`[`RecvError`](error::RecvError)`)`。
//! * 调用 [`changed`] 时，如果当前值*未看见*，则 [`changed`] 会立即返回。
//!   如果当前值*已看见*，它会休眠，直到 [`Sender`] 半边发送新消息，或 [`Sender`] 被丢弃。
//! * [`changed`] 完成时，会把新值标记为*已看见*。
//! * 创建通道时，初始值视为*已看见*。换句话说，只有后续发送新值后，
//!   [`Receiver::changed()`] 才会返回。
//! * 可以通过 [`Sender::subscribe()`] 创建新的 [`Receiver`] 实例。
//!   创建 [`Receiver`] 时的当前值视为*已看见*。
//!
//! ## [`changed`] 与 [`has_changed`]
//!
//! [`Receiver`] 半边提供两个用于检查通道变更的方法：[`has_changed`] 和 [`changed`]。
//!
//! * [`has_changed`] 是*同步*方法，用于检查当前值是否已看见并返回布尔值。
//!   该方法**不会**把值标记为已看见。
//!
//! * [`changed`] 是*异步*方法，只要通道中存在未看见的值就会返回。
//!   该方法会把值标记为已看见。
//!
//! 注意，这两个方法返回错误的条件不同。
//!
//! - 当且仅当通道关闭时，[`has_changed`] 返回错误。
//! - 当通道已经关闭**并且**当前值已看见时，[`changed`] 返回错误。
//!
//! 下面的示例展示了这两个方法的可失败性差异。
//!
//! <a id="borrow_and_update-versus-borrow"></a>
//! ## [`borrow_and_update`] 与 [`borrow`]
//!
//! 如果接收端准备在循环中等待 [`changed`] 的通知，应优先使用
//! [`Receiver::borrow_and_update()`] 而不是 [`Receiver::borrow()`]。
//! 这样可以避免一种潜在竞态：[`changed`] 就绪后、读取值前，可能又发送了新值。
//! 如果使用 [`Receiver::borrow()`]，循环可能会用同一个值运行两次。
//!
//! 如果接收端只关心当前值，不打算等待后续变更，则可以使用 [`Receiver::borrow()`]。
//! [`borrow`](Receiver::borrow) 是 `&self` 方法，使用起来可能更方便；
//! [`borrow_and_update`](Receiver::borrow_and_update) 需要 `&mut self`。
//!
//! # 示例
//!
//! 下面的示例会打印 `hello! world! `。
//!
//! ```
//! use tokio::sync::watch;
//! use tokio::time::{Duration, sleep};
//!
//! # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
//! let (tx, mut rx) = watch::channel("hello");
//!
//! tokio::spawn(async move {
//!     // 使用等价于 do-while 的循环，先处理初始值，再等待 `changed()` future。
//!     loop {
//!         println!("{}! ", *rx.borrow_and_update());
//!         if rx.changed().await.is_err() {
//!             break;
//!         }
//!     }
//! });
//!
//! sleep(Duration::from_millis(100)).await;
//! tx.send("world")?;
//! # Ok(())
//! # }
//! ```
//!
//! [`changed`] 与 [`has_changed`] 在可失败性上的差异：
//! ```
//! use tokio::sync::watch;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let (tx, mut rx) = watch::channel("hello");
//! tx.send("goodbye").unwrap();
//! drop(tx);
//!
//! // `has_changed` 不会把值标记为已看见；由于通道已关闭，它会返回错误。
//! assert!(rx.has_changed().is_err());
//!
//! // 即使通道已关闭，只要该值尚未标记为已看见，`changed` 就会返回 Ok。
//! assert!(rx.changed().await.is_ok());
//!
//! // 上面的 `changed` 调用会把值标记为已看见。
//! // 下一次 `changed` 调用会返回错误，因为通道已关闭，且当前值已看见。
//! assert!(rx.changed().await.is_err());
//! # }
//! ```
//!
//! # 关闭
//!
//! [`Sender::is_closed`] 和 [`Sender::closed`] 允许生产者检测所有 [`Receiver`]
//! 句柄是否都已丢弃。这表示不再有消费者关心生产出的值，可以停止工作。
//!
//! 通道中的值会等到所有 sender 和所有 receiver 都被丢弃后才会被丢弃。
//!
//! # 线程安全
//!
//! [`Sender`] 和 [`Receiver`] 都是线程安全的。它们可以移动到其它线程，
//! 也可以在并发环境中使用。[`Receiver`] 句柄的克隆也可以移动到不同线程并并发使用。
//!
//! [`Sender`]: crate::sync::watch::Sender
//! [`Receiver`]: crate::sync::watch::Receiver
//! [`changed`]: crate::sync::watch::Receiver::changed
//! [`has_changed`]: crate::sync::watch::Receiver::has_changed
//! [`borrow`]: crate::sync::watch::Receiver::borrow
//! [`borrow_and_update`]: crate::sync::watch::Receiver::borrow_and_update
//! [`Receiver::changed()`]: crate::sync::watch::Receiver::changed
//! [`Receiver::borrow()`]: crate::sync::watch::Receiver::borrow
//! [`Receiver::borrow_and_update()`]:
//!     crate::sync::watch::Receiver::borrow_and_update
//! [`channel`]: crate::sync::watch::channel
//! [`Sender::is_closed`]: crate::sync::watch::Sender::is_closed
//! [`Sender::closed`]: crate::sync::watch::Sender::closed
//! [`Sender::subscribe()`]: crate::sync::watch::Sender::subscribe

use crate::sync::notify::Notify;
use crate::task::coop::cooperative;

use crate::loom::sync::atomic::AtomicUsize;
use crate::loom::sync::atomic::Ordering::{AcqRel, Relaxed};
use crate::loom::sync::{Arc, RwLock, RwLockReadGuard};
use std::fmt;
use std::mem;
use std::ops;
use std::panic;

/// 从关联的 [`Sender`](struct@Sender) 接收值。
///
/// 实例由 [`channel`](fn@channel) 函数创建。
///
/// 如需将此 receiver 转换为 `Stream`，可以使用 [`WatchStream`] 包装器。
///
/// [`WatchStream`]: https://docs.rs/tokio-stream/0.1/tokio_stream/wrappers/struct.WatchStream.html
#[derive(Debug)]
pub struct Receiver<T> {
    /// 指向共享状态的指针。
    shared: Arc<Shared<T>>,

    /// 当前 receiver 最后观察到的版本。
    version: Version,
}

/// 向关联的 [`Receiver`](struct@Receiver) 发送值。
///
/// 实例由 [`channel`](fn@channel) 函数创建。
#[derive(Debug)]
pub struct Sender<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        self.shared.ref_count_tx.fetch_add(1, Relaxed);

        Self {
            shared: self.shared.clone(),
        }
    }
}

impl<T: Default> Default for Sender<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

/// 返回内部值的引用。
///
/// 尚未释放的借用会持有内部值的读锁。这意味着长生命周期借用可能导致生产者半边阻塞。
/// 建议尽量缩短借用存活时间。此外，如果运行环境允许 `!Send` future，必须确保返回的
/// `Ref` 类型不会跨 `.await` 点存活，否则可能导致死锁。
///
/// 锁的优先级策略取决于底层锁实现，该类型不保证采用任何特定策略。
/// 尤其是，在 `send` 中等待获取锁的生产者，可能会也可能不会阻塞并发的 `borrow` 调用，例如：
///
/// <details><summary>潜在死锁示例</summary>
///
/// ```text
/// // 任务 1（在线程 A 上）   |  // 任务 2（在线程 B 上）
/// let _ref1 = rx.borrow();   |
///                            |  // 将阻塞。
///                            |  let _ = tx.send(());
/// // 可能死锁。              |
/// let _ref2 = rx.borrow();   |
/// ```
/// </details>
#[derive(Debug)]
pub struct Ref<'a, T> {
    inner: RwLockReadGuard<'a, T>,
    has_changed: bool,
}

impl<'a, T> Ref<'a, T> {
    /// 表示借用到的值自上次标记为已看见以来是否视为_已变更_。
    ///
    /// 与 [`Receiver::has_changed()`] 不同，即使通道已经关闭，该方法也不会失败。
    ///
    /// 如果借用来自 [`Sender`]，该函数总是返回 `false`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::watch;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = watch::channel("hello");
    ///
    /// tx.send("goodbye").unwrap();
    /// // 发送端永远不会认为该值已变更。
    /// assert!(!tx.borrow().has_changed());
    ///
    /// // 立即丢弃发送端，仅用于测试。
    /// drop(tx);
    ///
    /// // 即使发送端已经丢弃……
    /// assert!(rx.has_changed().is_err());
    /// // ……修改后的值仍可读取，且会被检测为已变更。
    /// assert_eq!(*rx.borrow(), "goodbye");
    /// assert!(rx.borrow().has_changed());
    ///
    /// // 读取已变更值，并把它标记为已看见。
    /// {
    ///     let received = rx.borrow_and_update();
    ///     assert_eq!(*received, "goodbye");
    ///     assert!(received.has_changed());
    ///     // 离开该作用域时释放读锁。
    /// }
    ///
    /// // 现在该值已经标记为已看见，并且发送端已丢弃，之后不可能再被修改。
    /// assert!(!rx.borrow().has_changed());
    /// # }
    /// ```
    pub fn has_changed(&self) -> bool {
        self.has_changed
    }
}

struct Shared<T> {
    /// 最近一次发送的值。
    value: RwLock<T>,

    /// 当前版本与关闭位。
    ///
    /// 最低位表示“已关闭”状态，其余位表示当前版本。
    state: AtomicState,

    /// 跟踪 `Receiver` 实例数量。
    ref_count_rx: AtomicUsize,

    /// 跟踪 `Sender` 实例数量。
    ref_count_tx: AtomicUsize,

    /// 通知等待中的 receiver：值已经变更。
    notify_rx: big_notify::BigNotify,

    /// 通知监听 `Receiver` 丢弃事件的任务。
    notify_tx: Notify,
}

impl<T: fmt::Debug> fmt::Debug for Shared<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.load();
        f.debug_struct("Shared")
            .field("value", &self.value)
            .field("version", &state.version())
            .field("is_closed", &state.is_closed())
            .field("ref_count_rx", &self.ref_count_rx)
            .finish()
    }
}

pub mod error {
    //! watch 错误类型。

    use std::error::Error;
    use std::fmt;

    /// 发送值失败时产生的错误。
    #[derive(PartialEq, Eq, Clone, Copy)]
    pub struct SendError<T>(pub T);

    // ===== SendError 实现 =====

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

    /// 接收变更通知时产生的错误。
    #[derive(Debug, Clone)]
    pub struct RecvError(pub(super) ());

    // ===== RecvError 实现 =====

    impl fmt::Display for RecvError {
        fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(fmt, "channel closed")
        }
    }

    impl Error for RecvError {}
}

mod big_notify {
    use super::Notify;
    use crate::sync::notify::Notified;

    // 为避免争用 `Notify` 内部的锁，这里保存多个 `Notify` 副本。
    // 随后通过循环访问或随机选择，把线程分散到不同的 `Notify` 对象上。
    //
    // 简单基准显示，随机选择比循环访问略快（可能是因为 `next` 上存在争用），
    // 因此当 Tokio 编译时带有随机数生成器时，优先使用随机选择。
    //
    // 没有随机数生成器时，退回到循环访问。

    pub(super) struct BigNotify {
        #[cfg(not(all(not(loom), feature = "sync", any(feature = "rt", feature = "macros"))))]
        next: std::sync::atomic::AtomicUsize,
        inner: [Notify; 8],
    }

    impl BigNotify {
        pub(super) fn new() -> Self {
            Self {
                #[cfg(not(all(
                    not(loom),
                    feature = "sync",
                    any(feature = "rt", feature = "macros")
                )))]
                next: std::sync::atomic::AtomicUsize::new(0),
                inner: Default::default(),
            }
        }

        pub(super) fn notify_waiters(&self) {
            for notify in &self.inner {
                notify.notify_waiters();
            }
        }

        /// 实现没有随机性的路径。
        #[cfg(not(all(not(loom), feature = "sync", any(feature = "rt", feature = "macros"))))]
        pub(super) fn notified(&self) -> Notified<'_> {
            let i = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % 8;
            self.inner[i].notified()
        }

        /// 实现可使用随机性的路径。
        #[cfg(all(not(loom), feature = "sync", any(feature = "rt", feature = "macros")))]
        pub(super) fn notified(&self) -> Notified<'_> {
            let i = crate::runtime::context::thread_rng_n(8) as usize;
            self.inner[i].notified()
        }
    }
}

use self::state::{AtomicState, Version};
mod state {
    use crate::loom::sync::atomic::AtomicUsize;
    use crate::loom::sync::atomic::Ordering;

    const CLOSED_BIT: usize = 1;

    // 步长使用 2 可以保留最低位的 `CLOSED_BIT`。
    const STEP_SIZE: usize = 2;

    /// 状态中的版本部分，最低位始终为零。
    #[derive(Copy, Clone, Debug, Eq, PartialEq)]
    pub(super) struct Version(usize);

    /// 状态快照。第一位用作 CLOSED 位，其余位用作版本号。
    ///
    /// CLOSED 位跟踪是否所有 sender 都已丢弃。丢弃所有 receiver 不会设置该位。
    #[derive(Copy, Clone, Debug)]
    pub(super) struct StateSnapshot(usize);

    /// 存储在原子整数中的状态。
    ///
    /// `Sender` 存储新状态时使用 `Release` 内存序，`Receiver` 加载当前状态时使用
    /// `Acquire` 内存序。这样可以保证写入的值在移交给 `Receiver` 时可见。
    #[derive(Debug)]
    pub(super) struct AtomicState(AtomicUsize);

    impl Version {
        /// 递减版本号。
        pub(super) fn decrement(&mut self) {
            // 这里必须使用 wrapping decrement，确保该操作与
            // `std::sync::atomic::AtomicUsize::fetch_add()` 的溢出回绕行为一致。
            self.0 = self.0.wrapping_sub(STEP_SIZE);
        }

        pub(super) const INITIAL: Self = Version(0);
    }

    impl StateSnapshot {
        /// 从状态中提取版本号。
        pub(super) fn version(self) -> Version {
            Version(self.0 & !CLOSED_BIT)
        }

        /// 关闭位是否已经设置？
        pub(super) fn is_closed(self) -> bool {
            (self.0 & CLOSED_BIT) == CLOSED_BIT
        }
    }

    impl AtomicState {
        /// 创建未关闭、且版本为 `Version::INITIAL` 的新 `AtomicState`。
        pub(super) fn new() -> Self {
            AtomicState(AtomicUsize::new(Version::INITIAL.0))
        }

        /// 加载当前状态值。
        ///
        /// 仅由接收端和调试逻辑使用。
        ///
        /// 接收端（只读）使用 `Acquire` 内存序，以便与发送端（单写者）正确移交共享值。
        /// 状态总是在修改共享值之后、释放该值的独占锁之前更新。
        pub(super) fn load(&self) -> StateSnapshot {
            StateSnapshot(self.0.load(Ordering::Acquire))
        }

        /// 递增版本计数器。
        pub(super) fn increment_version_while_locked(&self) {
            // 使用 `Release` 内存序，确保共享值的写入发生在版本更新之前。
            // 本方法执行期间，共享值仍受独占锁保护。
            self.0.fetch_add(STEP_SIZE, Ordering::Release);
        }

        /// 在状态中设置关闭位。
        pub(super) fn set_closed(&self) {
            self.0.fetch_or(CLOSED_BIT, Ordering::Release);
        }
    }
}

/// 创建新的 watch 通道，并返回发送和接收句柄。
///
/// [`Sender`] 发送的所有值都会对 [`Receiver`] 句柄可见，但接收半边只能取得最后一次发送的值。
/// 所有中间值都会被丢弃。
///
/// # 示例
///
/// 下面的示例会打印 `hello! world! `。
///
/// ```
/// use tokio::sync::watch;
/// use tokio::time::{Duration, sleep};
///
/// # async fn dox() -> Result<(), Box<dyn std::error::Error>> {
/// let (tx, mut rx) = watch::channel("hello");
///
/// tokio::spawn(async move {
    ///     // 使用等价于 do-while 的循环，先处理初始值，再等待 `changed()` future。
///     loop {
///         println!("{}! ", *rx.borrow_and_update());
///         if rx.changed().await.is_err() {
///             break;
///         }
///     }
/// });
///
/// sleep(Duration::from_millis(100)).await;
/// tx.send("world")?;
/// # Ok(())
/// # }
/// ```
///
/// [`Sender`]: struct@Sender
/// [`Receiver`]: struct@Receiver
pub fn channel<T>(init: T) -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Shared {
        value: RwLock::new(init),
        state: AtomicState::new(),
        ref_count_rx: AtomicUsize::new(1),
        ref_count_tx: AtomicUsize::new(1),
        notify_rx: big_notify::BigNotify::new(),
        notify_tx: Notify::new(),
    });

    let tx = Sender {
        shared: shared.clone(),
    };

    let rx = Receiver {
        shared,
        version: Version::INITIAL,
    };

    (tx, rx)
}

impl<T> Receiver<T> {
    fn from_shared(version: Version, shared: Arc<Shared<T>>) -> Self {
        // 该字段只作为计数器使用，不参与内存访问，因此不需要额外同步。
        shared.ref_count_rx.fetch_add(1, Relaxed);

        Self { shared, version }
    }

    /// 返回最近一次发送的值的引用。
    ///
    /// 该方法不会把返回的值标记为已看见，因此即使你已经通过 `borrow` 看过该值，
    /// 后续调用 [`changed`] 仍可能立即返回。
    ///
    /// 尚未释放的借用会持有内部值的读锁。这意味着长生命周期借用可能导致生产者半边阻塞。
    /// 建议尽量缩短借用存活时间。此外，如果运行环境允许 `!Send` future，必须确保返回的
    /// `Ref` 类型不会跨 `.await` 点存活，否则可能导致死锁。
    ///
    /// 锁的优先级策略取决于底层锁实现，该类型不保证采用任何特定策略。
    /// 尤其是，在 `send` 中等待获取锁的生产者，可能会也可能不会阻塞并发的 `borrow` 调用，例如：
    ///
    /// <details><summary>潜在死锁示例</summary>
    ///
    /// ```text
    /// // 任务 1（在线程 A 上）   |  // 任务 2（在线程 B 上）
    /// let _ref1 = rx.borrow();   |
    ///                            |  // 将阻塞。
    ///                            |  let _ = tx.send(());
    /// // 可能死锁。              |
    /// let _ref2 = rx.borrow();   |
    /// ```
    /// </details>
    ///
    /// 关于何时使用该方法以及何时使用 [`borrow_and_update`]，请参见
    /// [`borrow_and_update` 与 `borrow`](self#borrow_and_update-versus-borrow)。
    ///
    /// [`changed`]: Receiver::changed
    /// [`borrow_and_update`]: Receiver::borrow_and_update
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::watch;
    ///
    /// let (_, rx) = watch::channel("hello");
    /// assert_eq!(*rx.borrow(), "hello");
    /// ```
    pub fn borrow(&self) -> Ref<'_, T> {
        let inner = self.shared.value.read();

        // 取得读锁后不会发生并发写入，因此加载到的版本与借用引用对应。
        let new_version = self.shared.state.load().version();
        let has_changed = self.version != new_version;

        Ref { inner, has_changed }
    }

    /// 返回最近一次发送的值的引用，并把该值标记为已看见。
    ///
    /// 该方法会把当前值标记为已看见。后续 [`changed`] 调用不会立即返回，
    /// 直到 [`Sender`] 再次修改共享值。
    ///
    /// 尚未释放的借用会持有内部值的读锁。这意味着长生命周期借用可能导致生产者半边阻塞。
    /// 建议尽量缩短借用存活时间。此外，如果运行环境允许 `!Send` future，必须确保返回的
    /// `Ref` 类型不会跨 `.await` 点存活，否则可能导致死锁。
    ///
    /// 锁的优先级策略取决于底层锁实现，该类型不保证采用任何特定策略。
    /// 尤其是，在 `send` 中等待获取锁的生产者，可能会也可能不会阻塞并发的 `borrow` 调用，例如：
    ///
    /// <details><summary>潜在死锁示例</summary>
    ///
    /// ```text
    /// // 任务 1（在线程 A 上）               |  // 任务 2（在线程 B 上）
    /// let _ref1 = rx1.borrow_and_update();   |
    ///                                        |  // 将阻塞。
    ///                                        |  let _ = tx.send(());
    /// // 可能死锁。                          |
    /// let _ref2 = rx2.borrow_and_update();   |
    /// ```
    /// </details>
    ///
    /// 关于何时使用该方法以及何时使用 [`borrow`]，请参见
    /// [`borrow_and_update` 与 `borrow`](self#borrow_and_update-versus-borrow)。
    ///
    /// [`changed`]: Receiver::changed
    /// [`borrow`]: Receiver::borrow
    pub fn borrow_and_update(&mut self) -> Ref<'_, T> {
        let inner = self.shared.value.read();

        // 取得读锁后不会发生并发写入，因此加载到的版本与借用引用对应。
        let new_version = self.shared.state.load().version();
        let has_changed = self.version != new_version;

        // 通过更新版本，把共享值标记为已看见。
        self.version = new_version;

        Ref { inner, has_changed }
    }

    /// 检查此通道是否包含当前 receiver 尚未看见的消息。
    ///
    /// 当前值不会被标记为已看见。
    ///
    /// 虽然该方法名为 `has_changed`，但它不会检查消息是否相等；
    /// 因此，即使当前消息与上一条消息相等，只要版本更新，本调用也会返回 true。
    ///
    /// # 错误
    ///
    /// 当且仅当通道已经关闭时，返回 [`RecvError`](error::RecvError)。
    ///
    /// # 示例
    ///
    /// ## 基本用法
    ///
    /// ```
    /// use tokio::sync::watch;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = watch::channel("hello");
    ///
    /// tx.send("goodbye").unwrap();
    ///
    /// assert!(rx.has_changed().unwrap());
    /// assert_eq!(*rx.borrow_and_update(), "goodbye");
    ///
    /// // 该值已经标记为已看见。
    /// assert!(!rx.has_changed().unwrap());
    /// # }
    /// ```
    ///
    /// ## 已关闭通道示例
    ///
    /// ```
    /// use tokio::sync::watch;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, rx) = watch::channel("hello");
    /// tx.send("goodbye").unwrap();
    ///
    /// drop(tx);
    ///
    /// // 通道已经关闭。
    /// assert!(rx.has_changed().is_err());
    /// # }
    /// ```
    pub fn has_changed(&self) -> Result<bool, error::RecvError> {
        // 从状态中加载版本。
        let state = self.shared.state.load();
        if state.is_closed() {
            // 所有 sender 都已经丢弃。
            return Err(error::RecvError(()));
        }
        let new_version = state.version();

        Ok(self.version != new_version)
    }

    /// 将当前状态标记为已变更。
    ///
    /// 调用该方法后，无论是否发送了新值，[`has_changed()`](Self::has_changed)
    /// 都会返回 `true`，[`changed()`](Self::changed) 也会立即返回。
    ///
    /// 这适合在订阅后触发初始变更通知，用于同步新的 receiver。
    pub fn mark_changed(&mut self) {
        self.version.decrement();
    }

    /// 将当前状态标记为未变更。
    ///
    /// 当前值会被该 receiver 视为已看见。
    ///
    /// 如果不关心 receiver 当前可见的值，该方法很有用。
    pub fn mark_unchanged(&mut self) {
        let current_version = self.shared.state.load().version();
        self.version = current_version;
    }

    /// 等待变更通知，然后把当前值标记为已看见。
    ///
    /// 调用该方法时，如果通道中的当前值尚未标记为已看见，本方法会把该值标记为已看见并立即返回。
    /// 如果最新值已经标记为已看见，本方法会休眠，直到连接到此 `Receiver` 的 [`Sender`]
    /// 发送新消息，或所有 [`Sender`] 都被丢弃。
    ///
    /// 更多信息请参见模块级文档中的[*变更通知*](self#change-notifications)。
    ///
    /// # 错误
    ///
    /// 如果通道已经关闭**并且**当前值已看见，则返回 [`RecvError`](error::RecvError)。
    ///
    /// # 取消安全
    ///
    /// 该方法是取消安全的。如果把它作为 [`tokio::select!`](crate::select) 的分支使用，
    /// 而其他分支先完成，则可以保证本次 `changed` 调用不会把任何值标记为已看见。
    ///
    /// [`Sender`]: struct@Sender
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::watch;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, mut rx) = watch::channel("hello");
    ///
    /// tokio::spawn(async move {
    ///     tx.send("goodbye").unwrap();
    /// });
    ///
    /// assert!(rx.changed().await.is_ok());
    /// assert_eq!(*rx.borrow_and_update(), "goodbye");
    ///
    /// // `tx` 句柄已经丢弃。
    /// assert!(rx.changed().await.is_err());
    /// # }
    /// ```
    pub async fn changed(&mut self) -> Result<(), error::RecvError> {
        cooperative(changed_impl(&self.shared, &mut self.version)).await
    }

    /// 等待满足给定条件的值。
    ///
    /// 每当通道上发送了内容，本方法都会调用提供的闭包。
    /// 一旦闭包返回 `true`，本方法会返回传给闭包的那个值的引用。
    ///
    /// 在 `wait_for` 开始等待变更之前，它会先用当前值调用闭包。
    /// 如果闭包对当前值返回 `true`，`wait_for` 会立即返回当前值的引用；
    /// 即使当前值已经被视为已看见，也是如此。
    ///
    /// watch 通道只跟踪最新值。因此，如果连续发送多条消息的速度快于 `wait_for`
    /// 调用闭包的速度，它可能跳过某些更新。每次闭包被调用时，都会传入最新值。
    ///
    /// 本函数返回时，闭包返回 `true` 时接收到的那个值会被视为已看见。
    ///
    /// 如果通道关闭，`wait_for` 会返回 [`RecvError`]。一旦发生这种情况，
    /// 该通道上永远不会再发送消息。返回错误时，可以保证闭包已经用最后一个值调用过，
    /// 且闭包对该值返回了 `false`。如果闭包返回 `true`，则会返回最后一个值而不是错误。
    ///
    /// 与 [`borrow`] 方法一样，返回的借用会持有内部值的读锁。
    /// 这意味着长生命周期借用可能导致生产者半边阻塞。建议尽量缩短借用存活时间。
    /// 更多信息请参见 `borrow` 的文档。
    ///
    /// [`borrow`]: Receiver::borrow
    /// [`RecvError`]: error::RecvError
    ///
    /// # 取消安全
    ///
    /// 该方法是取消安全的。如果把它作为 [`tokio::select!`](crate::select) 的分支使用，
    /// 而其他分支先完成，则可以保证最后一个已看见的值 `val`（如果存在）满足
    /// `f(val) == false`。
    ///
    /// # 触发 panic 的条件
    ///
    /// 当且仅当闭包 `f` panic 时，本方法才会 panic。在这种情况下，此 [`Receiver`]
    /// 拥有或共享的资源不会被 poison。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::watch;
    /// use tokio::time::{sleep, Duration};
    ///
    /// #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// async fn main() {
    ///     let (tx, mut rx) = watch::channel("hello");
    ///
    ///     tokio::spawn(async move {
    ///         sleep(Duration::from_secs(1)).await;
    ///         tx.send("goodbye").unwrap();
    ///     });
    ///
    ///     assert!(rx.wait_for(|val| *val == "goodbye").await.is_ok());
    ///     assert_eq!(*rx.borrow(), "goodbye");
    /// }
    /// ```
    pub async fn wait_for(
        &mut self,
        f: impl FnMut(&T) -> bool,
    ) -> Result<Ref<'_, T>, error::RecvError> {
        cooperative(self.wait_for_inner(f)).await
    }

    async fn wait_for_inner(
        &mut self,
        mut f: impl FnMut(&T) -> bool,
    ) -> Result<Ref<'_, T>, error::RecvError> {
        let mut closed = false;
        loop {
            {
                let inner = self.shared.value.read();

                let new_version = self.shared.state.load().version();
                let has_changed = self.version != new_version;
                self.version = new_version;

                if !closed || has_changed {
                    let result = panic::catch_unwind(panic::AssertUnwindSafe(|| f(&inner)));
                    match result {
                        Ok(true) => {
                            return Ok(Ref { inner, has_changed });
                        }
                        Ok(false) => {
                            // 跳过该值。
                        }
                        Err(panicked) => {
                            // 先释放读锁，避免 poison。
                            drop(inner);
                            // 将 panic 继续转发给调用者。
                            panic::resume_unwind(panicked);
                            // 不可达。
                        }
                    };
                }
            }

            if closed {
                return Err(error::RecvError(()));
            }

            // 等待值发生变化。
            closed = changed_impl(&self.shared, &mut self.version).await.is_err();
        }
    }

    /// 如果两个 receiver 属于同一个通道，则返回 `true`。
    ///
    /// # 示例
    ///
    /// ```
    /// let (tx, rx) = tokio::sync::watch::channel(true);
    /// let rx2 = rx.clone();
    /// assert!(rx.same_channel(&rx2));
    ///
    /// let (tx3, rx3) = tokio::sync::watch::channel(true);
    /// assert!(!rx3.same_channel(&rx2));
    /// ```
    pub fn same_channel(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
    }

    cfg_process_driver! {
        pub(crate) fn try_has_changed(&mut self) -> Option<Result<(), error::RecvError>> {
            maybe_changed(&self.shared, &mut self.version)
        }
    }
}

fn maybe_changed<T>(
    shared: &Shared<T>,
    version: &mut Version,
) -> Option<Result<(), error::RecvError>> {
    // 从状态中加载版本。
    let state = shared.state.load();
    let new_version = state.version();

    if *version != new_version {
        // 记录新版本并返回。
        *version = new_version;
        return Some(Ok(()));
    }

    if state.is_closed() {
        // 所有 sender 都已经丢弃。
        return Some(Err(error::RecvError(())));
    }

    None
}

async fn changed_impl<T>(
    shared: &Shared<T>,
    version: &mut Version,
) -> Result<(), error::RecvError> {
    crate::trace::async_trace_leaf().await;

    loop {
        // 为避免竞态，先请求通知，**再**检查当前值的版本。
        // 如果已经存在新版本，则丢弃通知请求。
        let notified = shared.notify_rx.notified();

        if let Some(ret) = maybe_changed(shared, version) {
            return ret;
        }

        notified.await;
        // 再次循环，以处理伪唤醒。
    }
}

impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        let version = self.version;
        let shared = self.shared.clone();

        Self::from_shared(version, shared)
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        // 该字段只作为计数器使用，不参与内存访问，因此不需要额外同步。
        if 1 == self.shared.ref_count_rx.fetch_sub(1, Relaxed) {
            // 这是最后一个 `Receiver` 句柄，唤醒等待 `Sender::closed()` 的任务。
            self.shared.notify_tx.notify_waiters();
        }
    }
}

impl<T> Sender<T> {
    /// 创建 [`watch`] 通道的发送半边。
    ///
    /// 调用该函数时的错误语义请参见 [`watch::channel`] 文档。
    /// 注意，没有 receiver 时尝试发送值会返回错误。
    ///
    /// [`watch`]: crate::sync::watch
    /// [`watch::channel`]: crate::sync::watch
    ///
    /// # 示例
    /// ```
    /// let sender = tokio::sync::watch::Sender::new(0u8);
    /// assert!(sender.send(3).is_err());
    /// let _rec = sender.subscribe();
    /// assert!(sender.send(4).is_ok());
    /// ```
    pub fn new(init: T) -> Self {
        let (tx, _) = channel(init);
        tx
    }

    /// 通过通道发送新值，并通知所有 receiver。
    ///
    /// 如果通道已经关闭，也就是所有 receiver 都已丢弃，该方法会失败。
    /// 可以使用 [`subscribe`] 方法重新打开通道。不过，当 `send` 失败时，
    /// 该值不会对未来的 receiver 可用，而是随 [`SendError`] 返回。
    ///
    /// 如果希望即使当前没有 receiver，也始终让新值对未来 receiver 可用，
    /// 请改用其它发送方法之一：[`send_if_modified`]、[`send_modify`] 或 [`send_replace`]。
    ///
    /// [`subscribe`]: Sender::subscribe
    /// [`SendError`]: error::SendError
    /// [`send_if_modified`]: Sender::send_if_modified
    /// [`send_modify`]: Sender::send_modify
    /// [`send_replace`]: Sender::send_replace
    pub fn send(&self, value: T) -> Result<(), error::SendError<T>> {
        // 这里基本只作为提示使用，因此同步精确性并不关键。
        if 0 == self.receiver_count() {
            return Err(error::SendError(value));
        }

        self.send_replace(value);
        Ok(())
    }

    /// **无条件地**就地修改被观察值，并通知所有 receiver。
    ///
    /// 该方法可以在不分配新实例的情况下修改被观察值。
    /// 此外，即使没有 receiver，该方法也允许发送值。
    ///
    /// 如果只会在可变借用期间有条件地修改值，优先使用更通用的
    /// [`Self::send_if_modified()`]，以避免未修改值产生不必要的变更通知。
    ///
    /// # 触发 panic 的条件
    ///
    /// 如果调用 `modify` 闭包时发生 panic，本函数也会 panic。
    /// panic 时不会通知任何 receiver。闭包在 panic 前对被观察值所做的全部更改，
    /// 会在后续 `borrow` 调用中可见。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::watch;
    ///
    /// struct State {
    ///     counter: usize,
    /// }
    /// let (state_tx, state_rx) = watch::channel(State { counter: 0 });
    /// state_tx.send_modify(|state| state.counter += 1);
    /// assert_eq!(state_rx.borrow().counter, 1);
    /// ```
    pub fn send_modify<F>(&self, modify: F)
    where
        F: FnOnce(&mut T),
    {
        self.send_if_modified(|value| {
            modify(value);
            true
        });
    }

    /// **有条件地**就地修改被观察值，并且只在实际修改时通知所有 receiver。
    ///
    /// 该方法可以在不分配新实例的情况下修改被观察值。
    /// 此外，即使没有 receiver，该方法也允许发送值。
    ///
    /// 如果值在可变借用期间确实被修改，`modify` 闭包必须返回 `true`。
    /// 只有在可以保证值未被修改时，才应返回 `false`。
    ///
    /// 只有闭包返回 `true` 时才会通知 receiver。如果闭包修改了值但返回 `false`，
    /// 会产生一次*静默修改*：修改后的值会在后续 `borrow` 调用中可见，
    /// 但 receiver 不会收到变更通知。
    ///
    /// 返回闭包的结果：值已修改时为 `true`，否则为 `false`。
    ///
    /// # 触发 panic 的条件
    ///
    /// 如果调用 `modify` 闭包时发生 panic，本函数也会 panic。
    /// panic 时不会通知任何 receiver。闭包在 panic 前对被观察值所做的全部更改，
    /// 会在后续 `borrow` 调用中可见。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::watch;
    ///
    /// struct State {
    ///     counter: usize,
    /// }
    /// let (state_tx, mut state_rx) = watch::channel(State { counter: 1 });
    /// let inc_counter_if_odd = |state: &mut State| {
    ///     if state.counter % 2 == 1 {
    ///         state.counter += 1;
    ///         return true;
    ///     }
    ///     false
    /// };
    ///
    /// assert_eq!(state_rx.borrow().counter, 1);
    ///
    /// assert!(!state_rx.has_changed().unwrap());
    /// assert!(state_tx.send_if_modified(inc_counter_if_odd));
    /// assert!(state_rx.has_changed().unwrap());
    /// assert_eq!(state_rx.borrow_and_update().counter, 2);
    ///
    /// assert!(!state_rx.has_changed().unwrap());
    /// assert!(!state_tx.send_if_modified(inc_counter_if_odd));
    /// assert!(!state_rx.has_changed().unwrap());
    /// assert_eq!(state_rx.borrow_and_update().counter, 2);
    /// ```
    pub fn send_if_modified<F>(&self, modify: F) -> bool
    where
        F: FnOnce(&mut T) -> bool,
    {
        {
            // 获取写锁并更新值。
            let mut lock = self.shared.value.write();

            // 更新值，并捕获函数内部可能发生的 panic。
            let result = panic::catch_unwind(panic::AssertUnwindSafe(|| modify(&mut lock)));
            match result {
                Ok(modified) => {
                    if !modified {
                        // 未修改时提前退出，不通知 receiver。
                        return false;
                    }
                    // 已修改则继续发布新版本。
                }
                Err(panicked) => {
                    // 先释放锁，避免 poison。
                    drop(lock);
                    // 将 panic 继续转发给调用者。
                    panic::resume_unwind(panicked);
                    // 不可达。
                }
            };

            self.shared.state.increment_version_while_locked();

            // 释放写锁。
            //
            // 持锁递增版本计数器，可以保证 receiver 能判断当前正在查看的值对应哪个版本号。
            drop(lock);
        }

        self.shared.notify_rx.notify_waiters();

        true
    }

    /// 通过通道发送新值，通知所有 receiver，并返回通道中的前一个值。
    ///
    /// 该方法适合复用被观察值内部的缓冲区。
    /// 此外，即使没有 receiver，该方法也允许发送值。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::watch;
    ///
    /// let (tx, _rx) = watch::channel(1);
    /// assert_eq!(tx.send_replace(2), 1);
    /// assert_eq!(tx.send_replace(3), 2);
    /// ```
    pub fn send_replace(&self, mut value: T) -> T {
        // 将旧的被观察值与新值交换。
        self.send_modify(|old| mem::swap(old, &mut value));

        value
    }

    /// 返回最近一次发送的值的引用。
    ///
    /// 尚未释放的借用会持有内部值的读锁。这意味着长生命周期借用可能导致生产者半边阻塞。
    /// 建议尽量缩短借用存活时间。此外，如果运行环境允许 `!Send` future，必须确保返回的
    /// `Ref` 类型不会跨 `.await` 点存活，否则可能导致死锁。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::watch;
    ///
    /// let (tx, _) = watch::channel("hello");
    /// assert_eq!(*tx.borrow(), "hello");
    /// ```
    pub fn borrow(&self) -> Ref<'_, T> {
        let inner = self.shared.value.read();

        // sender/producer 总是看见当前版本。
        let has_changed = false;

        Ref { inner, has_changed }
    }

    /// 检查通道是否已经关闭。
    ///
    /// 当所有 receiver 都已丢弃时，通道会关闭。
    ///
    /// # 示例
    ///
    /// ```
    /// let (tx, rx) = tokio::sync::watch::channel(());
    /// assert!(!tx.is_closed());
    ///
    /// drop(rx);
    /// assert!(tx.is_closed());
    /// ```
    pub fn is_closed(&self) -> bool {
        self.receiver_count() == 0
    }

    /// 在所有 receiver 都已丢弃时完成。
    ///
    /// 这允许生产者在已生产值不再被消费时收到通知，并立即停止后续工作。
    /// 通道关闭后，唯一的重新打开方式是调用 [`Sender::subscribe`] 获取新的 receiver。
    ///
    /// 如果通道只是短暂关闭（例如最后一个 receiver 被丢弃后又调用了 `subscribe`），
    /// 那么本次 `closed` 调用可能返回，也可能没有“观察到”这段短暂关闭。
    ///
    /// # 取消安全
    ///
    /// 该方法是取消安全的。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::watch;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, rx) = watch::channel("hello");
    ///
    /// tokio::spawn(async move {
    ///     // 使用 `rx`。
    ///     drop(rx);
    /// });
    ///
    /// // 等待 `rx` 被丢弃。
    /// tx.closed().await;
    /// println!("the `rx` handles dropped")
    /// # }
    /// ```
    pub async fn closed(&self) {
        cooperative(async {
            crate::trace::async_trace_leaf().await;

            while self.receiver_count() > 0 {
                let notified = self.shared.notify_tx.notified();

                if self.receiver_count() == 0 {
                    return;
                }

                notified.await;
                // 期间通道可能已经通过调用 `subscribe` 重新打开，因此继续循环检查。
            }
        })
        .await;
    }

    /// 创建一个连接到此 `Sender` 的新 [`Receiver`]。
    ///
    /// 调用 `subscribe` 前发送的所有消息，都会在新的 `Receiver` 中初始标记为已看见。
    ///
    /// 即使当前没有其它 receiver，也可以调用此方法；在这种情况下，通道会重新打开。
    ///
    /// # 示例
    ///
    /// 新通道会接收此 `Sender` 上发送的消息。
    ///
    /// ```
    /// use tokio::sync::watch;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, _rx) = watch::channel(0u64);
    ///
    /// tx.send(5).unwrap();
    ///
    /// let rx = tx.subscribe();
    /// assert_eq!(5, *rx.borrow());
    ///
    /// tx.send(10).unwrap();
    /// assert_eq!(10, *rx.borrow());
    /// # }
    /// ```
    ///
    /// 最新消息会被新通道视为已看见，因此该测试保证会通过。
    ///
    /// ```
    /// use tokio::sync::watch;
    /// use tokio::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, _rx) = watch::channel(0u64);
    /// tx.send(5).unwrap();
    /// let mut rx = tx.subscribe();
    ///
    /// tokio::spawn(async move {
    ///     // 通过 spawn 和 sleep，确保消息在 `main` 调用 `changed` 后才发送。
    ///     # if false {
    ///     tokio::time::sleep(Duration::from_millis(10)).await;
    ///     # }
    ///     tx.send(100).unwrap();
    /// });
    ///
    /// rx.changed().await.unwrap();
    /// assert_eq!(100, *rx.borrow());
    /// # }
    /// ```
    pub fn subscribe(&self) -> Receiver<T> {
        let shared = self.shared.clone();
        let version = shared.state.load().version();

        // 状态里的 CLOSED 位只跟踪 sender 是否已丢弃；因此即使这里重新打开通道，
        // 也不需要清除该位。
        Receiver::from_shared(version, shared)
    }

    /// 返回当前存在的 receiver 数量。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::watch;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx, rx1) = watch::channel("hello");
    ///
    /// assert_eq!(1, tx.receiver_count());
    ///
    /// let mut _rx2 = rx1.clone();
    ///
    /// assert_eq!(2, tx.receiver_count());
    /// # }
    /// ```
    pub fn receiver_count(&self) -> usize {
        self.shared.ref_count_rx.load(Relaxed)
    }

    /// 返回当前存在的 sender 数量。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::watch;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let (tx1, rx) = watch::channel("hello");
    ///
    /// assert_eq!(1, tx1.sender_count());
    ///
    /// let tx2 = tx1.clone();
    ///
    /// assert_eq!(2, tx1.sender_count());
    /// assert_eq!(2, tx2.sender_count());
    /// # }
    /// ```
    pub fn sender_count(&self) -> usize {
        self.shared.ref_count_tx.load(Relaxed)
    }

    /// 如果两个 sender 属于同一个通道，则返回 `true`。
    ///
    /// # 示例
    ///
    /// ```
    /// let (tx, rx) = tokio::sync::watch::channel(true);
    /// let tx2 = tx.clone();
    /// assert!(tx.same_channel(&tx2));
    ///
    /// let (tx3, rx3) = tokio::sync::watch::channel(true);
    /// assert!(!tx3.same_channel(&tx2));
    /// ```
    pub fn same_channel(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        if self.shared.ref_count_tx.fetch_sub(1, AcqRel) == 1 {
            self.shared.state.set_closed();
            self.shared.notify_rx.notify_waiters();
        }
    }
}

// ===== Ref 实现 =====

impl<T> ops::Deref for Ref<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.inner.deref()
    }
}

#[cfg(all(test, loom))]
mod tests {
    use futures::future::FutureExt;
    use loom::thread;

    // 针对 https://github.com/tokio-rs/tokio/issues/3168 的回归测试。
    #[test]
    fn watch_spurious_wakeup() {
        loom::model(|| {
            let (send, mut recv) = crate::sync::watch::channel(0i32);

            send.send(1).unwrap();

            let send_thread = thread::spawn(move || {
                send.send(2).unwrap();
                send
            });

            recv.changed().now_or_never();

            let send = send_thread.join().unwrap();
            let recv_thread = thread::spawn(move || {
                recv.changed().now_or_never();
                recv.changed().now_or_never();
                recv
            });

            send.send(3).unwrap();

            let mut recv = recv_thread.join().unwrap();
            let send_thread = thread::spawn(move || {
                send.send(2).unwrap();
            });

            recv.changed().now_or_never();

            send_thread.join().unwrap();
        });
    }

    #[test]
    fn watch_borrow() {
        loom::model(|| {
            let (send, mut recv) = crate::sync::watch::channel(0i32);

            assert!(send.borrow().eq(&0));
            assert!(recv.borrow().eq(&0));

            send.send(1).unwrap();
            assert!(send.borrow().eq(&1));

            let send_thread = thread::spawn(move || {
                send.send(2).unwrap();
                send
            });

            recv.changed().now_or_never();

            let send = send_thread.join().unwrap();
            let recv_thread = thread::spawn(move || {
                recv.changed().now_or_never();
                recv.changed().now_or_never();
                recv
            });

            send.send(3).unwrap();

            let recv = recv_thread.join().unwrap();
            assert!(recv.borrow().eq(&3));
            assert!(send.borrow().eq(&3));

            send.send(2).unwrap();

            thread::spawn(move || {
                assert!(recv.borrow().eq(&2));
            });
            assert!(send.borrow().eq(&2));
        });
    }
}
