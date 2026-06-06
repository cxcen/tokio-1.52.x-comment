#![cfg_attr(not(feature = "rt"), allow(dead_code))]

//! 时间源抽象。
//!
//! 默认情况下，Tokio 使用 `std::time::Instant::now()`。启用 `test-util` feature 后，
//! `now()` 返回的值可以由测试控制。

cfg_not_test_util! {
    use crate::time::{Instant};

    #[derive(Debug, Clone)]
    pub(crate) struct Clock {}

    pub(crate) fn now() -> Instant {
        Instant::from_std(std::time::Instant::now())
    }

    impl Clock {
        pub(crate) fn new(_enable_pausing: bool, _start_paused: bool) -> Clock {
            Clock {}
        }

        pub(crate) fn now(&self) -> Instant {
            now()
        }
    }
}

cfg_test_util! {
    use crate::time::{Duration, Instant};
    use crate::loom::sync::Mutex;
    use crate::loom::sync::atomic::Ordering;
    use std::sync::atomic::AtomicBool as StdAtomicBool;

    cfg_rt! {
        #[track_caller]
        fn with_clock<R>(f: impl FnOnce(Option<&Clock>) -> Result<R, &'static str>) -> R {
            use crate::runtime::Handle;

            let res = match Handle::try_current() {
                Ok(handle) => f(Some(handle.inner.driver().clock())),
                Err(ref e) if e.is_missing_context() => f(None),
                Err(_) => panic!("{}", crate::util::error::THREAD_LOCAL_DESTROYED_ERROR),
            };

            match res {
                Ok(ret) => ret,
                Err(msg) => panic!("{}", msg),
            }
        }
    }

    cfg_not_rt! {
        #[track_caller]
        fn with_clock<R>(f: impl FnOnce(Option<&Clock>) -> Result<R, &'static str>) -> R {
            match f(None) {
                Ok(ret) => ret,
                Err(msg) => panic!("{}", msg),
            }
        }
    }

    /// 时间源句柄。
    #[derive(Debug)]
    pub(crate) struct Clock {
        inner: Mutex<Inner>,
    }

    // 记录时钟是否曾经被暂停过。
    //
    // 这是热路径优化：如果发布构建意外启用了 `test-util`，未暂停时间时仍可避免触碰 mutex。
    // 使用静态变量还能避免访问线程局部存储；这里直接使用 `std` 的 `AtomicBool`，
    // 因为 loom 不支持 static atomics。
    static DID_PAUSE_CLOCK: StdAtomicBool = StdAtomicBool::new(false);

    #[derive(Debug)]
    struct Inner {
        /// 是否允许暂停时间。
        enable_pausing: bool,

        /// 当前 Tokio 时钟使用的基准时间点。
        base: std::time::Instant,

        /// 时钟上一次恢复为非冻结状态时的真实系统时间点。
        unfrozen: Option<std::time::Instant>,

        /// 仍在生效的 `inhibit_auto_advance` 调用数量。
        auto_advance_inhibit_count: usize,
    }

    /// 暂停时间。
    ///
    /// 当前 [`Instant::now()`](crate::time::Instant::now) 的值会被保存；之后所有
    /// `Instant::now()` 调用都返回这个保存值。保存值可以通过 [`advance`] 显式推进，
    /// 也可以在 runtime 没有其它工作时由自动推进机制推进。
    ///
    /// 这只影响 Tokio 的 [`Instant`](crate::time::Instant)，标准库的
    /// `std::time::Instant` 仍按系统时间工作。
    ///
    /// # Runtime 要求
    ///
    /// 暂停时间要求使用 `current_thread` Tokio runtime。这也是 `#[tokio::test]` 默认使用的
    /// runtime。也可以通过 `Builder::start_paused` 让 runtime 初始化时就进入暂停状态。
    ///
    /// 如果程序一开始就需要暂停时间，更推荐在 `main` 或 `test` 宏上配置：
    ///
    /// ```
    /// #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// async fn main() {
    ///    println!("Hello world");
    /// }
    /// ```
    ///
    /// # Panic 条件
    ///
    /// 在以下情况下会 panic：
    ///
    /// - 时间已经被冻结。
    /// - 调用位置不在 `current_thread` Tokio runtime 内。
    ///
    /// # 自动推进
    ///
    /// 如果时间已暂停，且 runtime 没有其它可执行工作，时钟会自动推进到下一个待触发 timer。
    /// 这意味着 await [`Sleep`] 或其它基于 timer 的原语时，runtime 可能推进当前时间。
    ///
    /// # 阻止自动推进
    ///
    /// 某些测试需要在等待 I/O 或其它异步操作时保持时钟暂停，并阻止自动推进。可以使用
    /// [`spawn_blocking`] 包装 I/O 操作来实现这一点。
    ///
    /// 当 blocking 任务正在运行时，时钟自动推进会被临时抑制。这允许测试等待 I/O 完成，
    /// 同时保持暂停时钟不动：
    ///
    /// ```ignore
    /// use tokio::time::{Duration, Instant};
    /// use tokio::task;
    ///
    /// #[tokio::test(start_paused = true)]
    /// async fn test_with_io() {
    ///     let start = Instant::now();
    ///
    ///     // 这个 blocking 任务运行期间，时钟不会自动推进。
    ///     let result = task::spawn_blocking(|| {
    ///         // 在这里执行 I/O 操作。
    ///         std::thread::sleep(std::time::Duration::from_millis(10));
    ///         42
    ///     }).await.unwrap();
    ///
    ///     // 时间没有被推进。
    ///     assert_eq!(start.elapsed(), Duration::ZERO);
    /// }
    /// ```
    ///
    /// [`Sleep`]: crate::time::Sleep
    /// [`advance`]: crate::time::advance
    /// [`spawn_blocking`]: crate::task::spawn_blocking
    #[track_caller]
    pub fn pause() {
        with_clock(|maybe_clock| {
            match maybe_clock {
                Some(clock) => clock.pause(),
                None => Err("time cannot be frozen from outside the Tokio runtime"),
            }
        });
    }

    /// 恢复时间。
    ///
    /// 清除保存的 `Instant::now()` 值。之后的 [`Instant::now()`](crate::time::Instant::now)
    /// 调用会重新跟随系统时间。
    ///
    /// # Panic 条件
    ///
    /// 在以下情况下会 panic：
    ///
    /// - 时间当前没有被冻结。
    /// - 调用位置不在 Tokio runtime 内。
    #[track_caller]
    pub fn resume() {
        with_clock(|maybe_clock| {
            let clock = match maybe_clock {
                Some(clock) => clock,
                None => return Err("time cannot be frozen from outside the Tokio runtime"),
            };

            let mut inner = clock.inner.lock();

            if inner.unfrozen.is_some() {
                return Err("time is not frozen");
            }

            inner.unfrozen = Some(std::time::Instant::now());
            Ok(())
        });
    }

    /// 推进暂停的时间。
    ///
    /// 将保存的 `Instant::now()` 值向前推进 `duration`。之后的
    /// [`Instant::now()`](crate::time::Instant::now) 调用会返回推进后的结果。
    ///
    /// 该函数会让当前时间一次性跳到未来。这意味着所有 deadline 早于新时间的 `sleep`
    /// 都会“同时”变为完成，runtime 可以按任意顺序 poll 它们。另外，该方法不会等待
    /// 被跨过的 `sleep` 调用真正完成。如果需要等待 timer 按顺序触发，应改用 [`sleep`]
    /// 并依赖 runtime 的自动推进机制。
    ///
    /// 注意：调用 `advance` 后，`sleep` 不保证在下一次被 poll 时立刻完成。例如 runtime
    /// 可能尚未触达 timer driver。但如果第一次没有完成，runtime 会很快再次 poll 该任务。
    ///
    /// # 何时改用 `sleep`
    ///
    /// **重要：** `advance` 适合测试中立即跳过一段时间，但它有一些限制，不适合所有场景：
    ///
    /// - **强制触发 timeout：** 如果要可靠触发超时，优先使用带自动推进的 [`sleep`]，
    ///   而不是 `advance`。`advance` 会跳过时间，但不保证代码继续前所有 timer 都已处理。
    ///
    /// - **模拟冻结后恢复：** 如果要模拟程序冻结然后恢复，`advance` 的批量到期行为可能不符合预期。
    ///   推进期间到期的所有 timer 会同时完成。
    ///
    /// 对多数“等待一段时间并让所有 timer 按顺序触发”的测试，使用 [`sleep`] 更合适：
    ///
    /// ```ignore
    /// use tokio::time::{self, Duration};
    ///
    /// #[tokio::test(start_paused = true)]
    /// async fn test_timeout_reliable() {
    ///     // 使用带自动推进的 sleep 进行可靠的 timeout 测试。
    ///     time::sleep(Duration::from_secs(5)).await;
    ///     // 计划在 5 秒内触发的所有 timer 现在都已经按顺序处理。
    /// }
    /// ```
    ///
    /// # Panic 条件
    ///
    /// 在以下情况下会 panic：
    ///
    /// - 时钟没有被冻结，也就是调用该方法前必须先调用 [`pause`]。
    /// - 调用位置不在 Tokio runtime 内。
    /// - 输入 `duration` 过大，例如 [`Duration::MAX`]，无法安全加到当前时间而不溢出。
    ///
    /// # 注意事项
    ///
    /// 不建议使用非常大的 `duration`，因为溢出会导致 panic。
    ///
    /// # 自动推进
    ///
    /// 如果时间已暂停且 runtime 无事可做，runtime 会把时间推进到下一个 timer。
    /// 详情见 [`pause`] 的自动推进说明。
    ///
    /// [`sleep`]: fn@crate::time::sleep
    pub async fn advance(duration: Duration) {
        with_clock(|maybe_clock| {
            let clock = match maybe_clock {
                Some(clock) => clock,
                None => return Err("time cannot be frozen from outside the Tokio runtime"),
            };

            clock.advance(duration)
        });

        crate::task::yield_now().await;
    }

    /// 返回当前时间点，并纳入暂停时间的影响。
    pub(crate) fn now() -> Instant {
        if !DID_PAUSE_CLOCK.load(Ordering::Acquire) {
            return Instant::from_std(std::time::Instant::now());
        }

        with_clock(|maybe_clock| {
            Ok(if let Some(clock) = maybe_clock {
                clock.now()
            } else {
                Instant::from_std(std::time::Instant::now())
            })
        })
    }

    impl Clock {
        /// 返回使用当前执行上下文时间源的新 `Clock` 实例。
        pub(crate) fn new(enable_pausing: bool, start_paused: bool) -> Clock {
            let now = std::time::Instant::now();

            let clock = Clock {
                inner: Mutex::new(Inner {
                    enable_pausing,
                    base: now,
                    unfrozen: Some(now),
                    auto_advance_inhibit_count: 0,
                }),
            };

            if start_paused {
                if let Err(msg) = clock.pause() {
                    panic!("{}", msg);
                }
            }

            clock
        }

        pub(crate) fn pause(&self) -> Result<(), &'static str> {
            let mut inner = self.inner.lock();

            if !inner.enable_pausing {
                return Err("`time::pause()` requires the `current_thread` Tokio runtime. \
                        This is the default Runtime used by `#[tokio::test].");
            }

            // 标记时钟曾经进入过暂停状态。
            DID_PAUSE_CLOCK.store(true, Ordering::Release);

            let elapsed = match inner.unfrozen.as_ref() {
                Some(v) => v.elapsed(),
                None => return Err("time is already frozen")
            };
            inner.base += elapsed;
            inner.unfrozen = None;

            Ok(())
        }

        /// 临时阻止时钟自动推进，详情见 `tokio::time::pause`。
        pub(crate) fn inhibit_auto_advance(&self) {
            let mut inner = self.inner.lock();
            inner.auto_advance_inhibit_count += 1;
        }

        pub(crate) fn allow_auto_advance(&self) {
            let mut inner = self.inner.lock();
            inner.auto_advance_inhibit_count -= 1;
        }

        pub(crate) fn can_auto_advance(&self) -> bool {
            let inner = self.inner.lock();
            inner.unfrozen.is_none() && inner.auto_advance_inhibit_count == 0
        }

        pub(crate) fn advance(&self, duration: Duration) -> Result<(), &'static str> {
            let mut inner = self.inner.lock();

            if inner.unfrozen.is_some() {
                return Err("time is not frozen");
            }

            inner.base += duration;
            Ok(())
        }

        pub(crate) fn now(&self) -> Instant {
            let inner = self.inner.lock();

            let mut ret = inner.base;

            if let Some(unfrozen) = inner.unfrozen {
                ret += unfrozen.elapsed();
            }

            Instant::from_std(ret)
        }
    }
}
