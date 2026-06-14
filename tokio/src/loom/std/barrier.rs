//! 提供 `wait_timeout` 的 `Barrier`。
//!
//! 该实现镜像 Rust 标准库的实现。

use crate::loom::sync::{Condvar, Mutex};
use std::fmt;
use std::time::{Duration, Instant};

/// barrier 允许多个线程同步某项计算的开始。
///
/// # 示例
///
/// ```
/// # #[cfg(not(target_family = "wasm"))]
/// # {
/// use std::sync::{Arc, Barrier};
/// use std::thread;
///
/// let mut handles = Vec::with_capacity(10);
/// let barrier = Arc::new(Barrier::new(10));
/// for _ in 0..10 {
///     let c = Arc::clone(&barrier);
///     // 相同消息会一起打印。
///     // 不会看到任何交错输出。
///     handles.push(thread::spawn(move|| {
///         println!("before wait");
///         c.wait();
///         println!("after wait");
///     }));
/// }
/// // 等待其他线程完成。
/// for handle in handles {
///     handle.join().unwrap();
/// }
/// # }
/// ```
pub(crate) struct Barrier {
    lock: Mutex<BarrierState>,
    cvar: Condvar,
    num_threads: usize,
}

// double barrier 的内部状态。
struct BarrierState {
    count: usize,
    generation_id: usize,
}

/// 当 [`Barrier`] 中的所有线程已经 rendezvous 时，[`Barrier::wait()`] 会返回
/// `BarrierWaitResult`。
///
/// # 示例
///
/// ```
/// use std::sync::Barrier;
///
/// let barrier = Barrier::new(1);
/// let barrier_wait_result = barrier.wait();
/// ```
pub(crate) struct BarrierWaitResult(bool);

impl fmt::Debug for Barrier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Barrier").finish_non_exhaustive()
    }
}

impl Barrier {
    /// 创建一个可以阻塞给定数量线程的新 barrier。
    ///
    /// barrier 会阻塞调用 [`wait()`] 的 `n - 1` 个线程；当第 `n` 个线程调用 [`wait()`] 时，
    /// 会一次性唤醒所有线程。
    ///
    /// [`wait()`]: Barrier::wait
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Barrier;
    ///
    /// let barrier = Barrier::new(10);
    /// ```
    #[must_use]
    pub(crate) fn new(n: usize) -> Barrier {
        Barrier {
            lock: Mutex::new(BarrierState {
                count: 0,
                generation_id: 0,
            }),
            cvar: Condvar::new(),
            num_threads: n,
        }
    }

    /// 阻塞当前线程，直到所有线程都在此 rendezvous。
    ///
    /// 所有线程 rendezvous 一次后，barrier 可以重复使用，并可持续使用。
    ///
    /// 某一个任意线程从该函数返回时，会收到一个从 [`BarrierWaitResult::is_leader()`] 返回
    /// `true` 的 [`BarrierWaitResult`]；其他所有线程会收到一个从
    /// [`BarrierWaitResult::is_leader()`] 返回 `false` 的结果。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use std::sync::{Arc, Barrier};
    /// use std::thread;
    ///
    /// let mut handles = Vec::with_capacity(10);
    /// let barrier = Arc::new(Barrier::new(10));
    /// for _ in 0..10 {
    ///     let c = Arc::clone(&barrier);
    ///     // 相同消息会一起打印。
    ///     // 不会看到任何交错输出。
    ///     handles.push(thread::spawn(move|| {
    ///         println!("before wait");
    ///         c.wait();
    ///         println!("after wait");
    ///     }));
    /// }
    /// // 等待其他线程完成。
    /// for handle in handles {
    ///     handle.join().unwrap();
    /// }
    /// # }
    /// ```
    pub(crate) fn wait(&self) -> BarrierWaitResult {
        let mut lock = self.lock.lock();
        let local_gen = lock.generation_id;
        lock.count += 1;
        if lock.count < self.num_threads {
            // 需要 while 循环来防御虚假唤醒。
            // https://en.wikipedia.org/wiki/Spurious_wakeup
            while local_gen == lock.generation_id {
                lock = self.cvar.wait(lock).unwrap();
            }
            BarrierWaitResult(false)
        } else {
            lock.count = 0;
            lock.generation_id = lock.generation_id.wrapping_add(1);
            self.cvar.notify_all();
            BarrierWaitResult(true)
        }
    }

    /// 阻塞当前线程，最多等待 `timeout` 时长，直到所有线程都在此 rendezvous。
    pub(crate) fn wait_timeout(&self, timeout: Duration) -> Option<BarrierWaitResult> {
        // 该实现镜像 `wait`，但把每个阻塞操作替换成支持超时的替代实现。

        let deadline = Instant::now() + timeout;

        // 最多用 `timeout` 时长获取 `self.lock`。
        let mut lock = loop {
            if let Some(guard) = self.lock.try_lock() {
                break guard;
            } else if Instant::now() > deadline {
                return None;
            } else {
                std::thread::yield_now();
            }
        };

        // 缩短 `timeout`，扣除获取 `lock` 已消耗的时间。
        let timeout = deadline.saturating_duration_since(Instant::now());

        let local_gen = lock.generation_id;
        lock.count += 1;
        if lock.count < self.num_threads {
            // 需要 while 循环来防御虚假唤醒。
            // https://en.wikipedia.org/wiki/Spurious_wakeup
            while local_gen == lock.generation_id {
                let (guard, timeout_result) = self.cvar.wait_timeout(lock, timeout).unwrap();
                lock = guard;
                if timeout_result.timed_out() {
                    return None;
                }
            }
            Some(BarrierWaitResult(false))
        } else {
            lock.count = 0;
            lock.generation_id = lock.generation_id.wrapping_add(1);
            self.cvar.notify_all();
            Some(BarrierWaitResult(true))
        }
    }
}

impl fmt::Debug for BarrierWaitResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BarrierWaitResult")
            .field("is_leader", &self.is_leader())
            .finish()
    }
}

impl BarrierWaitResult {
    /// 如果此线程是本次 [`Barrier::wait()`] 调用的“leader thread”，则返回 `true`。
    ///
    /// 只有一个线程会从其结果中得到 `true`，其他所有线程都会得到 `false`。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Barrier;
    ///
    /// let barrier = Barrier::new(1);
    /// let barrier_wait_result = barrier.wait();
    /// println!("{:?}", barrier_wait_result.is_leader());
    /// ```
    #[must_use]
    pub(crate) fn is_leader(&self) -> bool {
        self.0
    }
}
