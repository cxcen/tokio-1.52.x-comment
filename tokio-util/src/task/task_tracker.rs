//! 与 [`TaskTracker`] 集合相关的类型。
//!
//! 详见 [`TaskTracker`] 的文档。

use pin_project_lite::pin_project;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::sync::{futures::Notified, Notify};

#[cfg(feature = "rt")]
use tokio::{
    runtime::Handle,
    task::{JoinHandle, LocalSet},
};

/// 用于等待一组任务全部退出的任务跟踪器。
///
/// 它通常与 [`CancellationToken`] 配合实现[优雅关闭][graceful shutdown]：用
/// `CancellationToken` 向任务发出“该关闭了”的信号，再用 `TaskTracker` 等待它们真正完成关闭。
///
/// `TaskTracker` 还维护一个 `closed`（已关闭）布尔标志。它用于处理“跟踪器当前为空、但我们
/// 还不想关闭”的情形。因此，[`wait`] 方法会等到**以下两件事同时成立**才返回：
///
///  * 跟踪器已经通过 [`close`] 方法被关闭；
///  * 跟踪器为空，即它跟踪的所有任务都已退出。
///
/// 当一次 [`wait`] 调用返回时，可以保证所有被跟踪任务都已退出、且其 future 的析构函数也已
/// 运行完毕。不过此后可能仍有极短的时间窗口内 [`JoinHandle::is_finished`] 返回 false。
///
/// # 与 `JoinSet` 的对比
///
/// Tokio 主 crate 中有一个类似的集合 [`JoinSet`]。`JoinSet` 功能远比 `TaskTracker` 丰富，
/// 因此只有在需要 `TaskTracker` 独有特性之一时才应选用它：
///
///  1. 任务退出后，`TaskTracker` 允许任务**立即释放自身内存**。
///  2. 只要不关闭 `TaskTracker`，即便它为空，[`wait`] 也不会返回。
///  3. `TaskTracker` 插入任务**无需可变（`&mut`）访问**。
///  4. `TaskTracker` 可被克隆，从而与大量任务共享。
///
/// 其中第 1 点最为关键。[`JoinSet`] 会保存每个任务的返回值；若调用方不断插入任务却从不调用
/// [`join_next`]，这些返回值会持续堆积、占用内存——**即便**大多数任务早已退出，最终可能导致
/// 进程内存耗尽。`TaskTracker` 不会有此问题：任务一旦退出便立即从跟踪器中移除。
///
/// 注意：与 [`JoinSet`] 不同，drop 一个 `TaskTracker` **不会**中止任务。
///
/// # Examples
///
/// 更多示例请见[优雅关闭][graceful shutdown]专题页。
///
/// ## 派生任务并等待它们退出
///
/// 这是一个简单示例。对于这种场景，其实更适合直接用 [`JoinSet`]。
///
/// ```
/// use tokio_util::task::TaskTracker;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let tracker = TaskTracker::new();
///
/// for i in 0..10 {
///     tracker.spawn(async move {
///         println!("Task {} is running!", i);
///     });
/// }
/// // Once we spawned everything, we close the tracker.
/// tracker.close();
///
/// // Wait for everything to finish.
/// tracker.wait().await;
///
/// println!("This is printed after all of the tasks.");
/// # }
/// ```
///
/// ## 等待任务退出
///
/// 本示例展示 `TaskTracker` 的预期用法：配合 [`CancellationToken`] 实现优雅关闭。
/// ```
/// use tokio_util::sync::CancellationToken;
/// use tokio_util::task::TaskTracker;
/// use tokio_util::time::FutureExt;
///
/// use tokio::time::{self, Duration};
///
/// async fn background_task(num: u64) {
///     for i in 0..10 {
///         time::sleep(Duration::from_millis(100*num)).await;
///         println!("Background task {} in iteration {}.", num, i);
///     }
/// }
///
/// #[tokio::main]
/// # async fn _hidden() {}
/// # #[tokio::main(flavor = "current_thread", start_paused = true)]
/// async fn main() {
///     let tracker = TaskTracker::new();
///     let token = CancellationToken::new();
///
///     for i in 0..10 {
///         let token = token.clone();
///         tracker.spawn(async move {
///             // Use a `with_cancellation_token_owned` to kill the background task
///             // if the token is cancelled.
///             match background_task(i)
///                 .with_cancellation_token_owned(token)
///                 .await
///             {
///                 Some(()) => println!("Task {} exiting normally.", i),
///                 None => {
///                     // Do some cleanup before we really exit.
///                     time::sleep(Duration::from_millis(50)).await;
///                     println!("Task {} finished cleanup.", i);
///                 }
///             }
///         });
///     }
///
///     // Spawn a background task that will send the shutdown signal.
///     {
///         let tracker = tracker.clone();
///         tokio::spawn(async move {
///             // Normally you would use something like ctrl-c instead of
///             // sleeping.
///             time::sleep(Duration::from_secs(2)).await;
///             tracker.close();
///             token.cancel();
///         });
///     }
///
///     // Wait for all tasks to exit.
///     tracker.wait().await;
///
///     println!("All tasks have exited now.");
/// }
/// ```
///
/// [`CancellationToken`]: crate::sync::CancellationToken
/// [`JoinHandle::is_finished`]: tokio::task::JoinHandle::is_finished
/// [`JoinSet`]: tokio::task::JoinSet
/// [`close`]: Self::close
/// [`join_next`]: tokio::task::JoinSet::join_next
/// [`wait`]: Self::wait
/// [graceful shutdown]: https://tokio.rs/tokio/topics/shutdown
pub struct TaskTracker {
    inner: Arc<TaskTrackerInner>,
}

/// 表示一个被 [`TaskTracker`] 跟踪的任务。
#[must_use]
#[derive(Debug)]
pub struct TaskTrackerToken {
    task_tracker: TaskTracker,
}

struct TaskTrackerInner {
    /// 用一个原子整数同时编码两部分状态：
    ///
    /// - 最低位（bit 0）：跟踪器是否已关闭（closed）。
    /// - 其余高位：当前被跟踪任务的数量。
    ///
    /// 因此 `state == 1` 恰好表示“已关闭且为空”，这也是 [`wait`](TaskTracker::wait) 的完成
    /// 条件；任务计数以 2 为步长增减（见 `add_task` / `drop_task`），关闭位的翻转则不影响计数。
    state: AtomicUsize,
    /// 用于在最后一个任务退出（且已关闭）时通知所有等待者。
    on_last_exit: Notify,
}

pin_project! {
    /// 一个被 [`TaskTracker`] 当作任务来跟踪的 future。
    ///
    /// 在该 future 被 drop 之前，与之关联的 [`TaskTracker`] 无法完成（即 [`wait`] 不会返回）。
    /// 注意计数的减少发生在**该 future 被 drop 时**，而非其 `poll` 返回 [`Poll::Ready`] 时。
    ///
    /// 本 future 由 [`TaskTracker::track_future`] 返回。
    ///
    /// [`wait`]: TaskTracker::wait
    #[must_use = "futures do nothing unless polled"]
    pub struct TrackedFuture<F> {
        #[pin]
        future: F,
        token: TaskTrackerToken,
    }
}

pin_project! {
    /// 一个在 [`TaskTracker`] 变为“空且已关闭”时完成的 future。
    ///
    /// 本 future 由 [`TaskTracker::wait`] 返回。`inner` 为 `None` 表示在创建时跟踪器就已经
    /// “空且关闭”，此时 future 会立即就绪，无需真正在 `Notify` 上等待。
    #[must_use = "futures do nothing unless polled"]
    pub struct TaskTrackerWaitFuture<'a> {
        #[pin]
        future: Notified<'a>,
        inner: Option<&'a TaskTrackerInner>,
    }
}

impl TaskTrackerInner {
    #[inline]
    fn new() -> Self {
        Self {
            state: AtomicUsize::new(0),
            on_last_exit: Notify::new(),
        }
    }

    #[inline]
    fn is_closed_and_empty(&self) -> bool {
        // 当且仅当“为空且关闭位置 1”时整个 state 等于 1，此时即已完成。
        //
        // 这里的 Acquire 读会与此前任何 `set_closed`、`drop_task` 中的 Release 写建立同步
        // 关系，从而保证那些调用之前发生的写入在本次读之后均可见。
        self.state.load(Ordering::Acquire) == 1
    }

    #[inline]
    fn set_closed(&self) -> bool {
        // 这里使用 AcqRel 序，使关闭位在同步语义上表现得像一个 `Mutex<bool>`。之所以这样做，
        // 是为了让 `TaskTracker::{close,reopen}` 的返回值对用户更有意义。若没有这些序，下面
        // 这个断言可能失败：
        // ```
        // // 线程 1
        // some_other_atomic.store(true, Relaxed);
        // tracker.close();
        //
        // // 线程 2
        // if tracker.reopen() {
        //     assert!(some_other_atomic.load(Relaxed));
        // }
        // ```
        // 而采用 AcqRel 序后，我们便在“`close` 调用”与“之后那次返回 true 的 `reopen` 调用”
        // 之间建立了 happens-before 关系。
        let state = self.state.fetch_or(1, Ordering::AcqRel);

        // 若此前没有任务、且此前并未关闭：
        if state == 0 {
            self.notify_now();
        }

        (state & 1) == 0
    }

    #[inline]
    fn set_open(&self) -> bool {
        // 关于 AcqRel 序的原因，见 `set_closed`。
        let state = self.state.fetch_and(!1, Ordering::AcqRel);
        (state & 1) == 1
    }

    #[inline]
    fn add_task(&self) {
        // 任务计数位于 bit 1 及以上，故以 +2 表示新增一个任务。这里用 Relaxed 即可：仅仅
        // 增加计数本身不需要与其他内存操作建立同步关系（真正的同步发生在归零通知路径上）。
        self.state.fetch_add(2, Ordering::Relaxed);
    }

    #[inline]
    fn drop_task(&self) {
        // 以 -2 表示移除一个任务。使用 Release 序，使本任务退出前的所有写入对“后续被唤醒
        // 的等待者”可见。
        let state = self.state.fetch_sub(2, Ordering::Release);

        // 若这是最后一个任务（计数为 2 即 1 个任务）且已关闭（state == 3，即计数 2 + 关闭位 1）：
        if state == 3 {
            self.notify_now();
        }
    }

    #[cold]
    fn notify_now(&self) {
        // 插入一个 Acquire 栅栏。这对 `drop_task` 路径很重要；对 `set_closed` 则无所谓，因为
        // 它本身已使用 AcqRel。
        //
        // 该读会与其他 `drop_task` 的 Release 写、以及 `set_closed` 中的 Release 写建立同步：
        // 确保那些调用之前发生的一切在本次读之后可见，并进一步对被 `notify_waiters` 唤醒的
        // 任务可见。
        self.state.load(Ordering::Acquire);

        self.on_last_exit.notify_waiters();
    }
}

impl TaskTracker {
    /// 创建一个新的 `TaskTracker`。
    ///
    /// 新建的 `TaskTracker` 初始处于“打开（open）”状态。
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(TaskTrackerInner::new()),
        }
    }

    /// 等待本 `TaskTracker` 同时变为“已关闭且为空”。
    ///
    /// 若调用时跟踪器已经处于“已关闭且为空”，则本方法立即返回。
    ///
    /// `wait` future 对 [ABA 问题][aba] 具有抗性：即便跟踪器只在极短时间内变为“已关闭且
    /// 为空”，也能保证所有在该时间窗口之前创建的 `wait` future 都会被触发——哪怕它们在那段
    /// 时间里并未被 poll。
    ///
    /// # 取消安全性（Cancel safety）
    ///
    /// 本方法是取消安全的。
    ///
    /// 不过，一旦把 `wait` 用作 `tokio::select!` 循环中的条件，上述对 [ABA 问题][aba] 的
    /// 抗性就会失去。
    ///
    /// [aba]: https://en.wikipedia.org/wiki/ABA_problem
    #[inline]
    pub fn wait(&self) -> TaskTrackerWaitFuture<'_> {
        TaskTrackerWaitFuture {
            future: self.inner.on_last_exit.notified(),
            // 若创建时就已“关闭且空”，把 inner 置为 None，使 future 直接就绪；否则持有 inner
            // 引用以便在 `Notify` 上等待。注意：必须**先**调用 `notified()` 注册等待者、**再**
            // 检查状态，才能避免错过在二者之间发生的通知（这正是 ABA 抗性的关键）。
            inner: if self.inner.is_closed_and_empty() {
                None
            } else {
                Some(&self.inner)
            },
        }
    }

    /// 关闭本 `TaskTracker`。
    ///
    /// 关闭允许 [`wait`] future 完成。它并**不**阻止你继续派生新任务。
    ///
    /// 若本次调用确实把跟踪器从打开变为关闭，返回 `true`；若它本就已关闭，返回 `false`。
    ///
    /// [`wait`]: Self::wait
    #[inline]
    pub fn close(&self) -> bool {
        self.inner.set_closed()
    }

    /// 重新打开本 `TaskTracker`。
    ///
    /// 重新打开会阻止 [`wait`] future 完成——即便跟踪器此刻为空也是如此。
    ///
    /// 若本次调用确实把跟踪器从关闭变为打开，返回 `true`；若它本就已打开，返回 `false`。
    ///
    /// [`wait`]: Self::wait
    #[inline]
    pub fn reopen(&self) -> bool {
        self.inner.set_open()
    }

    /// 若本 `TaskTracker` 处于[已关闭](Self::close)状态，返回 `true`。
    #[inline]
    #[must_use]
    pub fn is_closed(&self) -> bool {
        // 关闭位是 state 的最低位。
        (self.inner.state.load(Ordering::Acquire) & 1) != 0
    }

    /// 返回本 `TaskTracker` 当前跟踪的任务数量。
    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        // 任务计数位于 bit 1 及以上，右移一位即得真实计数。
        self.inner.state.load(Ordering::Acquire) >> 1
    }

    /// 若本 `TaskTracker` 中没有任务，返回 `true`。
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        // state <= 1 表示任务计数为 0（剩下的至多是关闭位）。
        self.inner.state.load(Ordering::Acquire) <= 1
    }

    /// 在当前 Tokio 运行时上派生给定 future，并在本 `TaskTracker` 中跟踪它。
    ///
    /// 等价于 `tokio::spawn(tracker.track_future(task))`。
    #[inline]
    #[track_caller]
    #[cfg(feature = "rt")]
    #[cfg_attr(docsrs, doc(cfg(feature = "rt")))]
    pub fn spawn<F>(&self, task: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        tokio::task::spawn(self.track_future(task))
    }

    /// 在指定的 Tokio 运行时 `handle` 上派生给定 future，并在本 `TaskTracker` 中跟踪它。
    ///
    /// 等价于 `handle.spawn(tracker.track_future(task))`。
    #[inline]
    #[track_caller]
    #[cfg(feature = "rt")]
    #[cfg_attr(docsrs, doc(cfg(feature = "rt")))]
    pub fn spawn_on<F>(&self, task: F, handle: &Handle) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        handle.spawn(self.track_future(task))
    }

    /// 在当前 [`LocalSet`] 或 [`LocalRuntime`] 上派生给定 future，并在本 `TaskTracker` 中
    /// 跟踪它。
    ///
    /// 等价于 `tokio::task::spawn_local(tracker.track_future(task))`。
    ///
    /// # Panics
    ///
    /// 在 `LocalSet` 或 `LocalRuntime` 之外调用本方法会 panic。
    ///
    /// [`LocalSet`]: tokio::task::LocalSet
    /// [`LocalRuntime`]: tokio::runtime::LocalRuntime
    #[inline]
    #[track_caller]
    #[cfg(feature = "rt")]
    #[cfg_attr(docsrs, doc(cfg(feature = "rt")))]
    pub fn spawn_local<F>(&self, task: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        tokio::task::spawn_local(self.track_future(task))
    }

    /// 在指定的 [`LocalSet`] 上派生给定 future，并在本 `TaskTracker` 中跟踪它。
    ///
    /// 等价于 `local_set.spawn_local(tracker.track_future(task))`。
    ///
    /// [`LocalSet`]: tokio::task::LocalSet
    #[inline]
    #[track_caller]
    #[cfg(feature = "rt")]
    #[cfg_attr(docsrs, doc(cfg(feature = "rt")))]
    pub fn spawn_local_on<F>(&self, task: F, local_set: &LocalSet) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        local_set.spawn_local(self.track_future(task))
    }

    /// 在当前 Tokio 运行时的阻塞线程池上派生给定阻塞任务，并在本 `TaskTracker` 中跟踪它。
    ///
    /// 等价于 `tokio::task::spawn_blocking(tracker.track_future(task))`。
    ///
    /// 实现上不能直接用 `track_future`（阻塞任务是闭包而非 future），而是先取得一个
    /// `token`，把它 move 进闭包，待闭包执行完再 drop——这样跟踪计数就与阻塞任务的整个执行
    /// 周期对齐。
    #[inline]
    #[track_caller]
    #[cfg(feature = "rt")]
    #[cfg(not(target_family = "wasm"))]
    #[cfg_attr(docsrs, doc(cfg(feature = "rt")))]
    pub fn spawn_blocking<F, T>(&self, task: F) -> JoinHandle<T>
    where
        F: FnOnce() -> T,
        F: Send + 'static,
        T: Send + 'static,
    {
        let token = self.token();
        tokio::task::spawn_blocking(move || {
            let res = task();
            drop(token);
            res
        })
    }

    /// 在指定 Tokio 运行时 `handle` 的阻塞线程池上派生给定阻塞任务，并在本 `TaskTracker`
    /// 中跟踪它。
    ///
    /// 等价于 `handle.spawn_blocking(tracker.track_future(task))`。
    #[inline]
    #[track_caller]
    #[cfg(feature = "rt")]
    #[cfg(not(target_family = "wasm"))]
    #[cfg_attr(docsrs, doc(cfg(feature = "rt")))]
    pub fn spawn_blocking_on<F, T>(&self, task: F, handle: &Handle) -> JoinHandle<T>
    where
        F: FnOnce() -> T,
        F: Send + 'static,
        T: Send + 'static,
    {
        let token = self.token();
        handle.spawn_blocking(move || {
            let res = task();
            drop(token);
            res
        })
    }

    /// 跟踪给定的 future。
    ///
    /// 返回的 [`TrackedFuture`] 会被计入本集合的任务数，并在它被 drop 之前阻止 [`wait`] 返回。
    ///
    /// 关键点：任务从集合中移除发生在它被 **drop** 时，而不是它的 [`poll`] 返回
    /// [`Poll::Ready`] 时。也就是说，即使 future 已经产出了输出，只要它本体尚未析构，跟踪
    /// 计数就仍然占用。
    ///
    /// # Examples
    ///
    /// 跟踪一个用 [`tokio::spawn`] 派生的 future。
    ///
    /// ```
    /// # async fn my_async_fn() {}
    /// use tokio_util::task::TaskTracker;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let tracker = TaskTracker::new();
    ///
    /// tokio::spawn(tracker.track_future(my_async_fn()));
    /// # }
    /// ```
    ///
    /// 跟踪一个派生到 [`JoinSet`] 上的 future。
    /// ```
    /// # async fn my_async_fn() {}
    /// use tokio::task::JoinSet;
    /// use tokio_util::task::TaskTracker;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let tracker = TaskTracker::new();
    /// let mut join_set = JoinSet::new();
    ///
    /// join_set.spawn(tracker.track_future(my_async_fn()));
    /// # }
    /// ```
    ///
    /// [`JoinSet`]: tokio::task::JoinSet
    /// [`Poll::Pending`]: std::task::Poll::Pending
    /// [`poll`]: std::future::Future::poll
    /// [`wait`]: Self::wait
    #[inline]
    pub fn track_future<F: Future>(&self, future: F) -> TrackedFuture<F> {
        TrackedFuture {
            future,
            token: self.token(),
        }
    }

    /// 创建一个表示“被本 `TaskTracker` 跟踪的任务”的 [`TaskTrackerToken`]。
    ///
    /// 这是比各 `spawn` 方法更底层的工具。每个 token 都被视为对应一个任务：只要 token 存在，
    /// `TaskTracker` 就无法完成（[`wait`] 不会返回）；并且 [`len`] 返回的计数也会把这些 token
    /// 计入其中。
    ///
    /// drop 该 token 即向 `TaskTracker` 表明对应任务已退出。
    ///
    /// [`len`]: TaskTracker::len
    /// [`wait`]: TaskTracker::wait
    #[inline]
    pub fn token(&self) -> TaskTrackerToken {
        self.inner.add_task();
        TaskTrackerToken {
            task_tracker: self.clone(),
        }
    }

    /// 若两个 `TaskTracker` 对应同一组任务（即共享同一个内部 `Arc`），返回 `true`。
    ///
    /// # Examples
    ///
    /// ```
    /// use tokio_util::task::TaskTracker;
    ///
    /// let tracker_1 = TaskTracker::new();
    /// let tracker_2 = TaskTracker::new();
    /// let tracker_1_clone = tracker_1.clone();
    ///
    /// assert!(TaskTracker::ptr_eq(&tracker_1, &tracker_1_clone));
    /// assert!(!TaskTracker::ptr_eq(&tracker_1, &tracker_2));
    /// ```
    #[inline]
    #[must_use]
    pub fn ptr_eq(left: &TaskTracker, right: &TaskTracker) -> bool {
        Arc::ptr_eq(&left.inner, &right.inner)
    }
}

impl Default for TaskTracker {
    /// 创建一个新的 `TaskTracker`。
    ///
    /// 新建的 `TaskTracker` 初始处于“打开”状态。
    #[inline]
    fn default() -> TaskTracker {
        TaskTracker::new()
    }
}

impl Clone for TaskTracker {
    /// 返回一个与本对象跟踪**同一组任务**的新 `TaskTracker`。
    ///
    /// 由于新 `TaskTracker` 与原对象共享同一组任务（共享内部 `Arc`），对其中一个所做的更改
    /// （派生、关闭、重开等）在所有克隆体上都可见。
    ///
    /// # Examples
    ///
    /// ```
    /// use tokio_util::task::TaskTracker;
    ///
    /// #[tokio::main]
    /// # async fn _hidden() {}
    /// # #[tokio::main(flavor = "current_thread")]
    /// async fn main() {
    ///     let tracker = TaskTracker::new();
    ///     let cloned = tracker.clone();
    ///
    ///     // Spawns on `tracker` are visible in `cloned`.
    ///     tracker.spawn(std::future::pending::<()>());
    ///     assert_eq!(cloned.len(), 1);
    ///
    ///     // Spawns on `cloned` are visible in `tracker`.
    ///     cloned.spawn(std::future::pending::<()>());
    ///     assert_eq!(tracker.len(), 2);
    ///
    ///     // Calling `close` is visible to `cloned`.
    ///     tracker.close();
    ///     assert!(cloned.is_closed());
    ///
    ///     // Calling `reopen` is visible to `tracker`.
    ///     cloned.reopen();
    ///     assert!(!tracker.is_closed());
    /// }
    /// ```
    #[inline]
    fn clone(&self) -> TaskTracker {
        Self {
            inner: self.inner.clone(),
        }
    }
}

fn debug_inner(inner: &TaskTrackerInner, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let state = inner.state.load(Ordering::Acquire);
    let is_closed = (state & 1) != 0;
    let len = state >> 1;

    f.debug_struct("TaskTracker")
        .field("len", &len)
        .field("is_closed", &is_closed)
        .field("inner", &(inner as *const TaskTrackerInner))
        .finish()
}

impl fmt::Debug for TaskTracker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        debug_inner(&self.inner, f)
    }
}

impl TaskTrackerToken {
    /// 返回本 token 所关联的 [`TaskTracker`]。
    #[inline]
    #[must_use]
    pub fn task_tracker(&self) -> &TaskTracker {
        &self.task_tracker
    }
}

impl Clone for TaskTrackerToken {
    /// 返回一个关联到**同一** [`TaskTracker`] 的新 `TaskTrackerToken`。
    ///
    /// 等价于 `token.task_tracker().token()`，因此会使被跟踪任务计数加一。
    #[inline]
    fn clone(&self) -> TaskTrackerToken {
        self.task_tracker.token()
    }
}

impl Drop for TaskTrackerToken {
    /// drop 该 token 即向 [`TaskTracker`] 表明对应任务已退出（使被跟踪任务计数减一）。
    #[inline]
    fn drop(&mut self) {
        self.task_tracker.inner.drop_task();
    }
}

impl<F: Future> Future for TrackedFuture<F> {
    type Output = F::Output;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        self.project().future.poll(cx)
    }
}

impl<F: fmt::Debug> fmt::Debug for TrackedFuture<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TrackedFuture")
            .field("future", &self.future)
            .field("task_tracker", self.token.task_tracker())
            .finish()
    }
}

impl<'a> Future for TaskTrackerWaitFuture<'a> {
    type Output = ();

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let me = self.project();

        // `inner` 为 None 表示在创建该 future 时跟踪器就已“关闭且空”，直接就绪。
        let inner = match me.inner.as_ref() {
            None => return Poll::Ready(()),
            Some(inner) => inner,
        };

        // 两条就绪路径：跟踪器现在已“关闭且空”，或底层 `Notified` 被唤醒。注意短路顺序——先
        // 检查状态可以覆盖“通知发生在注册之后、poll 之前”的窗口。
        let ready = inner.is_closed_and_empty() || me.future.poll(cx).is_ready();
        if ready {
            // 置空 `inner`，标记本 future 已完成，避免后续重复 poll 时再次等待。
            *me.inner = None;
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

impl<'a> fmt::Debug for TaskTrackerWaitFuture<'a> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        struct Helper<'a>(&'a TaskTrackerInner);

        impl fmt::Debug for Helper<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                debug_inner(self.0, f)
            }
        }

        f.debug_struct("TaskTrackerWaitFuture")
            .field("future", &self.future)
            .field("task_tracker", &self.inner.map(Helper))
            .finish()
    }
}
