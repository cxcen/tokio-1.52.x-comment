//! 在 Tokio 运行时上派生的一组任务。
//!
//! 本模块提供 [`JoinSet`] 类型。它保存一组已派生任务，并允许按任务完成顺序异步取回输出。
//! `JoinSet` 负责保留任务的 join 权限；任务完成、panic 或被 abort 后，都要通过集合的 join
//! 方法取走结果，集合才会移除对应任务。
//! 详细行为见 [`JoinSet`] 类型文档。
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::{fmt, panic};

use crate::runtime::Handle;
use crate::task::Id;
use crate::task::{unconstrained, AbortHandle, JoinError, JoinHandle, LocalSet};
use crate::util::IdleNotifiedSet;

/// 在 Tokio 运行时上派生的一组任务。
///
/// `JoinSet` 可用于等待集合中部分或全部任务完成。
/// 该集合不保证派生顺序；调用 join 相关方法时，任务会按实际完成顺序返回。
/// 这适合“同时启动一批工作，谁先完成就先处理谁”的场景。
///
/// 集合中的所有任务必须拥有相同返回类型 `T`。
///
/// 当 `JoinSet` 被丢弃时，集合中仍被跟踪的所有任务都会立刻被 abort。
/// 如果希望任务在集合丢弃后继续后台运行，应先调用 [`JoinSet::detach_all`] 移除跟踪关系。
///
/// # 示例
///
/// 派生多个任务并等待它们全部完成。
///
/// ```
/// use tokio::task::JoinSet;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let mut set = JoinSet::new();
///
/// for i in 0..10 {
///     set.spawn(async move { i });
/// }
///
/// let mut seen = [false; 10];
/// while let Some(res) = set.join_next().await {
///     let idx = res.unwrap();
///     seen[idx] = true;
/// }
///
/// for i in 0..10 {
///     assert!(seen[i]);
/// }
/// # }
/// ```
///
/// # 任务 ID 保证
///
/// 只要任务仍被 `JoinSet` 跟踪，该任务 ID 相对于 Tokio 中所有其他正在运行的任务就是唯一的。
/// 在这方面，由 `JoinSet` 跟踪任务等价于持有该任务的 [`JoinHandle`]。
/// 当任务结果被取走并从集合移除后，这个 ID 保证也随之结束。
/// 更多信息见 [task ID] 文档。
///
/// [`JoinHandle`]: crate::task::JoinHandle
/// [task ID]: crate::task::Id
#[cfg_attr(docsrs, doc(cfg(feature = "rt")))]
pub struct JoinSet<T> {
    inner: IdleNotifiedSet<JoinHandle<T>>,
}

/// [`task::Builder`] 的变体，用于把任务派生到 [`JoinSet`] 中，而不是只派生到当前默认运行时。
///
/// 该构造器保留普通 task builder 的配置能力，同时把创建出的 [`JoinHandle`]
/// 立即插入目标集合，使后续完成通知和远程取消都由该 `JoinSet` 统一管理。
///
/// [`task::Builder`]: crate::task::Builder
#[cfg(all(tokio_unstable, feature = "tracing"))]
#[cfg_attr(docsrs, doc(cfg(all(tokio_unstable, feature = "tracing"))))]
#[must_use = "builders do nothing unless used to spawn a task"]
pub struct Builder<'a, T> {
    joinset: &'a mut JoinSet<T>,
    builder: super::Builder<'a>,
}

impl<T> JoinSet<T> {
    /// 创建一个空的 `JoinSet`。
    pub fn new() -> Self {
        Self {
            inner: IdleNotifiedSet::new(),
        }
    }

    /// 返回当前仍被 `JoinSet` 跟踪的任务数量。
    ///
    /// 已完成但尚未通过 join 方法取走结果的任务仍计入该数量。
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// 返回 `JoinSet` 当前是否没有任何被跟踪任务。
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }
}

impl<T: 'static> JoinSet<T> {
    /// 返回一个 [`Builder`]，用于在把任务派生到当前 `JoinSet` 前配置任务属性。
    ///
    /// 目前主要用于设置任务名称；构造器最终会把任务的 [`AbortHandle`] 返回给调用者，
    /// 并把 join 权限留在当前集合中。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::task::JoinSet;
    ///
    /// #[tokio::main]
    /// async fn main() -> std::io::Result<()> {
    ///     let mut set = JoinSet::new();
    ///
    ///     // 在派生前使用 builder 配置任务名称。
    ///     set.build_task()
    ///         .name("my_task")
    ///         .spawn(async { /* ... */ })?;
    ///
    ///     Ok(())
    /// }
    /// ```
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    #[cfg_attr(docsrs, doc(cfg(all(tokio_unstable, feature = "tracing"))))]
    pub fn build_task(&mut self) -> Builder<'_, T> {
        Builder {
            builder: super::Builder::new(),
            joinset: self,
        }
    }

    /// 在当前运行时上派生给定任务，并把它加入此 `JoinSet`。
    ///
    /// 返回的 [`AbortHandle`] 可用于远程取消任务；任务的输出仍由 `JoinSet` 保存，
    /// 需要后续通过 `join_next`、`try_join_next` 或相关方法取回。
    ///
    /// 调用此方法后，给定 future 会立刻在后台开始运行，即使当前没有等待此 `JoinSet`。
    ///
    /// # 何时 panic
    ///
    /// 如果在 Tokio 运行时之外调用此方法，则 panic。
    ///
    /// [`AbortHandle`]: crate::task::AbortHandle
    #[track_caller]
    pub fn spawn<F>(&mut self, task: F) -> AbortHandle
    where
        F: Future<Output = T>,
        F: Send + 'static,
        T: Send,
    {
        self.insert(crate::spawn(task))
    }

    /// 在指定运行时上派生给定任务，并把任务加入此 `JoinSet`。
    ///
    /// 返回的 [`AbortHandle`] 可用于远程取消任务。
    /// 任务实际由传入的运行时句柄调度，但完成结果和 join 权限由当前 `JoinSet` 持有。
    ///
    /// 调用此方法后，给定 future 会立刻在后台开始运行，即使当前没有等待此 `JoinSet`。
    ///
    /// [`AbortHandle`]: crate::task::AbortHandle
    #[track_caller]
    pub fn spawn_on<F>(&mut self, task: F, handle: &Handle) -> AbortHandle
    where
        F: Future<Output = T>,
        F: Send + 'static,
        T: Send,
    {
        self.insert(handle.spawn(task))
    }

    /// 在当前 [`LocalSet`] 或 [`LocalRuntime`] 上派生给定任务，并把它加入此 `JoinSet`。
    ///
    /// 返回的 [`AbortHandle`] 可用于远程取消任务。
    /// 该方法用于 `!Send` future；任务会固定在本地任务集所属线程上运行。
    ///
    /// 调用此方法后，给定 future 会在本地任务集内开始运行，即使当前没有等待此 `JoinSet`。
    ///
    /// # 何时 panic
    ///
    /// 如果在 `LocalSet` 或 `LocalRuntime` 之外调用此方法，则 panic。
    ///
    /// [`LocalSet`]: crate::task::LocalSet
    /// [`LocalRuntime`]: crate::runtime::LocalRuntime
    /// [`AbortHandle`]: crate::task::AbortHandle
    #[track_caller]
    pub fn spawn_local<F>(&mut self, task: F) -> AbortHandle
    where
        F: Future<Output = T>,
        F: 'static,
    {
        self.insert(crate::task::spawn_local(task))
    }

    /// 在指定 [`LocalSet`] 上派生给定任务，并把任务加入此 `JoinSet`。
    ///
    /// 返回的 [`AbortHandle`] 可用于远程取消任务。
    ///
    /// 不同于 [`spawn_local`]，该方法可用于向一个当前_未运行_的 `LocalSet` 派生本地任务。
    /// 给定 future 会在该 `LocalSet` 下一次启动时开始运行；在此之前，任务只被排入本地集合。
    ///
    /// [`LocalSet`]: crate::task::LocalSet
    /// [`AbortHandle`]: crate::task::AbortHandle
    /// [`spawn_local`]: Self::spawn_local
    #[track_caller]
    pub fn spawn_local_on<F>(&mut self, task: F, local_set: &LocalSet) -> AbortHandle
    where
        F: Future<Output = T>,
        F: 'static,
    {
        self.insert(local_set.spawn_local(task))
    }

    /// 在阻塞线程池上派生给定阻塞代码，并把任务加入此 `JoinSet`。
    ///
    /// 返回的 [`AbortHandle`] 可用于远程取消任务。
    /// 与普通 `spawn_blocking` 一样，已开始运行的阻塞闭包通常无法被真正中止；
    /// abort 主要能阻止尚未开始运行的阻塞任务。
    ///
    /// # 示例
    ///
    /// 派生多个阻塞任务并等待它们全部完成。
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::task::JoinSet;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let mut set = JoinSet::new();
    ///
    ///     for i in 0..10 {
    ///         set.spawn_blocking(move || { i });
    ///     }
    ///
    ///     let mut seen = [false; 10];
    ///     while let Some(res) = set.join_next().await {
    ///         let idx = res.unwrap();
    ///         seen[idx] = true;
    ///     }
    ///
    ///     for i in 0..10 {
    ///         assert!(seen[i]);
    ///     }
    /// }
    /// # }
    /// ```
    ///
    /// # 何时 panic
    ///
    /// 如果在 Tokio 运行时之外调用此方法，则 panic。
    ///
    /// [`AbortHandle`]: crate::task::AbortHandle
    #[track_caller]
    pub fn spawn_blocking<F>(&mut self, f: F) -> AbortHandle
    where
        F: FnOnce() -> T,
        F: Send + 'static,
        T: Send,
    {
        self.insert(crate::runtime::spawn_blocking(f))
    }

    /// 在指定运行时的阻塞线程池上派生给定阻塞代码，并把任务加入此 `JoinSet`。
    ///
    /// 返回的 [`AbortHandle`] 可用于远程取消任务。
    /// 任务由指定运行时的阻塞线程池执行，但结果仍由当前 `JoinSet` 汇聚。
    ///
    /// [`AbortHandle`]: crate::task::AbortHandle
    #[track_caller]
    pub fn spawn_blocking_on<F>(&mut self, f: F, handle: &Handle) -> AbortHandle
    where
        F: FnOnce() -> T,
        F: Send + 'static,
        T: Send,
    {
        self.insert(handle.spawn_blocking(f))
    }

    fn insert(&mut self, jh: JoinHandle<T>) -> AbortHandle {
        let abort = jh.abort_handle();
        let mut entry = self.inner.insert_idle(jh);

        // 设置任务完成时要通知的 waker，使 JoinSet 的等待者能被唤醒。
        entry.with_value_and_context(|jh, ctx| jh.set_join_waker(ctx.waker()));
        abort
    }

    /// 等待集合中的任意一个任务完成，并返回该任务的输出。
    ///
    /// 如果集合为空，则返回 `None`。
    /// 如果任务 panic 或被 abort，则返回对应 [`JoinError`]。
    ///
    /// # 取消安全
    ///
    /// 此方法是取消安全的。如果把 `join_next` 用作 `tokio::select!` 的一个分支，
    /// 且其他分支先完成，则保证没有任务会从此 `JoinSet` 中被移除。
    /// 换言之，只有当此方法实际返回某个任务结果时，集合才会失去该任务的 join 权限。
    pub async fn join_next(&mut self) -> Option<Result<T, JoinError>> {
        std::future::poll_fn(|cx| self.poll_join_next(cx)).await
    }

    /// 等待集合中的任意一个任务完成，并返回该任务的输出和已完成任务的 [task ID]。
    ///
    /// 如果集合为空，则返回 `None`。
    ///
    /// 如果此方法返回错误，可使用 [`JoinError::id`] 访问失败任务的 ID。
    /// 成功返回时，ID 会与任务输出一起返回；失败返回时，ID 已包含在 `JoinError` 中。
    ///
    /// # 取消安全
    ///
    /// 此方法是取消安全的。如果把 `join_next_with_id` 用作 `tokio::select!` 的一个分支，
    /// 且其他分支先完成，则保证没有任务会从此 `JoinSet` 中被移除。
    ///
    /// [task ID]: crate::task::Id
    /// [`JoinError::id`]: fn@crate::task::JoinError::id
    pub async fn join_next_with_id(&mut self) -> Option<Result<(Id, T), JoinError>> {
        std::future::poll_fn(|cx| self.poll_join_next_with_id(cx)).await
    }

    /// 尝试取回集合中某个已经完成的任务输出。
    ///
    /// 如果当前没有已完成任务，或集合为空，则返回 `None`。
    /// 该方法不会等待，也不会注册调用者 waker；它只检查已经处于 notified 状态的任务。
    pub fn try_join_next(&mut self) -> Option<Result<T, JoinError>> {
        // 遍历所有已通知的 `JoinHandle`，寻找已经 ready 的任务；没有剩余通知项时结束。
        loop {
            let mut entry = self.inner.try_pop_notified()?;

            let res = entry.with_value_and_context(|jh, ctx| {
                // 此函数不是 async，无法被协作式预算强制让出；
                // 因此检查 `JoinHandle` readiness 时要关闭预算约束，避免同步 try 路径误返回 Pending。
                Pin::new(&mut unconstrained(jh)).poll(ctx)
            });

            if let Poll::Ready(res) = res {
                let _entry = entry.remove();

                return Some(res);
            }
        }
    }

    /// 尝试取回集合中某个已经完成任务的输出，并同时返回该任务的 [task ID]。
    ///
    /// 如果当前没有已完成任务，或集合为空，则返回 `None`。
    ///
    /// 如果此方法返回错误，可使用 [`JoinError::id`] 访问失败任务的 ID。
    /// 成功路径会从集合条目读取 ID；失败路径的 ID 已保存在 `JoinError` 中。
    ///
    /// [task ID]: crate::task::Id
    /// [`JoinError::id`]: fn@crate::task::JoinError::id
    pub fn try_join_next_with_id(&mut self) -> Option<Result<(Id, T), JoinError>> {
        // 遍历所有已通知的 `JoinHandle`，寻找已经 ready 的任务；没有剩余通知项时结束。
        loop {
            let mut entry = self.inner.try_pop_notified()?;

            let res = entry.with_value_and_context(|jh, ctx| {
                // 此函数不是 async，无法被协作式预算强制让出；
                // 因此检查 `JoinHandle` readiness 时要关闭预算约束，避免同步 try 路径误返回 Pending。
                Pin::new(&mut unconstrained(jh)).poll(ctx)
            });

            if let Poll::Ready(res) = res {
                let entry = entry.remove();

                return Some(res.map(|output| (entry.id(), output)));
            }
        }
    }

    /// Abort 所有任务，并等待它们完成关闭。
    ///
    /// 调用此方法等价于先调用 [`abort_all`]，
    /// 然后循环调用 [`join_next`]，直到它返回 `None`。
    ///
    /// 此方法会忽略任务关闭过程中产生的 panic。
    /// 当此调用返回时，`JoinSet` 一定为空；所有被跟踪任务的 join 结果都已被消费或丢弃。
    ///
    /// [`abort_all`]: fn@Self::abort_all
    /// [`join_next`]: fn@Self::join_next
    pub async fn shutdown(&mut self) {
        self.abort_all();
        while self.join_next().await.is_some() {}
    }

    /// 等待此 `JoinSet` 中所有任务完成，并返回它们的结果向量。
    ///
    /// 结果按任务完成顺序保存，而不是按派生顺序保存。
    /// 这是一个便捷方法，等价于循环调用 [`join_next`]。
    /// 如果 `JoinSet` 中任意任务以 [`JoinError`] 失败，`join_all` 会 panic，
    /// 并取消集合中所有剩余任务。若需要自定义错误处理，请手动循环调用 [`join_next`]。
    ///
    /// # 示例
    ///
    /// 派生多个任务并用 `join_all` 等待它们。
    ///
    /// ```
    /// use tokio::task::JoinSet;
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut set = JoinSet::new();
    ///
    /// for i in 0..3 {
    ///     set.spawn(async move {
    ///         tokio::time::sleep(Duration::from_secs(3 - i)).await;
    ///         i
    ///     });
    /// }
    ///
    /// let output = set.join_all().await;
    /// assert_eq!(output, vec![2, 1, 0]);
    /// # }
    /// ```
    ///
    /// 使用 [`join_next`] 和循环实现的等价 `join_all` 逻辑。
    ///
    /// ```
    /// use tokio::task::JoinSet;
    /// use std::panic;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut set = JoinSet::new();
    ///
    /// for i in 0..3 {
    ///     set.spawn(async move {i});
    /// }
    ///
    /// let mut output = Vec::new();
    /// while let Some(res) = set.join_next().await{
    ///     match res {
    ///         Ok(t) => output.push(t),
    ///         Err(err) if err.is_panic() => panic::resume_unwind(err.into_panic()),
    ///         Err(err) => panic!("{err}"),
    ///     }
    /// }
    /// assert_eq!(output.len(),3);
    /// # }
    /// ```
    /// [`join_next`]: fn@Self::join_next
    /// [`JoinError::id`]: fn@crate::task::JoinError::id
    pub async fn join_all(mut self) -> Vec<T> {
        let mut output = Vec::with_capacity(self.len());

        while let Some(res) = self.join_next().await {
            match res {
                Ok(t) => output.push(t),
                Err(err) if err.is_panic() => panic::resume_unwind(err.into_panic()),
                Err(err) => panic!("{err}"),
            }
        }
        output
    }

    /// Abort 此 `JoinSet` 上的所有任务。
    ///
    /// 这不会立即把任务从 `JoinSet` 中移除。
    /// 若要等待任务完成取消流程，应循环调用 `join_next`，直到 `JoinSet` 为空。
    /// 对已经开始运行的阻塞任务，abort 可能无法立即停止其闭包执行。
    pub fn abort_all(&mut self) {
        self.inner.for_each(|jh| jh.abort());
    }

    /// 从此 `JoinSet` 中移除所有任务，但不 abort 它们。
    ///
    /// 被此调用移除的任务会继续在后台运行，即使之后丢弃 `JoinSet` 也不会被集合取消。
    /// 调用后，集合不再持有这些任务的 join 权限，也无法再通过集合取得它们的结果。
    pub fn detach_all(&mut self) {
        self.inner.drain(drop);
    }

    /// Poll 集合中的任意一个任务是否完成。
    ///
    /// 如果返回 `Poll::Ready(Some(_))`，则已完成任务会从集合中移除。
    ///
    /// 当此方法返回 `Poll::Pending` 时，传入 `Context` 中的 `Waker`
    /// 会被注册为 `JoinSet` 中任务完成时的唤醒目标。
    /// 多次调用 `poll_join_next` 时，只有最近一次传入的 `Context` 中的 `Waker` 会接收唤醒。
    ///
    /// # 返回值
    ///
    /// 此函数返回：
    ///
    /// * 如果 `JoinSet` 非空，但当前没有可用任务输出，则返回 `Poll::Pending`。
    /// * 如果此 `JoinSet` 中某个任务已完成，则返回 `Poll::Ready(Some(Ok(value)))`；
    ///   `value` 是某个已完成任务的返回值。
    /// * 如果此 `JoinSet` 中某个任务 panic 或被 abort，则返回 `Poll::Ready(Some(Err(err)))`；
    ///   `err` 是该任务对应的 `JoinError`。
    /// * 如果 `JoinSet` 为空，则返回 `Poll::Ready(None)`。
    ///
    /// 需要注意，即使某个任务已经完成，此方法也可能返回 `Poll::Pending`。
    /// 当达到 [coop budget] 时会发生这种情况，调用者应按标准 poll 约定等待后续唤醒。
    ///
    /// [coop budget]: crate::task::coop#cooperative-scheduling
    pub fn poll_join_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<T, JoinError>>> {
        // `pop_notified` 会把条目移动到 `idle` 链表。
        // 如果下面 poll 期间 waker 被通知，条目会被移回 `notified` 链表。
        let mut entry = match self.inner.pop_notified(cx.waker()) {
            Some(entry) => entry,
            None => {
                if self.is_empty() {
                    return Poll::Ready(None);
                } else {
                    // waker 已由 `pop_notified` 设置。
                    return Poll::Pending;
                }
            }
        };

        let res = entry.with_value_and_context(|jh, ctx| Pin::new(jh).poll(ctx));

        if let Poll::Ready(res) = res {
            let _entry = entry.remove();
            Poll::Ready(Some(res))
        } else {
            // 一般情况下，JoinHandle 不会在未 ready 时发出 wakeup；
            // 例外通常是达到协作式预算限制。此时让出给执行器，等待后续重新 poll。
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }

    /// Poll 集合中的任意一个任务是否完成，并返回该任务的 ID。
    ///
    /// 如果返回 `Poll::Ready(Some(_))`，则已完成任务会从集合中移除。
    ///
    /// 当此方法返回 `Poll::Pending` 时，传入 `Context` 中的 `Waker`
    /// 会被注册为 `JoinSet` 中任务完成时的唤醒目标。
    /// 多次调用 `poll_join_next_with_id` 时，只有最近一次传入的 `Context` 中的 `Waker`
    /// 会接收唤醒。
    ///
    /// # 返回值
    ///
    /// 此函数返回：
    ///
    /// * 如果 `JoinSet` 非空，但当前没有可用任务输出，则返回 `Poll::Pending`。
    /// * 如果此 `JoinSet` 中某个任务已完成，则返回 `Poll::Ready(Some(Ok((id, value))))`；
    ///   `value` 是某个已完成任务的返回值，`id` 是该任务的 [task ID]。
    /// * 如果此 `JoinSet` 中某个任务 panic 或被 abort，则返回 `Poll::Ready(Some(Err(err)))`；
    ///   `err` 是该任务对应的 `JoinError`，其中已经包含失败任务的 ID。
    /// * 如果 `JoinSet` 为空，则返回 `Poll::Ready(None)`。
    ///
    /// 需要注意，即使某个任务已经完成，此方法也可能返回 `Poll::Pending`。
    /// 当达到 [coop budget] 时会发生这种情况，调用者应按标准 poll 约定等待后续唤醒。
    ///
    /// [coop budget]: crate::task::coop#cooperative-scheduling
    /// [task ID]: crate::task::Id
    pub fn poll_join_next_with_id(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<(Id, T), JoinError>>> {
        // `pop_notified` 会把条目移动到 `idle` 链表。
        // 如果下面 poll 期间 waker 被通知，条目会被移回 `notified` 链表。
        let mut entry = match self.inner.pop_notified(cx.waker()) {
            Some(entry) => entry,
            None => {
                if self.is_empty() {
                    return Poll::Ready(None);
                } else {
                    // waker 已由 `pop_notified` 设置。
                    return Poll::Pending;
                }
            }
        };

        let res = entry.with_value_and_context(|jh, ctx| Pin::new(jh).poll(ctx));

        if let Poll::Ready(res) = res {
            let entry = entry.remove();
            // 如果任务成功完成，将任务 ID 附加到输出中。
            // 如果任务失败，`JoinError` 中已经带有该任务 ID。
            Poll::Ready(Some(res.map(|output| (entry.id(), output))))
        } else {
            // 一般情况下，JoinHandle 不会在未 ready 时发出 wakeup；
            // 例外通常是达到协作式预算限制。此时让出给执行器，等待后续重新 poll。
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

impl<T> Drop for JoinSet<T> {
    fn drop(&mut self) {
        self.inner.drain(|join_handle| join_handle.abort());
    }
}

impl<T> fmt::Debug for JoinSet<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinSet").field("len", &self.len()).finish()
    }
}

impl<T> Default for JoinSet<T> {
    fn default() -> Self {
        Self::new()
    }
}

/// 将 future 迭代器收集为 [`JoinSet`]。
///
/// 这等价于对迭代器中的每个元素调用 [`JoinSet::spawn`]。
/// 每个 future 都会立刻被派生，并由新建的 `JoinSet` 跟踪其完成结果。
///
/// # 示例
///
/// [`JoinSet`] 文档中的主示例也可以用 [`collect`] 写成：
///
/// ```
/// use tokio::task::JoinSet;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let mut set: JoinSet<_> = (0..10).map(|i| async move { i }).collect();
///
/// let mut seen = [false; 10];
/// while let Some(res) = set.join_next().await {
///     let idx = res.unwrap();
///     seen[idx] = true;
/// }
///
/// for i in 0..10 {
///      assert!(seen[i]);
/// }
/// # }
/// ```
///
/// [`collect`]: std::iter::Iterator::collect
impl<T, F> std::iter::FromIterator<F> for JoinSet<T>
where
    F: Future<Output = T>,
    F: Send + 'static,
    T: Send + 'static,
{
    fn from_iter<I: IntoIterator<Item = F>>(iter: I) -> Self {
        let mut set = Self::new();
        iter.into_iter().for_each(|task| {
            set.spawn(task);
        });
        set
    }
}

/// 用迭代器中的 future 扩展 [`JoinSet`]。
///
/// 这等价于对迭代器中的每个元素调用 [`JoinSet::spawn`]。
/// 新派生的任务会与集合中已有任务一起按完成顺序被 join。
///
/// # 示例
///
/// ```
/// # #[cfg(not(target_family = "wasm"))]
/// # {
/// use tokio::task::JoinSet;
///
/// #[tokio::main]
/// async fn main() {
///     let mut set: JoinSet<_> = (0..5).map(|i| async move { i }).collect();
///
///     set.extend((5..10).map(|i| async move { i }));
///
///     let mut seen = [false; 10];
///     while let Some(res) = set.join_next().await {
///         let idx = res.unwrap();
///         seen[idx] = true;
///     }
///
///     for i in 0..10 {
///         assert!(seen[i]);
///     }
/// }
/// # }
/// ```
impl<T, F> std::iter::Extend<F> for JoinSet<T>
where
    F: Future<Output = T>,
    F: Send + 'static,
    T: Send + 'static,
{
    fn extend<I>(&mut self, iter: I)
    where
        I: IntoIterator<Item = F>,
    {
        iter.into_iter().for_each(|task| {
            self.spawn(task);
        });
    }
}

// === `Builder` 实现 ===

#[cfg(all(tokio_unstable, feature = "tracing"))]
#[cfg_attr(docsrs, doc(cfg(all(tokio_unstable, feature = "tracing"))))]
impl<'a, T: 'static> Builder<'a, T> {
    /// 为即将派生的任务设置名称。
    pub fn name(self, name: &'a str) -> Self {
        let builder = self.builder.name(name);
        Self { builder, ..self }
    }

    /// 使用此构造器的设置派生给定任务，并将其存入 [`JoinSet`]。
    ///
    /// # 返回值
    ///
    /// 返回可用于远程取消任务的 [`AbortHandle`]。
    /// join 权限仍保留在 `JoinSet` 中，后续需要通过集合取回任务结果。
    ///
    /// # 何时 panic
    ///
    /// 如果在 Tokio 运行时之外调用此方法，则 panic。
    ///
    /// [`AbortHandle`]: crate::task::AbortHandle
    #[track_caller]
    pub fn spawn<F>(self, future: F) -> std::io::Result<AbortHandle>
    where
        F: Future<Output = T>,
        F: Send + 'static,
        T: Send,
    {
        Ok(self.joinset.insert(self.builder.spawn(future)?))
    }

    /// 使用此构造器的设置，在指定[运行时句柄][runtime handle]上派生给定任务，并存入 [`JoinSet`]。
    ///
    /// # 返回值
    ///
    /// 返回可用于远程取消任务的 [`AbortHandle`]。
    ///
    ///
    /// [`AbortHandle`]: crate::task::AbortHandle
    /// [runtime handle]: crate::runtime::Handle
    #[track_caller]
    pub fn spawn_on<F>(self, future: F, handle: &Handle) -> std::io::Result<AbortHandle>
    where
        F: Future<Output = T>,
        F: Send + 'static,
        T: Send,
    {
        Ok(self.joinset.insert(self.builder.spawn_on(future, handle)?))
    }

    /// 使用此构造器的设置，在阻塞线程池上派生阻塞代码，并存入 [`JoinSet`]。
    ///
    /// # 返回值
    ///
    /// 返回可用于远程取消任务的 [`AbortHandle`]。
    /// 已经开始运行的阻塞闭包通常不会因为 abort 立即停止。
    ///
    /// # 何时 panic
    ///
    /// 如果在 Tokio 运行时之外调用此方法，则 panic。
    ///
    /// [`JoinSet`]: crate::task::JoinSet
    /// [`AbortHandle`]: crate::task::AbortHandle
    #[track_caller]
    pub fn spawn_blocking<F>(self, f: F) -> std::io::Result<AbortHandle>
    where
        F: FnOnce() -> T,
        F: Send + 'static,
        T: Send,
    {
        Ok(self.joinset.insert(self.builder.spawn_blocking(f)?))
    }

    /// 使用此构造器的设置，在指定运行时句柄的阻塞线程池上派生阻塞代码，并存入 [`JoinSet`]。
    ///
    /// # 返回值
    ///
    /// 返回可用于远程取消任务的 [`AbortHandle`]。
    ///
    /// [`JoinSet`]: crate::task::JoinSet
    /// [`AbortHandle`]: crate::task::AbortHandle
    #[track_caller]
    pub fn spawn_blocking_on<F>(self, f: F, handle: &Handle) -> std::io::Result<AbortHandle>
    where
        F: FnOnce() -> T,
        F: Send + 'static,
        T: Send,
    {
        Ok(self
            .joinset
            .insert(self.builder.spawn_blocking_on(f, handle)?))
    }

    /// 使用此构造器的设置，在当前 [`LocalSet`] 或 [`LocalRuntime`] 上派生任务，并存入 [`JoinSet`]。
    ///
    /// 该方法用于本地 `!Send` future；任务会在本地任务集所属线程上运行。
    ///
    /// # 返回值
    ///
    /// 返回可用于远程取消任务的 [`AbortHandle`]。
    ///
    /// # 何时 panic
    ///
    /// 如果在 `LocalSet` 或 `LocalRuntime` 之外调用此方法，则 panic。
    ///
    /// [`LocalSet`]: crate::task::LocalSet
    /// [`LocalRuntime`]: crate::runtime::LocalRuntime
    /// [`AbortHandle`]: crate::task::AbortHandle
    #[track_caller]
    pub fn spawn_local<F>(self, future: F) -> std::io::Result<AbortHandle>
    where
        F: Future<Output = T>,
        F: 'static,
    {
        Ok(self.joinset.insert(self.builder.spawn_local(future)?))
    }

    /// 使用此构造器的设置，在指定 [`LocalSet`] 上派生任务，并存入 [`JoinSet`]。
    ///
    /// # 返回值
    ///
    /// 返回可用于远程取消任务的 [`AbortHandle`]。
    /// 如果目标 `LocalSet` 尚未运行，任务会等到它下一次被驱动时才开始执行。
    ///
    /// [`LocalSet`]: crate::task::LocalSet
    /// [`AbortHandle`]: crate::task::AbortHandle
    #[track_caller]
    pub fn spawn_local_on<F>(self, future: F, local_set: &LocalSet) -> std::io::Result<AbortHandle>
    where
        F: Future<Output = T>,
        F: 'static,
    {
        Ok(self
            .joinset
            .insert(self.builder.spawn_local_on(future, local_set)?))
    }
}

// 手写 `Debug` 实现，使 `Builder` 不论 `T` 是否实现 `Debug` 都可以被格式化。
#[cfg(all(tokio_unstable, feature = "tracing"))]
#[cfg_attr(docsrs, doc(cfg(all(tokio_unstable, feature = "tracing"))))]
impl<'a, T> fmt::Debug for Builder<'a, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("join_set::Builder")
            .field("joinset", &self.joinset)
            .field("builder", &self.builder)
            .finish()
    }
}
