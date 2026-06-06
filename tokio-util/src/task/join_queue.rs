use super::AbortOnDropHandle;
use std::{
    collections::VecDeque,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::{
    runtime::Handle,
    task::{AbortHandle, Id, JoinError, JoinHandle},
};

/// 一个用于收割 Tokio 运行时上任务的 FIFO（先进先出）队列。
///
/// [`JoinQueue`] 按**派生顺序**而非**完成顺序**返回任务结果。也就是说，若依次派生 A、B、
/// C 三个任务，那么收割时永远先返回 A、再 B、最后 C，**与它们实际完成的先后无关**。这是它
/// 与 [`JoinSet`]（按完成顺序返回）最核心的区别。
///
/// 实现上它就是一个 `VecDeque<AbortOnDropHandle<T>>`：派生时把句柄压入队尾，收割时只看
/// 队首。因为只 poll 队首句柄，即便队列中靠后的任务早已完成，其输出也要排队等到轮到它时
/// 才会被取出——所以 [`len`](Self::len) 统计的是“仍在队列中”的任务，既包含运行中的，也包含
/// 已完成但因 FIFO 顺序尚未被收割的。
///
/// 所有任务必须具有相同的返回类型 `T`。
///
/// 当 [`JoinQueue`] 被 drop 时，队列中所有任务都会被**立即中止**——这一行为由元素类型
/// [`AbortOnDropHandle`] 的 `Drop` 实现保证。
pub struct JoinQueue<T>(VecDeque<AbortOnDropHandle<T>>);

impl<T> JoinQueue<T> {
    /// 创建一个空的 [`JoinQueue`]。
    ///
    /// 这是一个 `const fn`，内部 `VecDeque` 初始不分配任何内存，可用于常量上下文。
    pub const fn new() -> Self {
        Self(VecDeque::new())
    }

    /// 创建一个空的 [`JoinQueue`]，并预留至少能容纳 `capacity` 个任务的空间。
    pub fn with_capacity(capacity: usize) -> Self {
        Self(VecDeque::with_capacity(capacity))
    }

    /// 返回当前队列中的任务数量。
    ///
    /// 这个计数既包含正在运行的任务，也包含**已完成但尚未被收割**的任务——因为 FIFO 顺序
    /// 要求靠后的完成结果必须排队等待，所以它们在被取出前一直计入队列长度。
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// 返回队列是否为空。
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// 在当前 Tokio 运行时上派生任务并压入队尾，返回一个可用于远程取消该任务的
    /// [`AbortHandle`]。
    ///
    /// 该 future 在本方法被调用时**立即**开始在后台运行，即使你之后从未对这个
    /// [`JoinQueue`] 进行 `.await` 收割。
    ///
    /// # Panics
    ///
    /// 在 Tokio 运行时之外调用本方法会 panic。
    ///
    /// [`AbortHandle`]: tokio::task::AbortHandle
    #[track_caller]
    pub fn spawn<F>(&mut self, task: F) -> AbortHandle
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        self.push_back(tokio::spawn(task))
    }

    /// 在指定的运行时 `handle` 上派生任务并压入本 [`JoinQueue`] 队尾，返回一个可用于远程
    /// 取消该任务的 [`AbortHandle`]。
    ///
    /// 该 future 在本方法被调用时**立即**开始在后台运行，即使你之后从未对这个
    /// [`JoinQueue`] 进行 `.await` 收割。
    ///
    /// [`AbortHandle`]: tokio::task::AbortHandle
    #[track_caller]
    pub fn spawn_on<F>(&mut self, task: F, handle: &Handle) -> AbortHandle
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        self.push_back(handle.spawn(task))
    }

    /// 在当前 [`LocalSet`] 或 [`LocalRuntime`] 上派生任务并压入本 [`JoinQueue`] 队尾，
    /// 返回一个可用于远程取消该任务的 [`AbortHandle`]。
    ///
    /// 由于运行在本地任务上下文中，future 无需是 `Send`。该 future 在本方法被调用时
    /// **立即**开始在后台运行，即使你之后从未对这个 [`JoinQueue`] 进行 `.await` 收割。
    ///
    /// # Panics
    ///
    /// 在 `LocalSet` 或 `LocalRuntime` 之外调用本方法会 panic。
    ///
    /// [`LocalSet`]: tokio::task::LocalSet
    /// [`LocalRuntime`]: tokio::runtime::LocalRuntime
    /// [`AbortHandle`]: tokio::task::AbortHandle
    #[track_caller]
    pub fn spawn_local<F>(&mut self, task: F) -> AbortHandle
    where
        F: Future<Output = T> + 'static,
        T: 'static,
    {
        self.push_back(tokio::task::spawn_local(task))
    }

    /// 在阻塞线程池上派生一段阻塞代码并压入本 [`JoinQueue`] 队尾，返回一个可用于远程取消
    /// 该任务的 [`AbortHandle`]。
    ///
    /// 注意：阻塞任务一旦开始执行便无法被中止；只有尚未被调度到阻塞工作线程上的阻塞任务
    /// 才能真正被取消。
    ///
    /// # Panics
    ///
    /// 在 Tokio 运行时之外调用本方法会 panic。
    ///
    /// [`AbortHandle`]: tokio::task::AbortHandle
    #[track_caller]
    pub fn spawn_blocking<F>(&mut self, f: F) -> AbortHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.push_back(tokio::task::spawn_blocking(f))
    }

    /// 在指定运行时 `handle` 的阻塞线程池上派生一段阻塞代码并压入本 [`JoinQueue`] 队尾，
    /// 返回一个可用于远程取消该任务的 [`AbortHandle`]。
    ///
    /// [`AbortHandle`]: tokio::task::AbortHandle
    #[track_caller]
    pub fn spawn_blocking_on<F>(&mut self, f: F, handle: &Handle) -> AbortHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.push_back(handle.spawn_blocking(f))
    }

    /// 把一个 [`JoinHandle`] 包装为 [`AbortOnDropHandle`] 并压入队尾，返回其
    /// `AbortHandle`。所有 `spawn*` 方法都收敛到这里以维持 FIFO 入队不变量。
    fn push_back(&mut self, jh: JoinHandle<T>) -> AbortHandle {
        let jh = AbortOnDropHandle::new(jh);
        let abort_handle = jh.abort_handle();
        self.0.push_back(jh);
        abort_handle
    }

    /// 等待队列中**下一个 FIFO 顺序**的任务完成并返回其输出。
    ///
    /// 若队列为空，返回 `None`。注意它只关心队首任务：哪怕后面的任务已经完成，也要等队首
    /// 完成后才会返回。
    ///
    /// # 取消安全性（Cancel Safety）
    ///
    /// 本方法是取消安全的。若把 `join_next` 用作 `tokio::select!` 的一个分支，而其他分支
    /// 先完成导致本 future 被丢弃，则保证不会有任何任务被从本 [`JoinQueue`] 中移除。
    pub async fn join_next(&mut self) -> Option<Result<T, JoinError>> {
        std::future::poll_fn(|cx| self.poll_join_next(cx)).await
    }

    /// 等待队列中下一个 FIFO 顺序的任务完成，返回其输出以及该任务的 [task ID]。
    ///
    /// 若队列为空，返回 `None`。
    ///
    /// 当本方法返回错误时，可通过 [`JoinError::id`] 方法取得失败任务的 ID。
    ///
    /// # 取消安全性（Cancel Safety）
    ///
    /// 本方法是取消安全的。若把 `join_next_with_id` 用作 `tokio::select!` 的一个分支，而
    /// 其他分支先完成导致本 future 被丢弃，则保证不会有任何任务被从本 [`JoinQueue`] 中移除。
    ///
    /// [task ID]: tokio::task::Id
    /// [`JoinError::id`]: fn@tokio::task::JoinError::id
    pub async fn join_next_with_id(&mut self) -> Option<Result<(Id, T), JoinError>> {
        std::future::poll_fn(|cx| self.poll_join_next_with_id(cx)).await
    }

    /// 在不阻塞、不让出执行权的前提下尝试 poll 一个 `AbortOnDropHandle`。
    ///
    /// 注意：一旦成功（返回 `Some`），该句柄即被“消费”，对它的后续 poll 会 panic，因此调用方
    /// 必须在成功后立即把它从队列中移除。
    fn try_poll_handle(jh: &mut AbortOnDropHandle<T>) -> Option<Result<T, JoinError>> {
        let waker = futures_util::task::noop_waker();
        let mut cx = Context::from_waker(&waker);

        // 本函数不是 async、无法被强制让出，因此在检查 `JoinHandle` 是否就绪时需要用
        // `unconstrained` 关闭协作式调度预算（coop budget），否则预算耗尽可能让 poll 返回
        // `Pending`，从而误判一个其实已经就绪的任务为“未完成”。
        let jh = std::pin::pin!(tokio::task::coop::unconstrained(jh));
        if let Poll::Ready(res) = jh.poll(&mut cx) {
            Some(res)
        } else {
            None
        }
    }

    /// 若 FIFO 顺序的下一个（队首）任务已完成，则尝试收割它。
    ///
    /// 当队列为空、或队首任务尚未就绪时返回 `None`（不会阻塞、不会让出）。
    pub fn try_join_next(&mut self) -> Option<Result<T, JoinError>> {
        let jh = self.0.front_mut()?;
        let res = Self::try_poll_handle(jh)?;
        // 这里用 `detach` 而非直接 drop：任务已经完成，无需再对它调用 `abort`。直接 drop
        // `AbortOnDropHandle` 会触发其 `Drop` 去 abort 任务（虽对已完成任务无害但语义不当），
        // 因此 detach 取出内部的 `JoinHandle` 后单独 drop 仅做资源回收。
        drop(self.0.pop_front().unwrap().detach());
        Some(res)
    }

    /// 若 FIFO 顺序的下一个（队首）任务已完成，则尝试收割它，并附带返回其 [task ID]。
    ///
    /// 当队列为空、或队首任务尚未就绪时返回 `None`。
    ///
    /// 当本方法返回错误时，可通过 [`JoinError::id`] 方法取得失败任务的 ID。
    ///
    /// [task ID]: tokio::task::Id
    /// [`JoinError::id`]: fn@tokio::task::JoinError::id
    pub fn try_join_next_with_id(&mut self) -> Option<Result<(Id, T), JoinError>> {
        let jh = self.0.front_mut()?;
        let res = Self::try_poll_handle(jh)?;
        // 同 `try_join_next`：任务已完成，用 `detach` 取回 `JoinHandle` 以避免无谓的 abort，
        // 取出 task ID 后再 drop 做资源回收。
        let jh = self.0.pop_front().unwrap().detach();
        let id = jh.id();
        drop(jh);
        Some(res.map(|output| (id, output)))
    }

    /// 中止所有任务并等待它们完成关闭。
    ///
    /// 调用本方法等价于先调用 [`abort_all`]，再在循环中反复调用 [`join_next`] 直到返回
    /// `None`。
    ///
    /// 本方法会忽略任务在关闭过程中产生的任何 panic。调用返回时，[`JoinQueue`] 必为空。
    ///
    /// [`abort_all`]: fn@Self::abort_all
    /// [`join_next`]: fn@Self::join_next
    pub async fn shutdown(&mut self) {
        self.abort_all();
        while self.join_next().await.is_some() {}
    }

    /// 等待本 [`JoinQueue`] 中所有任务完成，返回一个收集其全部结果的 `Vec`。
    ///
    /// 结果按**派生顺序**存放，而非完成顺序。本方法是“循环调用 [`join_next`]”的便捷封装。
    /// 若队列中有任意任务以 [`JoinError`] 失败（panic 或被中止），则本次 `join_all` 调用会
    /// **panic**，且队列中剩余的所有任务都会被取消（随 `self` 一同 drop 时由
    /// `AbortOnDropHandle` 中止）。如需以其他方式处理错误，请手动在循环中调用 [`join_next`]。
    ///
    /// # 取消安全性（Cancel Safety）
    ///
    /// 本方法**不是**取消安全的，因为它在循环中调用 `join_next`。若需要取消安全，请自行在
    /// 循环里调用 `join_next` 并用一个 `Vec` 累积结果。
    ///
    /// [`join_next`]: fn@Self::join_next
    /// [`JoinError::id`]: fn@tokio::task::JoinError::id
    pub async fn join_all(mut self) -> Vec<T> {
        let mut output = Vec::with_capacity(self.len());

        while let Some(res) = self.join_next().await {
            match res {
                Ok(t) => output.push(t),
                // panic 类型的错误：还原原始 panic，保留 backtrace 与 panic 负载。
                Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
                // 其余（如被取消）：以错误信息直接 panic。
                Err(err) => panic!("{err}"),
            }
        }
        output
    }

    /// 中止本 [`JoinQueue`] 中的所有任务。
    ///
    /// 本方法**不会**把任务从队列中移除。要等待这些任务完成取消，应在循环中调用 `join_next`
    /// 直到队列为空。
    pub fn abort_all(&mut self) {
        self.0.iter().for_each(|jh| jh.abort());
    }

    /// 把所有任务从本 [`JoinQueue`] 中移除，但**不中止**它们。
    ///
    /// 被本方法移除的任务会继续在后台运行，即便该 [`JoinQueue`] 随后被 drop 也不受影响——这
    /// 正是用 `detach` 取出内部 `JoinHandle`（绕过 `AbortOnDropHandle` 的中止语义）的目的。
    pub fn detach_all(&mut self) {
        self.0.drain(..).for_each(|jh| drop(jh.detach()));
    }

    /// poll 等待 [`JoinQueue`] 中下一个（FIFO 队首）任务完成。
    ///
    /// 若返回 `Poll::Ready(Some(_))`，则完成的那个任务已从队列中移除。
    ///
    /// 当返回 `Poll::Pending` 时，所提供 `Context` 中的 `Waker` 会被登记，以便队首任务完成
    /// 时收到唤醒。注意：多次调用 `poll_join_next` 时，只有最近一次传入 `Context` 的 `Waker`
    /// 会被登记接收唤醒。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    ///  * `Poll::Pending`：队列非空，但当前没有可取出的输出（队首任务尚未完成）。
    ///  * `Poll::Ready(Some(Ok(value)))`：队首任务已成功完成，`value` 为其返回值。
    ///  * `Poll::Ready(Some(Err(err)))`：队首任务发生 panic 或被中止，`err` 为对应的
    ///    `JoinError`。
    ///  * `Poll::Ready(None)`：队列为空。
    pub fn poll_join_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<T, JoinError>>> {
        let jh = match self.0.front_mut() {
            None => return Poll::Ready(None),
            Some(jh) => jh,
        };
        if let Poll::Ready(res) = Pin::new(jh).poll(cx) {
            // 任务已完成，用 `detach` 取回 `JoinHandle` 以避免对已完成任务调用 abort，
            // 随后单独 drop 仅做资源回收。
            drop(self.0.pop_front().unwrap().detach());
            Poll::Ready(Some(res))
        } else {
            Poll::Pending
        }
    }

    /// poll 等待 [`JoinQueue`] 中下一个（FIFO 队首）任务完成，并附带返回其 [task ID]。
    ///
    /// 若返回 `Poll::Ready(Some(_))`，则完成的那个任务已从队列中移除。
    ///
    /// 当返回 `Poll::Pending` 时，所提供 `Context` 中的 `Waker` 会被登记，以便队首任务完成
    /// 时收到唤醒。注意：多次调用时，只有最近一次传入 `Context` 的 `Waker` 会被登记接收唤醒。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    ///  * `Poll::Pending`：队列非空，但当前没有可取出的输出。
    ///  * `Poll::Ready(Some(Ok((id, value))))`：队首任务已成功完成，`value` 为其返回值，
    ///    `id` 为其 [task ID]。
    ///  * `Poll::Ready(Some(Err(err)))`：队首任务发生 panic 或被中止，`err` 为对应的
    ///    `JoinError`。
    ///  * `Poll::Ready(None)`：队列为空。
    ///
    /// [task ID]: tokio::task::Id
    pub fn poll_join_next_with_id(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<(Id, T), JoinError>>> {
        let jh = match self.0.front_mut() {
            None => return Poll::Ready(None),
            Some(jh) => jh,
        };
        if let Poll::Ready(res) = Pin::new(jh).poll(cx) {
            // 任务已完成，用 `detach` 取回 `JoinHandle` 以避免对已完成任务调用 abort。
            let jh = self.0.pop_front().unwrap().detach();
            let id = jh.id();
            drop(jh);
            // 成功时把 task ID 附加到输出上；失败时 `JoinError` 本身已携带任务 ID。
            Poll::Ready(Some(res.map(|output| (id, output))))
        } else {
            Poll::Pending
        }
    }
}

impl<T> std::fmt::Debug for JoinQueue<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.0.iter().map(|jh| JoinHandle::id(jh.as_ref())))
            .finish()
    }
}

impl<T> Default for JoinQueue<T> {
    fn default() -> Self {
        Self::new()
    }
}

/// 把一个 future 迭代器收集为 [`JoinQueue`]。
///
/// 等价于对迭代器中的每个元素调用 [`JoinQueue::spawn`]，因此入队顺序即迭代顺序，也即后续
/// FIFO 收割的顺序。
impl<T, F> std::iter::FromIterator<F> for JoinQueue<T>
where
    F: Future<Output = T> + Send + 'static,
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

#[cfg(test)]
mod tests {
    use super::*;

    /// 一个故意不实现 [`std::fmt::Debug`] 的类型，用于验证 `JoinQueue` 的 `Debug` 实现
    /// 不要求其输出类型 `T: Debug`。
    struct NotDebug;

    fn is_debug<T: std::fmt::Debug>() {}

    #[test]
    fn assert_debug() {
        is_debug::<JoinQueue<NotDebug>>();
    }
}
