use crate::task::JoinHandle;

cfg_rt_multi_thread! {
    /// 在当前线程上运行给定阻塞函数，同时避免阻塞执行器。
    ///
    /// 一般来说，在 future 中发起阻塞调用，或在不让出的情况下执行大量计算，都可能阻止执行器推进其他任务。
    /// 调用此函数会告知执行器：当前正在执行的任务即将阻塞线程。
    /// 因此，执行器可在阻塞发生前把其他任务交给新的 worker 线程。
    /// 更多信息见 [CPU-bound tasks and blocking code][blocking]。
    ///
    /// 需要注意，虽然此函数可以避免饿死其他独立派生的任务，
    /// 但同一任务内并发运行的其他代码会在 `block_in_place` 调用期间暂停。
    /// 例如使用 [`join!`] 宏时可能出现这种情况。
    /// 若要避免该问题，请使用 [`spawn_blocking`] 而不是 `block_in_place`。
    ///
    /// 此函数不能在 [`current_thread`] 运行时内使用，因为此时没有其他 worker 线程可接手任务。
    /// 另一方面，允许在运行时之外调用此函数；此时 `block_in_place` 只会普通调用给定闭包。
    ///
    /// `block_in_place` 中运行的代码无法被取消。
    /// 关闭执行器时，它会无限期等待所有阻塞操作完成。
    /// 可使用 [`shutdown_timeout`] 在指定超时后停止等待。
    /// 但这仍然不会取消这些任务；方法返回后，它们只是被允许继续运行。
    ///
    /// [blocking]: ../index.html#cpu-bound-tasks-and-blocking-code
    /// [`spawn_blocking`]: fn@crate::task::spawn_blocking
    /// [`join!`]: macro@join
    /// [`thread::spawn`]: fn@std::thread::spawn
    /// [`shutdown_timeout`]: fn@crate::runtime::Runtime::shutdown_timeout
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::task;
    ///
    /// # async fn docs() {
    /// task::block_in_place(move || {
    ///     // 执行计算密集型工作，或调用同步代码。
    /// });
    /// # }
    /// ```
    ///
    /// `block_in_place` 内部运行的代码可以使用 `block_on` 重新进入异步上下文。
    ///
    /// ```
    /// use tokio::task;
    /// use tokio::runtime::Handle;
    ///
    /// # async fn docs() {
    /// task::block_in_place(move || {
    ///     Handle::current().block_on(async move {
    ///         // 执行一些异步操作。
    ///     });
    /// });
    /// # }
    /// ```
    ///
    /// # 何时 panic
    ///
    /// 如果从 [`current_thread`] 运行时调用此函数，则 panic。
    ///
    /// [`current_thread`]: fn@crate::runtime::Builder::new_current_thread
    #[track_caller]
    pub fn block_in_place<F, R>(f: F) -> R
    where
        F: FnOnce() -> R,
    {
        crate::runtime::scheduler::block_in_place(f)
    }
}

cfg_rt! {
    /// 在允许阻塞的线程上运行给定闭包。
    ///
    /// 一般来说，在 future 中发起阻塞调用，或在不让出的情况下执行大量计算，都可能阻止执行器推进其他 future。
    /// 此函数会在专用于阻塞操作的线程上运行给定闭包。
    /// 更多信息见 [CPU-bound tasks and blocking code][blocking]。
    ///
    /// 通过此函数请求阻塞线程时，Tokio 会继续创建更多阻塞线程，直到达到 [`Builder`] 配置的上限。
    /// 达到上限后，任务会进入队列等待。
    /// 默认线程上限非常大，因为 `spawn_blocking` 经常用于各种无法异步执行的 IO 操作。
    /// 使用 `spawn_blocking` 运行 CPU 密集型代码时，需要注意这个较大的上限。
    /// 若要运行大量 CPU 密集型计算，应使用 semaphore 或其他同步原语限制并行计算数量。
    /// 专门的 CPU 密集型执行器，例如 [rayon]，也可能更合适。
    ///
    /// 此函数面向最终会自行结束的非异步操作。
    /// 如果想派生普通线程，应改用 [`thread::spawn`]。
    ///
    /// 需要注意，通过 `spawn_blocking` 派生的任务不是异步任务，因此无法中止。
    /// 如果对 `spawn_blocking` 任务调用 [`abort`]，通常*不会产生任何效果*，任务会继续正常运行。
    /// 例外是任务尚未开始运行时，调用 `abort` 可能阻止它启动。
    ///
    /// 关闭执行器时，它会尝试 `abort` 所有任务，包括 `spawn_blocking` 任务。
    /// 但是，`spawn_blocking` 任务一旦开始运行就无法被中止，
    /// 因此运行时关闭会无限期等待所有已启动的 `spawn_blocking` 任务结束。
    /// 可使用 [`shutdown_timeout`] 在指定超时后停止等待。
    /// 但这仍然不会取消这些任务；方法返回后，它们只是被允许继续运行。
    /// 如果阻塞任务尚未开始运行，可能被取消，但不保证一定如此。
    ///
    /// # 何时使用 `spawn_blocking` 与专用线程
    ///
    /// `spawn_blocking` 适用于最终会完成的*有界*阻塞工作。
    /// 每次调用都会在任务运行期间占用运行时阻塞线程池中的一个线程。
    /// 因此，长生命周期任务会降低线程池有效容量；一旦线程池饱和并开始排队，会延迟其他阻塞操作。
    ///
    /// 对于无限期运行或长时间运行的工作负载，例如后台 worker 或持久处理循环，
    /// 应优先使用 [`thread::spawn`] 创建专用线程。
    ///
    /// 经验规则：
    ///
    /// - 短生命周期阻塞操作使用 `spawn_blocking`。
    /// - 长生命周期或持久阻塞工作负载使用专用线程。
    ///
    /// 即使使用单线程运行时，此函数仍会为阻塞操作派生额外线程。
    /// 当前线程调度器的单线程只用于异步代码。
    ///
    /// # 连接异步代码与阻塞代码的相关 API 和模式
    ///
    /// 简单场景下，让闭包在创建时接收输入参数，并返回单个值、结构体或元组等结果即可。
    ///
    /// 更复杂的场景可能需要向同步上下文流式发送数据，或从同步上下文流式接收数据。
    /// [`mpsc channel`] 提供 `blocking_send` 和 `blocking_recv` 方法，
    /// 可在 `spawn_blocking` 创建的线程等非异步代码中使用。
    ///
    /// 如果同步上下文操作的是字节流，另一个选择是 [`SyncIoBridge`]。
    /// 例如，可以使用 [hyper] 这样的异步 HTTP 客户端获取数据，
    /// 但用面向同步 I/O 编写的库对 payload body 执行复杂解析。
    ///
    /// 最后，关于在更大的同步代码库中使用 Tokio 的相反场景，
    /// 另见 [Bridging with sync code][bridgesync]。
    ///
    /// [`Builder`]: struct@crate::runtime::Builder
    /// [blocking]: ../index.html#cpu-bound-tasks-and-blocking-code
    /// [rayon]: https://docs.rs/rayon
    /// [`mpsc channel`]: crate::sync::mpsc
    /// [`SyncIoBridge`]: https://docs.rs/tokio-util/latest/tokio_util/io/struct.SyncIoBridge.html
    /// [hyper]: https://docs.rs/hyper
    /// [`thread::spawn`]: fn@std::thread::spawn
    /// [`shutdown_timeout`]: fn@crate::runtime::Runtime::shutdown_timeout
    /// [bridgesync]: https://tokio.rs/tokio/topics/bridging
    /// [`AtomicBool`]: struct@std::sync::atomic::AtomicBool
    /// [`abort`]: crate::task::JoinHandle::abort
    ///
    /// # 示例
    ///
    /// 传入一个输入值，并接收计算结果：
    ///
    /// ```
    /// use tokio::task;
    ///
    /// # async fn docs() -> Result<(), Box<dyn std::error::Error>>{
    /// // 初始输入。
    /// let mut v = "Hello, ".to_string();
    /// let res = task::spawn_blocking(move || {
    ///     // 这里代表计算密集型工作，或同步 API 调用。
    ///     v.push_str("world");
    ///     // 把值的所有权传回异步上下文。
    ///     v
    /// }).await?;
    ///
    /// // `res` 是线程返回的值。
    /// assert_eq!(res.as_str(), "Hello, world");
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// 使用 channel：
    ///
    /// ```
    /// use tokio::task;
    /// use tokio::sync::mpsc;
    ///
    /// # async fn docs() {
    /// let (tx, mut rx) = mpsc::channel(2);
    /// let start = 5;
    /// let worker = task::spawn_blocking(move || {
    ///     for x in 0..10 {
    ///         // 这里代表复杂计算。
    ///         tx.blocking_send(start + x).unwrap();
    ///     }
    /// });
    ///
    /// let mut acc = 0;
    /// while let Some(v) = rx.recv().await {
    ///     acc += v;
    /// }
    /// assert_eq!(acc, 95);
    /// worker.await.unwrap();
    /// # }
    /// ```
    #[track_caller]
    pub fn spawn_blocking<F, R>(f: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        crate::runtime::spawn_blocking(f)
    }
}
