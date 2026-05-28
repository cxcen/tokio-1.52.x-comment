//! 异步绿色线程。
//!
//! ## 什么是任务？
//!
//! _任务_ 是轻量、非阻塞的执行单元。任务类似 OS 线程，但不是由 OS 调度器管理，
//! 而是由 [Tokio 运行时][rt]管理。这种模式通常也称为[绿色线程][green threads]。
//! 如果熟悉 [Go 的 goroutine][Go's goroutines]、[Kotlin 的 coroutine][Kotlin's coroutines]
//! 或 [Erlang 的 process][Erlang's processes]，可以把 Tokio 任务理解为类似概念。
//!
//! 任务有几个关键特征：
//!
//! * 任务是**轻量的**。任务由 Tokio 运行时而不是操作系统调度，
//!   创建新任务或在任务之间切换不需要 OS 线程级上下文切换，因此开销较低。
//!   与 OS 线程相比，大量创建、运行和销毁任务都相当便宜。
//!
//! * 任务采用**协作式**调度。大多数操作系统实现的是_抢占式多任务_：
//!   操作系统允许线程运行一段时间，然后_抢占_它，临时暂停该线程并切换到另一个线程。
//!   Tokio 任务实现的是_协作式多任务_：任务会一直运行，直到它主动_让出_，
//!   告诉 Tokio 调度器自己当前无法继续执行。任务让出后，Tokio 运行时才切换到下一个任务。
//!   因此，长时间不 `.await` 或不让出的任务会影响同一执行器上的其他任务。
//!
//! * 任务是**非阻塞的**。OS 线程执行 I/O 或与其他线程同步时通常会_阻塞_，
//!   由操作系统调度其他线程继续运行。Tokio 任务无法继续执行时，应改为让出，
//!   让 Tokio 运行时调度其他任务。任务通常不应执行可能阻塞线程的系统调用或其他操作，
//!   否则会阻止同一线程上的其他任务运行。本模块因此提供了在异步上下文中运行阻塞操作的 API。
//!
//! [rt]: crate::runtime
//! [green threads]: https://en.wikipedia.org/wiki/Green_threads
//! [Go's goroutines]: https://tour.golang.org/concurrency/1
//! [Kotlin's coroutines]: https://kotlinlang.org/docs/reference/coroutines-overview.html
//! [Erlang's processes]: http://erlang.org/doc/getting_started/conc_prog.html#processes
//!
//! ## 使用任务
//!
//! 本模块提供以下任务相关 API：
//!
//! ### 派生任务
//!
//! 本模块最重要的函数之一是 [`task::spawn`]。
//! 它可以看作标准库 [`thread::spawn`][`std::thread::spawn`] 的异步等价物：
//! 接收一个 `async` block 或其他 [future]，创建新任务并发执行这段工作。
//! 派生任务会立即交给运行时调度，返回的 [`JoinHandle`] 只是用于等待结果或取消任务。
//!
//! ```
//! use tokio::task;
//!
//! # async fn doc() {
//! task::spawn(async {
//!     // 在这里执行一些工作。
//! });
//! # }
//! ```
//!
//! 与 [`std::thread::spawn`] 类似，`task::spawn` 返回 [`JoinHandle`]。
//! `JoinHandle` 本身也是 future，可用于等待派生任务的输出。例如：
//!
//! ```
//! use tokio::task;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let join = task::spawn(async {
//!     // ...
//!     "hello world!"
//! });
//!
//! // ...
//!
//! // 等待派生任务的结果。
//! let result = join.await?;
//! assert_eq!(result, "hello world!");
//! # Ok(())
//! # }
//! ```
//!
//! 同样，类似 `std::thread` 的 [`JoinHandle` 类型][thread_join]，
//! 如果派生任务 panic，等待其 `JoinHandle` 会返回 [`JoinError`]。例如：
//!
//! ```
//! # #[cfg(not(target_family = "wasm"))]
//! # {
//! use tokio::task;
//!
//! # #[tokio::main] async fn main() {
//! let join = task::spawn(async {
//!     panic!("something bad happened!")
//! });
//!
//! // 返回结果表示任务失败。
//! assert!(join.await.is_err());
//! # }
//! # }
//! ```
//!
//! 启用 `"rt"` feature flag 时，`spawn`、`JoinHandle` 和 `JoinError` 才可用。
//!
//! [`task::spawn`]: crate::task::spawn()
//! [future]: std::future::Future
//! [`std::thread::spawn`]: std::thread::spawn
//! [`JoinHandle`]: crate::task::JoinHandle
//! [thread_join]: std::thread::JoinHandle
//! [`JoinError`]: crate::task::JoinError
//!
//! #### 取消
//!
//! 已派生任务可通过 [`JoinHandle::abort`] 或 [`AbortHandle::abort`] 取消。
//! 调用这些方法后，任务会收到关闭信号，并在下一次于 `.await` 点让出时停止。
//! 如果任务已经空闲，它会尽快关闭，关闭前不会再运行用户代码。
//! 此外，关闭 Tokio 运行时，例如从 `#[tokio::main]` 返回，会立即取消其上的所有任务。
//!
//! 任务关闭时，会停在它已经让出的那个 `.await` 位置。
//! 所有局部变量都会通过运行析构函数被销毁。
//! 关闭完成后，等待 [`JoinHandle`] 会失败，并返回
//! [cancelled error](crate::task::JoinError::is_cancelled)。
//!
//! 需要注意，abort 任务并不保证最终一定得到 cancelled error，因为任务可能先正常完成。
//! 例如，从调用 `abort` 到任务结束之间，如果任务没有任何一次让出给运行时，
//! [`JoinHandle`] 就会报告任务正常退出。
//!
//! 还需要注意，通过 [`spawn_blocking`] 派生的任务不是异步任务，因此无法被中止。
//! 如果对 `spawn_blocking` 任务调用 `abort`，通常*不会产生任何效果*，任务会继续正常运行。
//! 例外是任务尚未开始运行时，调用 `abort` 可能阻止它启动。
//!
//! [`JoinHandle::abort`] 只是把任务安排为取消状态，并会在取消实际完成前返回。
//! 若要等待取消完成，应继续等待 [`JoinHandle`] 结束。
//! 同理，只有取消流程完成后，[`JoinHandle::is_finished`] 才会返回 `true`。
//!
//! 多次调用 [`JoinHandle::abort`] 与调用一次效果相同。
//!
//! Tokio 还提供 [`AbortHandle`]。它类似 [`JoinHandle`]，但不提供等待任务结束的机制。
//! 每个任务只能有一个 [`JoinHandle`]，但可以拥有多个 [`AbortHandle`]，
//! 这允许不同所有者只持有远程取消能力，而不持有 join 权限。
//!
//! [`JoinHandle::abort`]: crate::task::JoinHandle::abort
//! [`AbortHandle::abort`]: crate::task::AbortHandle::abort
//! [`AbortHandle`]: crate::task::AbortHandle
//! [`JoinHandle::is_finished`]: crate::task::JoinHandle::is_finished
//!
//! ### 阻塞与让出
//!
//! 如上所述，异步任务中的代码不应执行可能阻塞线程的操作。
//! 如果某个任务所在的线程还运行着其他任务，那么该任务执行阻塞操作会阻塞整个线程，
//! 导致同线程上的其他任务无法运行。
//!
//! 因此，Tokio 提供两个 API 在异步上下文中运行阻塞操作：
//! [`task::spawn_blocking`] 和 [`task::block_in_place`]。
//!
//! 如果从 async 代码调用非 async 方法，该非 async 方法仍然处于异步上下文中，
//! 因此其中也应避免阻塞操作。这也包括在 async 代码中被销毁对象的析构函数。
//!
//! #### `spawn_blocking`
//!
//! `task::spawn_blocking` 函数类似上一节讨论的 `task::spawn`，
//! 但它不是在 Tokio 运行时上派生_非阻塞_ future，
//! 而是在专用于阻塞任务的线程池上派生_阻塞_函数。例如：
//!
//! ```
//! use tokio::task;
//!
//! # async fn docs() {
//! task::spawn_blocking(|| {
//!     // 执行计算密集型工作，或调用同步代码。
//! });
//! # }
//! ```
//!
//! 与 `task::spawn` 一样，`task::spawn_blocking` 返回 `JoinHandle`，
//! 可用于等待阻塞操作的结果：
//!
//! ```rust
//! # use tokio::task;
//! # async fn docs() -> Result<(), Box<dyn std::error::Error>>{
//! let join = task::spawn_blocking(|| {
//!     // 执行计算密集型工作，或调用同步代码。
//!     "blocking completed"
//! });
//!
//! let result = join.await?;
//! assert_eq!(result, "blocking completed");
//! # Ok(())
//! # }
//! ```
//!
//! #### `block_in_place`
//!
//! 使用[多线程运行时][rt-multi-thread]时，还可以使用 [`task::block_in_place`]。
//! 与 `task::spawn_blocking` 类似，该函数允许从异步上下文运行阻塞操作。
//! 不同之处在于，`block_in_place` 会把_当前_ worker 线程转换为阻塞线程，
//! 并把该线程上运行的其他任务迁移到另一个 worker 线程。
//! 这可以避免额外上下文切换，从而提升某些场景下的性能。
//!
//! 例如：
//!
//! ```
//! # #[cfg(not(target_family = "wasm"))]
//! # {
//! use tokio::task;
//!
//! # async fn docs() {
//! let result = task::block_in_place(|| {
//!     // 执行计算密集型工作，或调用同步代码。
//!     "blocking completed"
//! });
//!
//! assert_eq!(result, "blocking completed");
//! # }
//! # }
//! ```
//!
//! #### `yield_now`
//!
//! 此外，本模块提供 [`task::yield_now`] 异步函数，
//! 它类似标准库的 [`thread::yield_now`]。
//! 调用并 `await` 该函数会让当前任务把执行权交给 Tokio 运行时调度器，
//! 让其他任务有机会被调度。最终，让出的任务会再次被 poll 并继续执行。
//! 该函数只表达“愿意让出”，不保证运行时一定会先运行其他特定任务。例如：
//!
//! ```rust
//! use tokio::task;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! async {
//!     task::spawn(async {
//!         // ...
//!         println!("spawned task done!")
//!     });
//!
//!     // 主动让出，使刚派生的任务有机会先执行。
//!     task::yield_now().await;
//!     println!("main task done!");
//! }
//! # .await;
//! # }
//! ```
//!
//! [`task::spawn_blocking`]: crate::task::spawn_blocking
//! [`task::block_in_place`]: crate::task::block_in_place
//! [rt-multi-thread]: ../runtime/index.html#threaded-scheduler
//! [`task::yield_now`]: crate::task::yield_now()
//! [`thread::yield_now`]: std::thread::yield_now

cfg_rt! {
    pub use crate::runtime::task::{JoinError, JoinHandle};

    mod blocking;
    pub use blocking::spawn_blocking;

    mod spawn;
    pub use spawn::spawn;

    cfg_rt_multi_thread! {
        pub use blocking::block_in_place;
    }

    mod yield_now;
    pub use yield_now::yield_now;

    pub mod coop;
    #[doc(hidden)]
    #[deprecated = "Moved to tokio::task::coop::consume_budget"]
    pub use coop::consume_budget;
    #[doc(hidden)]
    #[deprecated = "Moved to tokio::task::coop::unconstrained"]
    pub use coop::unconstrained;
    #[doc(hidden)]
    #[deprecated = "Moved to tokio::task::coop::Unconstrained"]
    pub use coop::Unconstrained;

    mod local;
    pub use local::{spawn_local, LocalSet, LocalEnterGuard};

    mod task_local;
    pub use task_local::LocalKey;

    #[doc(inline)]
    pub use join_set::JoinSet;
    pub use crate::runtime::task::AbortHandle;

    // 这里直接使用 `#[cfg(...)]`，避免宏额外附加 docsrs 注解。
    #[cfg(not(tokio_unstable))]
    mod join_set;
    #[cfg(tokio_unstable)]
    pub mod join_set;

    pub use crate::runtime::task::{Id, id, try_id};

    cfg_trace! {
        mod builder;
        pub use builder::Builder;
    }

    /// 与任务相关的 future 类型。
    pub mod futures {
        pub use super::task_local::TaskLocalFuture;
    }
}

cfg_not_rt! {
    pub(crate) mod coop;
}
