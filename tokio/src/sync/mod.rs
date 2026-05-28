#![cfg_attr(loom, allow(dead_code, unreachable_pub, unused_imports))]

//! 用于异步上下文的同步原语。
//!
//! Tokio 程序通常由一组独立运行的[任务][tasks]组成，这些任务可能在不同物理线程上执行。
//! 本模块提供的同步原语用于让这些彼此独立的任务进行通信和协调。
//!
//! [tasks]: crate::task
//!
//! # 消息传递
//!
//! Tokio 程序中最常见的同步形式是消息传递。
//! 两个任务独立运行，并通过互相发送消息来同步状态；这种方式的优点是避免共享可变状态。
//!
//! 消息传递通过 channel 实现。一个 channel 支持把消息从一个生产者任务发送给一个或多个消费者任务。
//! Tokio 提供多种 channel，每种 channel 支持不同的消息传递模式。
//! 如果某个 channel 支持多个生产者，就允许多个独立任务同时**发送**消息；
//! 如果某个 channel 支持多个消费者，就允许多个独立任务同时**接收**消息。
//!
//! 不同消息传递模式最适合用不同实现处理，因此 Tokio 提供了多种 channel 类型。
//!
//! ## `oneshot` channel
//!
//! [`oneshot` channel][oneshot] 支持从单个生产者向单个消费者发送**一个**值。
//! 这种 channel 通常用于把一次计算结果发送给等待方。
//!
//! **示例：** 使用 [`oneshot` channel][oneshot] 接收一次计算结果。
//!
//! ```
//! use tokio::sync::oneshot;
//!
//! async fn some_computation() -> String {
//!     "represents the result of the computation".to_string()
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let (tx, rx) = oneshot::channel();
//!
//! tokio::spawn(async move {
//!     let res = some_computation().await;
//!     tx.send(res).unwrap();
//! });
//!
//! // 后台计算进行时，可以先执行其他工作。
//!
//! // 等待计算结果。
//! let res = rx.await.unwrap();
//! # }
//! ```
//!
//! 如果任务在终止前的最后一步会产出计算结果，可以直接使用 [`JoinHandle`] 接收该值，
//! 而不必为 `oneshot` channel 分配额外资源。
//! 等待 [`JoinHandle`] 会返回 `Result`；如果任务 panic，`JoinHandle` 会返回包含 panic 原因的 `Err`。
//!
//! **示例：**
//!
//! ```
//! async fn some_computation() -> String {
//!     "the result of the computation".to_string()
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let join_handle = tokio::spawn(async move {
//!     some_computation().await
//! });
//!
//! // 后台计算进行时，可以先执行其他工作。
//!
//! // 等待计算结果。
//! let res = join_handle.await.unwrap();
//! # }
//! ```
//!
//! [`JoinHandle`]: crate::task::JoinHandle
//!
//! ## `mpsc` channel
//!
//! [`mpsc` channel][mpsc] 支持从**多个**生产者向单个消费者发送**多个**值。
//! 这种 channel 常用于向某个任务发送工作项，或接收多次计算的结果。
//!
//! 如果需要从单个生产者向单个消费者发送多条消息，也应使用这种 channel；Tokio 没有单独的 spsc channel。
//!
//! **示例：** 使用 mpsc 增量传输一组计算结果。
//!
//! ```
//! use tokio::sync::mpsc;
//!
//! async fn some_computation(input: u32) -> String {
//!     format!("the result of computation {}", input)
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let (tx, mut rx) = mpsc::channel(100);
//!
//! tokio::spawn(async move {
//!     for i in 0..10 {
//!         let res = some_computation(i).await;
//!         tx.send(res).await.unwrap();
//!     }
//! });
//!
//! while let Some(res) = rx.recv().await {
//!     println!("got = {}", res);
//! }
//! # }
//! ```
//!
//! `mpsc::channel` 的参数是 channel 容量，也就是任意时刻可在 channel 中等待接收的最大值数量。
//! 合理设置该值对构建健壮程序很关键，因为 channel 容量是处理背压的重要机制。
//!
//! 管理资源时常见的并发模式，是派生一个专门任务管理该资源，
//! 其他任务则通过消息传递与资源管理任务交互。
//! 这里的资源可以是任何不应被并发直接使用的对象，例如 socket 或程序状态。
//! 例如，多个任务需要通过同一个 socket 发送数据时，可以派生一个任务管理 socket，
//! 并使用 channel 完成同步。
//!
//! **示例：** 多个任务通过消息传递，向同一个 socket 发送数据。
//!
//! ```no_run
//! # #[cfg(not(target_family = "wasm"))]
//! # {
//! use tokio::io::{self, AsyncWriteExt};
//! use tokio::net::TcpStream;
//! use tokio::sync::mpsc;
//!
//! #[tokio::main]
//! async fn main() -> io::Result<()> {
//!     let mut socket = TcpStream::connect("www.example.com:1234").await?;
//!     let (tx, mut rx) = mpsc::channel(100);
//!
//!     for _ in 0..10 {
//!         // 每个任务都需要自己的 `tx` 句柄，这里通过克隆原始句柄实现。
//!         let tx = tx.clone();
//!
//!         tokio::spawn(async move {
//!             tx.send(&b"data to write"[..]).await.unwrap();
//!         });
//!     }
//!
//!     // 所有 `tx` 克隆都被释放后，channel 的 `rx` 端才会返回 `None`。
//!     // 为确保能够返回 `None`，需要释放当前任务拥有的句柄。
//!     // 如果不释放这个 `tx` 句柄，就始终还会剩下一个未释放的发送端。
//!     drop(tx);
//!
//!     while let Some(res) = rx.recv().await {
//!         socket.write_all(res).await?;
//!     }
//!
//!     Ok(())
//! }
//! # }
//! ```
//!
//! [`mpsc`] 和 [`oneshot`] channel 可以组合出面向共享资源的请求/响应同步模式。
//! 派生任务负责同步某个资源，并等待从 [`mpsc`] channel 收到命令。
//! 每条命令都携带一个 [`oneshot`] `Sender`，用于把命令执行结果发回调用方。
//!
//! **示例：** 使用一个任务同步 `u64` 计数器。
//! 每个任务发送一条“读取并递增”命令，递增**之前**的计数器值会通过提供的 `oneshot` channel 返回。
//!
//! ```
//! use tokio::sync::{oneshot, mpsc};
//! use Command::Increment;
//!
//! enum Command {
//!     Increment,
//!     // 可在这里添加其他命令。
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let (cmd_tx, mut cmd_rx) = mpsc::channel::<(Command, oneshot::Sender<u64>)>(100);
//!
//! // 派生一个任务来管理计数器。
//! tokio::spawn(async move {
//!     let mut counter: u64 = 0;
//!
//!     while let Some((cmd, response)) = cmd_rx.recv().await {
//!         match cmd {
//!             Increment => {
//!                 let prev = counter;
//!                 counter += 1;
//!                 response.send(prev).unwrap();
//!             }
//!         }
//!     }
//! });
//!
//! let mut join_handles = vec![];
//!
//! // 派生多个任务发送递增命令。
//! for _ in 0..10 {
//!     let cmd_tx = cmd_tx.clone();
//!
//!     join_handles.push(tokio::spawn(async move {
//!         let (resp_tx, resp_rx) = oneshot::channel();
//!
//!         cmd_tx.send((Increment, resp_tx)).await.ok().unwrap();
//!         let res = resp_rx.await.unwrap();
//!
//!         println!("previous value = {}", res);
//!     }));
//! }
//!
//! // 等待所有任务完成。
//! for join_handle in join_handles.drain(..) {
//!     join_handle.await.unwrap();
//! }
//! # }
//! ```
//!
//! ## `broadcast` channel
//!
//! [`broadcast` channel] 支持从**多个**生产者向**多个**消费者发送**多个**值。
//! 每个消费者都会收到**每一个**值。
//! 这种 channel 可用于实现发布/订阅或聊天系统中常见的 fan-out 模式。
//!
//! 相比 `oneshot` 和 `mpsc`，这种 channel 使用频率较低，但仍有明确适用场景。
//!
//! 如果需要从单个生产者向多个消费者广播值，也应使用这种 channel；
//! Tokio 没有单独的 spmc broadcast channel。
//!
//! 基本用法
//!
//! ```
//! use tokio::sync::broadcast;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let (tx, mut rx1) = broadcast::channel(16);
//! let mut rx2 = tx.subscribe();
//!
//! tokio::spawn(async move {
//!     assert_eq!(rx1.recv().await.unwrap(), 10);
//!     assert_eq!(rx1.recv().await.unwrap(), 20);
//! });
//!
//! tokio::spawn(async move {
//!     assert_eq!(rx2.recv().await.unwrap(), 10);
//!     assert_eq!(rx2.recv().await.unwrap(), 20);
//! });
//!
//! tx.send(10).unwrap();
//! tx.send(20).unwrap();
//! # }
//! ```
//!
//! [`broadcast` channel]: crate::sync::broadcast
//!
//! ## `watch` channel
//!
//! [`watch` channel] 支持从**多个**生产者向**多个**消费者发送**多个**值。
//! 不过，channel 中只保存**最新**的值。
//! 发送新值时消费者会收到通知，但不保证消费者能观察到**所有**历史值。
//!
//! [`watch` channel] 类似容量为 1 的 [`broadcast` channel]。
//!
//! [`watch` channel] 常用于广播配置变更，或通知程序状态变化，例如进入关闭流程。
//!
//! **示例：** 使用 [`watch` channel] 通知任务配置发生变化。
//! 在此示例中，程序会定期检查配置文件；当文件变化时，配置变更会被通知给消费者。
//!
//! ```
//! use tokio::sync::watch;
//! use tokio::time::{self, Duration, Instant};
//!
//! use std::io;
//!
//! #[derive(Debug, Clone, Eq, PartialEq)]
//! struct Config {
//!     timeout: Duration,
//! }
//!
//! impl Config {
//!     async fn load_from_file() -> io::Result<Config> {
//!         // 这里放置文件加载和反序列化逻辑。
//! # Ok(Config { timeout: Duration::from_secs(1) })
//!     }
//! }
//!
//! async fn my_async_operation() {
//!     // 这里执行实际异步操作。
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! // 加载初始配置值。
//! let mut config = Config::load_from_file().await.unwrap();
//!
//! // 创建 watch channel，并用加载到的配置初始化。
//! let (tx, rx) = watch::channel(config.clone());
//!
//! // 派生一个任务监控配置文件。
//! tokio::spawn(async move {
//!     loop {
//!         // 两次检查之间等待 10 秒。
//!         time::sleep(Duration::from_secs(10)).await;
//!
//!         // 加载配置文件。
//!         let new_config = Config::load_from_file().await.unwrap();
//!
//!         // 如果配置发生变化，就通过 watch channel 发送新的配置值。
//!         if new_config != config {
//!             tx.send(new_config.clone()).unwrap();
//!             config = new_config;
//!         }
//!     }
//! });
//!
//! let mut handles = vec![];
//!
//! // 派生多个任务运行异步操作，每次最多运行 `timeout` 时长。
//! // 如果超时，就重新启动该操作。
//! //
//! // 每个任务同时监听 `Config` 变化。超时时长变化时，直接更新超时设置，
//! // 不重启正在进行中的操作。
//! for _ in 0..5 {
//!     // 克隆一个配置 watch 句柄供当前任务使用。
//!     let mut rx = rx.clone();
//!
//!     let handle = tokio::spawn(async move {
//!         // 启动初始操作，并把 future 固定在栈上。
//!         // 多次调用 `select!` 期间需要继续恢复该操作，因此必须固定在栈上。
//!         let op = my_async_operation();
//!         tokio::pin!(op);
//!
//!         // 获取初始配置值。
//!         let mut conf = rx.borrow().clone();
//!
//!         let mut op_start = Instant::now();
//!         let sleep = time::sleep_until(op_start + conf.timeout);
//!         tokio::pin!(sleep);
//!
//!         loop {
//!             tokio::select! {
//!                 _ = &mut sleep => {
//!                     // 操作已超时，重新启动。
//!                     op.set(my_async_operation());
//!
//!                     // 记录新的启动时间。
//!                     op_start = Instant::now();
//!
//!                     // 重置超时。
//!                     sleep.set(time::sleep_until(op_start + conf.timeout));
//!                 }
//!                 _ = rx.changed() => {
//!                     conf = rx.borrow_and_update().clone();
//!
//!                     // 配置已经更新，使用新的 `timeout` 值更新 `sleep`。
//!                     sleep.as_mut().reset(op_start + conf.timeout);
//!                 }
//!                 _ = &mut op => {
//!                     // 操作已经完成。
//!                     return
//!                 }
//!             }
//!         }
//!     });
//!
//!     handles.push(handle);
//! }
//!
//! for handle in handles.drain(..) {
//!     handle.await.unwrap();
//! }
//! # }
//! ```
//!
//! [`watch` channel]: mod@crate::sync::watch
//! [`broadcast` channel]: mod@crate::sync::broadcast
//!
//! # 状态同步
//!
//! 其余同步原语主要关注状态同步。
//! 它们是标准库同步原语的异步等价物，行为与对应的 `std` 类型类似，
//! 但等待时会异步让出，而不是阻塞当前线程。
//!
//! * [`Barrier`] 确保多个任务都到达程序中的同一个同步点后，才一起继续执行。
//!
//! * [`Mutex`] 互斥机制，确保任意时刻最多只有一个任务能够访问某份数据。
//!
//! * [`Notify`] 基础任务通知机制。`Notify` 支持在不发送数据的情况下通知接收任务；
//!   接收任务被唤醒后继续处理。
//!
//! * [`RwLock`] 提供读写互斥机制，允许多个读者同时访问，但任意时刻只允许一个写者访问。
//!   在某些场景下，它比互斥锁更高效。
//!
//! * [`Semaphore`] 限制并发量。信号量持有一定数量的许可，任务需要先请求许可才能进入临界区。
//!   信号量适合实现各种限流或容量边界。
//!
//! # 运行时兼容性
//!
//! 本模块提供的所有同步原语都不绑定特定运行时。
//! 它们可以在不同 Tokio 运行时实例之间自由移动，甚至可以在非 Tokio 运行时中使用。
//!
//! 在 Tokio 运行时中使用时，这些同步原语会参与[协作式调度](crate::task::coop#cooperative-scheduling)，
//! 以避免饥饿。该特性不适用于非 Tokio 运行时中的使用场景。
//!
//! 例外情况是以 `_timeout` 结尾的方法：它们需要访问 Tokio timer，因此并非运行时无关。
//! 具体用法请查看各个 `*_timeout` 方法的文档。

cfg_sync! {
    /// 具名 future 类型。
    pub mod futures {
        pub use super::notify::{Notified, OwnedNotified};
    }

    mod barrier;
    pub use barrier::{Barrier, BarrierWaitResult};

    pub mod broadcast;

    pub mod mpsc;

    mod mutex;
    pub use mutex::{Mutex, MutexGuard, TryLockError, OwnedMutexGuard, MappedMutexGuard, OwnedMappedMutexGuard};

    pub(crate) mod notify;
    pub use notify::Notify;

    pub mod oneshot;

    pub(crate) mod batch_semaphore;
    pub use batch_semaphore::{AcquireError, TryAcquireError};

    mod semaphore;
    pub use semaphore::{Semaphore, SemaphorePermit, OwnedSemaphorePermit};

    mod rwlock;
    pub use rwlock::RwLock;
    pub use rwlock::owned_read_guard::OwnedRwLockReadGuard;
    pub use rwlock::owned_write_guard::OwnedRwLockWriteGuard;
    pub use rwlock::owned_write_guard_mapped::OwnedRwLockMappedWriteGuard;
    pub use rwlock::read_guard::RwLockReadGuard;
    pub use rwlock::write_guard::RwLockWriteGuard;
    pub use rwlock::write_guard_mapped::RwLockMappedWriteGuard;

    mod task;
    pub(crate) use task::AtomicWaker;

    mod once_cell;
    pub use self::once_cell::{OnceCell, SetError};

    mod set_once;
    pub use self::set_once::{SetOnce, SetOnceError};

    pub mod watch;
}

cfg_not_sync! {
    cfg_fs! {
        pub(crate) mod batch_semaphore;
        mod mutex;
        pub(crate) use mutex::Mutex;
    }

    #[cfg(any(feature = "rt", feature = "signal", all(unix, feature = "process")))]
    pub(crate) mod notify;

    #[cfg(any(feature = "rt", all(windows, feature = "process")))]
    pub(crate) mod oneshot;

    cfg_atomic_waker_impl! {
        mod task;
        pub(crate) use task::AtomicWaker;
    }

    #[cfg(any(feature = "signal", all(unix, feature = "process")))]
    pub(crate) mod watch;
}

/// 单元测试。
#[cfg(test)]
mod tests;
