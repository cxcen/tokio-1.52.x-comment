//! Tokio 运行时总览。
//!
//! 与普通同步 Rust 程序不同，异步程序不能只靠语言本身就运行起来；
//! 它还需要一个运行时来提供若干基础设施。至少包括：
//!
//! - **I/O 事件循环**
//!   - Tokio 内部通常称它为 driver
//!   - 负责驱动 I/O 资源，并把 I/O 事件分发给依赖这些资源的任务
//! - **调度器**
//!   - 负责执行使用这些 I/O 资源的 [tasks]
//! - **定时器**
//!   - 负责在指定时间之后调度任务继续运行
//!
//! Tokio 的 [`Runtime`] 把这些能力打包成一个统一类型，
//! 使它们能够一起被：
//!
//! - 创建
//! - 配置
//! - 启动
//! - 关闭
//!
//! 不过，很多时候用户并不需要手工配置 [`Runtime`]；
//! 直接使用 [`tokio::main`] 属性宏就够了，因为它会在背后自动创建运行时。
//!
//! # 如何选择运行时
//!
//! 下面这张决策图给出的是经验性选择规则，而不是严格穷尽的唯一答案。
//!
//! ```plaintext
//!    +------------------------------------------------------+
//!    | Do you want work-stealing or multi-thread scheduler? |
//!    +------------------------------------------------------+
//!                    | Yes              | No
//!                    |                  |
//!                    |                  |
//!                    v                  |
//!      +------------------------+       |
//!      | Multi-threaded Runtime |       |
//!      +------------------------+       |
//!                                       |
//!                                       V
//!                      +--------------------------------+
//!                      | Do you execute `!Send` Future? |
//!                      +--------------------------------+
//!                            | Yes                 | No
//!                            |                     |
//!                            V                     |
//!                    +---------------+             |
//!                    | Local Runtime |             |
//!                    +---------------+             |
//!                                                  |
//!                                                  v
//!                                      +------------------------+
//!                                      | Current-thread Runtime |
//!                                      +------------------------+
//! ```
//!
//! 上面的决策树并不穷尽所有情况；实际选择时，还可能受到其他因素影响。
//!
//! ## 与同步代码桥接
//!
//! 详见 <https://tokio.rs/tokio/topics/bridging>。
//!
//! ## NUMA 感知
//!
//! Tokio 运行时本身并不具备 NUMA（Non-Uniform Memory Access）感知能力。
//! 在 NUMA 系统上，为了获得更好的性能，你可能会考虑启动多个运行时，
//! 而不是只启动一个全局运行时。
//!
//! # 用法
//!
//! 当不需要精细调参时，最常见做法是直接使用 [`tokio::main`] 属性宏。
//!
//! ```no_run
//! # #[cfg(not(target_family = "wasm"))]
//! # {
//! use tokio::net::TcpListener;
//! use tokio::io::{AsyncReadExt, AsyncWriteExt};
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let listener = TcpListener::bind("127.0.0.1:8080").await?;
//!
//!     loop {
//!         let (mut socket, _) = listener.accept().await?;
//!
//!         tokio::spawn(async move {
//!             let mut buf = [0; 1024];
//!
//!             // In a loop, read data from the socket and write the data back.
//!             loop {
//!                 let n = match socket.read(&mut buf).await {
//!                     // socket closed
//!                     Ok(0) => return,
//!                     Ok(n) => n,
//!                     Err(e) => {
//!                         println!("failed to read from socket; err = {:?}", e);
//!                         return;
//!                     }
//!                 };
//!
//!                 // Write the data back
//!                 if let Err(e) = socket.write_all(&buf[0..n]).await {
//!                     println!("failed to write to socket; err = {:?}", e);
//!                     return;
//!                 }
//!             }
//!         });
//!     }
//! }
//! # }
//! ```
//!
//! 一旦代码运行在某个运行时上下文中，就可以通过 [`tokio::spawn`]
//! 继续派生额外任务。通过这个函数派生出来的 Future，
//! 会在该 [`Runtime`] 所使用的同一调度器/线程池上执行。
//!
//! 当然，你也可以直接显式持有并使用一个 [`Runtime`] 实例。
//!
//! ```no_run
//! # #[cfg(not(target_family = "wasm"))]
//! # {
//! use tokio::net::TcpListener;
//! use tokio::io::{AsyncReadExt, AsyncWriteExt};
//! use tokio::runtime::Runtime;
//!
//! fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // Create the runtime
//!     let rt  = Runtime::new()?;
//!
//!     // Spawn the root task
//!     rt.block_on(async {
//!         let listener = TcpListener::bind("127.0.0.1:8080").await?;
//!
//!         loop {
//!             let (mut socket, _) = listener.accept().await?;
//!
//!             tokio::spawn(async move {
//!                 let mut buf = [0; 1024];
//!
//!                 // In a loop, read data from the socket and write the data back.
//!                 loop {
//!                     let n = match socket.read(&mut buf).await {
//!                         // socket closed
//!                         Ok(0) => return,
//!                         Ok(n) => n,
//!                         Err(e) => {
//!                             println!("failed to read from socket; err = {:?}", e);
//!                             return;
//!                         }
//!                     };
//!
//!                     // Write the data back
//!                     if let Err(e) = socket.write_all(&buf[0..n]).await {
//!                         println!("failed to write to socket; err = {:?}", e);
//!                         return;
//!                     }
//!                 }
//!             });
//!         }
//!     })
//! }
//! # }
//! ```
//!
//! ## 运行时配置
//!
//! Tokio 提供了多种任务调度策略，适用于不同类型的应用。
//! 你可以通过 [runtime builder] 或 `#[tokio::main]` 属性来选择具体使用哪种调度器。
//!
//! #### 多线程调度器
//!
//! 多线程调度器会在线程池上执行 Future，并采用工作窃取（work-stealing）策略。
//! 默认情况下，它会为系统上每个可用 CPU 核心启动一个 worker 线程。
//! 对绝大多数应用来说，这通常都是最合适的默认配置。
//!
//! 多线程调度器需要启用 `rt-multi-thread` feature，并且它也是默认选中的 flavor：
//! ```
//! # #[cfg(not(target_family = "wasm"))]
//! # {
//! use tokio::runtime;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let threaded_rt = runtime::Runtime::new()?;
//! # Ok(()) }
//! # }
//! ```
//!
//! 除了一些确实要求只能单线程执行的特殊场景之外，
//! 大多数应用都应优先考虑多线程调度器。
//!
//! #### 当前线程调度器
//!
//! current-thread 调度器提供的是一个**单线程** Future 执行器。
//! 所有任务都在当前线程上创建并执行。它要求启用 `rt` feature。
//! ```
//! use tokio::runtime;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let rt = runtime::Builder::new_current_thread()
//!     .build()?;
//! # Ok(()) }
//! ```
//!
//! #### 资源驱动器
//!
//! 当你手工配置一个运行时时，默认并不会自动启用任何资源驱动器。
//! 在这种情况下，如果直接使用网络类型或时间类型，通常会失败。
//!
//! 想启用这些能力，就必须显式开启对应资源驱动器：
//!
//! - [`Builder::enable_io`]
//! - [`Builder::enable_time`]
//!
//! 作为快捷方式，[`Builder::enable_all`] 会同时启用这两类资源驱动器。
//!
//! ## 驱动运行时
//!
//! Tokio 运行时只有在“真正运行中”时，才能执行任务。
//! 对默认配置来说，这通常不是问题；但像 current-thread 这种配置，
//! 就必须显式调用 [`Runtime::block_on`] 才能真正开始驱动任务。
//!
//! 可以这样理解：
//!
//! - 多线程运行时总是处于运行状态
//!   - 因为它会自己启动 worker 线程池
//! - current-thread 运行时不会额外创建 worker 线程
//!   - 因此只有你调用 [`Runtime::block_on`]，把当前线程交给它，它才能执行任务
//! - [`LocalSet`](crate::task::LocalSet) 上的本地任务也一样
//!   - 只有在 `LocalSet` 被 `.await`，或通过其他驱动方法推进时，它上面的本地任务才会执行
//!
//! 需要特别注意：
//!
//! - [`Handle::block_on`] **不会**驱动整个运行时
//! - 使用 current-thread 运行时时，至少必须有一次 [`Runtime::block_on`]
//! - 仅靠 [`Handle::block_on`] 是不够的
//!
//! ## 运行时派生线程的生命周期
//!
//! 运行时是否会派生线程，取决于它的配置和实际用法。
//!
//! - 多线程调度器会为了执行异步任务而派生 worker 线程
//! - `spawn_blocking` 还会额外使用阻塞线程池中的线程
//!
//! 当 [`Runtime`] 仍然活着时，这些线程在长时间空闲后可能自行退出。
//! 而当 [`Runtime`] 被 drop 之后，大多数运行时线程通常都会终止；
//! 但若存在无法停止的后台工作，则不能 100% 保证所有线程都已经结束。
//! 更详细的关闭语义见 [`Runtime`] 类型自身的 shutdown 文档。
//!
//! [tasks]: crate::task
//! [`Runtime`]: Runtime
//! [`tokio::spawn`]: crate::spawn
//! [`tokio::main`]: ../attr.main.html
//! [runtime builder]: crate::runtime::Builder
//! [`Runtime::new`]: crate::runtime::Runtime::new
//! [`Builder::enable_io`]: crate::runtime::Builder::enable_io
//! [`Builder::enable_time`]: crate::runtime::Builder::enable_time
//! [`Builder::enable_all`]: crate::runtime::Builder::enable_all
//!
//! # 更细的运行时行为说明
//!
//! 这一节更细致地解释 Tokio 运行时是如何调度任务的。
//!
//! 从最基本的层面看，运行时内部会维护一组“等待被调度”的任务。
//! 它会不断从这组任务里取出一个，调用 [`poll`] 去推进它。
//! 当这组任务为空时，线程就会进入休眠，直到又有新任务被加入。
//!
//! 但如果只做到这一步，运行时并不一定是“行为良好”的。
//! 比如说，若系统里有一个任务始终 ready，运行时可能每次都只调度它，
//! 从而让其他任务长期得不到执行机会，也就是发生饥饿。
//!
//! 为了避免这种情况，Tokio 提供了如下公平性保证：
//!
//! > 只要任务总数不会无限增长，并且没有任务在[阻塞线程]，
//! > Tokio 就保证任务会被公平地调度。
//!
//! 更形式化一点的说法是：
//!
//! > 在满足以下两个前提时：
//! >
//! > * 存在某个 `MAX_TASKS`，使得运行时任意时刻的任务总数都不会超过它。
//! > * 存在某个 `MAX_SCHEDULE`，使得运行时中任意任务的一次 [`poll`] 都会在
//! >   `MAX_SCHEDULE` 时间单位内返回。
//! >
//! > 那么一定存在某个 `MAX_DELAY`，使得当一个任务被唤醒后，
//! > 它会在 `MAX_DELAY` 时间单位内被运行时再次调度。
//!
//! 这里需要注意：
//!
//! - `MAX_TASKS` 和 `MAX_SCHEDULE` 是由运行时使用者与任务行为共同决定的
//! - `MAX_DELAY` 则由运行时内部策略控制，并依赖前两者
//!
//! 除了上面的公平性保证之外，Tokio **并不保证**任务调度顺序。
//! 它也不保证“对所有任务完全平均公平”。
//!
//! 例如，若两个任务 `A` 和 `B` 都处于 ready 状态，
//! Tokio 可能连续调度 `A` 五次后才调度一次 `B`。
//! 即使 `A` 会调用 [`yield_now`]，这也仍然可能发生。
//! 唯一保证的是：在满足上述前提时，`B` 最终不会被永久饿死。
//!
//! 通常来说，任务只有在其 waker 被调用 [`wake`] 之后才会被重新调度。
//! 但这也不是绝对的：在某些情况下，Tokio 可能调度一个“并没有真正被唤醒”的任务。
//! 这种现象称为 **spurious wakeup**（伪唤醒）。
//!
//! ## I/O 与定时器
//!
//! 运行时除了调度任务外，还必须管理 I/O 资源与定时器。
//! 它通过周期性检查：
//!
//! - 是否有 I/O 资源就绪
//! - 是否有定时器到期
//!
//! 然后唤醒相应任务，使这些任务重新进入调度。
//!
//! 这些检查并不是只在“完全没任务时”才做，而是会穿插在任务调度之间定期执行。
//! 在与前述公平性保证相同的前提下，Tokio 也保证：
//!
//! - 带有 I/O 或 timer 事件的任务
//! - 会在某个有上界的时间内被唤醒
//!
//! ## 当前线程运行时（以当前版本实现为准）
//!
//! 这一节描述的是 **当前实现版本下** 的 [current thread runtime] 行为，
//! 后续 Tokio 版本中可能发生变化。
//!
//! current-thread 运行时维护两个 FIFO 就绪队列：
//!
//! - 全局队列
//! - 本地队列
//!
//! 它通常优先从本地队列取任务；只有在以下情况才会转去全局队列：
//!
//! - 本地队列为空
//! - 或者已经连续 31 次都从本地队列取任务
//!
//! 这个 `31` 可以通过 [`global_queue_interval`] 配置修改。
//!
//! 对 I/O / timer 的检查则会发生在：
//!
//! - 当前没有 ready 任务时
//! - 或者已经连续调度了 61 个任务时
//!
//! 这个 `61` 可以通过 [`event_interval`] 修改。
//!
//! 当一个任务是在运行时内部、由另一个正在执行的任务唤醒时，
//! 新唤醒任务会直接进入本地队列。
//! 若唤醒发生在运行时外部，则该任务进入全局队列。
//!
//! current-thread 运行时**不使用** [LIFO 槽优化][the lifo slot optimization]。
//!
//! ## 多线程运行时（以当前版本实现为准）
//!
//! 这一节描述的是当前 [multi thread runtime] 的实际行为，同样可能在未来版本变化。
//!
//! 多线程运行时会在启动时创建固定数量的 worker 线程。
//! 它维护：
//!
//! - 一个全局队列
//! - 每个 worker 各自一个本地队列
//!
//! 每个 worker 的本地队列最多容纳 256 个任务。
//! 若超过 256 个，则会把其中一半任务搬到全局队列腾出空间。
//!
//! 任务选择策略大致是：
//!
//! - 优先从本地队列取任务
//! - 仅在本地队列为空，或已经连续从本地队列取了
//!   [`global_queue_interval`] 次任务后，才检查全局队列
//!
//! 若 [`global_queue_interval`] 未显式配置，
//! Tokio 会基于启发式动态计算它，目标是让“每次检查全局队列”的时间间隔
//! 大致稳定在某个目标窗口附近，这一调优依赖 [`worker_mean_poll_time`] 指标。
//!
//! 如果本地队列和全局队列都为空，worker 会尝试从别的 worker 的本地队列窃取任务。
//! 窃取时会把对方本地队列里大约一半任务搬到自己这边。
//!
//! I/O / timer 的检查条件与 current-thread 类似：
//!
//! - 没有 ready 任务时
//! - 或连续调度了 61 个任务时
//!
//! 这个 `61` 同样可以通过 [`event_interval`] 调整。
//!
//! 多线程运行时还使用了 [LIFO 槽优化][the lifo slot optimization]：
//!
//! - 当一个任务唤醒另一个任务时，被唤醒任务优先放进当前 worker 的 `lifo_slot`
//! - 若 `lifo_slot` 里原本已有任务，则原任务被挪回本地队列
//! - 当前任务运行结束后，运行时会优先继续执行 `lifo_slot` 里的任务
//!
//! 这种优化能提升消息传递型工作负载的局部性和延迟表现。
//! 但它也有两个重要限制：
//!
//! - 使用 `lifo_slot` 时，[coop budget] 不会被重置
//! - 若某个 worker 连续三次都走 `lifo_slot`，则会暂时禁用它，直到该 worker
//!   运行了一个不来自 `lifo_slot` 的任务
//!
//! 这样做是为了避免两个任务互相唤醒形成 ping-pong，进而饿死其他任务。
//! 你也可以通过 [`disable_lifo_slot`] 显式关闭这一优化。
//!
//! 另外，`lifo_slot` 不属于本地队列的一部分，因此其他 worker 无法窃取它里的任务。
//!
//! 如果某个任务是在**非 worker 线程**上被唤醒的，
//! 那么它会被放入全局队列，而不是某个 worker 的本地队列。
//!
//! # 性能调优
//!
//! ## 预热文件描述符表
//!
//! 在 Linux 上，文件描述符表扩容可能会阻塞 worker 线程。
//! 相关示例可参考 [`prewarm-fd-table`]。
//!
//! [`poll`]: std::future::Future::poll
//! [`wake`]: std::task::Waker::wake
//! [`yield_now`]: crate::task::yield_now
//! [blocking the thread]: https://ryhl.io/blog/async-what-is-blocking/
//! [current thread runtime]: crate::runtime::Builder::new_current_thread
//! [multi thread runtime]: crate::runtime::Builder::new_multi_thread
//! [`global_queue_interval`]: crate::runtime::Builder::global_queue_interval
//! [`event_interval`]: crate::runtime::Builder::event_interval
//! [`disable_lifo_slot`]: crate::runtime::Builder::disable_lifo_slot
//! [the lifo slot optimization]: crate::runtime::Builder::disable_lifo_slot
//! [coop budget]: crate::task::coop#cooperative-scheduling
//! [`worker_mean_poll_time`]: crate::runtime::RuntimeMetrics::worker_mean_poll_time
//! [`prewarm-fd-table`]: https://github.com/tokio-rs/tokio/blob/master/examples/prewarm-fd-table.rs

// At the top due to macros
#[cfg(test)]
#[cfg(not(target_family = "wasm"))]
#[macro_use]
mod tests;

pub(crate) mod context;

pub(crate) mod park;

pub(crate) mod driver;

pub(crate) mod scheduler;

cfg_io_driver_impl! {
    pub(crate) mod io;
}

cfg_process_driver! {
    mod process;
}

#[cfg_attr(not(feature = "time"), allow(dead_code))]
#[derive(Debug, Copy, Clone, PartialEq)]
pub(crate) enum TimerFlavor {
    Traditional,
    #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
    Alternative,
}

cfg_time! {
    pub(crate) mod time;

    #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
    pub(crate) mod time_alt;

    use std::task::{Context, Poll};
    use std::pin::Pin;

    #[derive(Debug)]
    pub(crate) enum Timer {
        Traditional(time::TimerEntry),

        #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
        Alternative(time_alt::Timer),
    }

    impl Timer {
        #[track_caller]
        pub(crate) fn new(
            handle: crate::runtime::scheduler::Handle,
            deadline: crate::time::Instant,
        ) -> Self {
            match handle.timer_flavor() {
                crate::runtime::TimerFlavor::Traditional => {
                    Timer::Traditional(time::TimerEntry::new(handle, deadline))
                }
                #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
                crate::runtime::TimerFlavor::Alternative => {
                    Timer::Alternative(time_alt::Timer::new(handle, deadline))
                }
            }
        }

        pub(crate) fn deadline(&self) -> crate::time::Instant {
            match self {
                Timer::Traditional(entry) => entry.deadline(),
                #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
                Timer::Alternative(entry) => entry.deadline(),
            }
        }

        pub(crate) fn is_elapsed(&self) -> bool {
            match self {
                Timer::Traditional(entry) => entry.is_elapsed(),
                #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
                Timer::Alternative(entry) => entry.is_elapsed(),
            }
        }

        pub(crate) fn flavor(self: Pin<&Self>) -> TimerFlavor {
            match self.get_ref() {
                Timer::Traditional(_) => TimerFlavor::Traditional,
                #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
                Timer::Alternative(_) => TimerFlavor::Alternative,
            }
        }

        pub(crate) fn reset(
            self: Pin<&mut Self>,
            new_time: crate::time::Instant,
            reregister: bool
        ) {
            // Safety: we never move the inner entries.
            let this = unsafe { self.get_unchecked_mut() };
            match this {
                Timer::Traditional(entry) => {
                    // Safety: we never move the inner entries.
                    unsafe { Pin::new_unchecked(entry).reset(new_time, reregister); }
                }
                #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
                Timer::Alternative(_) => panic!("not implemented yet"),
            }
        }

        pub(crate) fn poll_elapsed(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Result<(), crate::time::error::Error>> {
            // Safety: we never move the inner entries.
            let this = unsafe { self.get_unchecked_mut() };
            match this {
                Timer::Traditional(entry) => {
                    // Safety: we never move the inner entries.
                    unsafe { Pin::new_unchecked(entry).poll_elapsed(cx) }
                }
                #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
                Timer::Alternative(entry) => {
                    // Safety: we never move the inner entries.
                    unsafe { Pin::new_unchecked(entry).poll_elapsed(cx).map(Ok) }
                }
            }
        }

        #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
        pub(crate) fn scheduler_handle(&self) -> &crate::runtime::scheduler::Handle {
            match self {
                Timer::Traditional(_) => unreachable!("we should not call this on Traditional Timer"),
                #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
                Timer::Alternative(entry) => entry.scheduler_handle(),
            }
        }

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        pub(crate) fn driver(self: Pin<&Self>) -> &crate::runtime::time::Handle {
            match self.get_ref() {
                Timer::Traditional(entry) => entry.driver(),
                #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
                Timer::Alternative(entry) => entry.driver(),
            }
        }

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        pub(crate) fn clock(self: Pin<&Self>) -> &crate::time::Clock {
            match self.get_ref() {
                Timer::Traditional(entry) => entry.clock(),
                #[cfg(all(tokio_unstable, feature = "rt-multi-thread"))]
                Timer::Alternative(entry) => entry.clock(),
            }
        }
    }
}

cfg_signal_internal_and_unix! {
    pub(crate) mod signal;
}

cfg_rt! {
    pub(crate) mod task;

    mod config;
    use config::Config;

    mod blocking;
    #[cfg_attr(target_os = "wasi", allow(unused_imports))]
    pub(crate) use blocking::spawn_blocking;

    cfg_trace! {
        pub(crate) use blocking::Mandatory;
    }

    cfg_fs! {
        pub(crate) use blocking::spawn_mandatory_blocking;
    }

    mod builder;
    pub use self::builder::Builder;
    cfg_unstable! {
        pub use self::builder::UnhandledPanic;
        pub use crate::util::rand::RngSeed;

        /// Returns the index of the current worker thread, if called from a
        /// runtime worker thread.
        ///
        /// The returned value is a 0-based index matching the worker indices
        /// used by [`RuntimeMetrics`] methods such as
        /// [`worker_total_busy_duration`](RuntimeMetrics::worker_total_busy_duration).
        ///
        /// Returns `None` when called from outside a runtime worker thread
        /// (for example, from a blocking thread or a non-Tokio thread). On the
        /// multi-thread runtime, the thread that calls [`Runtime::block_on`] is
        /// not a worker thread, so this also returns `None` there.
        ///
        /// For the current-thread runtime and [`LocalRuntime`], this always
        /// returns `Some(0)` (including inside `block_on`, since the calling
        /// thread *is* the worker thread).
        ///
        /// Note that the result may change across `.await` points, as the
        /// task may be moved to a different worker thread by the scheduler.
        ///
        /// # Examples
        ///
        /// ```
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// #[tokio::main(flavor = "multi_thread", worker_threads = 4)]
        /// async fn main() {
        ///     let index = tokio::spawn(async {
        ///         tokio::runtime::worker_index()
        ///     }).await.unwrap();
        ///     println!("Task ran on worker {:?}", index);
        /// }
        /// # }
        /// ```
        pub fn worker_index() -> Option<usize> {
            context::worker_index()
        }
    }

    cfg_taskdump! {
        pub mod dump;
        pub use dump::Dump;
    }

    mod task_hooks;
    pub(crate) use task_hooks::{TaskHooks, TaskCallback};
    cfg_unstable! {
        pub use task_hooks::TaskMeta;
    }
    #[cfg(not(tokio_unstable))]
    pub(crate) use task_hooks::TaskMeta;

    mod handle;
    pub use handle::{EnterGuard, Handle, TryCurrentError};

    mod runtime;
    pub use runtime::{Runtime, RuntimeFlavor, is_rt_shutdown_err};

    mod local_runtime;
    pub use local_runtime::{LocalRuntime, LocalOptions};

    mod id;
    pub use id::Id;


    /// Boundary value to prevent stack overflow caused by a large-sized
    /// Future being placed in the stack.
    pub(crate) const BOX_FUTURE_THRESHOLD: usize = if cfg!(debug_assertions)  {
        2048
    } else {
        16384
    };

    mod thread_id;
    pub(crate) use thread_id::ThreadId;

    pub(crate) mod metrics;
    pub use metrics::RuntimeMetrics;

    cfg_unstable_metrics! {
        pub use metrics::{HistogramScale, HistogramConfiguration, LogHistogram, LogHistogramBuilder, InvalidHistogramConfiguration} ;

        cfg_net! {
            pub(crate) use metrics::IoDriverMetrics;
        }
    }

    pub(crate) use metrics::{MetricsBatch, SchedulerMetrics, WorkerMetrics, HistogramBuilder};

    /// After thread starts / before thread stops
    type Callback = std::sync::Arc<dyn Fn() + Send + Sync>;
}
