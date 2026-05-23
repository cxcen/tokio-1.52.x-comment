// 当未启用 "net" feature 时，允许死代码存在（避免编译警告）
#![cfg_attr(not(feature = "net"), allow(dead_code))]

use crate::io::interest::Interest;
use crate::runtime::io::{Direction, Handle, ReadyEvent, ScheduledIo};
use crate::runtime::scheduler;

use mio::event::Source;
use std::io;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

cfg_io_driver! {
    /// 将 I/O 资源与驱动它的反应器（Reactor）实例关联起来。
    ///
    /// # 概述
    ///
    /// `Registration` 是 Tokio I/O 系统的最底层抽象，负责将操作系统级别的
    /// I/O 资源（如 TCP socket、UDP socket、文件描述符等）注册到 Tokio 的
    /// I/O 驱动器（基于 epoll/kqueue/IOCP），使其能够在就绪时通知异步任务。
    ///
    /// # 与 ScheduledIo 的关系
    ///
    /// `Registration` 持有一个 `Arc<ScheduledIo>` 引用（`shared` 字段）。
    /// `ScheduledIo` 是存储在 I/O 驱动器内部的共享状态，包含：
    /// - 当前就绪状态位（readiness bits）
    /// - 等待读就绪的 Waker 列表
    /// - 等待写就绪的 Waker 列表
    ///
    /// 当 epoll/kqueue 报告某个 fd 就绪时，驱动器通过 `ScheduledIo` 唤醒
    /// 所有等待该事件的异步任务。`Registration` 则是用户侧访问 `ScheduledIo`
    /// 的句柄——它提供 poll_read_ready / poll_write_ready 等方法供上层使用。
    ///
    /// ```text
    ///   TcpStream
    ///       └── Registration
    ///               ├── handle: scheduler::Handle  (指向运行时调度器)
    ///               └── shared: Arc<ScheduledIo>   (与 I/O 驱动器共享的状态)
    ///                               ↑
    ///                       I/O 驱动器内部也持有同一个 Arc<ScheduledIo>
    ///                       当 epoll 事件到来时，驱动器通过它唤醒等待的任务
    /// ```
    ///
    /// # 就绪流（Readiness Streams）
    ///
    /// 一个 `Registration` 实例代表两条独立的就绪流：
    /// - **读就绪流**：通过 [`poll_read_ready`] 消费，包含所有平台特定事件
    /// - **写就绪流**：通过 [`poll_write_ready`] 消费，仅包含可写事件
    ///
    /// 这两条流相互独立，可以由不同的任务分别消费。
    ///
    /// # 并发安全注意事项
    ///
    /// 虽然 `Registration` 实现了 `Sync`，但调用者必须保证：
    /// - 最多只有**一个任务**调用 `poll_read_ready`
    /// - 最多只有**一个任务**调用 `poll_write_ready`
    ///
    /// 违反此约束不会导致内存不安全，但会造成通知丢失和任务永久挂起。
    ///
    /// [`new_with_interest_and_handle`]: method@Self::new_with_interest_and_handle
    /// [`poll_read_ready`]: method@Self::poll_read_ready`
    /// [`poll_write_ready`]: method@Self::poll_write_ready`
    #[derive(Debug)]
    pub(crate) struct Registration {
        /// 关联的运行时调度器句柄。
        ///
        /// 通过此句柄可以访问 I/O 驱动器（`handle.driver().io()`），
        /// 进而执行注册、注销等操作。
        ///
        /// TODO: 这个字段可能可以移入 `ScheduledIo` 中。
        handle: scheduler::Handle,

        /// 指向 I/O 驱动器中存储的共享状态。
        ///
        /// `ScheduledIo` 同时被 `Registration`（用户侧）和 I/O 驱动器（内核侧）
        /// 持有。驱动器在收到 epoll/kqueue 事件后，通过此对象更新就绪状态并
        /// 唤醒等待的 Waker。
        ///
        /// 使用 `Arc` 是因为驱动器和用户代码需要共享所有权，且生命周期独立。
        shared: Arc<ScheduledIo>,
    }
}

// 手动实现 Send 和 Sync。
// 虽然 Arc<ScheduledIo> 本身是 Send + Sync，但 scheduler::Handle 可能不是，
// 因此需要手动声明这些 trait 实现，由调用者保证线程安全。
unsafe impl Send for Registration {}
unsafe impl Sync for Registration {}

// ===== impl Registration =====

impl Registration {
    /// 将 I/O 资源注册到指定句柄对应的反应器，并指定感兴趣的事件类型。
    ///
    /// # 参数
    ///
    /// - `io`：实现了 `mio::event::Source` 的 I/O 资源（如 `mio::net::TcpStream`）
    /// - `interest`：感兴趣的事件类型（读、写，或两者）
    /// - `handle`：运行时调度器句柄，用于定位目标 I/O 驱动器
    ///
    /// # 内部流程
    ///
    /// 1. 通过 `handle.driver().io()` 获取 I/O 驱动器的 `Handle`
    /// 2. 调用 `add_source` 将 `io` 注册到底层 mio 的 `Poll`（即 epoll/kqueue）
    /// 3. `add_source` 返回一个 `Arc<ScheduledIo>`，代表该资源在驱动器中的状态槽
    /// 4. 将 `handle` 和 `shared` 打包成 `Registration` 返回
    ///
    /// # 注意
    ///
    /// 此函数不会自动添加 `hup`（挂起）或 `error` 事件。如果需要监听这些状态，
    /// 调用者需要在 `interest` 中显式包含它们。
    ///
    /// # 返回值
    ///
    /// - `Ok(Registration)`：注册成功
    /// - `Err(io::Error)`：注册过程中发生错误（如 fd 无效、epoll 满等）
    #[track_caller]
    pub(crate) fn new_with_interest_and_handle(
        io: &mut impl Source,
        interest: Interest,
        handle: scheduler::Handle,
    ) -> io::Result<Registration> {
        // 将 I/O 资源注册到 mio 的事件循环，并在驱动器内部分配一个 ScheduledIo 槽位。
        // add_source 内部会调用 mio::Poll::registry().register()，
        // 将 fd 加入 epoll/kqueue 的监听列表。
        let shared = handle.driver().io().add_source(io, interest)?;

        Ok(Registration { handle, shared })
    }

    /// 将 I/O 资源从其关联的反应器中注销。
    ///
    /// # 重要
    ///
    /// 此函数**必须**在关联的 I/O 资源被 drop 之前调用，否则驱动器可能
    /// 继续监听一个已关闭的文件描述符，导致未定义行为。
    ///
    /// # 注意
    ///
    /// 注销后不保证该 I/O 资源可以注册到另一个反应器。某些 I/O 资源类型
    /// 在其生命周期内只能与单个反应器实例关联。
    ///
    /// # 返回值
    ///
    /// - `Ok(())`：注销成功。此后 `Reactor::turn` 不再为此注册发送通知。
    /// - `Err(io::Error)`：注销过程中发生错误。
    pub(crate) fn deregister(&mut self, io: &mut impl Source) -> io::Result<()> {
        self.handle().deregister_source(&self.shared, io)
    }

    /// 清除指定事件对应的就绪状态。
    ///
    /// 当 I/O 操作返回 `WouldBlock` 时，说明资源实际上尚未就绪（可能是虚假唤醒），
    /// 此时需要调用此方法清除就绪标志，以便下次 epoll 事件到来时重新设置。
    ///
    /// `event` 参数是之前从 `poll_read_ready` / `poll_write_ready` 获得的
    /// `ReadyEvent`，其中包含了需要清除的就绪位信息。
    pub(crate) fn clear_readiness(&self, event: ReadyEvent) {
        self.shared.clear_readiness(event);
    }

    /// 异步轮询读就绪状态（poll 路径）。
    ///
    /// # Waker 注册机制
    ///
    /// 此方法使用 poll 模型，内部调用 `poll_ready(cx, Direction::Read)`：
    ///
    /// 1. 首先检查 `ScheduledIo` 中当前的就绪状态位
    /// 2. 如果已经就绪（readable），立即返回 `Poll::Ready(Ok(ev))`
    /// 3. 如果尚未就绪，将 `cx.waker()` 存入 `ScheduledIo` 的读 Waker 槽位，
    ///    然后返回 `Poll::Pending`
    /// 4. 当 epoll/kqueue 报告该 fd 可读时，I/O 驱动器从 `ScheduledIo` 取出
    ///    Waker 并调用 `wake()`，从而重新调度等待的任务
    ///
    /// # 互斥要求
    ///
    /// 使用 poll 路径要求调用者保证互斥性——同一时刻只能有一个任务调用此方法。
    /// 如果多个任务同时调用，只有最后一个注册的 Waker 会被通知。
    pub(crate) fn poll_read_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<ReadyEvent>> {
        self.poll_ready(cx, Direction::Read)
    }

    /// 异步轮询写就绪状态（poll 路径）。
    ///
    /// 与 `poll_read_ready` 类似，但监听写就绪事件（`Direction::Write`）。
    ///
    /// # 互斥要求
    ///
    /// 使用 poll 路径要求调用者保证互斥性——同一时刻只能有一个任务调用此方法。
    /// 如果多个任务同时调用，只有最后一个注册的 Waker 会被通知。
    pub(crate) fn poll_write_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<ReadyEvent>> {
        self.poll_ready(cx, Direction::Write)
    }

    /// 轮询读就绪并执行 I/O 操作（poll 路径，非 WASI p1 平台）。
    ///
    /// 等待读就绪后执行闭包 `f`，若 `f` 返回 `WouldBlock` 则清除就绪状态并重试。
    ///
    /// # 互斥要求
    ///
    /// 使用 poll 路径要求调用者保证互斥性——同一时刻只能有一个任务调用此方法。
    // Uses the poll path, requiring the caller to ensure mutual exclusion for
    // correctness. Only the last task to call this function is notified.
    #[cfg(not(all(target_os = "wasi", target_env = "p1")))]
    pub(crate) fn poll_read_io<R>(
        &self,
        cx: &mut Context<'_>,
        f: impl FnMut() -> io::Result<R>,
    ) -> Poll<io::Result<R>> {
        self.poll_io(cx, Direction::Read, f)
    }

    /// 轮询写就绪并执行 I/O 操作（poll 路径）。
    ///
    /// 等待写就绪后执行闭包 `f`，若 `f` 返回 `WouldBlock` 则清除就绪状态并重试。
    ///
    /// # 互斥要求
    ///
    /// 使用 poll 路径要求调用者保证互斥性——同一时刻只能有一个任务调用此方法。
    // Uses the poll path, requiring the caller to ensure mutual exclusion for
    // correctness. Only the last task to call this function is notified.
    pub(crate) fn poll_write_io<R>(
        &self,
        cx: &mut Context<'_>,
        f: impl FnMut() -> io::Result<R>,
    ) -> Poll<io::Result<R>> {
        self.poll_io(cx, Direction::Write, f)
    }

    /// 轮询指定方向（读/写）的就绪状态，核心内部实现。
    ///
    /// # 执行流程
    ///
    /// 1. **追踪叶节点**：`trace_leaf` 用于异步追踪，标记当前 Future 为叶节点
    /// 2. **协作调度预算检查**：`poll_proceed` 检查当前任务是否还有执行预算。
    ///    Tokio 使用协作调度（cooperative scheduling）防止单个任务长期占用线程。
    ///    若预算耗尽，返回 `Pending` 并让出执行权，等待下一轮调度。
    /// 3. **查询就绪状态**：`shared.poll_readiness(cx, direction)` 检查 `ScheduledIo`
    ///    中对应方向的就绪位。若未就绪，将 `cx.waker()` 注册到 `ScheduledIo` 的
    ///    Waker 槽，返回 `Pending`；若已就绪，返回 `ReadyEvent`。
    /// 4. **检查关闭状态**：若运行时正在关闭（`is_shutdown`），返回错误。
    /// 5. **标记进度**：`coop.made_progress()` 通知协作调度器本次轮询有实际进展，
    ///    消耗一个预算单位。
    ///
    /// # Waker 注册的时序保证
    ///
    /// `poll_readiness` 内部使用原子操作保证：在检查就绪状态和注册 Waker 之间
    /// 不会丢失事件。即使在检查后、注册前 epoll 事件到来，Waker 也会被正确唤醒。
    fn poll_ready(
        &self,
        cx: &mut Context<'_>,
        direction: Direction,
    ) -> Poll<io::Result<ReadyEvent>> {
        // 异步追踪：标记此处为 Future 树的叶节点，用于调试和性能分析
        ready!(crate::trace::trace_leaf(cx));
        // 协作调度预算检查：防止单个任务无限循环占用线程
        // 若预算耗尽，此处返回 Pending，任务会在下一轮调度时继续
        let coop = ready!(crate::task::coop::poll_proceed(cx));
        // 核心：查询 ScheduledIo 的就绪状态，并在未就绪时注册 Waker
        // - 若就绪：返回 Poll::Ready(ReadyEvent)，包含就绪的事件位
        // - 若未就绪：将 cx.waker() 存入 ScheduledIo，返回 Poll::Pending
        //   当 epoll/kqueue 事件到来时，驱动器会调用 waker.wake() 重新调度此任务
        let ev = ready!(self.shared.poll_readiness(cx, direction));

        // 检查运行时是否已关闭（如 Runtime::shutdown 被调用）
        if ev.is_shutdown {
            return Poll::Ready(Err(gone()));
        }

        // 通知协作调度器：本次轮询取得了实际进展，消耗一个预算单位
        coop.made_progress();
        Poll::Ready(Ok(ev))
    }

    /// 等待就绪后执行 I/O 操作，处理虚假唤醒（spurious wakeup）的核心循环。
    ///
    /// # 执行流程
    ///
    /// ```text
    /// loop:
    ///   1. poll_ready() → 等待就绪，获取 ReadyEvent
    ///   2. 执行 f()
    ///      - Ok(ret)       → 返回成功结果
    ///      - WouldBlock    → 清除就绪状态（虚假唤醒），继续循环等待
    ///      - 其他错误      → 返回错误
    /// ```
    ///
    /// # 虚假唤醒处理
    ///
    /// epoll 在边缘触发（edge-triggered）模式下可能产生虚假唤醒：
    /// 驱动器报告资源就绪，但实际执行 I/O 时返回 `WouldBlock`。
    /// 此时调用 `clear_readiness(ev)` 清除就绪标志，然后重新进入等待，
    /// 直到下一个真实的 epoll 事件到来。
    fn poll_io<R>(
        &self,
        cx: &mut Context<'_>,
        direction: Direction,
        mut f: impl FnMut() -> io::Result<R>,
    ) -> Poll<io::Result<R>> {
        loop {
            // 等待指定方向就绪，获取就绪事件（包含就绪位信息）
            let ev = ready!(self.poll_ready(cx, direction))?;

            match f() {
                Ok(ret) => {
                    // I/O 操作成功，直接返回结果
                    return Poll::Ready(Ok(ret));
                }
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                    // 虚假唤醒：资源实际未就绪，清除就绪标志后继续等待
                    // clear_readiness 会重置 ScheduledIo 中对应的就绪位，
                    // 确保下次必须等到新的 epoll 事件才会再次唤醒
                    self.clear_readiness(ev);
                }
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
    }

    /// 尝试立即执行 I/O 操作，不阻塞（非 async 版本）。
    ///
    /// 与 `poll_io` 不同，此方法不注册 Waker，不会挂起任务。
    /// 适用于已知资源可能就绪时的快速尝试路径。
    ///
    /// # 执行流程
    ///
    /// 1. 通过 `ready_event` 检查当前就绪状态（不注册 Waker）
    /// 2. 若就绪位为空（未就绪），直接返回 `WouldBlock` 错误
    /// 3. 若就绪，执行 `f()`：
    ///    - 若返回 `WouldBlock`（虚假唤醒），清除就绪状态并返回 `WouldBlock`
    ///    - 其他结果直接返回
    ///
    /// # 使用场景
    ///
    /// 通常在 `AsyncRead`/`AsyncWrite` 的 `poll_*` 实现中，先尝试 `try_io`，
    /// 若返回 `WouldBlock` 再调用 `poll_read_ready` 注册 Waker 等待。
    pub(crate) fn try_io<R>(
        &self,
        interest: Interest,
        f: impl FnOnce() -> io::Result<R>,
    ) -> io::Result<R> {
        // 获取当前就绪事件快照（不注册 Waker，纯读取）
        let ev = self.shared.ready_event(interest);

        // 若就绪位为空，说明资源当前未就绪，直接返回 WouldBlock
        // 避免无谓地调用系统调用
        if ev.ready.is_empty() {
            return Err(io::ErrorKind::WouldBlock.into());
        }

        match f() {
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                // 虚假唤醒：清除就绪状态，让调用者知道需要重新等待
                self.clear_readiness(ev);
                Err(io::ErrorKind::WouldBlock.into())
            }
            // 成功或其他错误，直接透传
            res => res,
        }
    }

    /// 异步等待指定兴趣的就绪事件（async/await 路径）。
    ///
    /// 与 `poll_read_ready` 不同，此方法是真正的 async fn，
    /// 使用 `ScheduledIo::readiness` 的 Future 实现，支持多个 Waker 同时等待。
    ///
    /// # 关闭检测
    ///
    /// 若运行时正在关闭，返回 `Err`（通过 `gone()` 构造错误）。
    pub(crate) async fn readiness(&self, interest: Interest) -> io::Result<ReadyEvent> {
        // 等待 ScheduledIo 上对应兴趣的就绪事件
        // 这是一个真正的 Future，支持多个任务同时等待不同的兴趣
        let ev = self.shared.readiness(interest).await;

        if ev.is_shutdown {
            return Err(gone());
        }

        Ok(ev)
    }

    /// 异步等待就绪后执行 I/O 操作（async/await 路径）。
    ///
    /// 这是 `poll_io` 的 async 版本，使用 `readiness` Future 而非 poll 路径。
    ///
    /// # 执行流程
    ///
    /// ```text
    /// loop:
    ///   1. readiness(interest).await → 等待就绪
    ///   2. poll_proceed().await      → 检查协作调度预算
    ///   3. 执行 f()
    ///      - WouldBlock → 清除就绪状态，继续循环
    ///      - 其他结果  → 标记进度，返回
    /// ```
    ///
    /// # 与 poll_io 的区别
    ///
    /// - `poll_io` 使用 poll 路径，适合在 `Future::poll` 中调用
    /// - `async_io` 使用 async/await，代码更简洁，适合直接在 async fn 中调用
    /// - `async_io` 通过 `readiness` 支持多个并发等待者（不要求互斥）
    pub(crate) async fn async_io<R>(
        &self,
        interest: Interest,
        mut f: impl FnMut() -> io::Result<R>,
    ) -> io::Result<R> {
        loop {
            // 等待指定兴趣的就绪事件
            let event = self.readiness(interest).await?;

            // 检查协作调度预算（async 版本）
            let coop = std::future::poll_fn(crate::task::coop::poll_proceed).await;

            match f() {
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                    // 虚假唤醒：清除就绪状态，重新等待下一个真实事件
                    self.clear_readiness(event);
                }
                x => {
                    // 操作成功或遇到非 WouldBlock 错误，标记进度并返回
                    coop.made_progress();
                    return x;
                }
            }
        }
    }

    /// 获取 I/O 驱动器的 Handle 引用。
    ///
    /// 通过调度器句柄 → 驱动器 → I/O 驱动器的链式访问，
    /// 返回可用于注册/注销操作的 `Handle`。
    fn handle(&self) -> &Handle {
        self.handle.driver().io()
    }
}

impl Drop for Registration {
    /// 在 `Registration` 被 drop 时清理 `ScheduledIo` 中存储的所有 Waker。
    ///
    /// # 循环引用问题
    ///
    /// `ScheduledIo` 中存储的 Waker 可能持有对 `Arc<driver::Inner>` 的引用，
    /// 而 `driver::Inner` 又持有 `Arc<ScheduledIo>`，从而形成引用循环：
    ///
    /// ```text
    /// Arc<driver::Inner> → Arc<ScheduledIo> → Waker → Arc<driver::Inner>
    /// ```
    ///
    /// 为打破此循环，在 `Registration` drop 时主动清除所有 Waker。
    ///
    /// # 局限性
    ///
    /// 这是一个不完美的解决方案：如果用户将 `Registration` 存储在 Waker 中，
    /// 循环引用仍然存在。详见 tokio-rs/tokio#3481。
    fn drop(&mut self) {
        // It is possible for a cycle to be created between wakers stored in
        // `ScheduledIo` instances and `Arc<driver::Inner>`. To break this
        // cycle, wakers are cleared. This is an imperfect solution as it is
        // possible to store a `Registration` in a waker. In this case, the
        // cycle would remain.
        //
        // See tokio-rs/tokio#3481 for more details.
        self.shared.clear_wakers();
    }
}

/// 构造一个表示"运行时正在关闭"的 I/O 错误。
///
/// 当 I/O 驱动器检测到运行时关闭（`is_shutdown == true`）时，
/// `poll_ready` 和 `readiness` 会调用此函数返回错误，
/// 通知上层调用者运行时已不可用。
fn gone() -> io::Error {
    io::Error::new(
        io::ErrorKind::Other,
        crate::util::error::RUNTIME_SHUTTING_DOWN_ERROR,
    )
}
