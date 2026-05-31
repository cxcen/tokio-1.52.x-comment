# 05. current_thread 调度器

`current_thread` runtime 在调用 `Runtime::block_on` 的线程上执行所有任务。它没有工作窃取，没有 LIFO 槽；核心是一个 `VecDeque<Notified>` 本地队列、一个跨线程 `inject` 队列，以及一个可在线程间转移的 `Core`。

对应源码：`scheduler/current_thread/mod.rs`, `scheduler/inject/*`, `runtime/task/list.rs`

---

## 结构总览

```mermaid
graph TB
    subgraph ct["CurrentThread"]
        AtomicCore["core: AtomicCell&lt; Core&gt;"]
        NotifyObj["notify: Notify"]
    end

    subgraph handle["Arc&lt; Handle&gt;"]
        HandleShared["shared: Shared"]
        DriverHandle["driver: driver::Handle"]
        BlockingSpawner["blocking_spawner: Spawner"]
        TaskHooksH["task_hooks: TaskHooks"]
        SeedGen["seed_generator"]
        LocalTid["local_tid: Option&lt; ThreadId&gt;"]
    end

    subgraph shared["Shared"]
        InjectQ["inject: Inject&lt; Arc&lt; Handle&gt;&gt;"]
        OwnedT["owned: OwnedTasks"]
        Woken["woken: AtomicBool"]
        ConfigS["config: Config"]
    end

    subgraph core["Core"]
        Tasks["tasks: VecDeque&lt; Notified&gt;"]
        TickC["tick: u32"]
        DriverC["driver: Option&lt; Driver&gt;"]
        GQI["global_queue_interval: u32 (默认 31)"]
        Metrics["metrics: MetricsBatch"]
        Panic["unhandled_panic: bool"]
    end

    subgraph context["Context (thread-local, 存在于 CONTEXT.scheduler)"]
        CtxHandle["handle: Arc&lt; Handle&gt;"]
        CtxCore["core: RefCell&lt; Option&lt; Box&lt; Core&gt;&gt;&gt;"]
        CtxDefer["defer: Defer"]
    end

    ct --> AtomicCore
    handle --> HandleShared
    HandleShared --> InjectQ
    HandleShared --> OwnedT
    HandleShared --> Woken
```

---

## block_on 流程

`Runtime::block_on(future)` 是驱动 current_thread 调度器的唯一入口。

```mermaid
flowchart TB
    Entry["Runtime::block_on(future)"] --> EnterRT["enter_runtime(handle, allow_bip=false)\nCONTEXT.runtime = Entered"]
    EnterRT --> TryTake["CurrentThread::take_core()\nAtomicCell::take()"]
    TryTake --> HasCore{"成功取得 Core?"}

    HasCore -->|"是"| CoreGuard["创建 CoreGuard (RAII)"]
    CoreGuard --> SetScheduler["context::set_scheduler(&context)\nCONTEXT.scheduler = Some"]
    SetScheduler --> MainLoop["CoreGuard::block_on(future)"]
    MainLoop --> Return["future Ready → 返回结果"]

    HasCore -->|"否"| WaitCore["创建 notify.notified()\nblocking.block_on(poll_fn(...))\n等待 Core 释放或 outer future ready"]
    WaitCore --> Retry["Core 释放后重试 take_core"]

    Return --> DropGuard["CoreGuard::drop:\ncore → AtomicCell::set\nnotify.notify_one()"]
```

**Core 转移机制**：`CurrentThread.core` 是 `AtomicCell<Core>`，同一时刻只有一个线程持有。多个线程可以拥有同一个 `Handle`，但只有持有 Core 的线程能驱动调度循环。`CoreGuard::drop` 把 Core 放回并 notify 等待的线程。

**不允许 `block_in_place`**：`enter_runtime` 传入 `allow_block_in_place=false`，任何在 current_thread runtime 内调用 `block_in_place` 的尝试都会 panic。

---

## 主调度循环

`CoreGuard::block_on(future)` 内部的循环：

```mermaid
flowchart TB
    OuterLoop["'outer: loop"] --> CheckWoken{"handle.reset_woken()?\nswap(woken, false)"}
    CheckWoken -->|"true"| PollOuter["coop::budget(|| future.poll(cx))"]
    PollOuter -->|"Ready(v)"| ReturnV["return v"]
    PollOuter -->|"Pending"| InnerLoop
    CheckWoken -->|"false"| InnerLoop

    InnerLoop["for _ in 0..event_interval"] --> CheckPanic{"core.unhandled_panic?"}
    CheckPanic -->|"是"| ReturnNone["return (shutdown path)"]
    CheckPanic -->|"否"| TickInc["core.tick += 1"]
    TickInc --> NextTask["core.next_task(&handle)"]
    NextTask --> HasTask{"有任务?"}
    HasTask -->|"是"| RunTask["context.run_task(core, || task.run())"]
    RunTask --> InnerLoop
    HasTask -->|"否"| PendingCheck{"has_pending_work?"}
    PendingCheck -->|"是"| ParkYieldInner["park_yield(0ms timeout)"]
    ParkYieldInner --> ContinueOuter["continue 'outer"]
    PendingCheck -->|"否"| ParkFull["park(indefinite)"]
    ParkFull --> ContinueOuter
```

### 外部 future 的 waker

`block_on` 为外部 future 构造一个 waker，基于 `Arc<Handle>` 的 `Wake` 实现：

```rust
impl Wake for Handle {
    fn wake_by_ref(self) {
        // swap 返回旧值：只有从 false→true 的那个线程负责 unpark，合并重复唤醒
        let already_woken = shared.woken.swap(true, Release);
        if !already_woken && 不在当前调度器上下文中 {
            driver.unpark();  // 中断 park，让主循环重新检查 woken
        }
    }
}
```

`woken=true` 告诉主循环在下一次迭代顶部重新 poll 外部 future。

---

## next_task 策略

```rust
fn next_task(&mut self, handle: &Handle) -> Option<Notified> {
    if tick % global_queue_interval == 0 {
        // 防饥饿：优先检查 inject
        if let Some(task) = handle.shared.inject.pop() {
            return Some(task);
        }
    }
    // 本地 VecDeque (FIFO)
    if let Some(task) = self.tasks.pop_front() {
        return Some(task);
    }
    // 最后检查 inject
    handle.shared.inject.pop()
}
```

**纯 FIFO，无 LIFO slot，无工作窃取**。`global_queue_interval` 默认 31，保证跨线程提交的任务不被本地任务无限挤占。

---

## 任务调度路径 (Schedule 实现)

`Arc<Handle>` 实现 `Schedule` trait：

```mermaid
flowchart TB
    Entry["schedule(task)"] --> WithCtx["context::with_scheduler(|maybe_cx| ...)"]
    WithCtx --> SameRT{"same Arc&lt; Handle&gt;?"}
    SameRT -->|"是"| HasCore{"core.borrow().is_some()?"}
    HasCore -->|"是"| PushLocal["core.tasks.push_back(task)\n纯本地操作，无锁"]
    HasCore -->|"否"| InjectPath
    SameRT -->|"否"| InjectPath["shared.inject.push(task)"]
    InjectPath --> Unpark["driver.unpark()\n中断 park 让主循环醒来"]
```

`yield_now` 也走 `schedule`（`is_yield` 语义在 current_thread 中无区别，因为没有 LIFO slot）。

---

## park 与 driver 集成

```mermaid
flowchart TB
    ParkEntry["Context::park(core, handle)"] --> TakeDriver["driver = core.driver.take()"]
    TakeDriver --> BeforePark["handle.before_park callback"]
    BeforePark --> CheckPending{"has_pending_work?\n(tasks, defer, woken)"}
    CheckPending -->|"有"| ParkYieldPath["park_yield(0ms timeout)"]
    CheckPending -->|"无"| ParkInternal["park_internal(core, handle, driver, None)"]

    ParkInternal --> Enter["context.enter : driver.park + defer.wake"]
    Enter --> DriverPark["driver.park(handle)\n→ TimerDriver → IoStack → mio::Poll\n处理 I/O 事件 + 推进 timer"]
    DriverPark --> DeferWake["defer.wake()\n唤醒所有 yield_now wakers"]

    DeferWake --> AfterUnpark["handle.after_unpark callback"]
    AfterUnpark --> PutBack["core.driver = Some(driver)"]
```

**driver 在 Core 内**：与多线程调度器不同（driver 共享在 TryLock 中），current_thread 的 driver 在 Core 内部，park 时取出使用。

**defer.wake() 时机**：在 `park_internal` 返回后立即唤醒所有 deferred wakers。这保证 `yield_now` 的任务会在下一轮循环被调度。

---

## spawn_local 与 LocalRuntime

`LocalRuntime` / `LocalSet` 允许 spawn `!Send` 的 Future。关键约束：

- `Handle` 存储 `local_tid: Option<ThreadId>`，只允许在创建线程上 spawn
- `LocalNotified<S>` 是 `!Send`，编译器阻止跨线程传递
- shutdown 时 `LocalOwnedTasks::shutdown_all` 确保在正确线程上 drop

---

## Shutdown 流程

```mermaid
flowchart TB
    Shutdown["CurrentThread::shutdown(handle)"] --> TakeCore["take_core()"]
    TakeCore --> Shutdown2["shutdown2(core, handle)"]
    Shutdown2 --> CloseOwned["owned.close_and_shutdown_all(0)\n取消所有活跃任务"]
    CloseOwned --> DrainLocal["drain core.tasks\n逐个 drop Notified"]
    DrainLocal --> CloseInject["inject.close()"]
    CloseInject --> DrainInject["循环 inject.pop() drop"]
    DrainInject --> AssertEmpty["assert owned.is_empty()"]
    AssertEmpty --> SubmitMetrics["core.submit_metrics(handle)"]
    SubmitMetrics --> DriverShutdown["driver.shutdown(handle)\n关闭 mio + timers"]
```

**顺序要求**：
1. 先 close OwnedTasks（阻止新任务 bind）
2. 再 drain 本地队列（这些 Notified 的任务已经被步骤 1 cancel）
3. 最后 close inject（阻止跨线程提交）

---

## 与多线程调度器的对比

| 维度 | current_thread | multi_thread |
|------|----------------|--------------|
| 执行线程 | `block_on` 调用者 | 固定 worker 线程池 |
| 本地队列 | `VecDeque` FIFO | 环形缓冲区 256 + LIFO slot |
| 跨线程提交 | `inject.push` + `driver.unpark` | `inject.push` + `Idle` unpark |
| 工作窃取 | 无 | 取被窃者一半 |
| Driver 位置 | Core 内部（独占） | `TryLock<Driver>`（竞争） |
| Driver 推进 | park 时 + park_yield | park 持有 driver 的 worker |
| non-Send 任务 | 支持（LocalRuntime/LocalSet） | 不直接支持 |
| block_in_place | panic | 支持（Core 转移） |
| global_queue_interval | 固定 31 | 自适应（EWMA，目标 200µs） |
| 公平性机制 | event_interval + coop budget | 上述 + LIFO cap + steal |
| 适用场景 | 单线程 I/O、嵌入式、测试 | 通用高并发服务 |
