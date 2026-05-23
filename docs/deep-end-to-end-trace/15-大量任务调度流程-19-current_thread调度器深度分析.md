# 15 大量任务调度流程 — 19 current_thread 调度器深度分析

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析单线程调度器（current_thread）的实现：与多线程调度器的结构对比、`block_on` 驱动调度的机制、Core 转移设计、本地 VecDeque 队列 vs 多线程 ring buffer，以及 non-Send 任务支持。

---

## 1 两种调度器的定位

```mermaid
graph TD
    subgraph MT["多线程调度器 (multi_thread)"]
        MT1["worker_threads = N (默认 CPU 核数)"]
        MT2["N 个 OS 线程并行执行"]
        MT3["工作窃取 + LIFO 槽"]
        MT4["仅支持 Send 任务"]
        MT5["适用：高吞吐量服务器"]
        MT1 --> MT2 --> MT3 --> MT4 --> MT5
    end

    subgraph ST["单线程调度器 (current_thread)"]
        ST1["worker_threads = 1"]
        ST2["block_on 线程执行所有任务"]
        ST3["FIFO VecDeque，无窃取"]
        ST4["支持 Send + non-Send 任务"]
        ST5["适用：嵌入式、WASM、LocalSet"]
        ST1 --> ST2 --> ST3 --> ST4 --> ST5
    end
```

**使用场景**：

```rust
// 多线程（默认）
#[tokio::main]
async fn main() { ... }

// 单线程
#[tokio::main(flavor = "current_thread")]
async fn main() { ... }

// 或手动构建
let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
```

---

## 2 数据结构全貌

源码：`tokio/src/runtime/scheduler/current_thread/mod.rs`

```mermaid
graph TD
    CT["CurrentThread\n  core: AtomicCell(Core)\n  notify: Notify"]
    CT --> Core["Core\n  tasks: VecDeque(Notified)\n  tick: u32\n  driver: Option(Driver)\n  metrics: MetricsBatch\n  global_queue_interval: u32\n  unhandled_panic: bool"]
    CT --> Handle["Arc(Handle)\n  shared: Shared\n  driver: driver::Handle\n  blocking_spawner: Spawner\n  ..."]
    Handle --> Shared["Shared\n  inject: Inject(Arc(Handle))\n  owned: OwnedTasks\n  woken: AtomicBool\n  config: Config\n  scheduler_metrics: SchedulerMetrics\n  worker_metrics: WorkerMetrics"]
    CT --> Context["Context (线程局部)\n  handle: Arc(Handle)\n  core: RefCell(Option(Box(Core)))\n  defer: Defer"]
```

### 与多线程调度器的结构对比

| 字段 | current_thread | multi_thread |
|------|---------------|-------------|
| 本地队列 | `VecDeque<Notified>` | `queue::Local<T>` (ring buffer 256) |
| LIFO 槽 | ❌ 无 | ✅ `lifo_slot: Option<Notified>` |
| 工作窃取 | ❌ 无 | ✅ `Steal<T>` |
| 全局队列 | `Inject<T>` (单链表) | `inject::Shared<T>` (单链表) |
| 任务所有权 | `OwnedTasks` | `OwnedTasks` (分片) |
| Core 存储 | `AtomicCell<Core>` | `AtomicCell<Box<Core>>` |
| 线程数 | 1 | N |
| non-Send 任务 | ✅ `LocalOwnedTasks` | ❌ |

---

## 3 block_on：驱动调度器的入口

源码：`current_thread/mod.rs:222-340`

`block_on` 是 current_thread 调度器的核心——它既执行用户的 Future，也驱动整个调度器：

```mermaid
graph TD
    BO["CurrentThread::block_on(handle, future)"] --> EnterContext["context::set_scheduler(cx)\n设置线程局部上下文"]
    EnterContext --> CoreGuard["CoreGuard::block_on(future)\n获取 Core 所有权"]
    CoreGuard --> PinFuture["pin!(future)\n将 Future 固定在栈上"]
    PinFuture --> MainLoop["主循环"]

    MainLoop --> PollFuture["future.poll(cx)\n驱动顶层 Future"]
    PollFuture -->|"Ready(v)"| ReturnV["返回 v\n释放 Core"]
    PollFuture -->|"Pending"| DrainLocal["drain_local_queue(core)\n执行所有本地队列任务"]
    DrainLocal --> DrainInject["drain_inject_queue(core)\n执行所有注入队列任务"]
    DrainInject --> ParkDriver["park(core)\n等待 I/O 事件或新任务"]
    ParkDriver --> MainLoop
```

**关键设计**：`block_on` 的 Future 和所有 spawn 的任务在同一个线程上交替执行。每次 `future.poll` 返回 `Pending` 后，调度器会先执行所有已就绪的任务，再 park 等待新事件。

### CoreGuard：Core 的 RAII 守卫

```rust
struct CoreGuard<'a> {
    context: &'a Context,
}

impl<'a> CoreGuard<'a> {
    fn block_on<F: Future>(self, future: F) -> F::Output {
        // 从 AtomicCell 取出 Core
        let mut core = self.context.handle.core.take().unwrap();
        // ... 执行调度循环 ...
        // 完成后放回 Core
        self.context.handle.core.set(Some(core));
    }
}
```

---

## 4 主调度循环详解

源码：`current_thread/mod.rs:867-960`

```mermaid
graph TD
    Loop["block_on 主循环"] --> Tick["core.tick()\ntick += 1"]
    Tick --> NextTask{"core.next_task(handle)\n返回 Some(task)?"}
    NextTask -->|"Some(task)"| RunTask["run_task(core, task)\n= coop::budget(|| task.run())"]
    RunTask --> Loop
    NextTask -->|"None (队列空)"| PollTop["future.poll(cx)\n驱动顶层 Future"]
    PollTop -->|"Ready(v)"| Done["返回 v"]
    PollTop -->|"Pending"| WakeDeferred["wake_deferred_tasks()\n处理 yield_now 产生的 Waker"]
    WakeDeferred --> CheckInject{"inject 非空?"}
    CheckInject -->|"是"| Loop
    CheckInject -->|"否"| Park["park(core)\n= driver.park(handle)\n等待 I/O 事件"]
    Park --> Loop
```

### next_task：任务取出策略

```rust
fn next_task(&mut self, handle: &Handle) -> Option<Notified> {
    if self.tick % self.global_queue_interval == 0 {
        // 每 31 个 tick 优先检查全局注入队列（防止饥饿）
        handle.next_remote_task()
            .or_else(|| self.next_local_task(handle))
    } else {
        // 优先本地队列（FIFO）
        self.next_local_task(handle)
            .or_else(|| handle.next_remote_task())
    }
}
```

**与多线程调度器的对比**：

| 特性 | current_thread | multi_thread |
|------|---------------|-------------|
| 本地队列顺序 | FIFO (VecDeque) | LIFO 槽 + FIFO ring buffer |
| 全局队列检查间隔 | 固定 31 | EWMA 动态调整 |
| 工作窃取 | ❌ | ✅ |
| 批量取出 | 逐个取 | 批量取 min(len/N+1, 128) |

---

## 5 schedule：本地 vs 远程调度

源码：`current_thread/mod.rs:744-765`

```mermaid
graph TD
    Sched["Schedule::schedule(task)"] --> WithScheduler["context::with_scheduler(|maybe_cx| ...)"]
    WithScheduler --> CtxCheck{"当前线程在此调度器上下文中?"}
    CtxCheck -->|"是 (本地调度)"| LocalPush["core.push_task(handle, task)\n= tasks.push_back(task)\n无锁，直接入队"]
    CtxCheck -->|"否 (远程调度)"| RemotePush["shared.inject.push(task)\n推入全局注入队列\nhandle.driver.unpark()\n唤醒 park 中的线程"]
```

**本地调度路径**（从 block_on 线程的任务中 spawn）：

```
任务 A 在 poll 中调用 tokio::spawn(task_b)
→ Schedule::schedule(task_b)
→ 当前线程在上下文中
→ core.tasks.push_back(task_b)
→ 无锁，O(1)
```

**远程调度路径**（从其他线程 spawn）：

```
其他线程调用 handle.spawn(task_c)
→ Schedule::schedule(task_c)
→ 当前线程不在上下文中
→ shared.inject.push(task_c)  ← 需要锁
→ driver.unpark()              ← 唤醒 park 中的 block_on 线程
```

---

## 6 Core 转移：多线程竞争 block_on

`CurrentThread` 支持多个线程竞争调用 `block_on`（虽然不常见）。通过 `AtomicCell<Core>` 实现 Core 的线程间转移：

```mermaid
graph TD
    subgraph THREAD_A["线程 A: block_on(future_a)"]
        A1["core = AtomicCell::take()\n获取 Core"]
        A2["执行调度循环"]
        A3["future_a 完成\nAtomicCell::set(core)\n放回 Core\nnotify.notify_one()"]
        A1 --> A2 --> A3
    end

    subgraph THREAD_B["线程 B: block_on(future_b)"]
        B1["core = AtomicCell::take()\n→ None（Core 被 A 持有）"]
        B2["notify.notified().await\n等待 Core 可用"]
        B3["core = AtomicCell::take()\n获取 Core\n执行调度循环"]
        B1 --> B2 --> B3
    end

    A3 -->|"notify_one()"| B2
```

**实际使用场景**：`LocalSet` 允许在不同线程上轮流运行，每次 `run_until` 调用都会竞争 Core。

---

## 7 non-Send 任务支持

current_thread 调度器通过 `LocalOwnedTasks` 支持 non-Send 任务（`spawn_local`）：

```mermaid
graph TD
    subgraph SEND["Send 任务 (tokio::spawn)"]
        ST_SPAWN["tokio::spawn(async { ... })"]
        ST_OWNED["OwnedTasks (线程安全)\n分片链表 + Mutex"]
        ST_SPAWN --> ST_OWNED
    end

    subgraph NON_SEND["non-Send 任务 (spawn_local)"]
        NS_SPAWN["tokio::task::spawn_local(async { ... })"]
        NS_OWNED["LocalOwnedTasks (非线程安全)\n单链表 + UnsafeCell"]
        NS_SPAWN --> NS_OWNED
    end

    subgraph QUEUE["统一的本地队列"]
        Q["Core::tasks: VecDeque(Notified)\n两种任务都放入同一队列"]
    end

    ST_OWNED --> Q
    NS_OWNED --> Q
```

**安全保证**：`LocalOwnedTasks` 使用 `!Send + !Sync` 标记，编译器确保它只能在创建它的线程上访问。`spawn_local` 只能在 `LocalSet` 或 current_thread 运行时的上下文中调用。

---

## 8 数据结构变化追踪：1000 任务场景

### 8.1 初始状态

```
CurrentThread {
    core: AtomicCell(Some(Core {
        tasks: VecDeque [],
        tick: 0,
        driver: Some(Driver { ... }),
        global_queue_interval: 31,
    }))
    notify: Notify { state: 0 }
}

Shared {
    inject: Inject { len: 0 }
    owned: OwnedTasks { len: 0 }
    woken: false
}
```

### 8.2 block_on 开始，spawn 1000 个任务

```
block_on(async {
    for i in 0..1000 {
        tokio::spawn(async move { do_io(i).await });
    }
    // 等待所有任务完成...
})

spawn 第 1-1000 个任务（在 block_on 线程上）：
  Schedule::schedule(task_i)
  → 当前线程在上下文中
  → core.tasks.push_back(task_i)

Core::tasks: VecDeque [T0, T1, T2, ..., T999]  ← 1000 个任务
Shared::owned: OwnedTasks { len: 1000 }
```

**注意**：current_thread 的本地队列是 `VecDeque`，无容量限制（动态增长），不会像多线程调度器那样溢出到注入队列。

### 8.3 执行任务（首次 poll，I/O 等待）

```
主循环：
  tick=1: next_task() → T0
    run_task(T0): T0.poll() → Pending（等待 I/O）
    T0 的 Waker 注册到 ScheduledIo
  tick=2: next_task() → T1
    run_task(T1): T1.poll() → Pending
  ...
  tick=31: next_task() → 先检查 inject（空）→ T30
  ...
  tick=1000: next_task() → T999
    run_task(T999): T999.poll() → Pending

Core::tasks: VecDeque []  ← 所有任务都在等待 I/O
```

### 8.4 park 等待 I/O 事件

```
next_task() → None（队列空）
future.poll(cx) → Pending（顶层 Future 也在等待）
park(core):
  driver = core.driver.take()
  driver.park(handle)  ← epoll_wait(None)
  ...等待 I/O 事件...
```

### 8.5 I/O 事件到来，任务重新入队

```
epoll_wait 返回 100 个事件：
  Driver::turn():
    for event in events:
      io.set_readiness(Tick::Set, |r| r | READABLE)
      io.wake(READABLE)
        → waker.wake_by_val()
        → Schedule::schedule(task_i)
        → 当前线程在上下文中（park 返回后）
        → core.tasks.push_back(task_i)

Core::tasks: VecDeque [T5, T23, T47, ..., T891]  ← 100 个被唤醒的任务
```

### 8.6 执行被唤醒的任务

```
主循环继续：
  tick=1001: next_task() → T5
    run_task(T5): T5.poll() → Ready(result)
    Harness::complete():
      OwnedTasks::remove(T5)
      wake JoinHandle waker
  tick=1002: next_task() → T23
    ...
```

---

## 9 current_thread vs multi_thread 性能对比

```mermaid
graph TD
    subgraph PERF["性能特征对比"]
        P1["current_thread\n  优势：\n  - 无线程切换开销\n  - 无锁（本地调度）\n  - 支持 non-Send\n  - 内存占用小\n  劣势：\n  - 无法利用多核\n  - 单点故障（一个任务阻塞影响全部）"]
        P2["multi_thread\n  优势：\n  - 多核并行\n  - 工作窃取负载均衡\n  - 一个 worker 阻塞不影响其他\n  劣势：\n  - 线程切换开销\n  - 锁竞争（注入队列）\n  - 内存占用大"]
    end
```

| 场景 | 推荐调度器 | 原因 |
|------|-----------|------|
| 高并发 TCP 服务器 | multi_thread | 多核并行，工作窃取 |
| 嵌入式/WASM | current_thread | 单线程环境 |
| 低延迟单连接 | current_thread | 无线程切换 |
| CPU 密集型 | multi_thread | 多核并行 |
| non-Send 数据结构 | current_thread + LocalSet | 无 Send 约束 |
| 测试/基准测试 | current_thread | 确定性执行顺序 |

---

## 10 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `CurrentThread` 结构体 | `scheduler/current_thread/mod.rs:45-51` |
| `Core` 结构体 | `scheduler/current_thread/mod.rs:83-102` |
| `Shared` 结构体 | `scheduler/current_thread/mod.rs:105-123` |
| `Context` 结构体 | `scheduler/current_thread/mod.rs:128-138` |
| `block_on` | `scheduler/current_thread/mod.rs:222-340` |
| `CoreGuard::block_on` | `scheduler/current_thread/mod.rs:867-960` |
| `Core::next_task` | `scheduler/current_thread/mod.rs:361-372` |
| `Core::push_task` | `scheduler/current_thread/mod.rs:385-392` |
| `Schedule::schedule` | `scheduler/current_thread/mod.rs:744-765` |
| `DEFAULT_GLOBAL_QUEUE_INTERVAL = 31` | `scheduler/current_thread/mod.rs:148` |
| `INITIAL_CAPACITY = 64` | `scheduler/current_thread/mod.rs:144` |
