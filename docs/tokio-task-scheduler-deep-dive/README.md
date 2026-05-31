# Tokio 任务管理与调度源码深度讲解

> 基于 Tokio 1.52.3 / 分支 `tokio-1.52.x`
> 聚焦 `tokio/src/runtime/task`、`tokio/src/runtime/scheduler` 与 `tokio/src/runtime/blocking`

---

## 导航

| 编号 | 主题 | 核心源文件 |
|------|------|-----------|
| [01](01-任务对象与内存布局.md) | 任务对象与内存布局 | `task/core.rs`, `task/raw.rs`, `task/mod.rs`, `task/list.rs` |
| [02](02-任务状态机与生命周期.md) | 任务状态机与生命周期 | `task/state.rs`, `task/harness.rs` |
| [03](03-spawn到首次poll完整路径.md) | spawn 到首次 poll 完整路径 | `task/spawn.rs`, `runtime/handle.rs`, `scheduler/*/handle.rs` |
| [04](04-多线程调度器与工作窃取.md) | 多线程调度器与工作窃取 | `scheduler/multi_thread/worker.rs`, `queue.rs`, `idle.rs`, `inject/*` |
| [05](05-current_thread调度器.md) | current_thread 调度器 | `scheduler/current_thread/mod.rs` |
| [06](06-Waker-JoinHandle-Abort.md) | Waker、JoinHandle 与 Abort | `task/waker.rs`, `task/join.rs`, `task/abort.rs` |
| [07](07-spawn_blocking与阻塞线程池.md) | spawn_blocking 与阻塞线程池 | `blocking/pool.rs`, `blocking/task.rs`, `blocking/schedule.rs` |
| [08](08-公平性-协作预算-关闭流程.md) | 公平性、协作预算与关闭流程 | `task/coop/mod.rs`, `scheduler/*/worker.rs`, `task/list.rs` |
| [09](09-源码阅读索引与调试清单.md) | 源码阅读索引与调试清单 | 全部 |

如果只想建立整体模型，建议按顺序阅读 01→05；如果想排查任务泄漏、饥饿、取消、`spawn_blocking` 或 `yield_now` 行为，则重点读 06→09。

---

## 全局架构图

```mermaid
graph TB
    subgraph user["用户代码"]
        spawn["tokio::spawn(future)"]
        spawn_blk["spawn_blocking(f)"]
        block_on["runtime.block_on(future)"]
    end

    subgraph ctx["线程局部上下文 CONTEXT"]
        HandleCell["HandleCell: scheduler::Handle + depth"]
        EnterRT["EnterRuntime: NotEntered | Entered"]
        BudgetTLS["coop::Budget: Option&lt; u8&gt;"]
        SchedCtx["Scoped&lt; scheduler::Context&gt;"]
    end

    subgraph obj["任务对象层"]
        CellObj["Cell&lt; T,S&gt; repr(C)"]
        Header["Header: State + queue_next + vtable + owner_id"]
        CoreObj["Core&lt; T,S&gt;: scheduler S + task_id + Stage&lt; T&gt;"]
        Trailer["Trailer: OwnedTasks ptrs + waker + hooks"]
    end

    subgraph sm["状态机层"]
        AtomicState["AtomicUsize: 6 位标志 + ref_count"]
        Harness["Harness&lt; T,S&gt;: poll/complete/cancel/dealloc"]
    end

    subgraph sched["调度器层"]
        MT["multi_thread Worker"]
        CT["current_thread Core"]
        LIFO["lifo_slot (1 task)"]
        LocalRing["Local ring buffer ×256"]
        InjectQ["Inject queue (intrusive list + atomic len)"]
        IdleCo["Idle: num_searching + num_unparked"]
        StealOp["steal_into: take half"]
        Owned["OwnedTasks (sharded list)"]
    end

    subgraph drv["驱动层"]
        DriverStack["Driver: Time → IoStack → mio::Poll"]
        ParkSM["Parker: EMPTY/PARKED_DRIVER/PARKED_CONDVAR/NOTIFIED"]
    end

    subgraph blk["阻塞线程池"]
        Pool["BlockingPool: Mutex&lt; Shared&gt; + Condvar"]
        BTask["BlockingTask: FnOnce → Poll::Ready"]
        Unowned["UnownedTask (ref=2)"]
    end

    spawn --> HandleCell
    HandleCell -->|"with_current"| MT
    HandleCell -->|"with_current"| CT
    spawn -->|"new_task ref=3"| CellObj
    CellObj --> Header
    CellObj --> CoreObj
    CellObj --> Trailer
    CellObj -->|"bind"| Owned
    CellObj -->|"Notified"| LIFO
    CellObj -->|"Notified"| LocalRing
    CellObj -->|"cross-thread"| InjectQ

    MT -->|"1st priority"| LIFO
    MT -->|"2nd"| LocalRing
    MT -->|"every N ticks"| InjectQ
    MT -->|"steal"| StealOp
    MT -->|"no task"| ParkSM
    IdleCo -->|"unpark"| ParkSM

    CT -->|"pop_front"| LocalRing
    CT -->|"every N ticks"| InjectQ
    CT -->|"no task"| DriverStack

    Harness --> AtomicState
    AtomicState -->|"transition_to_running"| CoreObj
    Harness -->|"Future::poll"| CoreObj

    spawn_blk --> Pool
    Pool --> BTask
    BTask --> Unowned

    block_on --> EnterRT
    EnterRT --> CT
    EnterRT --> MT
```

---

## 核心心智模型 —— 四层架构

### 第一层：任务对象层 (Task Object Layer)

堆分配的 `Cell<T, S>` 是任务的物理载体，按 `repr(C)` 布局为三个连续区域：

| 区域 | 访问频率 | 内容 | 设计目标 |
|------|---------|------|---------|
| **Header** | 极高 | `State`(AtomicUsize), `queue_next`, vtable 指针, `owner_id` | wake/入队/出队/状态转换只接触热字段 |
| **Core\<T,S\>** | 中等 | 调度器 `S`, task_id, `Stage<T>`（Future 或输出） | 具体类型仅在 poll 或读取输出时需要 |
| **Trailer** | 低 | `OwnedTasks` 双向链表指针, JoinHandle waker, hooks | 冷字段远离热路径缓存行 |

所有类型擦除的操作通过 `Header` 指针 + vtable 完成。`Header` 必须是 `Cell` 的第一个字段，使得 `*mut Cell<T,S>` 可零偏移转换为 `*mut Header`。

### 第二层：状态机层 (State Machine Layer)

一个 `AtomicUsize` 编码了任务的全部生命周期：

```
bit 0   RUNNING         任务正在被 poll 或 cancel（充当 Future 的互斥锁）
bit 1   COMPLETE        Future 已完成，不可逆
bit 2   NOTIFIED        存在一个 Notified 句柄（任务已入队）
bit 3   JOIN_INTEREST   JoinHandle 仍存活
bit 4   JOIN_WAKER      JoinHandle 的 waker 已写入 Trailer
bit 5   CANCELLED       已请求取消
bits 6+ ref_count       每个引用持有 REF_ONE = 1 << 6 = 64

初始值: ref_count=3, JOIN_INTEREST=1, NOTIFIED=1 → raw value = 204
```

`Harness<T,S>` 是状态转换的执行者，通过 CAS 操作驱动 `poll → complete → dealloc` 全流程。`RUNNING` 位充当任务 Future 的互斥锁——只有成功设置它的线程才能访问 `Stage`。

### 第三层：调度器层 (Scheduler Layer)

调度器只操作 `Notified<S>` 句柄——`NOTIFIED` 位保证任意时刻每个任务最多存在一个 `Notified`：

| 调度器 | 任务优先级 | 特点 |
|--------|-----------|------|
| **multi_thread** | lifo_slot → 本地环形缓冲区(256) → inject → steal → park | 工作窃取取半数、LIFO 连续 poll 限 3 次、自适应 inject 检查间隔 |
| **current_thread** | VecDeque FIFO → inject → park | 无工作窃取、支持 non-Send 任务、单线程驱动 |

### 第四层：驱动与上下文层 (Driver & Context Layer)

线程局部变量 `CONTEXT` 维护运行时全部上下文：

| 字段 | 作用 |
|------|------|
| `current` (HandleCell) | 当前活跃的 `scheduler::Handle`，支持嵌套 |
| `scheduler` (Scoped) | 当前 worker 的 `Context`（Core + Defer） |
| `runtime` (EnterRuntime) | 防止嵌套进入运行时 |
| `budget` (Budget) | 协作预算 `Option<u8>`，初始 128 |
| `rng` (FastRand) | 每次 enter 从 runtime 重新播种 |
| `current_task_id` | 当前正在 poll 的任务 ID |

驱动栈 `Driver = TimeDriver(IoStack(mio::Poll))` 在 worker park 时处理 I/O 和定时器事件。每个 worker 的 Parker 有四个状态：`EMPTY → PARKED_DRIVER/PARKED_CONDVAR → NOTIFIED`。

---

## 关键术语表

| 术语 | 类型 | 引用计数 | 说明 |
|------|------|---------|------|
| `Task<S>` | `NonNull<Header>` 包装 | 持有 1 个 | 存储在 `OwnedTasks` 中的所有权句柄 |
| `Notified<S>` | `Task<S>` 包装 | 持有 1 个 | 已入队待执行；由 `NOTIFIED` 位保证唯一性 |
| `LocalNotified<S>` | `Notified<S>` 包装, `!Send` | 持有 1 个 | 经 `assert_owner` 验证后的本地执行权 |
| `UnownedTask<S>` | `RawTask` 包装 | 持有 2 个 | 阻塞任务专用，不在 `OwnedTasks` 中 |
| `JoinHandle<T>` | `RawTask` 包装 | 持有 1 个 | 用户等待结果或取消的句柄 |
| `AbortHandle` | `RawTask` 包装 | 持有 1 个 | 仅用于取消，不可等待结果 |
| `RawTask` | `NonNull<Header>` | — | 类型擦除的内部句柄 |
| `Harness<T,S>` | 零大小 | — | 从 `NonNull<Header>` 恢复具体 `Cell<T,S>` 类型 |
| `Schedule` trait | — | — | `release`, `schedule`, `yield_now`, `hooks` |
| `OwnedTasks` | 分片侵入式链表 | — | shutdown 时从这里批量取消 |
| `Inject` | 侵入式单链表 + `AtomicUsize` len | — | 跨线程提交 + 溢出转移 |
| `lifo_slot` | `Option<Notified>` | — | 多线程 worker 的 LIFO 优先槽 |
| `coop::Budget` | `Option<u8>` | — | 初始 128，耗尽时 `poll_proceed` 返回 Pending |
| `Defer` | `RefCell<Vec<Waker>>` | — | yield_now 暂存的 waker，park 后唤醒 |

---

## 阅读建议

1. **01-02**：理解任务的物理存在和状态编码——这是一切的基础
2. **03**：跟踪一次 spawn 从用户代码到首次 poll 的完整路径
3. **04 或 05**：根据你关心的调度器模式深入（两者结构相似但复杂度不同）
4. **06**：Waker 如何触发重新调度，JoinHandle 如何安全读取输出
5. **07**：阻塞任务与异步任务的本质区别
6. **08**：协作预算、队列公平性策略、完整关闭流程
7. **09**：速查手册——源码索引、断点建议、诊断清单
