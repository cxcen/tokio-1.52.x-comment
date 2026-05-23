# 15 大量任务调度流程 — 26 内存布局与 Cache 友好性

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 Tokio 运行时中关键数据结构的内存布局设计：`Cell<T,S>` 的 cache-line 对齐、`ScheduledIo` 的 128 字节对齐、`WorkerMetrics` 的 false sharing 防护、`Header` 的大小约束，以及这些设计对 1000 任务场景下性能的影响。

---

## 1 Cache Line 基础

现代 CPU 以 cache line 为单位（通常 64 字节，某些架构 128 字节）读写内存。当两个线程频繁访问同一 cache line 上的不同字段时，会产生 **false sharing**（伪共享）：

```mermaid
graph TD
    subgraph FALSE_SHARING["False Sharing 示例"]
        CL["Cache Line (64 字节)"]
        F1["字段 A (Worker 0 频繁写)"]
        F2["字段 B (Worker 1 频繁写)"]
        CL --> F1
        CL --> F2
        F1 -->|"Worker 0 写 A"| INV["Worker 1 的 cache line 失效\n需要重新从内存加载"]
        F2 -->|"Worker 1 写 B"| INV2["Worker 0 的 cache line 失效\n需要重新从内存加载"]
    end
```

**解决方案**：将频繁被不同线程访问的字段放在不同的 cache line 上（通过 `repr(align(N))` 或 padding）。

---

## 2 Cell<T,S>：任务的 Cache Line 对齐

源码：`tokio/src/runtime/task/core.rs:55-136`

### 2.1 对齐策略

```rust
#[cfg_attr(
    any(target_arch = "x86_64", target_arch = "aarch64", target_arch = "powerpc64"),
    repr(align(128))
)]
#[cfg_attr(
    any(target_arch = "arm", target_arch = "mips", target_arch = "sparc"),
    repr(align(32))
)]
// ... 其他架构 ...
#[cfg_attr(
    not(any(/* 上述架构 */)),
    repr(align(64))
)]
pub(crate) struct Header { ... }
```

**为什么 x86_64 用 128 字节？**

Intel Sandy Bridge 起，CPU 的空间预取器（spatial prefetcher）每次拉取**两条** 64 字节 cache line（共 128 字节）。若两个任务的 `Header` 落在同一个 128 字节区域，一个任务的 `state` 字段被写入时，会导致另一个任务的 cache line 失效。

```
128 字节对齐前（可能的布局）：
  地址 0x1000: Task_A::Header (64 字节)
  地址 0x1040: Task_B::Header (64 字节)
  → 两个 Header 在同一个 128 字节区域
  → Worker 0 写 Task_A::state，Worker 1 的 Task_B::state cache 失效

128 字节对齐后：
  地址 0x1000: Task_A::Header (128 字节对齐)
  地址 0x1080: Task_B::Header (128 字节对齐)
  → 两个 Header 在不同的 128 字节区域
  → 无 false sharing
```

### 2.2 Header 大小约束

源码：`core.rs:765-767`

```rust
#[test]
fn header_lte_cache_line() {
    assert!(std::mem::size_of::<Header>() <= 8 * std::mem::size_of::<*const ()>());
    // 64 位系统：8 × 8 = 64 字节
}
```

`Header` 必须 ≤ 64 字节（一个 cache line），确保热路径上的字段（`state`、`vtable`、`queue_next`、`owner_id`）都在同一个 cache line 内，一次加载即可访问所有字段。

### 2.3 Cell<T,S> 的完整内存布局

```
Cell<T, S> 内存布局（x86_64，128 字节对齐）：

地址 0x0000: ┌─────────────────────────────────────────────────────────────┐
             │  Header (≤ 64 字节)                                         │
             │    state: AtomicUsize (8 字节)                              │
             │    queue_next: UnsafeCell<Option<NonNull<Header>>> (8 字节) │
             │    vtable: &'static Vtable (8 字节)                         │
             │    owner_id: UnsafeCell<Option<NonZeroU64>> (8 字节)        │
             │    [padding to 64 bytes]                                    │
地址 0x0040: ├─────────────────────────────────────────────────────────────┤
             │  [padding to align Core<T,S>]                               │
地址 0x0040+: ├─────────────────────────────────────────────────────────────┤
             │  Core<T, S>                                                 │
             │    scheduler: S (Arc<Handle>, 8 字节)                       │
             │    task_id: Id (8 字节)                                     │
             │    stage: CoreStage<T> (sizeof(T) 字节)                     │
             ├─────────────────────────────────────────────────────────────┤
             │  [padding to align Trailer]                                 │
             ├─────────────────────────────────────────────────────────────┤
             │  Trailer                                                    │
             │    owned: linked_list::Pointers (16 字节)                   │
             │    waker: UnsafeCell<Option<Waker>> (16 字节)               │
             │    hooks: TaskHarnessScheduleHooks (8 字节)                 │
             └─────────────────────────────────────────────────────────────┘
```

---

## 3 ScheduledIo：128 字节对齐防止 false sharing

源码：`tokio/src/runtime/io/scheduled_io.rs:40-130`

```rust
#[cfg_attr(
    any(target_arch = "x86_64", target_arch = "aarch64", target_arch = "powerpc64"),
    repr(align(128))
)]
pub(crate) struct ScheduledIo {
    pub(super) readiness: AtomicUsize,  // 就绪状态（热字段）
    pub(super) waiters: Mutex<Waiters>, // 等待者链表（冷字段）
}
```

**为什么 ScheduledIo 需要 128 字节对齐？**

在高并发场景下，多个 worker 线程可能同时访问不同 fd 的 `ScheduledIo`：
- Worker 0 处理 fd=5 的 I/O 事件，写 `ScheduledIo_5.readiness`
- Worker 1 处理 fd=6 的 I/O 事件，写 `ScheduledIo_6.readiness`

若两个 `ScheduledIo` 落在同一 cache line，会产生 false sharing。128 字节对齐确保每个 `ScheduledIo` 独占一个 cache line 区域。

### ScheduledIo 的内存布局

```
ScheduledIo (128 字节对齐，x86_64)：

地址 0x0000: ┌─────────────────────────────────────────────────────────────┐
             │  readiness: AtomicUsize (8 字节)                            │
             │    [shutdown(1) | tick(15) | readiness(16)]                 │
地址 0x0008: ├─────────────────────────────────────────────────────────────┤
             │  waiters: Mutex<Waiters>                                    │
             │    (Mutex 内部: AtomicBool + UnsafeCell<Waiters>)           │
             │    Waiters: { reader: Option<Waker>, writer: Option<Waker>  │
             │               is_shutdown: bool, ... }                      │
             └─────────────────────────────────────────────────────────────┘
             [padding to 128 bytes]
```

---

## 4 WorkerMetrics：128 字节对齐

源码：`tokio/src/runtime/metrics/worker.rs:19`

```rust
#[repr(align(128))]
pub(crate) struct WorkerMetrics {
    pub(crate) busy_duration_total: MetricAtomicU64,
    pub(crate) queue_depth: MetricAtomicUsize,
    pub(crate) park_count: MetricAtomicU64,
    // ...
}
```

`WorkerMetrics` 存储在 `Shared::worker_metrics: Vec<WorkerMetrics>` 中，每个 worker 有独立的 `WorkerMetrics`。128 字节对齐确保不同 worker 的 metrics 不在同一 cache line 上。

**若没有对齐**：

```
没有对齐（假设 WorkerMetrics 是 64 字节）：
  worker_metrics[0]: 地址 0x1000..0x1040
  worker_metrics[1]: 地址 0x1040..0x1080
  → 两个 WorkerMetrics 在同一个 128 字节区域
  → Worker 0 更新 busy_duration_total，Worker 1 的 cache 失效

有 128 字节对齐：
  worker_metrics[0]: 地址 0x1000..0x1080
  worker_metrics[1]: 地址 0x1080..0x1100
  → 每个 WorkerMetrics 独占 128 字节区域
  → 无 false sharing
```

---

## 5 Local Queue 的 head 字段设计

源码：`tokio/src/runtime/scheduler/multi_thread/queue.rs:58-77`

```rust
pub(crate) struct Inner<T: 'static> {
    head: AtomicUnsignedLong,  // 64 位：高32位=steal, 低32位=real
    tail: AtomicUnsignedShort, // 32 位：仅 owner 写
    buffer: Box<[UnsafeCell<MaybeUninit<task::Notified<T>>>; LOCAL_QUEUE_CAPACITY]>,
}
```

**head 和 tail 的访问模式**：

| 字段 | 写入者 | 读取者 | 访问频率 |
|------|--------|--------|---------|
| `head` | owner（pop）+ stealer（steal） | 所有线程 | 极高 |
| `tail` | owner（push） | owner + stealer | 高 |
| `buffer` | owner（push） | owner（pop）+ stealer | 高 |

`head` 和 `tail` 在同一个 `Inner` 结构体中，可能在同一 cache line 上。但由于 `tail` 只由 owner 写，`head` 由 owner 和 stealer 共同竞争，它们的访问模式不同，false sharing 的影响相对较小。

---

## 6 Chan 的 CachePadded 设计

源码：`tokio/src/sync/mpsc/chan.rs:52-75`

```rust
pub(super) struct Chan<T, S> {
    tx: CachePadded<list::Tx<T>>,      // 发送端（多线程写）
    rx_waker: CachePadded<AtomicWaker>, // 接收端 waker（多线程读写）
    // ...
}
```

`CachePadded` 将字段填充到 cache line 大小，确保 `tx` 和 `rx_waker` 不在同一 cache line 上：

```
Chan 内存布局（CachePadded）：

地址 0x0000: ┌─────────────────────────────────────────────────────────────┐
             │  tx: CachePadded<list::Tx<T>>                               │
             │    block_tail: AtomicPtr<Block<T>> (8 字节)                 │
             │    tail_position: AtomicUsize (8 字节)                      │
             │    [padding to 64 bytes]                                    │
地址 0x0040: ├─────────────────────────────────────────────────────────────┤
             │  rx_waker: CachePadded<AtomicWaker>                         │
             │    state: AtomicUsize (8 字节)                              │
             │    waker: UnsafeCell<Option<Waker>> (16 字节)               │
             │    [padding to 64 bytes]                                    │
地址 0x0080: ├─────────────────────────────────────────────────────────────┤
             │  其他字段...                                                 │
             └─────────────────────────────────────────────────────────────┘
```

**为什么 tx 和 rx_waker 需要分离？**

- `tx.tail_position`：每次 send 都会 `fetch_add`（多个发送者并发写）
- `rx_waker.state`：每次 recv 都会读写（接收者写，发送者读）

若在同一 cache line，发送者的高频写入会导致接收者的 cache 频繁失效。

---

## 7 1000 任务场景下的内存占用分析

### 7.1 每个任务的内存占用

```
Cell<async fn do_io(i: u32) -> u32, Arc<Handle>>：

Header:     128 字节（含对齐 padding）
Core<T,S>:  约 64-128 字节（取决于 Future 大小）
  scheduler: Arc<Handle> = 8 字节
  task_id:   8 字节
  stage:     sizeof(do_io future) ≈ 32-64 字节
Trailer:    约 48 字节
  owned:     16 字节（链表指针）
  waker:     16 字节（Option<Waker>）
  hooks:     8 字节

总计：约 256-384 字节/任务
```

### 7.2 1000 个任务的总内存

```
任务本体：1000 × 256 字节 = 256 KB（最小估计）
ScheduledIo：1000 × 128 字节 = 128 KB（每个 fd 一个）
Local Queue：4 × 256 × 8 字节 = 8 KB（4 个 worker，每个 256 槽）
Inject Queue：链表节点复用 Header.queue_next，无额外分配
OwnedTasks：16 个分片 × Mutex + 链表指针，约 2 KB

总计：约 400 KB（不含 Future 内部的堆分配）
```

### 7.3 Cache 效率分析

```
1000 个任务，4 个 worker 并行执行：

每个 worker 的 L1 cache（通常 32-64 KB）：
  可以容纳约 128-256 个任务的 Header（128 字节/个）
  实际工作集：本地队列中的 256 个任务 = 32 KB

Cache miss 场景：
  1. 工作窃取：从其他 worker 的队列取任务
     → 被窃取的任务 Header 不在本地 cache 中
     → 约 1 次 cache miss/任务
  2. 注入队列取任务：
     → 任务 Header 可能在任意位置
     → 约 1 次 cache miss/任务
  3. 本地队列执行：
     → 任务 Header 可能已在 cache 中（LIFO 优化）
     → 约 0-1 次 cache miss/任务
```

---

## 8 热路径 vs 冷路径的内存访问模式

```mermaid
graph TD
    subgraph HOT["热路径（每次 poll 都访问）"]
        H1["Header.state (8 字节)\n  transition_to_running/idle/complete"]
        H2["Header.vtable (8 字节)\n  分发 poll/dealloc 等操作"]
        H3["Core.scheduler (8 字节)\n  schedule_task"]
        H4["Core.stage (变长)\n  Future 本体"]
        H1 --> H2 --> H3 --> H4
    end

    subgraph COLD["冷路径（仅在特定情况访问）"]
        C1["Header.queue_next\n  仅在 inject queue 中"]
        C2["Header.owner_id\n  仅在 assert_owner 时"]
        C3["Trailer.owned\n  仅在 OwnedTasks 操作时"]
        C4["Trailer.waker\n  仅在 JoinHandle poll 时"]
        C1 --> C2 --> C3 --> C4
    end
```

**设计原则**：热路径字段（`state`、`vtable`）放在 `Header`（第一个字段，偏移 0），确保一次 cache line 加载即可访问。冷路径字段（`owned`、`waker`）放在 `Trailer`（最后一个字段），不影响热路径的 cache 效率。

---

## 9 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `Header` cache 对齐 | `runtime/task/core.rs:76-136` |
| `Header` 大小约束测试 | `runtime/task/core.rs:765-767` |
| `ScheduledIo` cache 对齐 | `runtime/io/scheduled_io.rs:40-130` |
| `WorkerMetrics` cache 对齐 | `runtime/metrics/worker.rs:19` |
| `Chan::tx` CachePadded | `sync/mpsc/chan.rs:54` |
| `Chan::rx_waker` CachePadded | `sync/mpsc/chan.rs:57` |
| `Cell<T,S>` 布局说明 | `runtime/task/core.rs:55-75` |
| cache 对齐规则来源 | `runtime/task/core.rs:73-75` |
