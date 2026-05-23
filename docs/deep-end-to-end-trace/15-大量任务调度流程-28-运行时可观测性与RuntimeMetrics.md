# 15 大量任务调度流程 — 28 运行时可观测性与 RuntimeMetrics

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 Tokio 的运行时可观测性机制：`RuntimeMetrics` API、`MetricsBatch` 批量提交策略、`WorkerMetrics` 的 128 字节对齐、`tokio_unstable` 特性门控，以及 1000 任务场景下各指标的实际含义。

---

## 1 可观测性架构

```mermaid
graph TD
    subgraph COLLECTION["指标收集层（per-worker）"]
        MB["MetricsBatch\n  本地累积计数\n  定期提交到 WorkerMetrics"]
    end

    subgraph STORAGE["指标存储层（共享）"]
        WM["WorkerMetrics (repr(align(128)))\n  原子计数器\n  每个 worker 独立实例"]
        SM["SchedulerMetrics\n  全局调度器指标"]
    end

    subgraph API["用户 API 层"]
        RM["RuntimeMetrics\n  通过 Handle 访问\n  读取 WorkerMetrics 的原子值"]
    end

    MB -->|"submit()"| WM
    WM --> RM
    SM --> RM
```

**设计原则**：
- `MetricsBatch` 在本地累积，减少原子操作频率
- `WorkerMetrics` 使用 128 字节对齐，防止 false sharing
- `RuntimeMetrics` 只读，通过原子 load 获取最新值

---

## 2 MetricsBatch：批量提交策略

源码：`tokio/src/runtime/metrics/batch.rs`

```rust
pub(crate) struct MetricsBatch {
    busy_duration_total: u64,           // 忙碌时间（纳秒）
    processing_scheduled_tasks_started_at: Option<Instant>,
    park_count: u64,                    // park 次数
    park_unpark_count: u64,             // park+unpark 次数

    #[cfg(tokio_unstable)]
    noop_count: u64,                    // 空转次数（park 后无任务）
    steal_count: u64,                   // 窃取的任务数
    steal_operations: u64,              // 窃取操作次数
    poll_count: u64,                    // poll 的任务数
    local_schedule_count: u64,          // 本地调度次数
    overflow_count: u64,                // 溢出到注入队列的次数
}
```

### 提交时机

`MetricsBatch::submit` 在以下时机被调用：

```mermaid
graph TD
    subgraph SUBMIT_TIMING["submit() 调用时机"]
        T1["park() 前\n  提交本轮的 busy_duration\n  记录 park_count"]
        T2["park() 后（unpark 时）\n  记录 park_unpark_count"]
        T3["maintenance() 中\n  定期提交（每隔 event_interval 个 tick）"]
        T4["shutdown 时\n  最终提交"]
        T1 --> T2 --> T3 --> T4
    end
```

**批量提交的好处**：

```
不批量（每次操作都原子更新）：
  1000 个任务 × 每任务 5 次原子操作 = 5000 次原子写
  每次原子写可能导致其他 CPU 的 cache line 失效

批量提交（每次 park 前提交）：
  假设每次 park 前处理 100 个任务
  100 个任务的计数在本地累积
  1 次原子写提交所有计数
  → 原子操作减少 100 倍
```

---

## 3 WorkerMetrics：指标存储

源码：`tokio/src/runtime/metrics/worker.rs`

```rust
#[repr(align(128))]  // 防止 false sharing
pub(crate) struct WorkerMetrics {
    pub(crate) busy_duration_total: MetricAtomicU64,
    pub(crate) queue_depth: MetricAtomicUsize,
    pub(crate) park_count: MetricAtomicU64,
    pub(crate) park_unpark_count: MetricAtomicU64,

    #[cfg(tokio_unstable)]
    pub(crate) noop_count: MetricAtomicU64,
    pub(crate) steal_count: MetricAtomicU64,
    pub(crate) steal_operations: MetricAtomicU64,
    pub(crate) poll_count: MetricAtomicU64,
    pub(crate) poll_count_on_steal: MetricAtomicU64,
    pub(crate) overflow_count: MetricAtomicU64,
    pub(crate) local_schedule_count: MetricAtomicU64,
    pub(crate) mean_poll_time: MetricAtomicU64,
}
```

`MetricAtomicU64` 是 `AtomicU64` 的包装，在不支持 64 位原子操作的平台上回退到 `Mutex<u64>`。

---

## 4 RuntimeMetrics API

源码：`tokio/src/runtime/metrics/runtime.rs`

### 4.1 稳定 API（无需 tokio_unstable）

```rust
// 基础信息
metrics.num_workers()           // worker 线程数
metrics.num_alive_tasks()       // 当前活跃任务数
metrics.global_queue_depth()    // 全局注入队列深度

// 每 worker 指标
metrics.worker_park_count(i)    // worker i 的 park 次数
metrics.worker_busy_duration(i) // worker i 的忙碌时间
```

### 4.2 不稳定 API（需要 tokio_unstable）

```rust
// 调度统计
metrics.worker_poll_count(i)           // worker i poll 的任务数
metrics.worker_steal_count(i)          // worker i 窃取的任务数
metrics.worker_steal_operations(i)     // worker i 的窃取操作次数
metrics.worker_noop_count(i)           // worker i 的空转次数
metrics.worker_overflow_count(i)       // worker i 的溢出次数
metrics.worker_local_schedule_count(i) // worker i 的本地调度次数
metrics.worker_local_queue_depth(i)    // worker i 的本地队列深度
metrics.worker_mean_poll_time(i)       // worker i 的平均 poll 时间

// 全局统计
metrics.spawned_tasks_count()          // 总 spawn 次数
metrics.injection_queue_depth()        // 注入队列深度
metrics.io_driver_fd_registered_count() // 注册的 fd 数量
metrics.io_driver_fd_deregistered_count() // 注销的 fd 数量
metrics.io_driver_ready_count()        // I/O 就绪事件数
```

---

## 5 指标的实际含义：1000 任务场景

### 5.1 场景描述

```rust
let rt = tokio::runtime::Builder::new_multi_thread()
    .worker_threads(4)
    .build()
    .unwrap();

// spawn 1000 个 I/O 密集型任务
for i in 0..1000 {
    rt.spawn(async move { do_io(i).await });
}

// 等待所有任务完成后读取指标
let metrics = rt.metrics();
```

### 5.2 各指标的预期值

```
num_workers() = 4

num_alive_tasks():
  spawn 后立即读取: ≈ 1000
  所有任务完成后: 0

global_queue_depth():
  spawn 后（任务尚未被取走）: ≈ 872（1000 - 128 × 1）
  所有 worker 开始执行后: ≈ 0

worker_poll_count(i):
  每个 worker 约 poll 250 次（1000/4）
  实际分布不均匀（取决于 I/O 完成时间）

worker_steal_count(i):
  若负载不均衡，某些 worker 会窃取更多任务
  典型值：0-100 次/worker

worker_steal_operations(i):
  每次 steal_into 算一次操作（可能窃取多个任务）
  典型值：0-20 次/worker

worker_overflow_count(i):
  本地队列满时溢出到注入队列的次数
  若从 worker 线程 spawn 1000 个任务：约 3-4 次

worker_noop_count(i):
  park 后无任务可执行的次数（空转）
  I/O 密集型任务：较高（等待 I/O 时 worker 空转）

worker_busy_duration(i):
  worker 实际执行任务的时间
  I/O 密集型：较低（大部分时间在 park）
  CPU 密集型：较高（接近 100%）

worker_mean_poll_time(i):
  平均每次 poll 的时间
  I/O 密集型：约 1-10μs
  CPU 密集型：约 100μs-10ms
```

### 5.3 指标变化时序

```mermaid
graph TD
    subgraph TIMELINE["指标变化时序（1000 任务）"]
        T0["t=0: spawn 1000 个任务\n  spawned_tasks_count: 0→1000\n  num_alive_tasks: 0→1000\n  global_queue_depth: 0→872"]
        T1["t=1ms: 4 个 worker 开始执行\n  worker_poll_count: 0→250 (各)\n  global_queue_depth: 872→0\n  worker_local_queue_depth: 0→128 (各)"]
        T2["t=2ms: 首次 poll 完成，任务等待 I/O\n  worker_noop_count 开始增加\n  worker_busy_duration 增长缓慢"]
        T3["t=10ms: I/O 事件到来，任务被唤醒\n  worker_poll_count 继续增加\n  worker_steal_count 可能增加"]
        T4["t=100ms: 所有任务完成\n  num_alive_tasks: 0\n  worker_poll_count: ≈500 (各，含第二次 poll)"]
        T0 --> T1 --> T2 --> T3 --> T4
    end
```

---

## 6 tokio_unstable 特性门控

大多数详细指标需要 `tokio_unstable` 特性：

```toml
# Cargo.toml
[dependencies]
tokio = { version = "1", features = ["full"] }

# .cargo/config.toml
[build]
rustflags = ["--cfg", "tokio_unstable"]
```

**为什么用特性门控？**

详细指标（如 `poll_count`、`steal_count`）需要在热路径上插入额外的原子操作，会带来性能开销。通过特性门控，用户可以选择是否承担这个开销：

```
不启用 tokio_unstable：
  MetricsBatch 只收集 busy_duration、park_count
  热路径上的原子操作最少

启用 tokio_unstable：
  MetricsBatch 收集所有指标
  每次 poll、steal、overflow 都有额外的原子 fetch_add
  性能开销约 1-5%
```

---

## 7 task_hooks：任务生命周期钩子

源码：`tokio/src/runtime/task/harness.rs`（`#[cfg(tokio_unstable)]`）

```rust
// 在 spawn 时触发
task_hooks.spawn(&TaskMeta {
    id: task_id,
    spawned_at: location,
    _phantom: Default::default(),
});

// 在任务完成时触发
if let Some(f) = self.trailer().hooks.task_terminate_callback.as_ref() {
    f(&TaskMeta { id: self.core().task_id, ... });
}
```

**用途**：

```rust
// 自定义任务追踪
let rt = tokio::runtime::Builder::new_multi_thread()
    .on_task_spawn(|meta| {
        println!("Task {} spawned at {:?}", meta.id(), meta.spawned_at());
    })
    .on_task_terminate(|meta| {
        println!("Task {} terminated", meta.id());
    })
    .build()
    .unwrap();
```

---

## 8 与 tokio-console 的集成

`tokio-console` 是基于 `RuntimeMetrics` 和 `tracing` 的可视化调试工具：

```mermaid
graph TD
    subgraph TOKIO_CONSOLE["tokio-console 架构"]
        TC1["tokio-console 客户端\n  (终端 UI)"]
        TC2["console-subscriber\n  (tracing subscriber)"]
        TC3["Tokio 运行时\n  (tracing 插桩)"]
        TC1 -->|"gRPC"| TC2
        TC2 -->|"tracing events"| TC3
    end
```

**启用方式**：

```toml
[dependencies]
console-subscriber = "0.4"
```

```rust
fn main() {
    console_subscriber::init();  // 替换默认的 tracing subscriber
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async { ... });
}
```

tokio-console 通过 `tracing` 的 `task` span 追踪每个任务的生命周期，显示：
- 任务 ID、spawn 位置
- 当前状态（running/idle/scheduled）
- poll 次数、总 poll 时间
- waker 调用次数

---

## 9 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `RuntimeMetrics` 结构体 | `runtime/metrics/runtime.rs:20` |
| `RuntimeMetrics::num_workers` | `runtime/metrics/runtime.rs:48` |
| `RuntimeMetrics::worker_poll_count` | `runtime/metrics/runtime.rs:820` |
| `MetricsBatch` 结构体 | `runtime/metrics/batch.rs:10` |
| `MetricsBatch::submit` | `runtime/metrics/batch.rs:~100` |
| `WorkerMetrics` 结构体 | `runtime/metrics/worker.rs:20` |
| `WorkerMetrics` 128 字节对齐 | `runtime/metrics/worker.rs:19` |
| `SchedulerMetrics` | `runtime/metrics/scheduler.rs` |
| task_hooks spawn | `runtime/task/harness.rs:~120` |
| task_hooks terminate | `runtime/task/harness.rs:356-365` |
