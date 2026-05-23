# 15 大量任务调度流程 — 16 Stats 自适应调度统计与 global_queue_interval 动态调整

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 `Stats` 结构体如何通过 EWMA（指数加权移动平均）动态调整 `global_queue_interval`，使调度器在不同负载下自动平衡本地队列吞吐量与全局队列公平性。

---

## 1 问题背景：global_queue_interval 的两难困境

Worker 每隔 `global_queue_interval` 个 tick 检查一次全局注入队列（inject queue）。这个间隔值的选择存在权衡：

```mermaid
graph TD
    subgraph SMALL["间隔太小（如 1）"]
        S1["每个 tick 都检查全局队列"]
        S1 --> S2["频繁加锁 synced.lock()"]
        S2 --> S3["锁竞争严重\n吞吐量下降"]
    end

    subgraph LARGE["间隔太大（如 1000）"]
        L1["很少检查全局队列"]
        L1 --> L2["全局队列任务长时间等待"]
        L2 --> L3["任务饥饿\n延迟增加"]
    end

    subgraph ADAPTIVE["自适应（Stats 动态调整）"]
        A1["根据任务平均 poll 时间\n动态计算间隔"]
        A1 --> A2["目标：每 200μs 检查一次全局队列"]
        A2 --> A3["短任务 → 大间隔\n长任务 → 小间隔"]
    end
```

**目标**：无论任务 poll 时间长短，都保证大约每 200μs 检查一次全局队列。

---

## 2 Stats 数据结构

源码：`tokio/src/runtime/scheduler/multi_thread/stats.rs:7-27`

```mermaid
graph TD
    Stats["Stats (per-worker)"] --> Batch["batch: MetricsBatch\n  (上报给用户的运行时指标)"]
    Stats --> StartAt["processing_scheduled_tasks_started_at: Instant\n  本轮任务处理开始时间"]
    Stats --> PollCount["tasks_polled_in_batch: usize\n  本轮已 poll 的任务数"]
    Stats --> EWMA["task_poll_time_ewma: f64\n  任务平均 poll 时间 (纳秒)\n  指数加权移动平均"]
```

### 关键常量

```rust
// 每次 poll 时间的 EWMA 权重（新值占 10%，历史值占 90%）
const TASK_POLL_TIME_EWMA_ALPHA: f64 = 0.1;

// 目标：每 200μs 检查一次全局队列
const TARGET_GLOBAL_QUEUE_INTERVAL: f64 = 200_000.0;  // 200μs in ns

// 间隔上限：127（防止全局队列饥饿）
const MAX_TASKS_POLLED_PER_GLOBAL_QUEUE_INTERVAL: u32 = 127;

// 间隔默认值：61（历史默认值，用于初始化 EWMA）
const TARGET_TASKS_POLLED_PER_GLOBAL_QUEUE_INTERVAL: u32 = 61;
```

---

## 3 EWMA 计算：动态调整 global_queue_interval

源码：`stats.rs:55-120`

### 3.1 初始化

```rust
// 初始 EWMA = 目标间隔 / 目标任务数 = 200μs / 61 ≈ 3.28μs/task
let task_poll_time_ewma =
    TARGET_GLOBAL_QUEUE_INTERVAL / TARGET_TASKS_POLLED_PER_GLOBAL_QUEUE_INTERVAL as f64;
```

初始假设每个任务 poll 约 3.28μs，对应 `global_queue_interval = 61`。

### 3.2 每轮任务处理结束时更新 EWMA

源码：`stats.rs:92-120`

```rust
pub(crate) fn end_processing_scheduled_tasks(&mut self) {
    let now = Instant::now();
    let elapsed = now - self.processing_scheduled_tasks_started_at;
    let num_polls = self.tasks_polled_in_batch;

    self.batch.end_processing_scheduled_tasks(now);

    if num_polls > 0 {
        // 本轮平均 poll 时间（纳秒）
        let mean_poll_duration = elapsed / num_polls as u32;
        let mean_poll_duration_ns = mean_poll_duration.as_nanos() as f64;

        // EWMA 更新：新值 = alpha * 本轮均值 + (1-alpha) * 历史均值
        let weighted_alpha = TASK_POLL_TIME_EWMA_ALPHA;
        self.task_poll_time_ewma = weighted_alpha * mean_poll_duration_ns
            + (1.0 - weighted_alpha) * self.task_poll_time_ewma;
    }

    self.tasks_polled_in_batch = 0;
}
```

### 3.3 计算新的 global_queue_interval

源码：`stats.rs:55-68`

```rust
pub(crate) fn tuned_global_queue_interval(&self, config: &Config) -> u32 {
    // 若用户手动配置了间隔，直接使用
    if let Some(configured) = config.global_queue_interval {
        return configured;
    }

    // 根据 EWMA 计算：目标间隔 / 平均 poll 时间
    let interval = TARGET_GLOBAL_QUEUE_INTERVAL / self.task_poll_time_ewma;

    // 限制在 [1, MAX] 范围内
    u32::try_from(interval as u64)
        .unwrap_or(MAX_TASKS_POLLED_PER_GLOBAL_QUEUE_INTERVAL)
        .clamp(1, MAX_TASKS_POLLED_PER_GLOBAL_QUEUE_INTERVAL)
}
```

### 3.4 EWMA 计算示例

```
场景 A：CPU 密集型任务（每个任务 poll 约 1ms）

  初始 EWMA = 3.28μs
  第 1 轮：poll 10 个任务，耗时 10ms → 均值 = 1000μs
    EWMA = 0.1 × 1000 + 0.9 × 3.28 = 100 + 2.95 = 102.95μs
    interval = 200 / 102.95 ≈ 1.94 → clamp → 1
  第 2 轮：均值仍 1000μs
    EWMA = 0.1 × 1000 + 0.9 × 102.95 = 100 + 92.66 = 192.66μs
    interval = 200 / 192.66 ≈ 1.04 → clamp → 1
  稳定后：interval = 1（每个 tick 都检查全局队列）

场景 B：I/O 密集型任务（每个任务 poll 约 1μs）

  初始 EWMA = 3.28μs
  第 1 轮：poll 100 个任务，耗时 100μs → 均值 = 1μs
    EWMA = 0.1 × 1 + 0.9 × 3.28 = 0.1 + 2.95 = 3.05μs
    interval = 200 / 3.05 ≈ 65.6 → clamp → 65
  稳定后：interval ≈ 200（每 200 个 tick 检查一次全局队列）
```

---

## 4 Stats 的生命周期

```mermaid
graph TD
    subgraph TICK["每个 tick 的 Stats 更新"]
        T1["core.tick()\n  tick += 1\n  tasks_polled_in_batch += 1"]
        T1 --> T2{"tick % global_queue_interval == 0?"}
        T2 -->|"是"| T3["检查全局队列\n取出任务批量放入本地队列"]
        T2 -->|"否"| T4["跳过全局队列检查"]
    end

    subgraph BATCH["每轮任务处理的 Stats 更新"]
        B1["start_processing_scheduled_tasks()\n  记录开始时间\n  tasks_polled_in_batch = 0"]
        B1 --> B2["执行若干任务\n  每次 run_task 后 tasks_polled_in_batch += 1"]
        B2 --> B3["end_processing_scheduled_tasks()\n  计算本轮均值\n  更新 EWMA\n  重置计数器"]
        B3 --> B4["tuned_global_queue_interval()\n  根据新 EWMA 计算新间隔\n  更新 core.global_queue_interval"]
    end

    subgraph PARK["park 后的 Stats 更新"]
        P1["park() 返回\n  start_processing_scheduled_tasks()\n  重新开始计时"]
    end
```

### 何时更新 global_queue_interval

源码：`worker.rs:1080-1134`（`next_task` 函数）

```rust
fn next_task(&mut self, worker: &Worker) -> Option<Notified> {
    let tick = self.tick;

    // 定期检查全局队列
    if tick % self.global_queue_interval == 0 {
        // 从全局队列批量取任务
        worker.handle.next_remote_task_batch(self)
            .or_else(|| self.next_local_task())
    } else {
        // 优先本地队列
        let task = self.next_local_task();
        if task.is_some() {
            return task;
        }
        // 本地队列空时也检查全局队列
        worker.handle.next_remote_task_batch(self)
    }
}
```

`global_queue_interval` 在每次 `park` 返回后（`start_processing_scheduled_tasks`）和每轮任务处理结束后（`end_processing_scheduled_tasks`）重新计算。

---

## 5 MetricsBatch：上报给用户的运行时指标

`Stats` 内部的 `MetricsBatch` 负责收集并上报 `RuntimeMetrics`（通过 `tokio_unstable` feature 暴露）：

```mermaid
graph TD
    MB["MetricsBatch (per-worker)"] --> WM["WorkerMetrics (Arc, 共享)\n  park_count: AtomicU64\n  noop_count: AtomicU64\n  steal_count: AtomicU64\n  steal_operations: AtomicU64\n  poll_count: AtomicU64\n  poll_count_on_steal: AtomicU64\n  overflow_count: AtomicU64\n  busy_duration_total: AtomicU64\n  local_schedule_count: AtomicU64\n  mean_poll_time: AtomicU64"]
    MB --> RM["RuntimeMetrics (用户 API)\n  handle.metrics().worker_poll_count(i)\n  handle.metrics().worker_busy_duration(i)\n  handle.metrics().worker_steal_count(i)\n  ..."]
```

**批量提交**：`MetricsBatch` 在本地累积计数，定期（每次 `submit`）原子地提交到 `WorkerMetrics`，减少原子操作频率。

---

## 6 1000 任务场景下的 Stats 变化追踪

### 6.1 启动阶段（I/O 密集型任务）

```
初始状态（4 个 worker）：
  Worker[0].stats:
    task_poll_time_ewma: 3.28μs  (初始值)
    global_queue_interval: 61    (初始值)
    tasks_polled_in_batch: 0

Worker[0] 从注入队列取出 128 个任务，开始执行：
  start_processing_scheduled_tasks()
    processing_scheduled_tasks_started_at = now

执行 61 个任务（每个约 2μs，总耗时约 122μs）：
  tasks_polled_in_batch: 0 → 61
  tick: 0 → 61

tick=61，检查全局队列（global_queue_interval=61）：
  从注入队列再取若干任务

继续执行到本地队列空：
  end_processing_scheduled_tasks()
    elapsed = 200μs（假设）
    num_polls = 100
    mean_poll_duration = 2μs
    EWMA = 0.1 × 2 + 0.9 × 3.28 = 0.2 + 2.95 = 3.15μs
    新 global_queue_interval = 200 / 3.15 ≈ 63
```

### 6.2 稳定运行阶段（EWMA 收敛）

```
经过若干轮后，EWMA 收敛到真实均值：

I/O 密集型（均值 2μs）：
  EWMA → 2μs
  global_queue_interval → 200 / 2 = 100

CPU 密集型（均值 500μs）：
  EWMA → 500μs
  global_queue_interval → 200 / 500 = 0.4 → clamp → 1

混合型（均值 10μs）：
  EWMA → 10μs
  global_queue_interval → 200 / 10 = 20
```

### 6.3 负载突变时的自适应

```
场景：系统从 I/O 密集切换到 CPU 密集

t=0: EWMA = 2μs, interval = 100
t=1: 突然出现 CPU 密集任务，均值变为 1000μs
  EWMA = 0.1 × 1000 + 0.9 × 2 = 100 + 1.8 = 101.8μs
  interval = 200 / 101.8 ≈ 1.96 → 1

t=2: 均值仍 1000μs
  EWMA = 0.1 × 1000 + 0.9 × 101.8 = 100 + 91.6 = 191.6μs
  interval = 200 / 191.6 ≈ 1.04 → 1

t=3: 均值仍 1000μs
  EWMA = 0.1 × 1000 + 0.9 × 191.6 = 100 + 172.4 = 272.4μs
  interval = 200 / 272.4 ≈ 0.73 → clamp → 1

→ 约 3 轮后稳定在 interval=1，每个 tick 都检查全局队列
  确保 CPU 密集任务不会饿死全局队列中的任务
```

---

## 7 EWMA 的优缺点

| 优点 | 缺点 |
|------|------|
| 平滑噪声，避免单次异常值影响 | 对突变响应有延迟（约 1/alpha = 10 轮） |
| 计算简单，无需历史数据存储 | alpha 值是经验值，不一定最优 |
| 自动适应不同负载特征 | 混合负载时可能在两个极端间震荡 |

**alpha = 0.1 的含义**：新值权重 10%，历史权重 90%。约需 `ln(0.01) / ln(0.9) ≈ 44` 轮才能让旧值影响降至 1% 以下。这意味着 EWMA 对负载变化的响应较慢，但对噪声的抵抗力强。

---

## 8 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `Stats` 结构体 | `scheduler/multi_thread/stats.rs:7-27` |
| 关键常量 | `scheduler/multi_thread/stats.rs:29-39` |
| `Stats::new` | `scheduler/multi_thread/stats.rs:41-50` |
| `tuned_global_queue_interval` | `scheduler/multi_thread/stats.rs:55-68` |
| `end_processing_scheduled_tasks` | `scheduler/multi_thread/stats.rs:92-120` |
| `start_processing_scheduled_tasks` | `scheduler/multi_thread/stats.rs:85-91` |
| `inc_local_schedule_count` | `scheduler/multi_thread/stats.rs:81-84` |
| `MetricsBatch` | `runtime/metrics/batch.rs` |
| `WorkerMetrics` | `runtime/metrics/worker.rs` |
| `next_task` (使用 interval) | `scheduler/multi_thread/worker.rs:1080-1134` |
