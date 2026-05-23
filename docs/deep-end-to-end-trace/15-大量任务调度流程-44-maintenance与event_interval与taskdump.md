# 15 大量任务调度流程 — 44 maintenance、event_interval 与 taskdump

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 Worker 的定期维护机制：`maintenance()` 的触发条件（`event_interval`）、`park_yield` 零超时 park、关闭信号检测（`is_shutdown`）、taskdump 追踪信号（`is_traced`），以及 1000 任务场景下的维护频率分析。

---

## 1 maintenance 的触发条件

源码：`scheduler/multi_thread/worker.rs:787-809`

```rust
fn maintenance(&self, mut core: Box<Core>) -> Box<Core> {
    if core.tick % self.worker.handle.shared.config.event_interval == 0 {
        // 每隔 event_interval 个 tick 执行一次维护
        core.stats.end_processing_scheduled_tasks();
        core = self.park_yield(core);      // 零超时 park
        core.maintenance(&self.worker);    // 检查关闭/追踪信号
        core.stats.start_processing_scheduled_tasks();
    }
    core
}
```

**`event_interval` 的默认值**：

```rust
// runtime/builder.rs
pub(crate) const DEFAULT_EVENT_INTERVAL: u32 = 61;
```

每 61 个 tick 执行一次维护。这个值与 `global_queue_interval` 的默认值相同（61），确保两者大致同步。

---

## 2 park_yield：零超时 park

源码：`worker.rs:850-870`

```mermaid
graph TD
    PY["park_yield(core)"] --> TakeDriver["driver = core.driver.take()\n取出 I/O 驱动器"]
    TakeDriver --> ParkTimeout["driver.park_timeout(rt_handle, Duration::ZERO)\n= epoll_wait(timeout=0)\n立即返回，但处理所有待处理事件"]
    ParkTimeout --> ProcessIO["处理 I/O 事件\n处理到期定时器\n唤醒相关任务"]
    ProcessIO --> PutDriver["core.driver = Some(driver)\n放回驱动器"]
    PutDriver --> DeferWake["cx.defer.wake()\n唤醒 yield_now 产生的延迟任务"]
    DeferWake --> RetCore["返回 core"]
```

**零超时 park 的作用**：

```
epoll_wait(timeout=0) 立即返回，但会处理：
  1. 所有已就绪的 I/O 事件（EPOLLIN/EPOLLOUT）
  2. 所有已到期的定时器（Timer::process_at_time）
  3. 信号事件（SIGCHLD 等）

效果：在不真正休眠的情况下，让 I/O 驱动器"呼吸"一次
```

---

## 3 Core::maintenance：检查关闭和追踪信号

源码：`worker.rs:1266-1310`

```rust
fn maintenance(&mut self, worker: &Worker) {
    // 检查关闭信号
    if !self.is_shutdown {
        let synced = worker.handle.shared.synced.lock();
        self.is_shutdown = worker.inject().is_closed(&synced.inject);
    }

    // 检查 taskdump 追踪信号
    if !self.is_traced {
        self.is_traced = worker.handle.shared.trace_status.trace_requested();
    }
}
```

### 3.1 is_shutdown 检测

```mermaid
graph TD
    CheckShutdown["is_shutdown 检测"] --> LockSynced["synced.lock()"]
    LockSynced --> CheckClosed{"inject.is_closed(synced)?"}
    CheckClosed -->|"是（运行时已关闭）"| SetShutdown["is_shutdown = true"]
    CheckClosed -->|"否"| Continue["继续执行"]
    SetShutdown --> ExitLoop["主循环检测到 is_shutdown\n退出循环\n执行 pre_shutdown()"]
```

**关闭信号的传播路径**：

```
Runtime::drop()
  → Handle::shutdown()
  → inject.close(synced)  ← 设置 is_closed = true
  → notify_all()          ← 唤醒所有 worker

每个 worker 在 maintenance() 中：
  inject.is_closed() → true
  is_shutdown = true

主循环：
  while !core.is_shutdown { ... }
  → 退出循环
  → pre_shutdown() → close_and_shutdown_all()
```

### 3.2 is_traced 检测（taskdump）

```mermaid
graph TD
    CheckTraced["is_traced 检测"] --> CheckStatus{"trace_status.trace_requested()?"}
    CheckStatus -->|"是（有 taskdump 请求）"| SetTraced["is_traced = true"]
    CheckStatus -->|"否"| Continue2["继续执行"]
    SetTraced --> TraceCore["主循环检测到 is_traced\n调用 handle.trace_core(core)\n执行任务追踪（taskdump）"]
    TraceCore --> ClearTraced["is_traced = false\n继续正常执行"]
```

---

## 4 event_interval 与 global_queue_interval 的关系

```mermaid
graph TD
    subgraph TICK["每个 tick 的操作"]
        T1["tick += 1"]
        T2{"tick % event_interval == 0?"}
        T3["maintenance():\n  park_yield（处理 I/O）\n  检查关闭/追踪信号"]
        T4{"tick % global_queue_interval == 0?"}
        T5["检查全局注入队列\n取出任务批量放入本地队列"]
        T1 --> T2
        T2 -->|"是"| T3
        T2 -->|"否"| T4
        T3 --> T4
        T4 -->|"是"| T5
        T4 -->|"否"| NEXT["执行下一个任务"]
        T5 --> NEXT
    end
```

**两个间隔的默认值都是 61**，但含义不同：
- `event_interval`：固定值，控制 I/O 驱动器的"呼吸"频率
- `global_queue_interval`：动态值（EWMA 调整），控制全局队列检查频率

---

## 5 taskdump：运行时任务快照

taskdump 是 `tokio_unstable` 特性，允许在运行时获取所有任务的调用栈快照：

```rust
// 请求 taskdump
let dump = handle.dump().await;
for task in dump.tasks().iter() {
    let trace = task.trace();
    println!("Task {}: {}", task.id(), trace);
}
```

### 5.1 taskdump 的工作原理

```mermaid
graph TD
    Dump["handle.dump().await"] --> SetTraceFlag["trace_status.request_trace()\n设置全局追踪标志"]
    SetTraceFlag --> NotifyAll["notify_all()\n唤醒所有 worker"]
    NotifyAll --> WorkerDetect["每个 worker 在 maintenance() 中:\n  is_traced = true"]
    WorkerDetect --> TraceCore["handle.trace_core(core)\n  暂停执行\n  收集所有任务的调用栈"]
    TraceCore --> CollectTraces["将追踪结果发送给 dump() 调用者"]
    CollectTraces --> ClearFlag["trace_status.clear()\n清除追踪标志"]
    ClearFlag --> Resume["worker 继续正常执行"]
```

### 5.2 trace_core 的实现

```rust
fn trace_core(&self, mut core: Box<Core>) -> Box<Core> {
    // 暂停 LIFO 优化（追踪期间不使用 LIFO）
    core.lifo_enabled = false;

    // 收集所有任务的追踪信息
    let mut tasks = Vec::new();
    self.worker.handle.shared.owned.for_each(|task| {
        // 对每个任务执行追踪（获取调用栈）
        if let Some(trace) = task.trace() {
            tasks.push(trace);
        }
    });

    // 发送追踪结果
    self.worker.handle.shared.trace_status.submit(tasks);

    // 清除追踪标志
    core.is_traced = false;
    core
}
```

---

## 6 数据结构变化：1000 任务场景下的 maintenance

### 6.1 正常执行阶段

```
Worker[0] 执行 1000 个任务：
  tick=1:  执行 T0
  tick=2:  执行 T1
  ...
  tick=61: 执行 T60
    → tick % event_interval(61) == 0
    → maintenance():
        park_yield():
          epoll_wait(timeout=0)
          处理 I/O 事件（若有）
          defer.wake()（唤醒 yield_now 任务）
        Core::maintenance():
          inject.is_closed()? → false（未关闭）
          trace_requested()? → false（无追踪请求）
  tick=62: 执行 T61
  ...
  tick=122: 执行 T121
    → 第 2 次 maintenance()
  ...
```

**maintenance 频率**：每 61 个任务执行一次，1000 个任务约执行 16 次 maintenance。

### 6.2 关闭阶段

```
Runtime::drop() 触发：
  inject.close()
  notify_all()

Worker[0] 被唤醒，执行 maintenance()：
  Core::maintenance():
    inject.is_closed()? → true
    is_shutdown = true

主循环：
  while !core.is_shutdown { ... }
  → is_shutdown = true，退出循环

Worker[0] 执行 pre_shutdown()：
  close_and_shutdown_all(start=rand_shard)
  取消所有剩余任务
```

### 6.3 taskdump 阶段

```
用户调用 handle.dump().await：
  trace_status.request_trace()
  notify_all()

Worker[0] 在 maintenance() 中：
  is_traced = true

主循环：
  if core.is_traced:
    core = handle.trace_core(core)
    → 收集所有 1000 个任务的调用栈
    → 发送给 dump() 调用者
    → is_traced = false

Worker[0] 继续正常执行
```

---

## 7 event_interval 的配置

```rust
// 用户可以自定义 event_interval
let rt = tokio::runtime::Builder::new_multi_thread()
    .event_interval(31)  // 每 31 个 tick 执行一次维护（更频繁的 I/O 处理）
    .build()
    .unwrap();
```

**调整建议**：
- 减小 `event_interval`：更频繁处理 I/O 事件，降低 I/O 延迟，但增加维护开销
- 增大 `event_interval`：减少维护开销，提高 CPU 密集型任务的吞吐量，但增加 I/O 延迟

---

## 8 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `Context::maintenance` | `scheduler/multi_thread/worker.rs:787-809` |
| `park_yield` | `scheduler/multi_thread/worker.rs:850-870` |
| `Core::maintenance` | `scheduler/multi_thread/worker.rs:1266-1310` |
| `Core::tick` | `scheduler/multi_thread/worker.rs:1070-1072` |
| `DEFAULT_EVENT_INTERVAL = 61` | `runtime/builder.rs` |
| `event_interval` 配置 | `runtime/builder.rs` |
| `is_shutdown` 字段 | `scheduler/multi_thread/worker.rs:159` |
| `is_traced` 字段 | `scheduler/multi_thread/worker.rs:162` |
| `trace_core` | `scheduler/multi_thread/worker.rs:~870` |
| `trace_status` | `scheduler/multi_thread/trace.rs` |
