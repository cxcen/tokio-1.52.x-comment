# 15 大量任务调度流程 — 21 任务取消与 AbortHandle 机制

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 Tokio 任务取消的完整机制：`AbortHandle::abort()` 如何通过 `CANCELLED` 位协调异步取消、`remote_abort` vs `shutdown` 的区别、取消时的 Future drop 与 JoinError 生成，以及 1000 任务场景下的批量取消。

---

## 1 取消的两条路径

```mermaid
graph TD
    subgraph PATH1["路径 1：用户主动取消 (AbortHandle::abort)"]
        A1["handle.abort()\n= raw.remote_abort()"]
        A2["state.transition_to_notified_and_cancel()\n设置 CANCELLED 位"]
        A3["任务重新入队\n下次 poll 时执行取消逻辑"]
        A1 --> A2 --> A3
    end

    subgraph PATH2["路径 2：运行时关闭 (shutdown)"]
        B1["OwnedTasks::close_and_shutdown_all()"]
        B2["task.shutdown()\n= Harness::shutdown()"]
        B3["state.transition_to_shutdown()\n设置 CANCELLED 位\n若 Idle 则直接转为 Running"]
        B4["cancel_task(core)\n直接 drop Future，存储 JoinError"]
        B1 --> B2 --> B3 --> B4
    end
```

**关键区别**：
- `remote_abort`：异步取消，通过调度器间接执行（必须在正确线程上执行，支持 non-Send 任务）
- `shutdown`：同步取消，直接在当前线程执行（仅用于运行时关闭，任务已不再运行）

---

## 2 CANCELLED 位的语义

源码：`tokio/src/runtime/task/state.rs:53`

```rust
const CANCELLED: usize = 0b100_000;  // bit 5
```

`CANCELLED` 位是一个"请求取消"标志，设置后不可清除。它与其他状态位的交互：

```
CANCELLED=1 + RUNNING=1：
  任务正在 poll 中，poll 完成后检测到 CANCELLED，执行取消逻辑

CANCELLED=1 + RUNNING=0 + NOTIFIED=0（Idle）：
  remote_abort 会设置 NOTIFIED=1，将任务重新入队
  下次 poll 时 transition_to_running 检测到 CANCELLED，执行取消逻辑

CANCELLED=1 + COMPLETE=1：
  任务已完成，取消无效（忽略）

CANCELLED=1 + NOTIFIED=1（已在队列中）：
  任务已在队列中，无需再次入队
  下次 poll 时会检测到 CANCELLED
```

---

## 3 AbortHandle::abort() 完整流程

源码：`tokio/src/runtime/task/abort.rs:45`

```mermaid
graph TD
    Abort["AbortHandle::abort()"] --> RemoteAbort["raw.remote_abort()\n= Harness::remote_abort()"]
    RemoteAbort --> TTNAC["state.transition_to_notified_and_cancel()"]

    TTNAC --> Check1{"is_cancelled() or is_complete()?"}
    Check1 -->|"是"| NoOp["无操作（幂等）"]
    Check1 -->|"否"| Check2{"is_running()?"}

    Check2 -->|"是（任务正在 poll）"| SetBoth["set_notified()\nset_cancelled()\n返回 false（不需要入队）"]
    SetBoth --> RunningNote["运行中的线程 poll 完成后\n检测到 CANCELLED 位\n执行取消逻辑"]

    Check2 -->|"否（任务 Idle）"| SetCancelled["set_cancelled()"]
    SetCancelled --> Check3{"is_notified()?"}
    Check3 -->|"是（已在队列）"| AlreadyQueued["返回 false（已在队列，无需再次入队）"]
    Check3 -->|"否（不在队列）"| SetNotified["set_notified()\nref_inc（为新 Notified 准备）\n返回 true"]
    SetNotified --> Schedule["self.schedule()\n将任务推入运行队列"]
```

### 取消时的引用计数变化

```
abort() 调用前：
  ref = 3 (OwnedTasks + JoinHandle + ScheduledIo.waker)
  CANCELLED=0, NOTIFIED=0, RUNNING=0 (Idle)

transition_to_notified_and_cancel():
  set_cancelled()
  set_notified()
  ref_inc()  ← 为新 Notified 准备
  ref = 4

self.schedule(Notified):
  Notified 持有引用 #4
  任务推入 run queue

abort() 返回后：
  ref = 4 (OwnedTasks + JoinHandle + ScheduledIo.waker + Notified)
  CANCELLED=1, NOTIFIED=1
```

---

## 4 取消时的 poll 执行

当被取消的任务被 worker 取出并 poll 时：

```mermaid
graph TD
    Poll["Harness::poll_inner()"] --> TTR["state.transition_to_running()"]
    TTR --> Check{"TransitionToRunning 结果?"}

    Check -->|"Cancelled\n(CANCELLED=1 且 Idle→Running)"| CancelPath["cancel_task(core)\n直接取消，不 poll Future"]
    Check -->|"Success\n(正常转换)"| PollFuture["poll_future(core, cx)\n执行 Future::poll"]

    PollFuture --> TTI["state.transition_to_idle()"]
    TTI --> Check2{"TransitionToIdle 结果?"}
    Check2 -->|"Cancelled\n(poll 期间 CANCELLED 被设置)"| CancelPath2["cancel_task(core)\n取消"]
    Check2 -->|"Ok/OkNotified"| Normal["正常继续"]

    CancelPath --> Complete["complete()\n存储 JoinError::cancelled\n唤醒 JoinHandle"]
    CancelPath2 --> Complete
```

### cancel_task 的实现

源码：`harness.rs:493-499`

```rust
fn cancel_task<T: Future, S: Schedule>(core: &Core<T, S>) {
    let res = panic::catch_unwind(panic::AssertUnwindSafe(|| {
        core.drop_future_or_output();  // drop Future 本体
    }));

    // 将 drop 结果转换为 JoinError
    // - Ok(()) → JoinError::cancelled(task_id)
    // - Err(panic) → JoinError::panic(task_id, panic)
    core.store_output(Err(panic_result_to_join_error(core.task_id, res)));
}
```

**取消时的 Stage 变化**：

```
Stage::Running(my_future)   ← Future 本体
    ↓ cancel_task: drop_future_or_output()
Stage::Finished(Err(JoinError::cancelled))  ← 取消错误
    ↓ JoinHandle::poll 取走
Stage::Consumed
```

---

## 5 JoinHandle 收到取消结果

```rust
// JoinHandle::poll 返回
Poll::Ready(Err(JoinError::cancelled(task_id)))

// 用户代码
match handle.await {
    Ok(result) => { /* 正常完成 */ }
    Err(e) if e.is_cancelled() => { /* 任务被取消 */ }
    Err(e) => { /* 任务 panic */ }
}
```

---

## 6 数据结构变化追踪：abort() 完整过程

### 6.1 初始状态（任务等待 I/O）

```
Task A (state)
  ref=3, RUNNING=0, NOTIFIED=0, COMPLETE=0
  CANCELLED=0, JOIN_INTEREST=1, JOIN_WAKER=0

ScheduledIo (fd=5)
  waiters.reader: Some(Waker { data: task_a_header })

Run Queue: []
```

### 6.2 abort() 调用

```
handle.abort()
→ raw.remote_abort()
→ transition_to_notified_and_cancel():
    CANCELLED: 0 → 1
    NOTIFIED:  0 → 1
    ref:       3 → 4  (ref_inc)
→ self.schedule(Notified)
→ schedule_task(notified, is_yield=false)
→ 推入 run queue

Task A (state)
  ref=4, RUNNING=0, NOTIFIED=1, COMPLETE=0
  CANCELLED=1, JOIN_INTEREST=1, JOIN_WAKER=0

Run Queue: [Notified(task_a)]  ← 持有引用 #4
ScheduledIo (fd=5)
  waiters.reader: Some(Waker { ... })  ← 仍存在！
  (ScheduledIo 的 waker 持有引用 #3)
```

**注意**：`ScheduledIo` 中的 waker 仍然存在。当 I/O 事件到来时，`wake_by_val` 会被调用，但 `transition_to_notified_by_val` 会检测到 `NOTIFIED=1`（已通知），直接 `ref_dec` 消费 waker 引用，不会重复入队。

### 6.3 Worker 取出任务，执行取消逻辑

```
Worker 取出 Notified(task_a):
  transition_to_running():
    ref: 4 → 3 (消费 Notified 引用)
    NOTIFIED: 1 → 0
    RUNNING: 0 → 1
    is_cancelled()? → Yes
    → TransitionToRunning::Cancelled

Harness::poll_inner():
  → cancel_task(core)
    drop_future_or_output()  ← drop Future 本体（含 I/O 状态）
    store_output(Err(JoinError::cancelled))

complete():
  transition_to_complete():
    RUNNING: 1 → 0
    COMPLETE: 0 → 1
  JOIN_WAKER=0 → 无 waker 需要唤醒
  release() → OwnedTasks::remove(task_a)
    ref: 3 → 2 (消费 OwnedTasks 引用)

Task A (state)
  ref=2, RUNNING=0, COMPLETE=1
  CANCELLED=1, JOIN_INTEREST=1, JOIN_WAKER=0
  stage: Finished(Err(JoinError::cancelled))
```

### 6.4 JoinHandle 读取取消结果

```
JoinHandle::poll(cx):
  try_read_output():
    is_complete()? → Yes
    take_output() → Err(JoinError::cancelled)
  返回 Poll::Ready(Err(JoinError::cancelled))

JoinHandle drop:
  drop_join_handle_slow():
    清除 JOIN_INTEREST
    ref: 2 → 1 (消费 JoinHandle 引用)

ScheduledIo waker drop（I/O 事件到来时）:
  wake_by_val():
    transition_to_notified_by_val():
      COMPLETE=1 → ref_dec（消费 waker 引用）
      ref: 1 → 0 → dealloc()
```

---

## 7 remote_abort vs shutdown 的详细对比

| 特性 | `remote_abort` | `shutdown` |
|------|---------------|-----------|
| 调用者 | 用户代码（`AbortHandle::abort`） | 运行时关闭（`OwnedTasks::close_and_shutdown_all`） |
| 执行方式 | 异步（通过调度器） | 同步（直接在当前线程） |
| non-Send 任务 | ✅ 安全（通过调度器保证线程） | ✅ 安全（关闭时在正确线程） |
| 任务状态要求 | 任意状态 | 通常是 Idle（关闭时） |
| 引用计数 | 需要 ref_inc（为 Notified 准备） | 直接执行，不需要 Notified |
| 取消时机 | 下次被 poll 时 | 立即（同步） |

### shutdown 的实现

源码：`harness.rs:245-258`

```rust
pub(super) fn shutdown(self) {
    if !self.state().transition_to_shutdown() {
        // 任务正在运行（RUNNING=1），运行中的线程会检测到 CANCELLED 位
        // 无需额外操作，直接返回
        return;
    }

    // 成功转换为 Running（任务之前处于 Idle）
    // 直接在当前线程执行取消逻辑
    cancel_task(self.core());
    self.complete();
}
```

---

## 8 取消期间的 panic 处理

`cancel_task` 使用 `catch_unwind` 捕获 Future drop 时的 panic：

```rust
fn cancel_task<T: Future, S: Schedule>(core: &Core<T, S>) {
    let res = panic::catch_unwind(panic::AssertUnwindSafe(|| {
        core.drop_future_or_output();  // Future drop 可能 panic
    }));

    core.store_output(Err(panic_result_to_join_error(core.task_id, res)));
}

fn panic_result_to_join_error(task_id: Id, res: Result<(), Box<dyn Any + Send>>) -> JoinError {
    match res {
        Ok(()) => JoinError::cancelled(task_id),   // 正常取消
        Err(panic) => JoinError::panic(task_id, panic),  // drop 时 panic
    }
}
```

**为什么需要 catch_unwind？**

Future 的 `Drop` 实现可能 panic（例如，drop 一个持有 `MutexGuard` 的 Future，而 Mutex 已被 poison）。若不捕获，panic 会 unwind 到调度器，破坏运行时状态。

---

## 9 1000 任务场景：批量取消

```mermaid
graph TD
    subgraph BATCH_CANCEL["运行时关闭：批量取消 500 个等待 I/O 的任务"]
        BC1["OwnedTasks::close_and_shutdown_all(start)"]
        BC2["closed.store(true, Release)\n防止新任务绑定"]
        BC3["4 个 worker 并行:\n  for shard in shards:\n    while let Some(task) = shard.pop_back():\n      task.shutdown()"]
        BC4["每个 task.shutdown():\n  transition_to_shutdown()\n  cancel_task(core)\n  complete()\n  wake JoinHandle (若存在)"]
        BC1 --> BC2 --> BC3 --> BC4
    end
```

**并行取消的效率**：

```
500 个任务，16 个分片，4 个 worker 并行：
  每个 worker 处理约 125 个任务
  每个任务：
    1 次 CAS（transition_to_shutdown）
    1 次 drop（Future 本体）
    1 次 store（JoinError）
    1 次 wake（若 JoinHandle 存在）

总操作：500 × 4 = 2000 次原子操作
并行度：4（4 个 worker 同时执行）
实际耗时：约 500/4 = 125 个任务的串行时间
```

---

## 10 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `AbortHandle::abort` | `runtime/task/abort.rs:45-47` |
| `Harness::remote_abort` | `runtime/task/harness.rs:126-132` |
| `Harness::shutdown` | `runtime/task/harness.rs:245-258` |
| `cancel_task` | `runtime/task/harness.rs:493-499` |
| `transition_to_notified_and_cancel` | `runtime/task/state.rs:327-350` |
| `transition_to_shutdown` | `runtime/task/state.rs:355-372` |
| `CANCELLED` 常量 | `runtime/task/state.rs:53` |
| `is_cancelled` | `runtime/task/state.rs:591-593` |
| `JoinError::cancelled` | `runtime/task/error.rs` |
| `panic_result_to_join_error` | `runtime/task/harness.rs:503-510` |
