# 15 大量任务调度流程 — 05 任务状态机与 Waker 唤醒路径

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇追踪任务从 `poll` 返回 `Pending` 到 Waker 被调用、再到任务重新入队的完整路径，分析 `state` 原子位域如何协调并发访问。

---

## 1 状态位域布局

源码：`tokio/src/runtime/task/state.rs` 第 1–73 行

任务的所有状态信息压缩在一个 `AtomicUsize` 中：

```
 63                    6  5       0
 ┌──────────────────────┬─────────┐
 │  引用计数 (高位)      │ 状态位  │
 │  ref_count           │ (低6位) │
 └──────────────────────┴─────────┘

状态位（低 6 位）：
  bit 0  RUNNING       = 0b000001  任务正在被 poll（充当互斥锁）
  bit 1  COMPLETE      = 0b000010  Future 已完成，一旦置位永不清除
  bit 2  NOTIFIED      = 0b000100  存在一个 Notified 对象（任务已入队）
  bit 3  JOIN_INTEREST = 0b001000  JoinHandle 仍然存活
  bit 4  JOIN_WAKER    = 0b010000  JoinHandle 的 waker 已设置
  bit 5  CANCELLED     = 0b100000  任务应尽快被取消

引用计数：
  REF_ONE = 1 << 6 = 64
  ref_count = state >> 6
```

**初始状态**（`INITIAL_STATE`）：

```
state = (REF_ONE * 3) | JOIN_INTEREST | NOTIFIED
      = 192 | 8 | 4 = 204

ref_count = 3  (Task + Notified + JoinHandle 各一个)
NOTIFIED = 1   (Notified 已创建，任务在队列中)
JOIN_INTEREST = 1  (JoinHandle 存活)
```

> 源码：`tokio/src/runtime/task/state.rs` 第 34–73 行

---

## 2 任务生命周期状态机

```mermaid
graph TD
    Created["初始状态\nref=3, NOTIFIED=1\nJOIN_INTEREST=1"] --> Idle["Idle\nNOTIFIED=0\n(在队列中等待)"]
    Idle --> Running["Running\nRUNNING=1\nNOTIFIED=0\n(被 poll)"]
    Running --> IdleAgain["Idle\n(poll 返回 Pending\n且无新唤醒)"]
    Running --> IdleNotified["Idle + NOTIFIED\n(poll 期间收到唤醒\n→ 重新入队)"]
    Running --> Complete["Complete\nCOMPLETE=1\n(Future 返回 Ready)"]
    Running --> Cancelled["Cancelled\n(CANCELLED=1\n→ drop Future)"]
    IdleAgain --> Running
    IdleNotified --> Running
    Complete --> Terminal["Terminal\n(ref=0, 释放内存)"]
    Cancelled --> Terminal
```

**关键约束**：
- `RUNNING` 和 `COMPLETE` 互斥（不能同时为 1）
- `NOTIFIED` 为 1 时，有且仅有一个 `Notified` 对象存在
- 同一时刻最多只有一个线程持有 `RUNNING` 位（充当互斥锁）

---

## 3 poll 流程：从队列取出到执行

源码：`tokio/src/runtime/task/harness.rs` 第 163–238 行

### 3.1 transition_to_running

```mermaid
graph TD
    TTR["transition_to_running()"] --> FetchUpdate["fetch_update_action(|mut next| ...)"]
    FetchUpdate --> IsIdle{"next.is_idle()?\n(RUNNING=0 且 COMPLETE=0)"}
    IsIdle -->|"否 (正在运行或已完成)"| RefDec["next.ref_dec()\n消费 Notified 的引用计数"]
    RefDec --> RefZero{"ref_count == 0?"}
    RefZero -->|"是"| Dealloc["TransitionToRunning::Dealloc"]
    RefZero -->|"否"| Failed["TransitionToRunning::Failed"]
    IsIdle -->|"是"| SetRunning["next.set_running()\nnext.unset_notified()\n清除 NOTIFIED 位"]
    SetRunning --> IsCancelled{"next.is_cancelled()?"}
    IsCancelled -->|"是"| Cancelled2["TransitionToRunning::Cancelled"]
    IsCancelled -->|"否"| Success["TransitionToRunning::Success"]
```

**为什么要清除 NOTIFIED 位？**

清除 NOTIFIED 位后，若 poll 期间有新的 `wake` 调用，`transition_to_notified_by_val/ref` 会重新设置 NOTIFIED 位。poll 完成后，`transition_to_idle` 通过检查 NOTIFIED 位来判断是否需要重新调度。

### 3.2 poll_inner：驱动 Future

```mermaid
graph TD
    PollInner["poll_inner()"] --> TTR2["transition_to_running()"]
    TTR2 --> TTRResult{"结果?"}
    TTRResult -->|"Success"| BuildWaker["构造 WakerRef\n(借用型，不增加引用计数)\ncx = Context::from_waker(waker_ref)"]
    BuildWaker --> PollFuture["poll_future(core, cx)\n调用 Future::poll(cx)"]
    PollFuture --> PollResult{"Poll::Ready?"}
    PollResult -->|"是"| ReturnComplete["return PollFuture::Complete"]
    PollResult -->|"否 (Pending)"| TTI["transition_to_idle()"]
    TTI --> TTIResult{"结果?"}
    TTIResult -->|"Ok"| ReturnDone["return PollFuture::Done\n(无新唤醒，等待)"]
    TTIResult -->|"OkNotified"| ReturnNotified["return PollFuture::Notified\n(poll 期间收到唤醒)"]
    TTIResult -->|"OkDealloc"| ReturnDealloc["return PollFuture::Dealloc"]
    TTIResult -->|"Cancelled"| CancelTask["cancel_task(core)\nreturn PollFuture::Complete"]
    TTRResult -->|"Cancelled"| CancelTask2["cancel_task(core)\nreturn PollFuture::Complete"]
    TTRResult -->|"Failed"| ReturnDone2["return PollFuture::Done"]
    TTRResult -->|"Dealloc"| ReturnDealloc2["return PollFuture::Dealloc"]
```

### 3.3 transition_to_idle：poll 完成后的状态转换

```mermaid
graph TD
    TTI2["transition_to_idle()"] --> IsCancelled3{"is_cancelled()?"}
    IsCancelled3 -->|"是"| ReturnCancelled["return Cancelled\n(不转换到 Idle)"]
    IsCancelled3 -->|"否"| UnsetRunning["next.unset_running()\n释放 RUNNING 锁"]
    UnsetRunning --> IsNotified{"is_notified()?\n(poll 期间收到新唤醒)"}
    IsNotified -->|"否"| RefDec2["next.ref_dec()\n消费 Notified 的引用计数"]
    RefDec2 --> RefZero2{"ref_count == 0?"}
    RefZero2 -->|"是"| ReturnDealloc3["return OkDealloc"]
    RefZero2 -->|"否"| ReturnOk["return Ok\n(等待下次唤醒)"]
    IsNotified -->|"是"| RefInc["next.ref_inc()\n为新 Notified 增加引用计数"]
    RefInc --> ReturnOkNotified["return OkNotified\n(需要重新调度)"]
```

**OkNotified 的处理**（`harness.rs` 第 165–174 行）：

```rust
PollFuture::Notified => {
    // 有两个引用计数：一个用于新 Notified，一个保留到 yield_now 返回
    self.core().scheduler.yield_now(Notified(self.get_new_task()));
    // yield_now 返回后释放保留的引用计数
    self.drop_reference();
}
```

---

## 4 Waker 的构造与调用链

源码：`tokio/src/runtime/task/waker.rs`

### 4.1 WakerRef：零开销借用型 Waker

```mermaid
graph LR
    Header["NonNull(Header)"] --> RawWaker["RawWaker\n  data: *const () = header.as_ptr()\n  vtable: &WAKER_VTABLE"]
    RawWaker --> Waker["Waker\n  (标准库类型)"]
    Waker --> WakerRef2["WakerRef\n  waker: ManuallyDrop(Waker)\n  (不增加引用计数)"]
```

`WakerRef` 使用 `ManuallyDrop<Waker>` 包装，确保 drop 时不调用 `Waker::drop`（即不减少引用计数）。这是"借用型"的关键：只是借用 Header 指针，不拥有所有权。

**为什么所有任务共用同一个 `WAKER_VTABLE`？**

`Waker::will_wake` 通过比较 vtable 指针来判断两个 Waker 是否等价。若每个任务使用不同的 vtable，`will_wake` 永远返回 false，导致不必要的 waker 更新（见 rust-lang/rust#66281）。

### 4.2 WAKER_VTABLE 函数指针表

```
WAKER_VTABLE = RawWakerVTable {
    clone:      clone_waker,    // 增加引用计数，返回新 RawWaker
    wake:       wake_by_val,    // 消费引用计数，唤醒任务
    wake_by_ref: wake_by_ref,   // 不消费引用计数，唤醒任务
    drop:       drop_waker,     // 减少引用计数，可能释放内存
}
```

---

## 5 wake_by_val：消费型唤醒路径

源码：`tokio/src/runtime/task/harness.rs` 第 83–101 行

```mermaid
graph TD
    WakeByVal["wake_by_val()\n(消费 Waker 所有权)"] --> TTNBV["state.transition_to_notified_by_val()"]
    TTNBV --> TNBVResult{"结果?"}
    TNBVResult -->|"Submit"| Schedule["self.schedule()\n将任务提交到运行队列"]
    Schedule --> DropRef["self.drop_reference()\n释放调用者的引用计数"]
    TNBVResult -->|"Dealloc"| Dealloc2["self.dealloc()\n释放内存"]
    TNBVResult -->|"DoNothing"| Done["无需操作"]
```

### 5.1 transition_to_notified_by_val 的三种情况

```mermaid
graph TD
    TTNBV2["transition_to_notified_by_val()"] --> IsRunning{"is_running()?"}
    IsRunning -->|"是 (任务正在 poll)"| SetNotified["set_notified()\nref_dec()\n→ DoNothing\n(运行中的线程 poll 完成后\n会检测到 NOTIFIED 位)"]
    IsRunning -->|"否"| IsCompleteOrNotified{"is_complete()\n或 is_notified()?"}
    IsCompleteOrNotified -->|"是"| RefDecOnly["ref_dec()\n→ DoNothing 或 Dealloc\n(已完成或已在队列中)"]
    IsCompleteOrNotified -->|"否 (Idle 且未通知)"| SetNotifiedAndInc["set_notified()\nref_inc()\n→ Submit\n(需要提交新 Notified)"]
```

**关键设计**：当任务正在运行时（`is_running() = true`），不立即提交新 Notified，而是设置 NOTIFIED 位，让运行中的线程在 `transition_to_idle` 时检测到并自行重新调度。这避免了两个线程同时操作同一个任务。

---

## 6 wake_by_ref：借用型唤醒路径

源码：`tokio/src/runtime/task/harness.rs` 第 104–119 行

```mermaid
graph TD
    WakeByRef["wake_by_ref()\n(不消费 Waker 所有权)"] --> TTNBR["state.transition_to_notified_by_ref()"]
    TTNBR --> TNBRResult{"结果?"}
    TNBRResult -->|"Submit"| Schedule2["self.schedule()\n(状态转换已增加引用计数)"]
    TNBRResult -->|"DoNothing"| Done2["无需操作"]
```

### 6.1 transition_to_notified_by_ref 的四种情况

```mermaid
graph TD
    TTNBR2["transition_to_notified_by_ref()"] --> IsComplete{"is_complete()?"}
    IsComplete -->|"是"| DoNothing["DoNothing\n(None, 不更新状态)"]
    IsComplete -->|"否"| IsNotified2{"is_notified()?"}
    IsNotified2 -->|"是"| DoNothingRelease["DoNothing\n(Some(snapshot), 执行 Release 存储)\n确保与 transition_to_running 的\nAcquire 配对"]
    IsNotified2 -->|"否"| IsRunning2{"is_running()?"}
    IsRunning2 -->|"是"| SetNotifiedOnly["set_notified()\nDoNothing\n(运行中的线程会处理)"]
    IsRunning2 -->|"否 (Idle)"| SetNotifiedAndInc2["set_notified()\nref_inc()\nSubmit"]
```

**为什么已通知时也要执行 Release 存储？**

`transition_to_running` 使用 Acquire 顺序读取状态，需要与之前的 Release 存储配对，建立 happens-before 关系。若 `wake_by_ref` 在已通知时不执行任何存储，可能导致 `transition_to_running` 看不到之前的写入。

---

## 7 schedule：将 Notified 提交到运行队列

源码：`tokio/src/runtime/task/raw.rs`（通过 vtable 分发）

```mermaid
graph TD
    Schedule3["RawTask::schedule()"] --> Vtable["vtable.schedule(ptr)\n通过函数指针分发"]
    Vtable --> ScheduleImpl["Schedule::schedule(notified)\n= Arc(Handle)::schedule(task)"]
    ScheduleImpl --> ScheduleTask["Handle::schedule_task(task, is_yield=false)"]
    ScheduleTask --> LocalOrRemote{"当前线程是否在\n此调度器的 worker 上?"}
    LocalOrRemote -->|"是"| ScheduleLocal["schedule_local(core, task, false)"]
    LocalOrRemote -->|"否"| PushRemote["push_remote_task(task)\nnotify_parked_remote()"]
```

`schedule` 通过 vtable 实现类型擦除：`RawTask` 只持有 `*mut Header` 指针，通过 `Header::vtable` 中的函数指针找到具体的 `Schedule::schedule` 实现（即 `Arc<Handle>::schedule`）。

---

## 8 完整唤醒路径时序

以下展示一个典型的 I/O 等待场景：任务 A 等待 TCP 读取，I/O 事件到来后被唤醒。

```mermaid
graph TD
    A1["任务 A: poll TcpStream::read()"] --> A2["TcpStream 内部:\n注册 Waker 到 ScheduledIo\n返回 Poll::Pending"]
    A2 --> A3["Harness::poll_inner:\ntransition_to_idle()\n→ Ok (无新唤醒)\n任务进入 Idle 状态"]
    A3 --> A4["Worker 继续执行其他任务"]

    B1["epoll_wait 返回\nI/O 事件到来"] --> B2["ScheduledIo::wake()\n调用注册的 Waker"]
    B2 --> B3["wake_by_val(ptr)\n或 wake_by_ref(ptr)"]
    B3 --> B4["transition_to_notified_by_val/ref()\n任务处于 Idle:\nset_notified()\nref_inc()\n→ Submit"]
    B4 --> B5["RawTask::schedule()\n→ vtable.schedule(ptr)"]
    B5 --> B6["Arc(Handle)::schedule(notified)"]
    B6 --> B7["schedule_task(task, false)"]
    B7 --> B8{"在 worker 线程上?"}
    B8 -->|"是"| B9["schedule_local(core, task, false)\n放入 lifo_slot 或 run_queue"]
    B8 -->|"否"| B10["push_remote_task(task)\nnotify_parked_remote()"]
    B9 --> B11["任务 A 等待下次 tick 执行"]
    B10 --> B11
```

---

## 9 引用计数追踪

以下追踪一个任务从 spawn 到完成的引用计数变化：

| 阶段 | 操作 | ref_count | 说明 |
|------|------|-----------|------|
| spawn | `new_task` | 3 | Task(1) + Notified(1) + JoinHandle(1) |
| 进入队列 | — | 3 | Notified 在队列中 |
| 开始 poll | `transition_to_running` | 2 | 消费 Notified 的引用计数 |
| poll 返回 Pending | `transition_to_idle → Ok` | 2 | Task(1) + JoinHandle(1) |
| Waker 被调用 | `transition_to_notified_by_val → Submit` | 3 | 新 Notified(1) + Task(1) + JoinHandle(1) |
| 再次 poll | `transition_to_running` | 2 | 消费 Notified 的引用计数 |
| poll 返回 Ready | `transition_to_complete` | 2 | Task(1) + JoinHandle(1) |
| 从 OwnedTasks 释放 | `release → 2` | 0 | 释放 Task(1) + poll 持有的(1) |
| JoinHandle drop | — | 0 | 已在上一步归零 |
| 内存释放 | `dealloc` | — | `Box::from_raw` 释放 Cell |

> 注：若 JoinHandle 在任务完成前被 drop，引用计数会提前减少，最终由 `release` 触发 `dealloc`。

---

## 10 状态转换速查表

| 转换函数 | 触发时机 | 主要操作 |
|----------|----------|----------|
| `transition_to_running` | 任务被取出执行 | 设置 RUNNING，清除 NOTIFIED，消费引用计数 |
| `transition_to_idle` | poll 返回 Pending | 清除 RUNNING，检查 NOTIFIED（是否需要重新调度） |
| `transition_to_complete` | Future 返回 Ready | XOR 清除 RUNNING，设置 COMPLETE |
| `transition_to_terminal` | 引用计数归零前 | 减少引用计数，返回是否需要 dealloc |
| `transition_to_notified_by_val` | `wake()` 被调用 | 根据当前状态决定是否提交新 Notified |
| `transition_to_notified_by_ref` | `wake_by_ref()` 被调用 | 同上，但不消费调用者引用计数 |
| `transition_to_notified_and_cancel` | `AbortHandle::abort()` | 设置 CANCELLED，若 Idle 则提交 Notified |
| `transition_to_shutdown` | 调度器关闭 | 设置 CANCELLED，若 Idle 则转换为 Running |

---

## 11 下一篇预告

**06 — 高负载下的调度压力分析**：在 1000 个并发任务场景下，分析注入队列竞争、工作窃取频率、`global_queue_interval` 动态调整的实际效果，以及 `Idle` 协调器如何避免过度唤醒（thundering herd）。
