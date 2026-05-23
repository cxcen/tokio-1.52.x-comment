# 06. Waker、JoinHandle 与 Abort

Tokio 任务的唤醒、等待输出和取消都围绕同一块 `RawTask` 指针展开：

- **Waker** 持有 `Header` 指针，负责把任务重新标记为 `NOTIFIED` 并提交给调度器
- **JoinHandle** 持有 `RawTask`，负责读取输出、注册等待 waker、请求取消
- **AbortHandle** 是可克隆的取消句柄，也持有任务引用

对应源码：`task/waker.rs`, `task/join.rs`, `task/abort.rs`, `task/harness.rs`, `task/state.rs`

---

## Waker 实现

### 全局共享 WAKER_VTABLE

```rust
static WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(
    clone_waker,    // clone: ref_inc + 返回新 RawWaker
    wake_by_val,    // wake:  消费引用 + 唤醒
    wake_by_ref,    // wake_by_ref: 借用唤醒
    drop_waker,     // drop:  ref_dec + 可能 dealloc
);
```

**所有任务共享同一个 `WAKER_VTABLE`**。`data` 字段存储 `Header` 指针（`*const ()` 形式）。这意味着：

- `Waker::will_wake(&other)` 通过比较 vtable 指针和 data 指针工作
- 如果每个 `(T, S)` 泛型实例有自己的 vtable，`will_wake` 会误报 false（rust-lang/rust#66281）
- 一个 `static WAKER_VTABLE` 解决了这个问题

### vtable 函数实现

| 函数 | 操作 | ref_count 影响 |
|------|------|---------------|
| `clone_waker(ptr)` | `state.ref_inc()` (Relaxed) | +1 |
| `drop_waker(ptr)` | `RawTask::drop_reference()` → `ref_dec` + 可能 dealloc | -1 |
| `wake_by_val(ptr)` | `RawTask::wake_by_val()` → 消费引用 + 唤醒 | 净 0 或 -1 |
| `wake_by_ref(ptr)` | `RawTask::wake_by_ref()` → 借用唤醒 | 0 或 +1(submit) |

### WakerRef：零开销借用

`Harness::poll` 为当前任务构造 waker 时不增加引用计数：

```rust
pub(super) struct WakerRef<'a, S: 'static> {
    waker: ManuallyDrop<Waker>,  // 不会调用 drop_waker
    _p: PhantomData<(&'a Header, S)>,
}
```

`ManuallyDrop` 防止 `Waker::drop` 调用 `drop_waker`（这会 ref_dec）。如果 Future 在 poll 期间 clone 了 `cx.waker()`，`clone_waker` 会正常 ref_inc；如果只是借用 `cx.waker()` 而不 clone，则零开销。

---

## wake 的完整路径

```mermaid
flowchart TB
    WakeCall["waker.wake() 或 waker.wake_by_ref()"] --> RawWake["RawTask::wake_by_val / wake_by_ref"]
    RawWake --> Transition["state.transition_to_notified_by_val/ref"]

    Transition -->|"DoNothing"| MaybeRefDec["wake_by_val: drop_reference()\nwake_by_ref: 无操作"]
    Transition -->|"Submit"| Schedule["vtable.schedule(ptr)"]
    Schedule --> ReadSched["Header::get_scheduler&lt; S&gt;(ptr)\n按偏移读取 scheduler: S"]
    ReadSched --> CallSchedule["S::schedule(Notified)"]
    CallSchedule --> QueuePush["推入 lifo_slot / run_queue / inject"]
    QueuePush --> MaybeNotify["Idle::worker_to_notify() → unpark"]

    Transition -->|"Dealloc\n(wake_by_val only)"| Dealloc["dealloc()"]
```

### wake_by_val 与 wake_by_ref 的引用计数差异

**wake_by_val** 消费调用者持有的 waker 引用：
- Submit 路径：ref_inc（为新 Notified），保留原 waker 引用用于 schedule 调用，schedule 后 `drop_reference`
- DoNothing 路径（RUNNING/NOTIFIED/COMPLETE）：`ref_dec`
- Dealloc 路径：`ref_dec` 导致归零

**wake_by_ref** 不消费调用者的引用：
- Submit 路径：ref_inc（为新 Notified）
- DoNothing 路径：无 ref 变化（但仍做 Release store 以配对 `transition_to_running` 的 Acquire）

---

## JoinHandle

### poll 实现

`JoinHandle<T>` 实现 `Future<Output = Result<T, JoinError>>`：

```mermaid
flowchart TB
    Poll["JoinHandle::poll(cx)"] --> TraceLeaf["trace_leaf()"]
    TraceLeaf --> CoopCheck["coop::poll_proceed(cx)"]
    CoopCheck -->|"Pending (budget 耗尽)"| RetPending["return Poll::Pending"]
    CoopCheck -->|"Ready"| TryRead["raw.try_read_output(out_ptr, cx.waker())"]

    TryRead --> CanRead["Harness::can_read_output(header, trailer, waker)"]
    CanRead --> ChkComplete{"COMPLETE=1?"}

    ChkComplete -->|"否"| ChkJoinWaker{"JOIN_WAKER=1?"}
    ChkJoinWaker -->|"是"| WillWake{"trailer.waker.will_wake(new_waker)?"}
    WillWake -->|"是"| RetFalse["return false\n(waker 未变, 继续等待)"]
    WillWake -->|"否"| UnsetJW["state.unset_waker()\nJOIN_WAKER: 1→0"]
    UnsetJW --> StoreWaker["trailer.waker = new_waker.clone()\nstate.set_join_waker()\nJOIN_WAKER: 0→1"]
    ChkJoinWaker -->|"否"| StoreWaker

    StoreWaker --> SetFailed{"set_join_waker CAS 失败?\n(COMPLETE 被设置)"}
    SetFailed -->|"是"| ClearAndRead["清除 waker, return true"]
    SetFailed -->|"否"| RetFalse2["return false (已注册, 等待)"]

    ChkComplete -->|"是"| RetTrue["return true"]
    RetTrue --> TakeOutput["core.take_output()\nStage: Finished → Consumed"]
    TakeOutput --> MadeProgress["coop::made_progress()"]
    MadeProgress --> RetReady["return Poll::Ready(result)"]

    RetFalse --> RetPending2["return Poll::Pending"]
    RetFalse2 --> RetPending2
```

### will_wake 优化

当 JoinHandle 被同一个 waker 反复 poll 时（典型场景：一个 Future 在 select! 中反复被 poll），`will_wake` 检查避免了不必要的 waker 替换。这也是为什么所有任务共享一个 `WAKER_VTABLE` 至关重要——`will_wake` 比较的是 `(vtable_ptr, data_ptr)`。

### JoinHandle 消耗 coop budget

`JoinHandle::poll` 调用 `poll_proceed(cx)` 消耗协作预算。这防止一个外部循环不断 poll 一批 JoinHandle 而不让出。

---

## 任务完成 → JoinHandle 唤醒

当 `Harness::complete` 检测到 `JOIN_WAKER=1`：

```mermaid
sequenceDiagram
    participant Harness as Harness 完成线程
    participant State as State
    participant Trailer as Trailer
    participant JoinWaker as JoinHandle 的 waker

    Harness->>State: transition_to_complete()\nfetch_xor(RUNNING|COMPLETE)
    Note over State: COMPLETE=1
    Harness->>Trailer: wake_join()
    Trailer->>JoinWaker: waker.wake_by_ref()
    Note over JoinWaker: 唤醒等待 JoinHandle 的任务
    Harness->>State: unset_waker_after_complete()\nfetch_and(!JOIN_WAKER)
    alt JOIN_INTEREST 在 wake 期间变为 0
        Harness->>Trailer: set_waker(None)
    end
```

---

## Drop JoinHandle

```mermaid
flowchart TB
    Drop["Drop for JoinHandle"] --> FastPath["state.drop_join_handle_fast()\nCAS: INITIAL_STATE → (INITIAL - REF_ONE) & !JOIN_INTEREST"]
    FastPath -->|"成功\n(任务未被 poll)"| Done["完成\n(快速路径, 无需清理)"]
    FastPath -->|"失败"| SlowPath["raw.drop_join_handle_slow()"]
    SlowPath --> Transition["state.transition_to_join_handle_dropped()"]
    Transition --> ChkOutput{"drop_output?"}
    ChkOutput -->|"是"| DropOut["catch_unwind:\ncore.drop_future_or_output()"]
    ChkOutput -->|"否"| ChkWaker
    DropOut --> ChkWaker{"drop_waker?"}
    ChkWaker -->|"是"| ClearWaker["trailer.set_waker(None)"]
    ChkWaker -->|"否"| RefDec["drop_reference()\nref_dec + 可能 dealloc"]
    ClearWaker --> RefDec
```

**Drop JoinHandle 不会取消任务**。它只清除 `JOIN_INTEREST` 并释放引用。任务继续运行直到完成或被显式 abort。

---

## AbortHandle 与 abort

### abort 流程

```mermaid
flowchart TB
    Abort["AbortHandle::abort() / JoinHandle::abort()"] --> RemoteAbort["RawTask::remote_abort()"]
    RemoteAbort --> TNC["state.transition_to_notified_and_cancel()"]

    TNC -->|"(false, None)\n已完成或已取消"| NoOp["无操作"]
    TNC -->|"(false, Some)\nRUNNING 中, 已标记 CANCELLED"| WaitPoll["运行线程 poll 后会检测到\n→ cancel_task"]
    TNC -->|"(false, Some)\n已 NOTIFIED, 已标记 CANCELLED"| WaitExec["队列中的 Notified 被执行时\n→ cancel_task"]
    TNC -->|"(true, Some)\nIdle → 新 Notified + CANCELLED"| SubmitCancel["raw.schedule()\n提交到调度器执行取消"]
```

**取消的安全性保证**：
- Future 永远不会被任意线程 drop
- 取消通过调度器回到正确的上下文执行
- non-Send Future 在创建它们的线程上 drop
- 正在 CPU 循环中的 Future（没有 await 点）无法被立即取消

### AbortHandle 的引用计数

`AbortHandle` 持有一个引用（与 `JoinHandle` 类似）。`Drop for AbortHandle` 调用 `vtable.drop_abort_handle`，即 `Harness::drop_reference()`（ref_dec + 可能 dealloc）。

`AbortHandle` 可以从 `JoinHandle::abort_handle()` 创建（ref_inc），也可以独立 clone（ref_inc）。

---

## Panic 处理

`Harness::poll_future` 在 `catch_unwind` 中执行 `Future::poll`：

1. 如果 panic：Guard::drop 触发 → stage 变为 Consumed → 存储 `JoinError::panic(payload)` → 调用 `scheduler.unhandled_panic()`
2. Worker 线程**不会 unwind**——panic 被捕获并封装
3. 默认行为：panic 通过 `JoinHandle` 传递给 await 者
4. `UnhandledPanic::ShutdownRuntime` 配置下：runtime 会触发 shutdown

如果 await JoinHandle 时 panic payload 本身 panic（双重 panic），这是一个硬错误。

---

## 常见误解

| 误解 | 现实 |
|------|------|
| `wake()` 立即执行任务 | 只标记 NOTIFIED + 入队，执行在下一次 worker 取出时 |
| 丢弃 JoinHandle 会停止任务 | 只 detach，任务继续运行；用 `abort()` 显式取消 |
| `abort()` 会从任意线程 drop Future | 取消通过调度器在正确上下文中执行 |
| JoinHandle await 只是读变量 | 注册 waker、消耗 coop budget、CAS 状态转换 |
| Waker clone 是零开销 | 每次 clone 递增 ref_count (Relaxed 原子操作) |
| 两个 Waker 对同一个任务，`will_wake` 一定返回 true | 只有都是 Tokio 任务的 Waker 且指向同一 Header 时才是 true |
| abort 后 JoinHandle 立即返回 Err | 如果任务正在 poll，要等 poll 完成后才能取消并返回 |
