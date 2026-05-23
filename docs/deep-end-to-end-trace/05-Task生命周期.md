# Tokio 端到端流程深入分析 — Task 生命周期

## Task 内存布局

### Cell 结构

每个 Tokio task 在堆上分配为一个 `Cell<T, S>` 结构：

```mermaid
graph LR
    subgraph SG_CellltTS["Cell&lt;T, S&gt; 内存布局（单次堆分配）"]
        H["Header<br/>- state: State (AtomicUsize)<br/>- vtable: &'static Vtable<br/>- queue_next: UnsafeCell<br/>- owner_id: UnsafeCell<br/>- tracing_id"]
        C["Core&lt;T, S&gt;<br/>- future: T (用户的 async fn)<br/>- scheduler: S<br/>- stage: CoreStage (Running/Finished)"]
        TR["Trailer<br/>- waker: UnsafeCell&lt;Option&lt;Waker&gt;&gt;<br/>- owned list pointers"]
    end
    H --- C --- TR
```

源码 `tokio/src/runtime/task/core.rs`：

```rust
#[repr(C)]
pub(super) struct Cell<T: Future, S: Schedule> {
    pub(super) header: Header,
    pub(super) core: Core<T, S>,
    pub(super) trailer: Trailer,
}
```

`#[repr(C)]` 确保字段按声明顺序排列，使得 `Header*` 可以安全地 cast 为 `Cell*`。

## Task 状态机

### 状态位定义

源码 `tokio/src/runtime/task/state.rs`：

Task state 是一个 `AtomicUsize`，位布局：

```
| ref_count (高位) | JOIN_WAKER | JOIN_INTEREST | CANCELLED | NOTIFIED | COMPLETE | RUNNING |
```

### 状态转换图

```mermaid
stateDiagram-v2
    [*] --> NOTIFIED: tokio::spawn() 创建任务
    NOTIFIED --> RUNNING: scheduler 取出并 poll
    RUNNING --> IDLE: poll 返回 Pending
    RUNNING --> COMPLETE: poll 返回 Ready
    IDLE --> NOTIFIED: waker.wake() 被调用
    NOTIFIED --> RUNNING: 再次被 poll
    COMPLETE --> [*]: JoinHandle 收到结果

    note right of RUNNING: 持有 RUNNING bit\n防止并发 poll
    note right of IDLE: 等待外部事件\nwaker 已注册到 I/O 资源
    note right of NOTIFIED: 在 scheduler 队列中\n等待被执行
```

### 关键状态转换

| 转换 | 触发者 | 原子操作 | 结果 |
|------|--------|---------|------|
| → NOTIFIED | `spawn()` | 初始化 | 创建 Notified，推入队列 |
| NOTIFIED → RUNNING | scheduler | `transition_to_running()` | 开始 poll |
| RUNNING → IDLE | task poll | `transition_to_idle()` | 等待唤醒 |
| IDLE → NOTIFIED | `waker.wake()` | `transition_to_notified_by_val()` | 重新入队 |
| RUNNING → COMPLETE | task poll | `transition_to_complete()` | 通知 JoinHandle |

## Waker 实现

### RawWakerVTable

源码 `tokio/src/runtime/task/waker.rs:118-124`：

```rust
static WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(
    clone_waker,    // clone: 增加引用计数
    wake_by_val,    // wake: 消耗 waker，转换状态并调度
    wake_by_ref,    // wake_by_ref: 不消耗 waker
    drop_waker,     // drop: 减少引用计数
);

fn raw_waker(header: NonNull<Header>) -> RawWaker {
    let ptr = header.as_ptr() as *const ();
    RawWaker::new(ptr, &WAKER_VTABLE)
}
```

Waker 的 data pointer 就是 `Header*`——零开销，无需额外分配。

### wake_by_val 流程

源码 `tokio/src/runtime/task/harness.rs:68-91`：

```rust
pub(super) fn wake_by_val(&self) {
    use super::state::TransitionToNotifiedByVal;

    match self.state().transition_to_notified_by_val() {
        TransitionToNotifiedByVal::Submit => {
            // 状态转换成功，调度任务
            self.schedule();        // → S::schedule(Notified)
            self.drop_reference();  // 释放旧引用
        }
        TransitionToNotifiedByVal::Dealloc => {
            // 任务已完成且无人持有，释放内存
            self.dealloc();
        }
        TransitionToNotifiedByVal::DoNothing => {
            // 任务已经是 NOTIFIED 状态，无需重复调度
        }
    }
}
```

### wake_by_ref 流程

```rust
pub(super) fn wake_by_ref(&self) {
    use super::state::TransitionToNotifiedByRef;

    match self.state().transition_to_notified_by_ref() {
        TransitionToNotifiedByRef::Submit => {
            // 增加引用计数（因为不消耗 waker）
            // 然后调度
            self.schedule();
        }
        TransitionToNotifiedByRef::DoNothing => {}
    }
}
```

## Task 执行：Harness::poll

源码 `tokio/src/runtime/task/harness.rs:153-177`：

```rust
pub(super) fn poll(self) {
    match self.poll_inner() {
        PollFuture::Notified => {
            // Budget 耗尽，任务需要 yield
            self.core().scheduler.yield_now(Notified(self.get_new_task()));
            self.drop_reference();
        }
        PollFuture::Complete => {
            // Future 完成
            self.complete();
        }
        PollFuture::Dealloc => {
            self.dealloc();
        }
        PollFuture::Done => (),
    }
}
```

### poll_inner 详细流程

```mermaid
sequenceDiagram
    participant Sched as Scheduler
    participant Harness as Harness
    participant State as Task State
    participant Future as User Future
    participant Waker as WakerRef

    Sched->>Harness: poll()
    Harness->>State: transition_to_running()
    State-->>Harness: Success
    
    Harness->>Waker: waker_ref(&header)
    Note over Waker: 创建 WakerRef（不增加引用计数）
    
    Harness->>Future: future.poll(cx)

    alt Future 返回 Ready
        Future-->>Harness: Poll::Ready(output)
        Harness->>State: transition_to_complete()
        Harness->>Harness: 存储 output, 通知 JoinHandle
    else Future 返回 Pending
        Future-->>Harness: Poll::Pending
        Harness->>State: transition_to_idle()
        alt 在 poll 期间被 wake
            State-->>Harness: TransitionToIdle::Notified
            Note over Harness: 需要重新调度
        else 正常 idle
            State-->>Harness: TransitionToIdle::Ok
            Note over Harness: 等待下次 wake
        end
    end
```

## Task Spawn 流程

### tokio::spawn 调用链

```mermaid
sequenceDiagram
    participant User as 用户代码
    participant Spawn as tokio::spawn()
    participant Handle as scheduler::Handle
    participant Owned as OwnedTasks
    participant Queue as Run Queue

    User->>Spawn: tokio::spawn(async { ... })
    Spawn->>Handle: Handle::spawn(future, id)
    Handle->>Owned: OwnedTasks::bind(task, handle, id)
    Note over Owned: 分配 Cell, state = NOTIFIED, ref_count = 3
    Owned-->>Handle: (Notified, JoinHandle)
    Handle->>Queue: schedule(Notified)
    Note over Queue: 推入 local queue 或 inject queue
    Handle-->>User: JoinHandle<T>
```

### 引用计数

spawn 时创建 3 个引用：
1. `OwnedTasks` 集合持有一个（用于 shutdown 时清理）
2. `Notified` 持有一个（在调度队列中）
3. `JoinHandle` 持有一个（用户可以 await 结果）

## Task 与 I/O 的交互

### 典型的 poll 循环

```rust
// 用户写 stream.read(&mut buf).await 时，展开为：
loop {
    // 1. 检查 readiness
    let evt = ready!(self.registration.poll_read_ready(cx))?;
    
    // 2. 尝试 I/O 操作
    match self.io.read(buf) {
        Ok(n) => return Poll::Ready(Ok(n)),
        Err(e) if e.kind() == WouldBlock => {
            // 3. 实际未就绪，清除 readiness，下次再试
            self.registration.clear_readiness(evt);
            // 回到 poll_read_ready → 注册 waker → Pending
        }
        Err(e) => return Poll::Ready(Err(e)),
    }
}
```

### Waker 注册位置

```mermaid
graph TD
    subgraph SG_Taskpoll["Task poll 时 waker 的去向"]
        TASK[Task 被 poll]
        TASK --> READ["stream.read().await"]
        READ --> POLL_READY["poll_read_ready(cx)"]
        POLL_READY --> CHECK{"ScheduledIo.readiness<br/>& READABLE?"}
        CHECK -->|"就绪"| RETURN_READY["返回 Ready"]
        CHECK -->|"未就绪"| REGISTER["waiters.reader = Some(cx.waker().clone())"]
        REGISTER --> PENDING["返回 Pending"]
        PENDING --> SUSPEND["Task 挂起<br/>waker 存储在 ScheduledIo 中"]
    end
```

当 I/O 事件到达时，`ScheduledIo::wake()` 取出存储的 waker 并调用 `wake()`，将 task 重新推入调度队列。
