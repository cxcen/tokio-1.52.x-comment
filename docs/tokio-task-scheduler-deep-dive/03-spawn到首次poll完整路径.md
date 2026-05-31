# 03. spawn 到首次 poll 完整路径

`tokio::spawn` 的表面语义很简单：提交一个 `Future` 并返回 `JoinHandle`。源码里实际发生了五件事：

1. 检查 Future 大小，超过阈值则自动 Box
2. 分配全局唯一任务 ID，包装 tracing instrumentation
3. 从线程局部上下文获取当前 runtime handle
4. 创建 `Cell<T, S>` 并绑定到 `OwnedTasks`
5. 把首次 `Notified<S>` 提交给调度器

对应源码：`task/spawn.rs`, `runtime/handle.rs`, `scheduler/multi_thread/handle.rs`, `scheduler/current_thread/mod.rs`, `runtime/task/list.rs`

---

## 公开入口：tokio::spawn

```mermaid
sequenceDiagram
    participant User as 用户代码
    participant Spawn as tokio::spawn
    participant SpawnInner as spawn_inner
    participant Ctx as context::with_current
    participant Handle as scheduler::Handle
    participant Owned as OwnedTasks
    participant Queue as 调度队列

    User->>Spawn: tokio::spawn(future)
    Spawn->>Spawn: 检查 size_of(future) > BOX_FUTURE_THRESHOLD
    alt 超过阈值
        Spawn->>Spawn: Box::pin(future) 自动装箱
    end
    Spawn->>SpawnInner: spawn_inner(task, name)
    SpawnInner->>SpawnInner: task::Id::next() 分配全局唯一 ID
    SpawnInner->>SpawnInner: Trace::root(task) [taskdump, 可选]
    SpawnInner->>SpawnInner: tracing::instrument(task) [可选]
    SpawnInner->>Ctx: context::with_current(|handle| ...)
    Ctx-->>SpawnInner: 当前 scheduler::Handle
    SpawnInner->>Handle: handle.spawn(task, id, location)
    Handle->>Owned: bind_new_task(future, id, location)
    Owned-->>Handle: (JoinHandle, Option Notified)
    Handle->>Handle: task_hooks.spawn(TaskMeta)
    Handle->>Queue: schedule_task(Notified, is_yield=false)
    Handle-->>User: JoinHandle
```

### BOX_FUTURE_THRESHOLD

`runtime/mod.rs` 中定义 `BOX_FUTURE_THRESHOLD`，且按编译模式取值：debug（`debug_assertions`）下为 **2048** 字节，release 下为 **16384** 字节。当用户 Future 超过此大小时，`tokio::spawn` 在提交前自动 `Box::pin`，以减少栈帧大小和任务移动开销。用户无感知。

> 注意：阈值不是定义在 `task/spawn.rs`，而是 `runtime/mod.rs`；`spawn.rs` 只是 `use` 它。`spawn_blocking`、`Builder::spawn` 等入口也复用同一常量。

### 为什么不能在 runtime 外调用

`spawn_inner` 调用 `context::with_current(|handle| handle.spawn(...))`。如果当前线程未进入任何 runtime 上下文，`with_current` 会 panic（"there is no reactor running"）。

---

## bind_new_task 的完整流程

`Handle::bind_new_task` 是所有调度器共享的任务创建核心：

```mermaid
flowchart TB
    Entry["bind_new_task(future, id, location)"] --> NewTask["task::new_task(future, scheduler, id, location)"]
    NewTask --> Alloc["Box::new(Cell) : header, core, trailer\nref_count = 3"]
    Alloc --> ThreeHandles["产出三个句柄"]
    ThreeHandles --> TaskH["Task&lt; S&gt; (ref 1/3)"]
    ThreeHandles --> NotifiedH["Notified&lt; S&gt; (ref 2/3)"]
    ThreeHandles --> JoinH["JoinHandle&lt; Output&gt; (ref 3/3)"]

    TaskH --> Bind["OwnedTasks::bind(task)"]
    Bind --> WriteOwner["写入 Header.owner_id"]
    WriteOwner --> ChkClosed{"OwnedTasks.closed?"}
    ChkClosed -->|"开放"| PushList["加入分片侵入式链表"]
    PushList --> RetNotified["返回 (JoinHandle, Some(Notified))"]
    ChkClosed -->|"已关闭"| Shutdown["task.shutdown()"]
    Shutdown --> RetNone["返回 (JoinHandle, None)\nJoinHandle 会得到 JoinError::cancelled"]

    RetNotified --> Hooks["task_hooks.spawn(TaskMeta)"]
    Hooks --> Schedule["schedule_option_task_without_yield(notified)"]
```

**如果 bind 时 runtime 已关闭**：`Task` 被立即 shutdown，`Notified` 不会被生成。但 `JoinHandle` 仍然返回给调用者——await 它会得到 `Err(JoinError::cancelled)`。

---

## 多线程调度器的首次调度

`Arc<multi_thread::Handle>` 实现了 `Schedule` trait。首次 `Notified` 通过 `schedule_task(task, is_yield=false)` 进入调度器：

```mermaid
flowchart TB
    Entry["Handle::schedule_task(task, is_yield=false)"] --> WithCtx["context::with_scheduler(|maybe_cx| ...)"]
    WithCtx --> SameRuntime{"在同一 runtime 的 worker 上?\nArc::ptr_eq 检查"}
    SameRuntime -->|"是"| HasCore{"RefCell&lt; Option&lt; Core&gt;&gt;\n当前持有 Core?"}
    HasCore -->|"是"| Local["schedule_local(core, task, is_yield)"]
    HasCore -->|"否(block_in_place 中)"| Remote["push_remote_task(task)"]
    SameRuntime -->|"否"| Remote

    subgraph local_path["本地调度路径"]
        Local --> LiloCheck{"lifo_enabled && !is_yield\n&& !disable_lifo_slot?"}
        LiloCheck -->|"是"| SwapLifo["task → lifo_slot\n旧 lifo_slot → run_queue 尾部"]
        LiloCheck -->|"否"| PushLocal["run_queue.push_back_or_overflow(task)"]
        SwapLifo --> ShouldNotify{"有旧任务被挤出?"}
        ShouldNotify -->|"是"| NotifyLocal["notify_parked_local()\n唤醒一个 idle worker"]
        ShouldNotify -->|"否"| Done1["完成"]
        PushLocal --> Done1
    end

    subgraph remote_path["远程调度路径"]
        Remote --> Lock["lock synced"]
        Lock --> InjectPush["inject.push(synced, task)"]
        InjectPush --> Unlock["unlock synced"]
        Unlock --> NotifyRemote["idle.worker_to_notify()\n→ 如果 num_searching==0\n则 unpark 一个 sleeper"]
    end
```

### LIFO slot 的作用

当一个任务在 poll 期间 spawn 新任务时，新任务直接进入 `lifo_slot`。由于 CPU 缓存热度，这个新任务很可能和当前任务共享数据结构——立即执行它可以利用热缓存，降低消息传递延迟。

被挤出 LIFO slot 的旧任务移到本地队列尾部，维持 FIFO 公平性。

### notify 的精确时机

`notify_parked_local` 仅在 `core.park.is_some()` 时才真正唤醒。如果 core.park 已被取走（worker 正在 park 期间），通知会延迟到 `park_internal` 返回后处理。这避免了 park 窗口内的虚假唤醒。

---

## current_thread 调度器的首次调度

```mermaid
flowchart TB
    Entry["Arc&lt; Handle&gt;::schedule(task)"] --> WithCtx["context::with_scheduler(|maybe_cx| ...)"]
    WithCtx --> SameCtx{"在同一 current_thread 调度器中?\nArc::ptr_eq 检查"}
    SameCtx -->|"是"| HasCore{"core.borrow().is_some()?"}
    HasCore -->|"是"| PushLocal["core.tasks.push_back(task)\nVecDeque 尾部，纯 FIFO"]
    HasCore -->|"否"| InjectPath
    SameCtx -->|"否"| InjectPath["shared.inject.push(task)\n+ driver.unpark()"]
```

**关键区别**：
- 没有 LIFO slot，没有工作窃取
- 本地队列是 `VecDeque<Notified>`，任何线程安全靠"只有持有 Core 的线程才能操作"
- 跨线程提交走 inject 队列 + `driver.unpark()`

---

## Worker 首次取到任务并 poll

多线程 worker 主循环的任务获取优先级：

```
1. lifo_slot.take()           — 最高优先级
2. run_queue.pop()            — 本地环形缓冲区
3. inject (每 global_queue_interval ticks) — 防全局饥饿
4. steal_work()               — 从其他 worker 窃取
5. park                       — 无任务可做，等待
```

首次 poll 的完整调用链：

```
Context::run_task(task, core)
  → core.metrics.start_poll()
  → OwnedTasks::assert_owner(Notified) → LocalNotified
  → context.enter(core, || coop::budget(|| task.run()))
      Budget 设为 128
      → LocalNotified::run()
          → mem::forget(self)  // 引用计数转移给 poll 机制
          → RawTask::poll()
              → vtable.poll(ptr)
                  → Harness::<T,S>::poll()
                      → state.transition_to_running()
                      → 构造 WakerRef (ManuallyDrop, 无 ref_inc)
                      → poll_future(core, cx)
                          → Future::poll(Pin<&mut T>, cx)
  → core.metrics.end_poll()
```

---

## 首次 poll 的引用计数变化

| 时刻 | ref_count | 持有者 |
|------|-----------|--------|
| new_task 创建后 | 3 | Task(OwnedTasks) + Notified(queue) + JoinHandle(user) |
| Notified 入队 | 3 | 同上 |
| dequeue，`transition_to_running` 成功 | 3 | Task + JoinHandle + **poll 引用**（原 Notified 引用，success 路径不 dec） |
| poll 返回 Pending，无 wake → `transition_to_idle` Ok | 3→2 | Task + JoinHandle（poll 引用在此 `ref_dec` 释放） |
| poll 返回 Pending，期间有 wake → `transition_to_idle` OkNotified | 3 | Task + **新** Notified + JoinHandle（`ref_inc` 新建；原 poll 引用经 `yield_now` 返回后 `drop_reference`，净 0） |
| poll 返回 Ready → complete（JoinHandle 仍存活） | 3→1 | `release` 返回 `Some` → `transition_to_terminal(2)` 释放 poll + owned；剩 JoinHandle 持 `Finished` 输出 |
| JoinHandle 读取输出后 drop | 1→0 | `dealloc` |

> **关于 `transition_to_running` 与引用计数**：success 路径只设置 `RUNNING`、清除 `NOTIFIED`，**不** `ref_dec`——原本属于 `Notified` 的那一个引用计数转化为"poll 引用"，随正在运行的任务存活。它的释放发生在 `transition_to_idle`（poll 返回 Pending 且期间无 wake 时 `ref_dec`），或被 `complete` 流程的 `transition_to_terminal` 接管。只有 `transition_to_running` 的 `Failed` / `Dealloc` 分支（任务已 RUNNING 或已 COMPLETE）才会立即 `ref_dec`。

---

## spawn 不会同步 poll

Tokio 保证 `spawn` 不会同步 poll 传入的 Future。源码结构体现：
- `spawn` 只做分配、绑定、入队
- poll 只能由调度循环取出 `Notified` 后，经 `transition_to_running` CAS 成功后执行

这让用户可以在持锁状态下调用 `spawn`，不会因 Future 立即执行而递归尝试拿同一把锁。

---

## 关闭竞争窗口

spawn 与 runtime shutdown 之间存在几个竞争窗口：

| 竞争场景 | 防护机制 |
|----------|---------|
| bind 时 runtime 已关闭 | `OwnedTasks.closed` 标志，task 立即 shutdown |
| Notified 提交时 inject 已关闭 | multi_thread: inject.is_closed 检查；shutdown 流程先关闭 inject 再唤醒所有 worker |
| 任务绑定成功但 worker 全部退出 | 不可能：worker 退出前会 `close_and_shutdown_all` 清理所有已绑定任务 |
| task_hooks.spawn 期间 shutdown | hooks 在 bind 成功后、schedule 前执行；shutdown 会清理已绑定但未调度的任务 |

**双重关闭设计**：多线程调度器同时关闭 `OwnedTasks` 和 `inject` 队列。关闭 `OwnedTasks` 防止新任务绑定；关闭 `inject` 防止已有 Notified 在最终清理后仍被接受。两者缺一不可。
