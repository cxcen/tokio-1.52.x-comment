# 15 大量任务调度流程 — 02 任务 spawn 流程

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇追踪从 `tokio::spawn(future)` 调用开始，到任务进入运行队列、worker 被唤醒为止的完整路径。

---

## 1 调用链总览

```
tokio::spawn(future)
  └─ spawn_inner(future, meta)                          task/spawn.rs:61
        └─ context::with_current(|handle| handle.spawn(...))
              └─ scheduler::Handle::spawn(...)           runtime/handle.rs
                    └─ multi_thread::Handle::spawn(...)  scheduler/multi_thread/handle.rs:72
                          └─ bind_new_task(me, future, id, spawned_at)
                                ├─ OwnedTasks::bind(future, scheduler, id)
                                │     └─ new_task(...)   → (Task, Notified, JoinHandle)
                                │     └─ bind_inner(task, notified)
                                ├─ task_hooks.spawn(...)
                                └─ schedule_option_task_without_yield(notified)
                                      └─ schedule_task(task, is_yield=false)
                                            ├─ [worker 线程] schedule_local(core, task, false)
                                            └─ [非 worker]  push_remote_task(task)
                                                            notify_parked_remote()
```

---

## 2 第一步：spawn_inner — 准备 Future

源码：`tokio/src/task/spawn.rs` 第 61–93 行

```mermaid
graph TD
    Spawn["tokio::spawn(future)"] --> SizeCheck{"size_of(F)\n> BOX_FUTURE_THRESHOLD\n(2048 字节)?"}
    SizeCheck -->|"是"| BoxPin["Box::pin(future)\n避免栈上大对象移动"]
    SizeCheck -->|"否"| Direct["直接使用 future"]
    BoxPin --> SpawnInner["spawn_inner(future, meta)"]
    Direct --> SpawnInner
    SpawnInner --> AllocId["task::Id::next()\n全局单调递增 ID"]
    AllocId --> TraceWrap["trace::task(future, ...)\n用 tracing 包装 future"]
    TraceWrap --> WithCurrent["context::with_current(|handle|\n  handle.spawn(task, id, spawned_at))"]
```

`context::with_current` 从线程局部变量读取当前运行时的 `scheduler::Handle`，若不在运行时上下文中则 panic。

---

## 3 第二步：new_task — 分配任务内存

源码：`tokio/src/runtime/task/mod.rs` 第 276–303 行

`new_task` 在堆上分配一个 `Cell<T, S>`，并从同一块内存创建三个句柄：

```mermaid
graph TD
    NewTask["new_task(future, scheduler, id, spawned_at)"] --> Alloc["RawTask::new(T, S)\n  Box::new(Cell(Header, Core(T,S), Trailer))\n  转为裸指针 *mut Header"]
    Alloc --> Three["创建三个句柄\n(共享同一个 RawTask 指针)"]
    Three --> TaskHandle["Task(S)\n  OwnedTask 引用\n  → 存入 OwnedTasks 链表\n  引用计数 +1"]
    Three --> NotifiedHandle["Notified(S)\n  已通知句柄\n  → 提交给调度器\n  引用计数 +1\n  NOTIFIED 位 = 1"]
    Three --> JoinHandle["JoinHandle(T::Output)\n  → 返回给调用者\n  引用计数 +1\n  JOIN_INTEREST 位 = 1"]
```

**初始引用计数 = 3**（Task + Notified + JoinHandle 各占一个）。

任务内存布局（`#[repr(C)]`）：

```
┌──────────────────────────────────────────────────────┐
│  Header                                              │
│    state: AtomicUsize  (RUNNING/COMPLETE/NOTIFIED…)  │
│    queue_next: AtomicPtr  (注入队列链表指针)          │
│    vtable: &'static Vtable  (类型擦除的函数指针表)   │
│    owner_id: AtomicU64  (所属 OwnedTasks 的 ID)      │
├──────────────────────────────────────────────────────┤
│  [padding]                                           │
├──────────────────────────────────────────────────────┤
│  Core<T, S>                                          │
│    scheduler: S  (Arc<Handle>，用于重新入队)          │
│    stage: Stage<T>  (Future 或完成后的 Output)        │
│    task_id: Id                                       │
├──────────────────────────────────────────────────────┤
│  [padding]                                           │
├──────────────────────────────────────────────────────┤
│  Trailer                                             │
│    waker: UnsafeCell<MaybeUninit<Waker>>             │
│    owned: linked_list::Pointers  (OwnedTasks 链表指针)│
└──────────────────────────────────────────────────────┘
```

> 源码：`tokio/src/runtime/task/core.rs` 第 43–96 行（Cell 定义与内存布局注释）

---

## 4 第三步：bind_inner — 绑定到 OwnedTasks

源码：`tokio/src/runtime/task/list.rs` 第 120–186 行

`OwnedTasks` 使用**分片链表**（ShardedList）减少锁竞争，分片数量 = `min(MAX_SHARED_LIST_SIZE, num_cores.next_power_of_two() * 4)`。4 worker 场景下通常为 16 个分片。

```mermaid
graph TD
    Bind["OwnedTasks::bind(future, scheduler, id)"] --> NewTask2["new_task(...)\n→ (Task, Notified, JoinHandle)"]
    NewTask2 --> BindInner["bind_inner(task, notified)"]
    BindInner --> SetOwner["task.header().set_owner_id(owned_tasks.id)\n写入 Header::owner_id"]
    SetOwner --> LockShard["list.lock_shard(task)\n根据任务指针哈希选择分片\n锁定该分片"]
    LockShard --> ClosedCheck{"owned_tasks.closed\n.load(Acquire)?"}
    ClosedCheck -->|"true (运行时关闭中)"| Shutdown["task.shutdown()\n立即取消任务\n返回 (JoinHandle, None)"]
    ClosedCheck -->|"false"| Push["shard.push(task)\n将 Task 加入分片链表\n返回 (JoinHandle, Some(Notified))"]
```

关键设计：`closed` 标志的检查在**持有分片锁**的情况下进行，确保关闭操作（`close_and_shutdown_all`）和绑定操作之间不存在竞争窗口。

---

## 5 第四步：schedule_task — 选择调度路径

源码：`tokio/src/runtime/scheduler/multi_thread/worker.rs` 第 1337–1353 行

```mermaid
graph TD
    ScheduleTask["schedule_task(task, is_yield=false)"] --> WithCurrent2["with_current(|maybe_cx| ...)"]
    WithCurrent2 --> CxCheck{"当前线程是否在\n此调度器的 worker 上?"}
    CxCheck -->|"是，且持有 core"| LocalPath["schedule_local(core, task, false)\n本地调度（快速路径）"]
    CxCheck -->|"否（非 worker 线程\n或 core 已被转移）"| RemotePath["push_remote_task(task)\n推入全局注入队列\n+ notify_parked_remote()\n唤醒一个休眠 worker"]
```

**判断条件**：`self.ptr_eq(&cx.worker.handle)` 确认任务属于当前调度器（防止跨运行时调度），且 `cx.core.borrow_mut().as_mut()` 确认当前线程持有 core（`block_in_place` 后 core 可能已被转移）。

---

## 6 本地调度路径：schedule_local

源码：`tokio/src/runtime/scheduler/multi_thread/worker.rs` 第 1370–1396 行

```mermaid
graph TD
    ScheduleLocal["schedule_local(core, task, is_yield)"] --> YieldCheck{"is_yield=true\n或 lifo_enabled=false?"}
    YieldCheck -->|"是 (yield 或 LIFO 禁用)"| PushQueue["run_queue.push_back_or_overflow(task)\n直接放入队列尾部 (FIFO)\nshould_notify = true"]
    YieldCheck -->|"否 (LIFO 启用)"| LifoPath["取出 lifo_slot 中的旧任务 (prev)"]
    LifoPath --> PrevCheck{"prev 是否为 Some?"}
    PrevCheck -->|"是"| PushPrev["run_queue.push_back_or_overflow(prev)\n旧任务移入队列\nshould_notify = true"]
    PrevCheck -->|"否"| NoNotify["should_notify = false\n(队列没有新增任务)"]
    PushPrev --> SetLifo["lifo_slot = Some(task)\n新任务放入 LIFO 槽"]
    NoNotify --> SetLifo
    PushQueue --> NotifyCheck{"should_notify\n且 core.park.is_some()?"}
    SetLifo --> NotifyCheck
    NotifyCheck -->|"是"| NotifyLocal["notify_parked_local()\n唤醒一个休眠 worker"]
    NotifyCheck -->|"否 (park 期间，延迟通知)"| Done["完成"]
    NotifyLocal --> Done
```

**LIFO 优化的核心逻辑**：
- 新任务放入 `lifo_slot`（最高优先级，下次 tick 优先执行）
- 原 `lifo_slot` 中的任务被"挤出"到 `run_queue` 尾部
- 若 `lifo_slot` 原本为空（`prev = None`），则不需要通知其他 worker（队列中没有新增任务，只是 LIFO 槽被占用）

**park 期间的延迟通知**：若 `core.park` 为 `None`，说明当前 worker 正在驱动 I/O 驱动器（park 期间 park 被临时取出），通知会在 park 完成后批量发送，避免重复唤醒。

---

## 7 远程调度路径：push_remote_task + notify

源码：`tokio/src/runtime/scheduler/multi_thread/worker.rs` 第 1411–1473 行

```mermaid
graph TD
    RemoteSchedule["push_remote_task(task)\n+ notify_parked_remote()"] --> IncrMetric["scheduler_metrics\n.inc_remote_schedule_count()"]
    IncrMetric --> LockSynced["synced = shared.synced.lock()"]
    LockSynced --> InjectPush["inject.push(synced.inject, task)\n追加到注入队列链表尾部\nlen.store(len+1, Release)"]
    InjectPush --> DropLock["释放锁"]
    DropLock --> NotifyRemote["notify_parked_remote()"]
    NotifyRemote --> WorkerToNotify["idle.worker_to_notify(shared)\n快速路径: num_searching==0\n且 num_unparked < 4?"]
    WorkerToNotify -->|"None (有 worker 在搜索)"| Skip2["不唤醒\n搜索中的 worker 会找到任务"]
    WorkerToNotify -->|"Some(index)"| Unpark["shared.remotes[index]\n.unpark.unpark(driver)\n唤醒 worker[index]"]
```

注意：`push_remote_task` 和 `notify_parked_remote` 是**两个独立操作**，中间会释放锁。这是安全的，因为即使通知在推入之前发出（理论上不可能，但考虑重排序），被唤醒的 worker 会在搜索阶段找到注入队列中的任务。

---

## 8 完整 spawn 流程时序图

以下展示从 worker 线程调用 `tokio::spawn` 的完整时序（本地调度路径）：

```mermaid
graph TD
    U["用户代码\ntokio::spawn(async { ... })"] --> S1["spawn_inner\n分配 task::Id\n包装 future"]
    S1 --> S2["context::with_current\n获取当前 Handle"]
    S2 --> S3["Handle::bind_new_task\n(Arc(Handle))"]
    S3 --> S4["RawTask::new\nBox::new(Cell(Header, Core, Trailer))\n引用计数 = 3"]
    S4 --> S5["OwnedTasks::bind_inner\n锁定分片\n检查 closed\n加入分片链表"]
    S5 --> S6["task_hooks.spawn\n触发 spawn hook"]
    S6 --> S7["schedule_task(notified, false)"]
    S7 --> S8["schedule_local(core, task, false)\n(在 worker 线程上)"]
    S8 --> S9{"LIFO 启用?"}
    S9 -->|"是"| S10["lifo_slot = Some(task)\n旧任务移入 run_queue"]
    S9 -->|"否"| S11["run_queue.push_back_or_overflow(task)"]
    S10 --> S12["notify_parked_local()\n若有休眠 worker 则唤醒"]
    S11 --> S12
    S12 --> S13["返回 JoinHandle 给调用者"]
```

---

## 9 两种调度路径对比

| 维度 | 本地调度（schedule_local） | 远程调度（push_remote_task） |
|------|---------------------------|------------------------------|
| 触发条件 | 在 worker 线程上且持有 core | 非 worker 线程，或 core 已转移 |
| 目标队列 | `lifo_slot` 或 `run_queue`（本地） | `inject` 全局注入队列 |
| 加锁 | 无锁（只有 owner 写 run_queue） | 需要 `synced` 互斥锁 |
| 通知方式 | `notify_parked_local`（本地调用） | `notify_parked_remote`（跨线程） |
| 延迟 | 极低（无锁，缓存友好） | 较高（锁竞争，跨线程通知） |
| 典型场景 | 任务 A 的 poll 中 spawn 任务 B | `tokio::spawn` 在运行时外部调用 |

---

## 10 关键不变量

1. **NOTIFIED 位互斥**：同一时刻最多只有一个 `Notified` 存在。任务在队列中时 NOTIFIED=1，被取出执行时 NOTIFIED=0。

2. **OwnedTasks 所有权**：每个任务在 `OwnedTasks` 的分片链表中有且仅有一个 `Task<S>` 引用。任务完成后通过 `Schedule::release` 移除。

3. **关闭安全性**：`bind_inner` 在持有分片锁时检查 `closed` 标志，确保运行时关闭后不会有新任务被加入链表但未被取消。

4. **跨运行时安全**：`schedule_task` 通过 `ptr_eq` 验证任务属于当前调度器，防止将任务调度到错误的运行时。

---

## 11 下一篇预告

**03 — Worker 主循环与任务取出**：worker 线程如何从 `lifo_slot`、`run_queue`、注入队列依次取任务，以及 `tick` 计数器如何控制全局队列检查频率（`global_queue_interval` 动态调整）。
