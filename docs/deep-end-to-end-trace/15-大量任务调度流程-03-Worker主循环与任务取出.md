# 15 大量任务调度流程 — 03 Worker 主循环与任务取出

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇追踪 worker 线程的主循环，重点分析任务取出的优先级策略、`tick` 计数器的作用、`global_queue_interval` 的动态调整，以及工作窃取的完整流程。

---

## 1 主循环结构

源码：`tokio/src/runtime/scheduler/multi_thread/worker.rs` 第 586–655 行

```mermaid
graph TD
    Start["Context::run(core)"] --> ResetLifo["reset_lifo_enabled(core)\n重置 LIFO 状态"]
    ResetLifo --> StartStats["stats.start_processing_scheduled_tasks()"]
    StartStats --> LoopCheck{"core.is_shutdown?"}
    LoopCheck -->|"true"| Shutdown["pre_shutdown()\nshutdown_core()\nErr(())"]
    LoopCheck -->|"false"| Traced{"core.is_traced?"}
    Traced -->|"true"| TraceCore["handle.trace_core(core)\n处理 taskdump 追踪"]
    Traced -->|"false"| Tick["core.tick()\ntick = tick.wrapping_add(1)"]
    TraceCore --> Tick
    Tick --> Maint["maintenance(core)\n每隔 event_interval 个 tick:\n  park_yield (零超时驱动 I/O)\n  检查 is_shutdown\n  检查 is_traced"]
    Maint --> NextTask{"core.next_task(worker)\n返回 Some(task)?"}
    NextTask -->|"Some(task)"| RunTask["run_task(task, core)\n执行任务"]
    RunTask --> LoopCheck
    NextTask -->|"None"| EndStats["stats.end_processing_scheduled_tasks()"]
    EndStats --> StealWork{"core.steal_work(worker)\n返回 Some(task)?"}
    StealWork -->|"Some(task)"| StartStats2["stats.start_processing_scheduled_tasks()"]
    StartStats2 --> RunTask
    StealWork -->|"None"| DeferCheck{"defer 队列非空?"}
    DeferCheck -->|"是"| ParkYield["park_yield(core)\n零超时 park\n唤醒 defer 任务"]
    DeferCheck -->|"否"| Park["park(core)\n真正休眠\n等待新任务或 I/O 事件"]
    ParkYield --> StartStats3["stats.start_processing_scheduled_tasks()"]
    Park --> StartStats3
    StartStats3 --> LoopCheck
```

> 源码：`tokio/src/runtime/scheduler/multi_thread/worker.rs` 第 586–655 行

---

## 2 next_task：任务取出策略

源码：`tokio/src/runtime/scheduler/multi_thread/worker.rs` 第 1080–1134 行

`next_task` 是任务取出的核心函数，实现了两种模式的切换：

```mermaid
graph TD
    NextTask["next_task(worker)"] --> GlobalCheck{"tick % global_queue_interval == 0?"}
    GlobalCheck -->|"是 (定期检查全局队列)"| TuneInterval["tune_global_queue_interval(worker)\n动态调整间隔"]
    TuneInterval --> TryRemote["handle.next_remote_task()\n从注入队列取一个任务"]
    TryRemote --> RemoteResult{"取到任务?"}
    RemoteResult -->|"是"| ReturnRemote["返回该任务"]
    RemoteResult -->|"否"| FallbackLocal["next_local_task()\n回退到本地队列"]
    FallbackLocal --> ReturnLocal["返回本地任务 (或 None)"]

    GlobalCheck -->|"否 (普通 tick)"| TryLocal["next_local_task()\n优先本地队列"]
    TryLocal --> LocalResult{"取到任务?"}
    LocalResult -->|"是"| ReturnLocal2["返回该任务"]
    LocalResult -->|"否"| InjectEmpty{"inject.is_empty()?"}
    InjectEmpty -->|"是"| ReturnNone["返回 None\n(触发 steal_work)"]
    InjectEmpty -->|"否"| BatchFetch["批量从注入队列取任务\n填充本地队列"]
    BatchFetch --> ReturnFirst["返回第一个任务\n其余放入 run_queue"]
```

### 2.1 next_local_task：本地队列取出顺序

```rust
fn next_local_task(&mut self) -> Option<Notified> {
    self.lifo_slot.take().or_else(|| self.run_queue.pop())
}
```

优先级：`lifo_slot` > `run_queue`。`lifo_slot` 中的任务总是最先执行。

### 2.2 批量从注入队列取任务

当本地队列为空且注入队列非空时，批量取任务填充本地队列：

```
cap = min(run_queue.remaining_slots(), run_queue.max_capacity() / 2)
    = min(256, 128) = 128   // 最多取 128 个，放入前半部分

n = min(inject.len() / num_workers + 1, cap)
n = max(1, n)               // 至少取 1 个
```

**为什么只填充前半部分（cap = 128）？**

`push_overflow` 溢出时会将后半部分推回注入队列。若从注入队列取出的任务放入后半部分，下次溢出时它们会被立即推回注入队列，造成无效循环。放入前半部分可以避免这个问题。

**为什么按比例分配（`inject.len() / num_workers + 1`）？**

避免一个 worker 取走所有任务，让其他 worker 也能获得工作，提高并行度。

> 源码：`tokio/src/runtime/scheduler/multi_thread/worker.rs` 第 1100–1128 行

---

## 3 global_queue_interval：动态调整检查频率

`global_queue_interval` 控制每隔多少个 tick 检查一次全局注入队列。

### 3.1 为什么需要定期检查？

若 worker 只从本地队列取任务，注入队列中的任务可能长时间得不到执行（**全局队列饥饿**）。`global_queue_interval` 确保每隔固定 tick 数就检查一次全局队列。

### 3.2 动态调整逻辑

```mermaid
graph TD
    Tune["tune_global_queue_interval(worker)"] --> CalcNext["stats.tuned_global_queue_interval(config)\n根据当前负载计算新间隔"]
    CalcNext --> DiffCheck{"abs_diff(current, next) > 2?"}
    DiffCheck -->|"是"| Update["global_queue_interval = next\n更新间隔"]
    DiffCheck -->|"否 (变化太小)"| Skip["保持当前间隔\n避免频繁抖动"]
```

平滑抖动：只有差异超过 2 时才更新，避免间隔值频繁变化导致行为不稳定。

> 源码：`tokio/src/runtime/scheduler/multi_thread/worker.rs` 第 1312–1320 行

---

## 4 steal_work：工作窃取

当本地队列和注入队列都没有任务时，worker 尝试从其他 worker 的本地队列窃取任务。

源码：`tokio/src/runtime/scheduler/multi_thread/worker.rs` 第 1142–1169 行

```mermaid
graph TD
    StealWork["steal_work(worker)"] --> ToSearching["transition_to_searching(worker)\n尝试进入搜索状态"]
    ToSearching --> SearchCheck{"成功进入搜索状态?\n(num_searching <= num_workers/2)"}
    SearchCheck -->|"否 (搜索者太多)"| ReturnNone2["返回 None\n不参与窃取"]
    SearchCheck -->|"是"| RandStart["start = rand.fastrand_n(num_workers)\n随机起始位置"]
    RandStart --> Loop["遍历所有 worker\n(start, start+1, ..., start+num-1) % num"]
    Loop --> SelfCheck{"i == worker.index?"}
    SelfCheck -->|"是"| NextWorker["跳过自己"]
    SelfCheck -->|"否"| TrySteal["remotes[i].steal\n.steal_into(run_queue, stats)"]
    TrySteal --> StealResult{"窃取成功?"}
    StealResult -->|"是"| ReturnTask["返回窃取到的任务"]
    StealResult -->|"否"| NextWorker
    NextWorker --> Loop
    Loop -->|"所有 worker 都没有任务"| FallbackInject["handle.next_remote_task()\n最后检查注入队列"]
    FallbackInject --> ReturnFinal["返回结果 (Some 或 None)"]
```

### 4.1 搜索状态限制

```rust
fn transition_to_searching(&mut self, worker: &Worker) -> bool {
    if !self.is_searching {
        self.is_searching = worker.handle.shared.idle.transition_worker_to_searching();
    }
    self.is_searching
}
```

`transition_worker_to_searching` 检查：`2 * num_searching >= num_workers` 时拒绝进入搜索状态。4 worker 场景下，最多允许 2 个 worker 同时搜索，避免过多竞争。

### 4.2 steal_into：窃取约一半任务

`Steal::steal_into` 从目标 worker 的 `run_queue` 窃取约一半的任务，放入自己的 `run_queue`，并返回第一个任务直接执行。

窃取流程（无锁 CAS）：

```mermaid
graph TD
    StealInto["steal_into(dst_queue, stats)"] --> LoadHead["head = src.head.load(Acquire)\n(steal, real) = unpack(head)"]
    LoadHead --> LoadTail["tail = src.tail.load(Acquire)"]
    LoadTail --> CalcLen["n = (tail - real) / 2\n窃取约一半任务"]
    CalcLen --> EmptyCheck{"n == 0?"}
    EmptyCheck -->|"是"| ReturnNone3["返回 None\n(队列为空)"]
    EmptyCheck -->|"否"| CAS["CAS: head.compare_exchange(\n  pack(steal, real),\n  pack(steal, real+n),\n  AcqRel, Acquire\n)"]
    CAS --> CASResult{"CAS 成功?"}
    CASResult -->|"否"| LoadHead
    CASResult -->|"是"| CopyTasks["将 real..real+n 的任务\n复制到 dst_queue"]
    CopyTasks --> UpdateSrcHead["src.head.store(\n  pack(real+n, real+n),\n  Release\n)\n更新 steal = real (完成窃取)"]
    UpdateSrcHead --> ReturnFirst2["返回第一个任务\n其余放入 dst_queue"]
```

**CAS 的作用**：通过将 `real` 前移（但保持 `steal` 不变）来"声明"一批任务，防止其他窃取者同时窃取同一批任务。窃取完成后将 `steal` 也更新为 `real+n`，表示窃取操作结束。

---

## 5 run_task：执行任务

源码：`tokio/src/runtime/scheduler/multi_thread/worker.rs` 第 665–772 行

```mermaid
graph TD
    RunTask2["run_task(task, core)"] --> AssertOwner["owned.assert_owner(task)\n验证任务属于当前调度器\n转换为 LocalNotified"]
    AssertOwner --> FromSearching["core.transition_from_searching(worker)\n退出搜索状态\n若是最后一个搜索者则通知其他 worker"]
    FromSearching --> EagerHandoff{"eager_driver_handoff\n且 had_driver=Yes\n且未通知其他 worker?"}
    EagerHandoff -->|"是"| NotifyDriver["notify_parked_local()\n主动通知其他 worker 接管 I/O 驱动器"]
    EagerHandoff -->|"否"| StoreCoreInCtx["*cx.core.borrow_mut() = Some(core)\n将 core 存入上下文\n(任务执行期间可能 spawn 新任务)"]
    NotifyDriver --> StoreCoreInCtx
    StoreCoreInCtx --> CoopBudget["coop::budget(|| ...)"]
    CoopBudget --> TaskRun["task.run()\n调用 Future::poll"]
    TaskRun --> LifoLoop["LIFO 循环:\n检查 lifo_slot 是否有任务"]
    LifoLoop --> TakeCore{"cx.core.borrow_mut().take()\n取回 core"}
    TakeCore -->|"None (block_in_place 转移了 core)"| ErrReturn["return Err(())\n当前线程停止处理"]
    TakeCore -->|"Some(core)"| TakeLifo{"core.lifo_slot.take()?"}
    TakeLifo -->|"None"| ResetLifo2["reset_lifo_enabled(core)\nreturn Ok(core)"]
    TakeLifo -->|"Some(task)"| BudgetCheck{"coop::has_budget_remaining()?"}
    BudgetCheck -->|"否 (budget 耗尽)"| PushBack["run_queue.push_back_or_overflow(task)\n推回队列\nreturn Ok(core)"]
    BudgetCheck -->|"是"| LifoPollCount{"lifo_polls >= MAX_LIFO_POLLS_PER_TICK\n(= 3)?"}
    LifoPollCount -->|"是"| DisableLifo["lifo_enabled = false\n禁用 LIFO 防止饥饿"]
    LifoPollCount -->|"否"| RunLifoTask["lifo_polls += 1\ntask.run()\n继续 LIFO 循环"]
    DisableLifo --> RunLifoTask
```

### 5.1 MAX_LIFO_POLLS_PER_TICK = 3 的意义

在 ping-pong 模式（任务 A 唤醒任务 B，任务 B 唤醒任务 A）中，若无限制地优先执行 LIFO 槽，这两个任务会互相饥饿其他任务。限制为 3 次后，LIFO 槽被禁用，任务回到普通队列，其他任务得以执行。

> 源码：`tokio/src/runtime/scheduler/multi_thread/worker.rs` 第 284 行（常量定义）、第 748–751 行（禁用逻辑）

### 5.2 coop budget 机制

`coop::budget` 为每个任务分配一个执行预算（默认 128 个操作）。当 budget 耗尽时：
- 若 `lifo_slot` 有任务，将其推回 `run_queue` 尾部（不再优先执行）
- 任务通过 `yield_now` 重新入队，让其他任务有机会执行

---

## 6 park：休眠与唤醒

当 `steal_work` 也没有找到任务时，worker 进入休眠。

源码：`tokio/src/runtime/scheduler/multi_thread/worker.rs` 第 816–847 行

```mermaid
graph TD
    ParkFn["park(core)"] --> BeforePark["config.before_park 回调 (若有)"]
    BeforePark --> TransitionToParked["core.transition_to_parked(worker)"]
    TransitionToParked --> HasTasks{"has_tasks() 或 is_traced?"}
    HasTasks -->|"是"| SkipPark["不 park，直接返回 core"]
    HasTasks -->|"否"| IdleTransition["idle.transition_worker_to_parked(\n  worker.index, is_searching\n)\n减少 num_unparked\n将 worker 加入 sleepers"]
    IdleTransition --> IsLastSearcher{"是最后一个搜索者?"}
    IsLastSearcher -->|"是"| NotifyIfPending["handle.notify_if_work_pending()\n最终任务检查，防止遗漏"]
    IsLastSearcher -->|"否"| ParkLoop["进入 park 循环"]
    NotifyIfPending --> ParkLoop
    ParkLoop --> AboutToPark["stats.about_to_park()"]
    AboutToPark --> ParkInternal["park_internal(core, None)\n真正休眠 (阻塞)"]
    ParkInternal --> Unparked["stats.unparked()"]
    Unparked --> Maintenance2["core.maintenance(worker)\n检查 is_shutdown / is_traced"]
    Maintenance2 --> TransitionFromParked["core.transition_from_parked(worker)"]
    TransitionFromParked --> ShouldRun{"应该继续运行?"}
    ShouldRun -->|"是"| BreakLoop["退出 park 循环"]
    ShouldRun -->|"否"| ParkLoop
    BreakLoop --> AfterUnpark["config.after_unpark 回调 (若有)"]
    AfterUnpark --> ReturnCore["返回 core"]
```

### 6.1 transition_to_parked 的最后搜索者检查

```rust
if is_last_searcher {
    worker.handle.notify_if_work_pending();
}
```

若这是最后一个搜索中的 worker 即将休眠，必须做最终检查：若此时注入队列或某个 worker 的本地队列有任务，需要唤醒一个 worker 来处理，防止任务被遗漏（所有 worker 都休眠但队列非空）。

### 6.2 transition_from_parked 的唤醒判断

```mermaid
graph TD
    TFP["transition_from_parked(worker)"] --> HasTasksCheck{"has_tasks()?"}
    HasTasksCheck -->|"是 (本地有任务)"| UnparkById["idle.unpark_worker_by_id(worker.index)\n检查是否被显式唤醒"]
    UnparkById --> WasExplicit{"被显式唤醒?"}
    WasExplicit -->|"是"| NotSearching["is_searching = false\n返回 true"]
    WasExplicit -->|"否 (I/O 事件唤醒)"| Searching["is_searching = true\n返回 true"]
    HasTasksCheck -->|"否"| IsParkedCheck{"idle.is_parked(worker.index)?"}
    IsParkedCheck -->|"是 (仍在 sleepers 中)"| ContinueSleep["返回 false\n继续休眠"]
    IsParkedCheck -->|"否 (已从 sleepers 移除)"| SearchingTrue["is_searching = true\n返回 true"]
```

---

## 7 完整主循环时序（4 worker，1000 任务场景）

以下展示稳定运行阶段（所有 worker 都在处理任务）的典型 tick 序列：

```mermaid
graph LR
    subgraph worker0 ["Worker[0] 主循环"]
        T0["tick=1\nnext_local_task()\n→ lifo_slot 取任务"]
        T0 --> T1["tick=2\nnext_local_task()\n→ run_queue.pop()"]
        T1 --> T2["tick=N\ntick % global_queue_interval == 0\n→ next_remote_task()\n从注入队列取任务"]
        T2 --> T3["tick=N+1\nnext_local_task()\n→ run_queue.pop()"]
    end
    subgraph worker1 ["Worker[1] 主循环"]
        U0["tick=1\nnext_local_task()\n→ run_queue.pop()"]
        U0 --> U1["tick=2\nnext_local_task()\n→ None\n→ steal_work()\n→ 从 Worker[0] 窃取"]
        U1 --> U2["tick=3\nnext_local_task()\n→ 执行窃取到的任务"]
    end
    T0 --> U1
```

---

## 8 任务取出优先级总结

| 优先级 | 来源 | 条件 | 函数 |
|--------|------|------|------|
| 1（最高） | `lifo_slot` | 每次 tick 优先检查 | `next_local_task` |
| 2 | `run_queue`（本地） | lifo_slot 为空 | `next_local_task` |
| 3 | 注入队列（全局） | `tick % global_queue_interval == 0` | `next_remote_task` |
| 4 | 注入队列（批量填充） | 本地为空且注入非空 | `next_task` 内联逻辑 |
| 5 | 其他 worker 的 `run_queue` | 本地和注入都为空 | `steal_work` |
| 6 | 注入队列（最终检查） | 所有 worker 都没有任务 | `steal_work` 末尾 |
| 7（最低） | 无任务 | 以上都为空 | `park`（休眠） |

---

## 9 下一篇预告

**04 — 工作窃取的无锁实现细节**：深入分析 `steal_into` 的 CAS 操作、ABA 问题的缓解策略（使用更宽的整数类型），以及 `head` 字段双重编码（steal + real）如何实现并发安全的批量窃取。
