# 15 大量任务调度流程 — 09 block_in_place 与 Core 转移机制

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 `tokio::task::block_in_place` 的实现：当 worker 线程需要执行阻塞操作时，如何将 `Core` 转移给新线程，使调度器在原线程阻塞期间仍能继续运行。

---

## 1 问题背景

多线程调度器的 worker 线程数量固定（如 4 个）。若某个任务直接调用阻塞 API（如同步文件 I/O、`std::thread::sleep`），该 worker 线程会被阻塞，导致：

- 该 worker 的本地队列中的任务无法被执行
- 若所有 worker 都被阻塞，整个运行时停止响应

`block_in_place` 的解决方案：**将 Core 转移给新线程**，让新线程继续调度任务，原线程专注于阻塞操作。

---

## 2 Core 转移的核心设计

```mermaid
graph TD
    Before["调用 block_in_place 前\n原线程: Worker[0] 持有 Core[0]\n  lifo_slot, run_queue, tick..."]
    Before --> Transfer["block_in_place 内部:\n1. lifo_slot 中的任务移入 run_queue\n2. Core[0] 放回 Worker[0].core (AtomicCell)\n3. spawn_blocking(run(Worker[0]))\n   新线程从 Worker[0].core 取出 Core[0]"]
    Transfer --> During["阻塞期间:\n原线程: 执行阻塞操作 f()\n新线程: 持有 Core[0]，继续调度任务"]
    During --> After["f() 返回后 (Reset::drop):\n原线程尝试从 Worker[0].core 取回 Core[0]\n若新线程已放回: 原线程继续持有 Core[0]\n若新线程仍在运行: 原线程不再持有 Core"]
```

关键数据结构：`Worker.core: AtomicCell<Option<Box<Core>>>` 是 Core 在线程间转移的"中转站"。

---

## 3 block_in_place 完整流程

源码：`tokio/src/runtime/scheduler/multi_thread/worker.rs` 第 379–518 行

### 3.1 调用前的状态检查

```mermaid
graph TD
    BIP["block_in_place(f)"] --> WithCurrent["with_current(|maybe_cx| ...)"]
    WithCurrent --> EnterCheck{"current_enter_context()\n+ maybe_cx.is_some()"}
    EnterCheck -->|"Entered + is_some\n(在 worker 线程上)"| SetHadEntered["had_entered = true\n继续执行"]
    EnterCheck -->|"Entered + !is_some\n(在 block_on 线程上)"| AllowCheck{"allow_block_in_place?"}
    AllowCheck -->|"true"| SetHadEntered
    AllowCheck -->|"false (current_thread)"| Panic["panic!\n只能在多线程运行时调用"]
    EnterCheck -->|"NotEntered + is_some\n(嵌套调用)"| ReturnOk["直接返回 Ok\n(已经设置过了)"]
    EnterCheck -->|"NotEntered + !is_some\n(运行时外部)"| ReturnOk2["直接返回 Ok\n(无需设置)"]
```

### 3.2 Core 转移（had_entered = true 时）

```mermaid
graph TD
    CoreTransfer["Core 转移流程"] --> WakeDeferreds["cx.defer.wake()\n唤醒所有延迟任务\n(防止阻塞期间遗漏)"]
    WakeDeferreds --> TakeCore["cx.core.borrow_mut().take()\n从 Context 取出 Core"]
    TakeCore --> CoreCheck{"Core 是否存在?"}
    CoreCheck -->|"None (已被转移)"| ReturnOk3["直接返回 Ok\n(无需再次转移)"]
    CoreCheck -->|"Some(core)"| MoveLifo["若 core.lifo_slot 有任务:\n  push_back_or_overflow(task)\n  移入 run_queue\n  (lifo_slot 中的任务不能被窃取)"]
    MoveLifo --> SetTakeCore["take_core = true"]
    SetTakeCore --> PutCoreBack["cx.worker.core.set(core)\n将 Core 放回 Worker.core\n(AtomicCell 中转站)"]
    PutCoreBack --> SpawnBlocking["runtime::spawn_blocking(move || run(worker))\n启动新线程接管 Core"]
```

### 3.3 执行阻塞操作

```mermaid
graph TD
    Execute["执行阻塞操作"] --> CreateReset["let _reset = Reset {\n  take_core,\n  budget: coop::stop()\n}\n(RAII 守卫，f() 返回后自动执行)"]
    CreateReset --> ExitRuntime["context::exit_runtime(f)\n退出运行时上下文\n执行 f() (阻塞操作)"]
    ExitRuntime --> FReturns["f() 返回\n_reset 被 drop"]
    FReturns --> ResetDrop["Reset::drop:\n  若 take_core:\n    core = cx.worker.core.take()\n    若 Some: cx.core = core (取回成功)\n    若 None: cx.core = None (新线程仍在运行)\n  coop::set(budget) 恢复 budget"]
```

---

## 4 新线程接管 Core

新线程调用 `run(worker)`，与普通 worker 线程启动完全相同：

```rust
fn run(worker: Arc<Worker>) {
    // 尝试获取 core
    let core = match worker.core.take() {
        Some(core) => core,
        None => return,  // 若 core 已被原线程取回，直接退出
    };
    // 进入运行时上下文，执行主循环
    // ...
}
```

```mermaid
graph TD
    NewThread["新线程: run(worker)"] --> TakeCore2["worker.core.take()\n从 AtomicCell 取出 Core"]
    TakeCore2 --> CoreCheck2{"取到 Core?"}
    CoreCheck2 -->|"None (原线程已取回)"| Exit["直接退出\n(无需执行)"]
    CoreCheck2 -->|"Some(core)"| EnterRuntime["进入运行时上下文\n设置线程局部变量"]
    EnterRuntime --> MainLoop["执行 Worker 主循环\n处理 run_queue 中的任务\n从注入队列取任务\n工作窃取..."]
    MainLoop --> Shutdown["主循环结束\n(is_shutdown = true)"]
    Shutdown --> PutCoreBack2["worker.core.set(core)\n将 Core 放回 AtomicCell\n(供原线程取回)"]
```

**注意**：新线程使用的是同一个 `Worker` 对象（通过 `Arc` 共享），但 `worker.index` 不变，所以指标、`remotes[]` 等都正确对应。

---

## 5 Core 归还竞争

`block_in_place` 返回后，原线程尝试取回 Core：

```mermaid
graph TD
    OrigThread["原线程: f() 返回\nReset::drop 执行"] --> TryTakeBack["core = cx.worker.core.take()"]
    TryTakeBack --> TakeResult{"取到 Core?"}
    TakeResult -->|"Some(core)\n(新线程已完成并放回)"| RestoreCore["cx.core = Some(core)\n原线程恢复持有 Core\n继续正常调度"]
    TakeResult -->|"None\n(新线程仍在运行)"| NoCoreMode["cx.core = None\n原线程不再持有 Core\n后续 schedule_task 走远程路径\n最终原线程退出 worker 主循环"]
```

**两种结果的后续行为**：

| 结果 | 原线程行为 | 新线程行为 |
|------|-----------|-----------|
| 取回成功 | 继续持有 Core，正常调度 | 已完成，退出 |
| 取回失败 | 无 Core，走远程调度路径，最终 `run_task` 返回 `Err(())` | 继续运行，直到关闭 |

---

## 6 lifo_slot 的特殊处理

在 Core 转移前，`lifo_slot` 中的任务必须移入 `run_queue`：

```rust
if let Some(task) = core.lifo_slot.take() {
    core.run_queue.push_back_or_overflow(task, &*cx.worker.handle, &mut core.stats);
}
```

**原因**：`lifo_slot` 中的任务不能被其他 worker 窃取（`Steal` 句柄只能访问 `run_queue`，不能访问 `lifo_slot`）。若不移出，该任务在阻塞期间无法被执行。

---

## 7 defer 队列的处理

```rust
cx.defer.wake();
```

`defer` 队列存储了需要延迟唤醒的任务（主要来自 `yield_now`）。在 Core 转移前必须唤醒这些任务，否则它们在阻塞期间无法被调度。

---

## 8 coop budget 的处理

```rust
let _reset = Reset {
    take_core,
    budget: coop::stop(),  // 暂停 budget 计数
};
// f() 执行期间 budget 被暂停
// Reset::drop 时恢复: coop::set(self.budget)
```

阻塞操作不受 coop budget 限制（阻塞操作本身就是"让出"CPU 的行为），所以在执行 `f()` 前暂停 budget，返回后恢复。

---

## 9 完整时序图

```mermaid
graph TD
    T0["t=0: 任务 A 在 Worker[0] 上执行\n  cx.core = Some(Core[0])"]
    T0 --> T1["t=1: 任务 A 调用 block_in_place(|| std::fs::read(...))"]
    T1 --> T2["t=2: block_in_place 内部:\n  lifo_slot 任务移入 run_queue\n  Core[0] 放回 Worker[0].core\n  spawn_blocking(run(Worker[0]))"]
    T2 --> T3["t=3: 新线程启动\n  从 Worker[0].core 取出 Core[0]\n  进入主循环，处理 run_queue 中的任务"]
    T3 --> T4["t=3: 原线程执行 std::fs::read(...)\n  (阻塞，可能持续数毫秒)"]
    T4 --> T5["t=4: std::fs::read 返回\n  Reset::drop 执行\n  尝试从 Worker[0].core 取回 Core[0]"]
    T5 --> T6{"Core[0] 是否可用?"}
    T6 -->|"是"| T7["原线程取回 Core[0]\n继续执行任务 A 的后续代码"]
    T6 -->|"否"| T8["原线程无 Core\n任务 A 的后续代码走远程调度\n原线程最终退出 worker 主循环"]
```

---

## 10 与 spawn_blocking 的区别

| 特性 | `block_in_place` | `spawn_blocking` |
|------|-----------------|-----------------|
| 执行线程 | 当前 worker 线程（阻塞） | 独立的阻塞线程池线程 |
| Core 处理 | 转移给新线程 | 当前 worker 继续持有 Core |
| 返回值 | 直接返回（同步） | 返回 `JoinHandle`（异步） |
| 适用场景 | 已有阻塞代码，无法改为异步 | 需要在异步上下文中运行阻塞代码 |
| 线程数影响 | 不增加 worker 数量（新线程替代原线程） | 使用独立线程池，不影响 worker |
| 嵌套调用 | 安全（检测到已退出则跳过） | 安全 |

---

## 11 高负载场景下的影响

在 1000 个并发任务中，若有部分任务调用 `block_in_place`：

```mermaid
graph TD
    HighLoad["1000 个任务，其中 10 个调用 block_in_place"] --> CoreTransfers["10 次 Core 转移\n10 个新线程被 spawn_blocking 创建"]
    CoreTransfers --> WorkerCount["实际运行的 worker 线程数:\n原始 4 个 + 最多 10 个新线程\n= 最多 14 个线程同时运行"]
    WorkerCount --> Contention["潜在问题:\n多个线程竞争同一个 Worker 的 Core\n注入队列锁竞争增加"]
    Contention --> Mitigation["缓解:\n每个 Worker 只有一个 Core\n同一时刻只有一个线程持有该 Core\n其他线程从注入队列取任务"]
```

**关键约束**：同一个 `Worker` 的 `Core` 在任意时刻只能被一个线程持有（`AtomicCell` 保证原子性）。多个线程可以同时运行，但它们使用不同的 `Worker` 的 `Core`，或者从注入队列取任务（无 Core 模式）。

---

## 12 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `block_in_place` 入口 | `worker.rs:379-518` |
| Core 转移（放回 AtomicCell） | `worker.rs:490` |
| 新线程启动 | `worker.rs:498` |
| Reset::drop（尝试取回 Core） | `worker.rs:389-411` |
| lifo_slot 移入 run_queue | `worker.rs:474-477` |
| defer.wake() | `worker.rs:463` |
| coop::stop() | `worker.rs:511` |
| 新线程 run() 函数 | `worker.rs:528-574` |

---

## 13 下一篇预告

**10 — coop（协作式调度）与 budget 机制**：深入分析 Tokio 的协作式调度实现，`coop::budget` 如何限制单个任务的连续执行时间，`yield_now` 如何触发任务让出，以及 budget 耗尽时的 `defer` 队列处理。
