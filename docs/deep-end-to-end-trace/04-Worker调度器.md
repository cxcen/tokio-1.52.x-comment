# Tokio 端到端流程深入分析 — Worker 调度器

## Worker 主循环

### 核心流程图

```mermaid
flowchart TD
    START["Worker Thread 启动 - run(worker)"] --> ACQUIRE["获取 Core - worker.core.take()"]
    ACQUIRE --> ENTER["进入 runtime context"]
    ENTER --> LOOP{"core.is_shutdown?"}
    
    LOOP -->|No| TICK["core.tick++"]
    TICK --> MAINT{"tick % event_interval == 0?"}
    MAINT -->|Yes| PARK_YIELD["park_yield: Driver::turn(timeout=0)"]
    MAINT -->|No| NEXT_TASK
    PARK_YIELD --> NEXT_TASK
    
    NEXT_TASK["core.next_task()"] --> LIFO{"LIFO slot 有任务?"}
    LIFO -->|Yes| RUN_TASK["run_task: coop::budget(|| task.run())"]
    LIFO -->|No| LOCAL_Q{"Local Queue 有任务?"}
    LOCAL_Q -->|Yes| RUN_TASK
    LOCAL_Q -->|No| GLOBAL_CHECK{"tick % global_queue_interval == 0?"}
    GLOBAL_CHECK -->|Yes| GLOBAL_Q{"Inject Queue 有任务?"}
    GLOBAL_CHECK -->|No| LOCAL_Q2["再检查 Local Queue"]
    GLOBAL_Q -->|Yes| RUN_TASK
    GLOBAL_Q -->|No| LOCAL_Q2
    LOCAL_Q2 -->|无任务| STEAL
    
    STEAL["Work Stealing: 尝试从其他 worker 偷取"] --> STEAL_OK{"偷到任务?"}
    STEAL_OK -->|Yes| RUN_TASK
    STEAL_OK -->|No| PARK["park(): 进入 I/O Driver 阻塞"]
    
    RUN_TASK --> BUDGET{"Budget 耗尽?"}
    BUDGET -->|No| LOOP
    BUDGET -->|Yes| YIELD["yield_now(): 任务重新入队"] --> LOOP
    
    PARK --> DRIVER_TURN["Driver::turn(None) → epoll_wait 无限等待"]
    DRIVER_TURN --> PROCESS["处理事件, 唤醒相关任务"]
    PROCESS --> LOOP
    
    LOOP -->|Yes| SHUTDOWN["pre_shutdown() → shutdown_core()"]
```

### 源码：Context::run()

源码 `tokio/src/runtime/scheduler/multi_thread/worker.rs:561-628`：

```rust
fn run(&self, mut core: Box<Core>) -> RunResult {
    self.reset_lifo_enabled(&mut core);
    core.stats.start_processing_scheduled_tasks();

    while !core.is_shutdown {
        // 递增 tick
        core.tick();

        // 定期维护：poll I/O driver（timeout=0）
        core = self.maintenance(core);

        // 从本地获取任务（LIFO slot → local queue → inject queue）
        if let Some(task) = core.next_task(&self.worker) {
            core = self.run_task(task, core)?;
            continue;
        }

        // 本地无任务，尝试 work stealing
        core.stats.end_processing_scheduled_tasks();

        if let Some(task) = core.steal_work(&self.worker) {
            core.stats.start_processing_scheduled_tasks();
            core = self.run_task(task, core)?;
        } else {
            // 完全无任务，park
            core = if !self.defer.is_empty() {
                self.park_yield(core)
            } else {
                self.park(core)
            };
            core.stats.start_processing_scheduled_tasks();
        }
    }

    core.pre_shutdown(&self.worker);
    self.worker.handle.shutdown_core(core);
    Err(())
}
```

## LIFO Slot 优化

### 设计原理

Worker 维护一个 LIFO slot，最后被调度的任务优先执行。利用 CPU 缓存局部性——刚被唤醒的任务其数据大概率还在 L1/L2 cache 中。

```rust
struct Core {
    lifo_slot: Option<Notified>,  // 最多存一个任务
    lifo_enabled: bool,           // 是否启用
    // ...
}
```

### 防饥饿机制

连续从 LIFO slot 执行最多 `MAX_LIFO_POLLS_PER_TICK = 3` 次：

```rust
// tokio/src/runtime/scheduler/multi_thread/worker.rs:689-746
loop {
    let task = match core.lifo_slot.take() {
        Some(task) => task,
        None => return Ok(core),  // LIFO 为空，正常返回
    };

    if !coop::has_budget_remaining() {
        // budget 耗尽，将 LIFO 任务推回队列
        core.run_queue.push_back_or_overflow(task, ...);
        return Ok(core);
    }

    lifo_polls += 1;
    if lifo_polls >= MAX_LIFO_POLLS_PER_TICK {
        core.lifo_enabled = false;  // 禁用 LIFO，防止 ping-pong 饥饿
    }

    task.run();
}
```

### LIFO 的典型场景

```mermaid
sequenceDiagram
    participant W as Worker
    participant A as Task A
    participant B as Task B
    
    Note over W: Task A 正在执行
    A->>B: 发送消息（wake Task B）
    Note over W: Task B 进入 LIFO slot
    A-->>W: Task A yield/完成
    W->>B: 立即执行 Task B（LIFO 命中）
    Note over W: Task B 的数据还在 L1 cache
```

## Work Stealing

### 队列结构

每个 Worker 有一个固定大小的环形队列（`LOCAL_QUEUE_CAPACITY = 256`）：

```mermaid
graph LR
    subgraph WLQ["Worker Local Queue - 环形 buffer, 256 slots"]
        HEAD["head: AtomicU32 - 消费者 + stealer 共享"]
        TAIL["tail: UnsafeCell&lt;u32&gt; - 仅 owner 写入"]
        BUF["buffer: [MaybeUninit&lt;Notified&gt;; 256]"]
    end
```

### Steal 算法

```mermaid
flowchart TD
    START["Worker 无本地任务"] --> SEARCH["标记 is_searching = true"]
    SEARCH --> RAND["随机选择起始 worker index"]
    RAND --> TRY_STEAL["尝试从 worker[i].steal 偷取"]
    TRY_STEAL --> CALC["计算可偷数量 = (tail - head) / 2"]
    CALC --> CAS["CAS 更新 victim 的 head"]
    CAS -->|成功| COPY["批量拷贝任务到本地队列"]
    CAS -->|"失败, 被其他 stealer 抢先"| NEXT["尝试下一个 worker"]
    NEXT --> DONE{"所有 worker 都试过?"}
    DONE -->|No| TRY_STEAL
    DONE -->|Yes| INJECT_Q["检查 global inject queue"]
    INJECT_Q -->|有任务| TAKE["取出任务"]
    INJECT_Q -->|空| PARK["进入 park()"]
    COPY --> RUN["执行偷到的第一个任务"]
```

### Idle Worker 协调

源码 `tokio/src/runtime/scheduler/multi_thread/idle.rs`：

```rust
pub(super) struct Idle {
    state: AtomicUsize,   // 打包：[unparked_count | searching_count]
    num_workers: usize,
}

pub(super) struct Synced {
    sleepers: Vec<usize>, // 睡眠中的 worker index 栈
}
```

state 打包：
```
| unparked count (高 16 位) | searching count (低 16 位) |
```

关键逻辑：
- 当新任务到达时，检查是否有 worker 在搜索（`searching_count > 0`）
- 如果有 → 不需要唤醒，搜索中的 worker 会找到任务
- 如果没有 → 从 `sleepers` 栈中 pop 一个 worker 并 unpark

```rust
pub(super) fn worker_to_notify(&self, shared: &Shared) -> Option<usize> {
    if !self.notify_should_wakeup() {
        return None;  // 有 worker 在搜索，不需要唤醒
    }
    let mut lock = shared.synced.lock();
    if !self.notify_should_wakeup() {
        return None;  // double-check
    }
    State::unpark_one(&self.state, 1);
    lock.idle.sleepers.pop()  // 返回要唤醒的 worker index
}
```

## Park 机制

### 双模式 Park

```mermaid
flowchart TD
    PARK_START["Worker 需要 park"] --> CHECK_NOTIFIED{"state == NOTIFIED?"}
    CHECK_NOTIFIED -->|Yes| RETURN["直接返回<br/>（已有通知待处理）"]
    CHECK_NOTIFIED -->|No| TRY_LOCK{"try_lock(Driver)?"}
    TRY_LOCK -->|成功| PARK_DRIVER["park_driver:<br/>state = PARKED_DRIVER<br/>epoll_wait() 阻塞"]
    TRY_LOCK -->|失败| PARK_CONDVAR["park_condvar:<br/>state = PARKED_CONDVAR<br/>condvar.wait() 阻塞<br/>（底层 futex）"]
    
    subgraph SG_唤醒路径unpa["唤醒路径 (unpark)"]
        UNPARK["unpark() 被调用"] --> SWAP["state.swap(NOTIFIED)"]
        SWAP --> WAS_DRIVER{"之前是 PARKED_DRIVER?"}
        WAS_DRIVER -->|Yes| WAKE_DRIVER["driver.unpark()<br/>→ write(eventfd, 1)"]
        WAS_DRIVER -->|No| WAS_CONDVAR{"之前是 PARKED_CONDVAR?"}
        WAS_CONDVAR -->|Yes| WAKE_CONDVAR["condvar.notify_one()<br/>→ futex(FUTEX_WAKE)"]
        WAS_CONDVAR -->|No| NOP["无操作（EMPTY 或 NOTIFIED）"]
    end
```

### park_driver 实现

源码 `tokio/src/runtime/scheduler/multi_thread/park.rs:228-275`：

```rust
fn park_driver(
    &self,
    driver: &mut Driver,
    handle: &driver::Handle,
    duration: Option<Duration>,
) -> HadDriver {
    // 零超时：只 poll 不阻塞
    if duration.as_ref().is_some_and(Duration::is_zero) {
        driver.park_timeout(handle, Duration::ZERO);
        return HadDriver::Yes;
    }

    // CAS: EMPTY → PARKED_DRIVER
    match self.state.compare_exchange(EMPTY, PARKED_DRIVER, SeqCst, SeqCst) {
        Ok(_) => {}
        Err(NOTIFIED) => {
            self.state.swap(EMPTY, SeqCst);
            return HadDriver::No;  // 已有通知，不需要 park
        }
        Err(actual) => panic!("inconsistent park state; actual = {actual}"),
    }

    // 实际阻塞在 epoll_wait
    if let Some(duration) = duration {
        driver.park_timeout(handle, duration);
    } else {
        driver.park(handle);  // 无限等待
    }

    // 返回后恢复状态
    match self.state.swap(EMPTY, SeqCst) {
        NOTIFIED => {}      // 被 unpark 唤醒
        PARKED_DRIVER => {} // 超时或 I/O 事件唤醒
        n => panic!("inconsistent park_timeout state: {n}"),
    }

    HadDriver::Yes
}
```

### Linux 内核视角

| Parker 状态 | 系统调用 | 内核线程状态 | 唤醒方式 |
|------------|---------|------------|---------|
| PARKED_DRIVER | `epoll_wait()` | TASK_INTERRUPTIBLE | I/O 事件 / eventfd write |
| PARKED_CONDVAR | `futex(FUTEX_WAIT)` | TASK_INTERRUPTIBLE | futex(FUTEX_WAKE) |

## Maintenance（定期维护）

源码 `tokio/src/runtime/scheduler/multi_thread/worker.rs:780-797`：

```rust
fn maintenance(&self, mut core: Box<Core>) -> Box<Core> {
    if core.tick % self.worker.handle.shared.config.event_interval == 0 {
        core.stats.end_processing_scheduled_tasks();

        // 以 timeout=0 调用 Driver::turn，不阻塞
        // 处理已就绪的 I/O 事件和到期的 timer
        core = self.park_yield(core);

        // 其他维护工作
        core.maintenance(&self.worker);

        core.stats.start_processing_scheduled_tasks();
    }
    core
}
```

`event_interval` 默认为 61（质数，避免与其他周期性行为同步）。这确保即使 worker 一直在执行任务，也会定期检查 I/O 事件。

## Cooperative Scheduling（协作式调度）

### Budget 机制

```mermaid
flowchart TD
    START["coop::budget(|| task.run())<br/>初始 budget = 128"] --> POLL[poll task future]
    POLL --> IO_OP["每次 I/O 操作<br/>（poll_read_ready 等）"]
    IO_OP --> DEC["budget -= 1"]
    DEC --> CHECK{budget > 0?}
    CHECK -->|Yes| CONTINUE[继续执行 future]
    CHECK -->|No| FORCE_PENDING["强制返回 Poll::Pending<br/>即使 I/O 就绪"]
    CONTINUE --> POLL
    FORCE_PENDING --> RESCHEDULE["yield_now(Notified)<br/>任务重新入队"]
```

每次 `poll_read_ready()` / `poll_write_ready()` 成功时消耗 1 个 budget。当 budget 耗尽，即使 I/O 就绪也返回 `Pending`，强制任务让出执行权，防止单个任务长时间占用 worker。
