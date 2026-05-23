# 15 大量任务调度流程 — 13 spawn_blocking 与阻塞线程池

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 `tokio::task::spawn_blocking` 的完整实现：阻塞线程池的数据结构、任务提交流程、线程生命周期管理，以及与异步调度器的交互边界。

---

## 1 为什么需要 spawn_blocking

Tokio 的 worker 线程是异步运行时的核心资源，数量固定（默认等于 CPU 核数）。若在 worker 线程上执行阻塞操作（同步文件 I/O、CPU 密集计算、`std::thread::sleep` 等），会导致该 worker 无法调度其他任务，降低整体吞吐量。

```mermaid
graph TD
    subgraph WRONG["错误做法：在 worker 上阻塞"]
        W0["Worker[0]"] -->|"执行 std::fs::read()"| BLOCKED["阻塞 200ms\n其他任务无法执行"]
        W1["Worker[1]"] --> T1["正常执行任务"]
        W2["Worker[2]"] --> T2["正常执行任务"]
        W3["Worker[3]"] --> T3["正常执行任务"]
    end

    subgraph RIGHT["正确做法：spawn_blocking 隔离"]
        AW0["Worker[0]"] -->|"spawn_blocking(|| std::fs::read())"| BT["阻塞线程池\n专用线程执行"]
        AW0 -->|"立即返回，继续调度"| AT1["执行其他任务"]
        BT -->|"完成后 wake JoinHandle"| AW0
    end
```

**两种隔离方案的对比**：

| 方案 | 适用场景 | 机制 |
|------|---------|------|
| `spawn_blocking` | 短时阻塞操作（文件 I/O、数据库查询） | 专用线程池，任务完成后通过 Waker 通知 |
| `block_in_place` | 长时阻塞（需要保留 worker 上下文） | 转移 Core 给新线程，原线程专注阻塞 |

---

## 2 数据结构全貌

源码：`tokio/src/runtime/blocking/pool.rs`

```mermaid
graph TD
    Runtime["Runtime"] --> BlockingPool["BlockingPool\n  spawner: Spawner\n  shutdown_rx: Receiver"]
    BlockingPool --> Spawner["Spawner\n  inner: Arc(Inner)"]
    Spawner --> Inner["Inner\n  shared: Mutex(Shared)\n  condvar: Condvar\n  thread_name: Fn\n  stack_size: Option(usize)\n  thread_cap: usize\n  keep_alive: Duration\n  metrics: SpawnerMetrics"]
    Inner --> Shared["Shared (Mutex 保护)\n  queue: VecDeque(Task)\n  num_notify: u32\n  shutdown: bool\n  shutdown_tx: Option(Sender)\n  last_exiting_thread: Option(JoinHandle)\n  worker_threads: HashMap(usize, JoinHandle)\n  worker_thread_index: usize"]
    Inner --> Metrics["SpawnerMetrics (原子计数)\n  num_threads: AtomicUsize\n  num_idle_threads: AtomicUsize\n  queue_depth: AtomicUsize"]
```

### 关键字段说明

| 字段 | 类型 | 作用 |
|------|------|------|
| `queue` | `VecDeque<Task>` | FIFO 任务队列，受 Mutex 保护 |
| `num_notify` | `u32` | 真实唤醒计数，区分真实唤醒与虚假唤醒 |
| `num_threads` | `AtomicUsize` | 当前活跃线程数（无锁读取） |
| `num_idle_threads` | `AtomicUsize` | 当前空闲线程数（无锁读取） |
| `thread_cap` | `usize` | 线程数上限（默认 512） |
| `keep_alive` | `Duration` | 空闲线程存活时间（默认 10s） |
| `condvar` | `Condvar` | 唤醒空闲线程的条件变量 |

---

## 3 spawn_blocking 调用链

源码：`tokio/src/runtime/blocking/pool.rs:353-452`

```mermaid
graph TD
    User["tokio::task::spawn_blocking(|| std::fs::read(path))"] --> SizeCheck{"size_of(F)\n> BOX_FUTURE_THRESHOLD\n(2048 字节)?"}
    SizeCheck -->|"是"| BoxFunc["Box::new(func)\n避免栈上大对象"]
    SizeCheck -->|"否"| Direct["直接使用 func"]
    BoxFunc --> SBI["spawn_blocking_inner(func, NonMandatory, meta, rt)"]
    Direct --> SBI

    SBI --> AllocId["task::Id::next()\n全局单调递增 ID"]
    AllocId --> WrapFuture["blocking_task(BlockingTask::new(func), meta, id)\n将闭包包装为 Future"]
    WrapFuture --> Unowned["task::unowned(fut, BlockingSchedule, id)\n创建 UnownedTask + JoinHandle\n引用计数 = 2 (UnownedTask 持有两个)"]
    Unowned --> SpawnTask["spawn_task(Task { task, mandatory }, rt)"]
    SpawnTask --> ReturnJH["返回 JoinHandle(R)"]
```

### BlockingTask：将闭包包装为 Future

源码：`tokio/src/runtime/blocking/task.rs`

```rust
pub(crate) struct BlockingTask<T> {
    func: Option<T>,  // Option 用于 take()，确保只执行一次
}

impl<T, R> Future for BlockingTask<T>
where T: FnOnce() -> R + Send + 'static
{
    type Output = R;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<R> {
        let func = self.func.take().expect("blocking task polled after completion");
        Poll::Ready(func())  // 直接执行，不挂起
    }
}
```

`BlockingTask` 的 `poll` 永远返回 `Poll::Ready`——它不是真正的异步 Future，而是将同步闭包包装成 Future 接口，以便复用 Tokio 的任务调度基础设施（`Cell<T,S>`、`JoinHandle`、状态机等）。

### UnownedTask vs Notified

阻塞任务使用 `UnownedTask` 而非 `Notified`：

```
Notified:     持有 1 个引用计数，代表"任务已入队"
UnownedTask:  持有 2 个引用计数，代表"任务由外部管理（不在 OwnedTasks 中）"
```

阻塞任务不绑定到 `OwnedTasks`（因为它不在 worker 线程上执行），所以用 `UnownedTask` 直接持有两个引用，确保任务在执行完成前不会被释放。

---

## 4 spawn_task：任务入队与线程决策

源码：`tokio/src/runtime/blocking/pool.rs:461-524`

```mermaid
graph TD
    ST["spawn_task(task, rt)"] --> Lock["shared.lock()"]
    Lock --> ShutdownCheck{"shared.shutdown?"}
    ShutdownCheck -->|"是"| Shutdown["task.shutdown()\n返回 Err(ShuttingDown)"]
    ShutdownCheck -->|"否"| Enqueue["shared.queue.push_back(task)\nmetrics.inc_queue_depth()"]
    Enqueue --> IdleCheck{"num_idle_threads == 0?"}
    IdleCheck -->|"有空闲线程"| WakeIdle["num_idle_threads 已在 spawn_task 前\n由 Spawner 递减\nshared.num_notify += 1\ncondvar.notify_one()\n唤醒一个空闲线程"]
    IdleCheck -->|"无空闲线程"| CapCheck{"num_threads == thread_cap?"}
    CapCheck -->|"已达上限"| Wait["任务留在队列\n等待忙碌线程完成后取走"]
    CapCheck -->|"未达上限"| SpawnThread["spawn_thread(shutdown_tx, rt, id)\n创建新 OS 线程\nnum_threads += 1\nworker_threads.insert(id, handle)"]
    SpawnThread --> ThreadRun["新线程: Inner::run(id)\n立即从队列取任务执行"]
```

**num_notify 的作用**：

`condvar.notify_one()` 可能产生虚假唤醒（spurious wakeup）——线程被唤醒但 `num_notify == 0`。通过检查 `num_notify` 可以区分真实唤醒和虚假唤醒：

```rust
// 线程被唤醒后：
if shared.num_notify != 0 {
    shared.num_notify -= 1;  // 真实唤醒，消费通知
    break;  // 进入 BUSY 状态
}
// 否则是虚假唤醒，继续等待
```

---

## 5 阻塞线程主循环

源码：`tokio/src/runtime/blocking/pool.rs:583-670`

```mermaid
graph TD
    Run["Inner::run(worker_thread_id)"] --> AfterStart["after_start hook()"]
    AfterStart --> LockShared["shared.lock()"]
    LockShared --> MainLoop["主循环"]

    MainLoop --> BusyLoop{"queue.pop_front()?"}
    BusyLoop -->|"Some(task)"| ExecTask["drop(shared)\ntask.run()\nshared.lock()"]
    ExecTask --> BusyLoop
    BusyLoop -->|"None (队列空)"| EnterIdle["metrics.inc_num_idle_threads()\n进入 IDLE 状态"]

    EnterIdle --> IdleLoop{"shared.shutdown?"}
    IdleLoop -->|"是"| DrainAndExit["执行关闭清理\n退出"]
    IdleLoop -->|"否"| WaitTimeout["condvar.wait_timeout(shared, keep_alive)"]
    WaitTimeout --> WakeCheck{"num_notify != 0?"}
    WakeCheck -->|"是 (真实唤醒)"| BackToBusy["num_notify -= 1\nis_counted_idle = false\n回到 BUSY 状态"]
    WakeCheck -->|"否 (虚假唤醒)"| TimeoutCheck{"timed_out()?"}
    TimeoutCheck -->|"否"| IdleLoop
    TimeoutCheck -->|"是 (keep_alive 到期)"| ThreadExit["从 worker_threads 移除自己\nlast_exiting_thread = 前一个退出线程\n退出主循环"]

    BackToBusy --> MainLoop
    ThreadExit --> BeforeStop["before_stop hook()\ndrop(shutdown_tx)\n线程退出"]
```

### 线程状态机

```mermaid
stateDiagram-v2
    [*] --> BUSY: 线程创建，立即执行任务
    BUSY --> IDLE: 队列为空
    IDLE --> BUSY: condvar 唤醒 + num_notify > 0
    IDLE --> IDLE: 虚假唤醒 (num_notify == 0)
    IDLE --> EXIT: keep_alive 超时
    BUSY --> EXIT: shutdown 信号
    IDLE --> EXIT: shutdown 信号
    EXIT --> [*]: drop(shutdown_tx)，线程退出
```

---

## 6 数据结构变化追踪

以 4 worker 场景下，1000 个异步任务中有 10 个调用 `spawn_blocking` 为例。

### 6.1 初始状态（运行时启动后）

```
BlockingPool::Inner::Shared {
    queue:              VecDeque []
    num_notify:         0
    shutdown:           false
    worker_threads:     {}
    worker_thread_index: 0
}
SpawnerMetrics {
    num_threads:      0
    num_idle_threads: 0
    queue_depth:      0
}
```

### 6.2 第一次 spawn_blocking（无空闲线程，创建新线程）

```
调用: tokio::task::spawn_blocking(|| std::fs::read("data.bin"))

spawn_task() 执行：
  shared.lock()
  queue.push_back(Task { task: UnownedTask, mandatory: NonMandatory })
  metrics.queue_depth: 0 → 1

  num_idle_threads == 0 → 无空闲线程
  num_threads(0) < thread_cap(512) → 创建新线程

  spawn_thread(shutdown_tx, rt, id=0):
    thread::Builder::new().name("tokio-runtime-worker").spawn(...)
    → OS 创建新线程 T0

  metrics.num_threads: 0 → 1
  shared.worker_threads: { 0: JoinHandle(T0) }
  shared.worker_thread_index: 0 → 1

返回: JoinHandle<Vec<u8>>
```

```
新线程 T0 启动：
  Inner::run(0)
  shared.lock()
  BUSY: queue.pop_front() → Some(task)
  metrics.queue_depth: 1 → 0
  drop(shared)
  task.run()  ← 执行 std::fs::read("data.bin")
```

### 6.3 第 2-10 次 spawn_blocking（并发提交）

```
第 2 次 spawn_blocking（T0 仍在执行）：
  num_idle_threads == 0 → 无空闲线程
  num_threads(1) < thread_cap → 创建 T1
  metrics.num_threads: 1 → 2

第 3-10 次：类似，创建 T2..T9

最终状态：
SpawnerMetrics {
    num_threads:      10
    num_idle_threads: 0
    queue_depth:      0  (每个任务都有专属线程)
}
shared.worker_threads: { 0:T0, 1:T1, ..., 9:T9 }
```

### 6.4 任务完成，线程进入 IDLE

```
T0 完成 std::fs::read()：
  task.run() 返回
  shared.lock()
  BUSY: queue.pop_front() → None (队列空)
  metrics.inc_num_idle_threads()
  metrics.num_idle_threads: 0 → 1

  IDLE: condvar.wait_timeout(shared, 10s)
  ...等待新任务或超时...
```

### 6.5 新任务到来，唤醒空闲线程

```
第 11 次 spawn_blocking：
  spawn_task():
    queue.push_back(task)
    metrics.queue_depth: 0 → 1

    num_idle_threads > 0 → 有空闲线程
    metrics.dec_num_idle_threads(): 1 → 0
    shared.num_notify += 1  (= 1)
    condvar.notify_one()    ← 唤醒 T0

T0 被唤醒：
  condvar.wait_timeout 返回
  num_notify(1) != 0 → 真实唤醒
  num_notify: 1 → 0
  is_counted_idle = false
  break → 回到 BUSY 状态
  queue.pop_front() → Some(task)
  执行任务
```

### 6.6 keep_alive 超时，线程退出

```
T1..T9 完成任务后进入 IDLE，10 秒内无新任务：

T1 超时退出：
  condvar.wait_timeout 超时
  num_notify == 0 → 非真实唤醒
  timed_out() == true → 超时退出
  my_handle = shared.worker_threads.remove(&1)
  join_on_thread = shared.last_exiting_thread.replace(my_handle)
  break 'main
  drop(shared)
  join_on_thread.map(|h| h.join())  ← join 前一个退出的线程
  before_stop hook()
  drop(shutdown_tx)  ← 减少 shutdown 引用计数
  线程退出

metrics.num_threads: 10 → 9 → ... → 1 (T0 仍在 IDLE)
```

---

## 7 BlockingSchedule：阻塞任务的调度器

源码：`tokio/src/runtime/blocking/schedule.rs`

阻塞任务使用 `BlockingSchedule` 而非 `Arc<Handle>` 作为调度器：

```rust
pub(crate) struct BlockingSchedule {
    #[cfg(feature = "test-util")]
    handle: Handle,
    #[cfg(not(feature = "test-util"))]
    handle: Handle,
}

impl task::Schedule for BlockingSchedule {
    fn release(&self, _task: &Task<Self>) -> Option<Task<Self>> {
        None  // 阻塞任务不在 OwnedTasks 中，无需释放
    }

    fn schedule(&self, _task: Notified<Self>) {
        // 阻塞任务的 poll 永远返回 Ready，不会被重新调度
        // 若此方法被调用，说明有 bug
        unreachable!("blocking tasks are not re-scheduled")
    }
}
```

**为什么 `schedule` 是 `unreachable`？**

`BlockingTask::poll` 永远返回 `Poll::Ready`，所以 `transition_to_idle` 永远不会被调用，Waker 也永远不会被注册。`schedule` 方法理论上不会被调用。

---

## 8 JoinHandle 与异步等待

`spawn_blocking` 返回的 `JoinHandle<R>` 与 `tokio::spawn` 返回的完全相同，可以 `.await`：

```mermaid
graph TD
    Caller["async fn caller():\n  let handle = spawn_blocking(|| heavy_work());\n  let result = handle.await;"]

    subgraph BLOCKING_THREAD["阻塞线程"]
        BT["执行 heavy_work()\n完成后 task.complete()\n→ wake JoinHandle waker"]
    end

    subgraph WORKER["Worker 线程"]
        W["handle.await:\n  JoinHandle::poll(cx)\n  → try_read_output()\n  → 任务未完成\n  → 注册 cx.waker() 到 Trailer.waker\n  → 返回 Poll::Pending"]
        W2["被唤醒后:\n  JoinHandle::poll(cx)\n  → try_read_output()\n  → 任务已完成\n  → take_output()\n  → 返回 Poll::Ready(Ok(result))"]
    end

    Caller --> W
    W -->|"挂起，等待阻塞线程"| BLOCKING_THREAD
    BLOCKING_THREAD -->|"wake()"| W2
    W2 --> Caller
```

完成通知路径：
```
BlockingTask::poll() 返回 Ready
→ Harness::complete()
→ state.transition_to_complete()
→ trailer.wake_join()  ← 唤醒 JoinHandle 所在的 worker 任务
→ worker 任务重新入队
→ JoinHandle::poll() 读取输出
```

---

## 9 与 worker 调度器的交互边界

```mermaid
graph LR
    subgraph ASYNC_WORLD["异步世界 (worker 线程)"]
        WT["Worker 线程\n执行 async 任务"]
        JH["JoinHandle.await\n注册 Waker"]
    end

    subgraph BLOCKING_WORLD["阻塞世界 (blocking 线程)"]
        BT2["阻塞线程\n执行同步闭包"]
        WAKE["task.complete()\nwake JoinHandle"]
    end

    WT -->|"spawn_blocking(f)"| BT2
    BT2 -->|"完成"| WAKE
    WAKE -->|"schedule_task(notified)"| WT
    JH -->|"等待"| BT2
```

**跨界的数据流**：
1. `spawn_blocking` 在 worker 线程上调用，将任务推入阻塞线程池队列
2. 阻塞线程执行完成后，通过 `Harness::complete()` 唤醒 JoinHandle 的 Waker
3. Waker 调用 `schedule_task`，将 JoinHandle 所在的 async 任务重新推入 worker 的 run queue
4. worker 线程 poll JoinHandle，读取输出

**关键隔离**：阻塞线程不持有 `Core`，不参与 work stealing，不影响 worker 调度器的状态。

---

## 10 高负载场景：1000 个 spawn_blocking

```mermaid
graph TD
    Spawn1000["1000 次 spawn_blocking\n(从 worker 线程调用)"]
    Spawn1000 --> Phase1["前 512 次:\n  num_threads < thread_cap(512)\n  每次创建新线程\n  num_threads: 0 → 512"]
    Phase1 --> Phase2["第 513-1000 次:\n  num_threads == thread_cap\n  任务堆积在 queue\n  queue.len(): 0 → 488"]
    Phase2 --> Phase3["512 个线程并行执行\n每完成一个任务:\n  queue.pop_front() 取下一个\n  直到 queue 为空"]
    Phase3 --> Phase4["所有任务完成\n512 个线程进入 IDLE\n等待 10s 后逐渐退出"]
```

**thread_cap 的意义**：防止无限创建线程导致 OOM 或 OS 资源耗尽。默认值 512 是一个保守上限，实际应根据工作负载调整：

```rust
tokio::runtime::Builder::new_multi_thread()
    .max_blocking_threads(256)  // 自定义上限
    .build()
```

---

## 11 关闭流程

```mermaid
graph TD
    Shutdown["Runtime::drop()\n→ BlockingPool::shutdown(timeout)"] --> SetShutdown["shared.lock()\nshared.shutdown = true\ndrop(shared.shutdown_tx)\n(触发 shutdown channel)"]
    SetShutdown --> NotifyAll["condvar.notify_all()\n唤醒所有空闲线程"]
    NotifyAll --> IdleExit["空闲线程检测到 shutdown:\n  drain queue (执行 Mandatory 任务)\n  drop(shutdown_tx)\n  线程退出"]
    NotifyAll --> BusyFinish["忙碌线程完成当前任务:\n  检测到 shutdown\n  drain queue\n  线程退出"]
    IdleExit --> WaitAll["shutdown_rx.wait(timeout)\n等待所有线程退出\n(通过 shutdown channel 计数)"]
    BusyFinish --> WaitAll
    WaitAll --> Done["所有线程退出\nBlockingPool 销毁"]
```

**Mandatory vs NonMandatory 的关闭行为**：

```rust
fn shutdown_or_run_if_mandatory(self) {
    match self.mandatory {
        Mandatory::NonMandatory => self.task.shutdown(),  // 取消，不执行
        Mandatory::Mandatory    => self.task.run(),       // 必须执行完
    }
}
```

文件系统操作（`tokio::fs`）使用 `Mandatory`，确保关闭时正在进行的文件操作能完成，避免数据损坏。

---

## 12 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `spawn_blocking` 入口 | `runtime/blocking/pool.rs:230-237` |
| `Spawner::spawn_blocking` | `runtime/blocking/pool.rs:353-383` |
| `spawn_blocking_inner` | `runtime/blocking/pool.rs:428-452` |
| `spawn_task` | `runtime/blocking/pool.rs:461-524` |
| `spawn_thread` | `runtime/blocking/pool.rs:525-545` |
| `Inner::run` (线程主循环) | `runtime/blocking/pool.rs:583-670` |
| `BlockingTask` Future | `runtime/blocking/task.rs` |
| `BlockingSchedule` | `runtime/blocking/schedule.rs` |
| `BlockingPool::shutdown` | `runtime/blocking/pool.rs:295-351` |
| `Inner`/`Shared` 结构体 | `runtime/blocking/pool.rs:109-165` |
| `SpawnerMetrics` | `runtime/blocking/pool.rs:59-106` |
