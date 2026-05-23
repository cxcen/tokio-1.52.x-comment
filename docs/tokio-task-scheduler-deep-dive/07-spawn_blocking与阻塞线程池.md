# 07. spawn_blocking 与阻塞线程池

`spawn_blocking` 把同步阻塞闭包移到专用线程池执行，避免占用 async worker。它复用 Tokio 的任务系统和 `JoinHandle`，但不进入普通 `OwnedTasks`，而是使用 `UnownedTask<BlockingSchedule>`。

对应源码：`blocking/pool.rs`, `blocking/task.rs`, `blocking/schedule.rs`, `blocking/shutdown.rs`

---

## 结构总览

```mermaid
graph TB
    subgraph pool["BlockingPool"]
        Spawner["spawner: Spawner"]
        ShutdownRx["shutdown_rx: Receiver"]
    end

    subgraph spawner["Spawner → Arc&lt; Inner&gt;"]
        SharedMutex["shared: Mutex&lt; Shared&gt;"]
        Condvar["condvar: Condvar"]
        ThreadCap["thread_cap: usize"]
        KeepAlive["keep_alive: Duration (默认 10s)"]
        Metrics["SpawnerMetrics:\nnum_threads / num_idle / queue_depth"]
    end

    subgraph shared["Shared (在 Mutex 内)"]
        Queue["queue: VecDeque&lt; Task&gt;"]
        NumNotify["num_notify: u32"]
        ShutdownFlag["shutdown: bool"]
        ShutdownTx["shutdown_tx: Option&lt; Sender&gt;"]
        Workers["worker_threads: HashMap&lt; id, JoinHandle&gt;"]
        LastExit["last_exiting_thread: Option&lt; JoinHandle&gt;"]
    end
```

---

## spawn_blocking 调用链

```mermaid
flowchart TB
    Entry["tokio::task::spawn_blocking(f)"] --> HandleSB["Handle::spawn_blocking(f)"]
    HandleSB --> SpawnerSB["Spawner::spawn_blocking_inner(f, Mandatory::NonMandatory)"]
    SpawnerSB --> CheckSize{"size_of(f) > BOX_FUTURE_THRESHOLD?"}
    CheckSize -->|"是"| BoxIt["Box 装箱闭包"]
    CheckSize -->|"否"| Wrap
    BoxIt --> Wrap["BlockingTask::new(f)"]
    Wrap --> Unowned["task::unowned(BlockingTask, BlockingSchedule)\n→ (UnownedTask, JoinHandle)"]
    Unowned --> SpawnTask["spawn_task(Task)"]
    SpawnTask --> RetJH["返回 JoinHandle&lt; R&gt;"]
```

### BlockingTask\<F\>

```rust
struct BlockingTask<T> { func: Option<T> }

impl<T: FnOnce() -> R> Future for BlockingTask<T> {
    fn poll(self: Pin<&mut Self>, _cx: &mut Context) -> Poll<R> {
        let func = self.func.take().expect("blocking task ran twice");
        coop::stop();  // 清除 budget → unconstrained
        Poll::Ready(func())
    }
}
```

- 只 poll 一次就返回 `Ready`
- `coop::stop()` 清除协作预算——阻塞任务内部可能通过 `block_on` 再运行其他 Future，那些 Future 不应被外层预算限制
- 第二次 poll panic（不应发生）

### UnownedTask

```rust
pub(crate) struct UnownedTask<S: 'static> {
    raw: RawTask,
    _p: PhantomData<S>,
}
// 持有 2 个引用（初始 ref=3 中，Task 和 Notified 的引用合并）
```

与普通任务的区别：
- **不在 `OwnedTasks` 中**——shutdown 通过阻塞池自己的 `queue` 管理
- 持有 2 个引用（`Task` + `Notified` 合并）
- `Drop` 调用 `ref_dec_twice`
- `run()` 时 `mem::forget(self)` 转移引用给 poll 机制

### BlockingSchedule

```rust
impl Schedule for BlockingSchedule {
    fn release(&self, _task: &Task<Self>) -> Option<Task<Self>> { None }
    fn schedule(&self, _task: Notified<Self>) { unreachable!() }
}
```

- `release` 返回 None（不在 OwnedTasks）
- `schedule` 是 `unreachable!`——阻塞任务永远返回 Ready，waker 不应被调用
- 在 `test-util` 模式下，`release` 还会恢复 `clock.allow_auto_advance()` + `driver.unpark()`

---

## spawn_task：线程调度决策

```mermaid
flowchart TB
    Entry["spawn_task(task, rt_handle)"] --> Lock["lock shared"]
    Lock --> ChkShutdown{"shared.shutdown?"}
    ChkShutdown -->|"是"| ShutdownTask["task.task.shutdown()\nreturn Err(ShuttingDown)"]
    ChkShutdown -->|"否"| Enqueue["shared.queue.push_back(task)\nmetrics.queue_depth++"]
    Enqueue --> ChkIdle{"num_idle_threads > 0?"}

    ChkIdle -->|"是"| WakeIdle["num_idle_threads--\nnum_notify++\ncondvar.notify_one()"]
    ChkIdle -->|"否"| ChkCap{"num_threads < thread_cap?"}
    ChkCap -->|"是"| SpawnThread["spawn_thread()\n新 OS 线程"]
    ChkCap -->|"否"| LeaveInQueue["任务留在队列\n等忙线程回来取"]

    SpawnThread -->|"成功"| NewWorker["新线程: rt.enter() → inner.run(id)"]
    SpawnThread -->|"OS 错误"| HandleErr{"有其他活跃线程?"}
    HandleErr -->|"是"| Tolerate["容忍错误, 任务等待"]
    HandleErr -->|"否"| ReturnErr["返回 SpawnError"]
```

---

## Worker 线程生命周期

每个阻塞线程运行 `Inner::run(worker_id)`：

```mermaid
stateDiagram-v2
    state "BUSY: 循环取任务执行" as Busy
    state "IDLE: condvar.wait_timeout(keep_alive)" as Idle
    state "EXIT: 线程退出" as Exit

    [*] --> Busy : spawn_thread → run
    Busy --> Idle : queue 为空
    Idle --> Busy : condvar 唤醒 + num_notify > 0
    Idle --> Busy : shutdown 标志 → drain queue
    Idle --> Exit : timeout 且非 shutdown keep_alive 到期
    Busy --> Exit : shutdown + queue 已排空
```

### BUSY 阶段

```
loop:
  lock shared
  match shared.queue.pop_front():
    Some(task) →
      unlock
      task.run()  // 或 task.shutdown_or_run_if_mandatory()
    None → 进入 IDLE
```

### IDLE 阶段

```
num_idle_threads++
loop:
  result = condvar.wait_timeout(shared, keep_alive)
  if num_notify > 0:
    num_notify--
    break → 回到 BUSY（num_idle 已被 spawn_task 递减）
  if shared.shutdown:
    drain queue: mandatory → run, non-mandatory → shutdown
    break → EXIT
  if timeout:
    num_idle_threads--
    break → EXIT
```

### EXIT 阶段

```
num_threads--
if is_counted_idle: num_idle_threads--  // 边界情况
chain last_exiting_thread → join 上一个退出的线程
如果是 shutdown 中最后一个线程: condvar.notify_one()
call before_stop hook
join chained last_exiting_thread
```

**`last_exiting_thread` 链接**：每个退出线程把自己的 `JoinHandle` 留给下一个退出的线程 join。这保证线程资源被回收，同时不阻塞当前线程太久。

---

## Mandatory 与 NonMandatory 任务

| 类型 | 创建者 | shutdown 行为 |
|------|--------|-------------|
| `NonMandatory` | `spawn_blocking` | `task.shutdown()` → JoinHandle 得到 Cancelled |
| `Mandatory` | `fs` 操作等内部使用 | `task.run()` → 即使 shutdown 也必须执行 |

Mandatory 任务保证文件系统操作等不会因 runtime 关闭而丢失数据。

---

## Shutdown 流程

```mermaid
flowchart TB
    Entry["BlockingPool::shutdown(timeout)"] --> Lock["lock shared"]
    Lock --> SetFlag["shared.shutdown = true"]
    SetFlag --> DropTx["shared.shutdown_tx = None\n(开始倒计时)"]
    DropTx --> TakeLast["take last_exiting_thread\ntake worker_threads"]
    TakeLast --> NotifyAll["condvar.notify_all()\n唤醒所有 idle worker"]
    NotifyAll --> Unlock["unlock"]
    Unlock --> Wait["shutdown_rx.wait(timeout)\n阻塞直到所有 worker 退出"]

    subgraph worker_shutdown["每个 Worker 的 shutdown 行为"]
        Detect["condvar 唤醒 → 检测 shutdown=true"]
        Detect --> Drain["drain queue"]
        Drain --> Mandatory["Mandatory → task.run()"]
        Drain --> NonMandatory["NonMandatory → task.shutdown()"]
        Drain --> DropShutdownTx["drop shutdown_tx clone\nArc refcount--"]
    end

    Wait --> LastDrop["最后一个 worker drop shutdown_tx\n→ Arc refcount=0\n→ oneshot::Sender drop\n→ Receiver 解除阻塞"]
    LastDrop --> JoinAll["join last_exiting_thread\njoin 所有 worker_threads"]
```

### Shutdown 通道机制

```
Sender { _tx: Arc<oneshot::Sender<()>> }  // 每个 worker 线程持有一个 clone
Receiver { rx: oneshot::Receiver<()> }    // BlockingPool 持有

当所有 Sender clone 被 drop:
  → Arc refcount 归零
  → oneshot::Sender 内部 drop
  → oneshot channel 关闭
  → Receiver::wait() 收到 Err(RecvError) → 成功信号
```

### 禁止从 async 上下文 drop runtime

`Receiver::wait` 内部调用 `try_enter_blocking_region()`。如果当前线程在 async runtime 上下文中（`EnterRuntime::Entered`），会 panic：
"Cannot drop a runtime in a context where blocking is not allowed"。

---

## spawn_blocking vs block_in_place

| 维度 | `spawn_blocking` | `block_in_place` |
|------|------------------|------------------|
| 执行位置 | 阻塞线程池 | 当前 worker 线程 |
| 适用 runtime | 所有 | 仅 multi_thread |
| Worker 影响 | 无——不占用 worker | 当前 worker Core 转移给新线程 |
| 返回值 | `JoinHandle<R>` | `R`（同步返回） |
| 可取消性 | JoinHandle.abort() 只在执行前有效 | 不可取消 |
| 开销 | 可能创建 OS 线程 | 可能 spawn 新 worker 线程 |
| 闭包约束 | `FnOnce + Send + 'static` | `FnOnce` (可以捕获借用) |
| coop budget | `stop()` 清除 | 不涉及 coop |

### block_in_place 的简要流程

1. 验证 `EnterRuntime::Entered { allow_block_in_place: true }`
2. 从 `Context.core` 取出 Core
3. `defer.wake()` 唤醒所有 pending wakers
4. `spawn_blocking(run(worker))` 让新线程继承 Core 继续调度
5. `context::exit_runtime(f)` → 执行阻塞操作
6. 操作完成后尝试重新获取 Core

---

## 行为对比总结

| 行为 | async `spawn` | `spawn_blocking` |
|------|--------------|------------------|
| 执行位置 | async worker / current_thread | 阻塞线程池 |
| 可以 yield | 是 (返回 Pending) | 否 (首次 poll 必须 Ready) |
| OwnedTasks | 是 | 否 (UnownedTask) |
| Schedule::schedule | 正常调度 | `unreachable!()` |
| Schedule::release | 从 OwnedTasks 移除 | 返回 None |
| abort 效果 | 下次 poll 时取消 | 闭包已执行中则无效 |
| coop budget | 每次 poll 设为 128 | `stop()` 设为 unconstrained |
| ref_count 初始 | 3 (Task + Notified + JoinHandle) | 3 (UnownedTask=2 + JoinHandle=1) |
