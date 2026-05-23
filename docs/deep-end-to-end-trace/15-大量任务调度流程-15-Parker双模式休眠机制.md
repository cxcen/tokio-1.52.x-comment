# 15 大量任务调度流程 — 15 Parker 双模式休眠机制

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析多线程调度器的 Parker/Unparker 实现：驱动器感知的双模式休眠（PARKED_DRIVER vs PARKED_CONDVAR）、SeqCst 内存序的必要性、eager driver handoff 优化，以及 4 worker 场景下的竞争行为。

---

## 1 为什么需要特殊的 Parker

标准库的 `thread::park/unpark` 只能让线程休眠和唤醒，无法在休眠期间处理 I/O 事件。Tokio 的 Parker 在休眠时同时承担 I/O 驱动器的职责：

```mermaid
graph TD
    subgraph STD["std::thread::park"]
        P1["线程休眠\n等待 unpark()"]
        P1 -->|"unpark()"| P2["线程唤醒\n继续执行"]
        P1 -->|"休眠期间"| NOTHING["什么都不做\nI/O 事件积压"]
    end

    subgraph TOKIO["Tokio Parker (PARKED_DRIVER)"]
        TP1["线程休眠\n同时持有 I/O 驱动器"]
        TP1 -->|"epoll_wait 返回"| TP2["处理 I/O 事件\n唤醒相关任务\n继续执行"]
        TP1 -->|"unpark()"| TP3["写入 eventfd\n唤醒 epoll_wait\n线程返回"]
    end
```

**关键设计**：同一时刻只有一个 worker 持有驱动器（通过 `TryLock`），其他 worker 通过 condvar 休眠，由持有驱动器的 worker 在处理完 I/O 事件后唤醒它们。

---

## 2 数据结构

源码：`tokio/src/runtime/scheduler/multi_thread/park.rs`

```mermaid
graph TD
    Parker["Parker\n  inner: Arc(Inner)"] --> Inner["Inner\n  state: AtomicUsize\n  mutex: Mutex(())\n  condvar: Condvar\n  shared: Arc(Shared)"]
    Inner --> Shared["Shared (所有 Parker 共享)\n  driver: TryLock(Driver)\n  handle: driver::Handle"]
    Shared --> Driver["Driver\n  io: io::Driver (epoll)\n  time: time::Driver\n  signal: signal::Driver"]

    Unparker["Unparker\n  inner: Arc(Inner)"] --> Inner
```

### 状态常量

```rust
const EMPTY:         usize = 0;  // 线程活跃，未休眠
const PARKED_CONDVAR: usize = 1;  // 通过 condvar 休眠（未持有驱动器）
const PARKED_DRIVER:  usize = 2;  // 通过驱动器休眠（持有驱动器，处理 I/O）
const NOTIFIED:       usize = 3;  // 已收到唤醒通知，下次 park 立即返回
```

### 状态机

```mermaid
stateDiagram-v2
    direction LR
    EMPTY --> PARKED_DRIVER: park()\n获取驱动器锁成功
    EMPTY --> PARKED_CONDVAR: park()\n获取驱动器锁失败
    EMPTY --> NOTIFIED: unpark()\n(快速路径：线程还未休眠)
    PARKED_DRIVER --> EMPTY: epoll_wait 返回\n或 eventfd 被写入
    PARKED_CONDVAR --> EMPTY: condvar.notify_one()
    PARKED_DRIVER --> NOTIFIED: unpark() 写入 eventfd
    PARKED_CONDVAR --> NOTIFIED: unpark() notify_one
    NOTIFIED --> EMPTY: park() 快速返回\n(CAS NOTIFIED→EMPTY)
```

---

## 3 park() 完整流程

源码：`park.rs:181-300`

```mermaid
graph TD
    Park["Inner::park(handle)"] --> FastCheck["state.compare_exchange\n(NOTIFIED, EMPTY, SeqCst, SeqCst)"]
    FastCheck -->|"成功 (已有通知)"| ReturnFast["立即返回 HadDriver::No\n(快速路径，无需休眠)"]
    FastCheck -->|"失败 (state=EMPTY)"| TryDriver["driver.try_lock()\n尝试获取驱动器锁"]

    TryDriver -->|"成功"| ParkDriver["park_driver(handle, timeout)"]
    TryDriver -->|"失败"| ParkCondvar["park_condvar(duration)"]

    subgraph PD["park_driver 路径"]
        PD1["state.compare_exchange\n(EMPTY, PARKED_DRIVER, SeqCst, SeqCst)"]
        PD1 -->|"成功"| PD2["driver.park(handle)\n= epoll_wait(timeout)\n处理 I/O/时间事件"]
        PD1 -->|"失败 (NOTIFIED)"| PD3["state.swap(EMPTY)\n立即返回 HadDriver::Yes"]
        PD2 --> PD4["state.compare_exchange\n(PARKED_DRIVER, EMPTY, SeqCst, SeqCst)"]
        PD4 -->|"成功"| PD5["返回 HadDriver::Yes"]
        PD4 -->|"失败 (NOTIFIED)"| PD6["state.swap(EMPTY)\n返回 HadDriver::Yes"]
    end

    subgraph PC["park_condvar 路径"]
        PC1["state.compare_exchange\n(EMPTY, PARKED_CONDVAR, SeqCst, SeqCst)"]
        PC1 -->|"成功"| PC2["mutex.lock()\ncondvar.wait(lock)\n(释放锁并休眠)"]
        PC1 -->|"失败 (NOTIFIED)"| PC3["state.swap(EMPTY)\n立即返回 HadDriver::No"]
        PC2 --> PC4["被唤醒后:\nstate.compare_exchange\n(NOTIFIED, EMPTY)\n返回 HadDriver::No"]
    end

    ParkDriver --> PD1
    ParkCondvar --> PC1
```

---

## 4 unpark() 完整流程

源码：`park.rs:170-179`

```mermaid
graph TD
    Unpark["Unparker::unpark(driver_handle)"] --> SwapNotified["state.swap(NOTIFIED, SeqCst)"]
    SwapNotified --> PrevCheck{"prev 状态?"}
    PrevCheck -->|"EMPTY\n(线程活跃)"| Done1["设置 NOTIFIED\n线程下次 park 时快速返回"]
    PrevCheck -->|"NOTIFIED\n(已有通知)"| Done2["幂等，无需操作"]
    PrevCheck -->|"PARKED_CONDVAR"| WakeCondvar["mutex.lock()\ncondvar.notify_one()\n唤醒休眠线程"]
    PrevCheck -->|"PARKED_DRIVER"| WakeDriver["driver_handle.unpark()\n写入 eventfd\n唤醒 epoll_wait"]
```

**为什么用 `swap` 而非 `compare_exchange`？**

`swap(NOTIFIED)` 是无条件设置，无论当前状态如何都设为 NOTIFIED，然后根据旧值决定后续操作。这比 CAS 更简单，且对所有状态都正确：
- `EMPTY → NOTIFIED`：线程还未休眠，下次 park 快速返回
- `NOTIFIED → NOTIFIED`：幂等，已有通知
- `PARKED_CONDVAR → NOTIFIED`：唤醒 condvar
- `PARKED_DRIVER → NOTIFIED`：唤醒 epoll_wait

---

## 5 为什么用 SeqCst

源码注释（`park.rs:34`）：

```rust
use std::sync::atomic::Ordering::SeqCst;
```

Parker 的所有原子操作都使用 `SeqCst`（顺序一致性），这是最强的内存序。

**必要性分析**：

```
竞争场景（若使用 Relaxed）：

线程 A (park):                    线程 B (unpark):
  state.store(PARKED_CONDVAR, Relaxed)
                                    state.swap(NOTIFIED, Relaxed)
                                    // 看到 EMPTY（Relaxed 不保证可见性）
                                    // 不调用 condvar.notify_one()
  mutex.lock()
  condvar.wait(lock)
  // 永远等待！
```

使用 `SeqCst` 建立全序，确保：
1. 线程 A 设置 `PARKED_CONDVAR` 对线程 B 可见
2. 线程 B 的 `swap(NOTIFIED)` 对线程 A 可见
3. 不会出现"A 已休眠但 B 看不到"的情况

---

## 6 驱动器竞争：TryLock

源码：`tokio/src/util/try_lock.rs`

```mermaid
graph TD
    subgraph FOUR_WORKERS["4 个 worker 同时尝试 park"]
        W0c["Worker[0]\ntry_lock() → 成功\nPARKED_DRIVER\nepoll_wait(timeout)"]
        W1c["Worker[1]\ntry_lock() → 失败\nPARKED_CONDVAR\ncondvar.wait()"]
        W2c["Worker[2]\ntry_lock() → 失败\nPARKED_CONDVAR\ncondvar.wait()"]
        W3c["Worker[3]\ntry_lock() → 失败\nPARKED_CONDVAR\ncondvar.wait()"]
    end

    subgraph IO_EVENT["I/O 事件到来"]
        EPOLL["epoll_wait 返回\nWorker[0] 处理事件\n唤醒相关任务"]
        EPOLL --> WAKE_TASKS["schedule_task(notified)\n→ notify_parked_local()\n→ worker_to_notify()\n→ unpark(Worker[1])"]
        WAKE_TASKS --> W1_WAKE["Worker[1] 被唤醒\n从 condvar 返回\n执行任务"]
    end

    W0c --> EPOLL
```

**TryLock 的实现**：

```rust
pub(crate) struct TryLock<T> {
    locked: AtomicBool,
    data: UnsafeCell<T>,
}

impl<T> TryLock<T> {
    pub(crate) fn try_lock(&self) -> Option<TryLockGuard<'_, T>> {
        if self.locked.compare_exchange(false, true, Acquire, Relaxed).is_ok() {
            Some(TryLockGuard { lock: self })
        } else {
            None  // 已被其他线程持有
        }
    }
}
```

`TryLock` 是非阻塞的——若驱动器已被持有，立即返回 `None`，worker 转而使用 condvar 休眠。

---

## 7 HadDriver 与 eager driver handoff

`park()` 返回 `HadDriver` 枚举，用于 eager driver handoff 优化：

源码：`worker.rs:683`

```rust
let had_driver = core.park(&self.worker);
if had_driver == HadDriver::Yes {
    // 持有驱动器的 worker 在执行第一个任务后主动通知其他 worker 接管驱动器
    self.worker.handle.notify_parked_local();
}
```

**为什么需要 eager handoff？**

```
没有 eager handoff 的问题：
  Worker[0] 持有驱动器，epoll_wait 返回
  Worker[0] 处理 I/O 事件，唤醒 100 个任务
  Worker[0] 开始执行第一个任务（可能耗时较长）
  Worker[1,2,3] 仍在 condvar 休眠
  → 100 个任务只有 Worker[0] 在执行，其他 worker 闲置

有 eager handoff：
  Worker[0] 持有驱动器，epoll_wait 返回
  Worker[0] 处理 I/O 事件，唤醒 100 个任务
  Worker[0] 通知 Worker[1] 接管驱动器（notify_parked_local）
  Worker[0] 执行第一个任务
  Worker[1] 醒来，try_lock 驱动器，继续处理 I/O
  Worker[2,3] 也被唤醒，执行任务
  → 4 个 worker 并行执行，吞吐量提升
```

---

## 8 park_timeout：带超时的休眠

源码：`park.rs:127-157`

`park_timeout` 用于 `maintenance()` 中的零超时 park（`park_yield`）和 Timer 驱动的超时 park：

```mermaid
graph TD
    PT["park_timeout(handle, duration)"] --> TryDriver2["driver.try_lock()"]
    TryDriver2 -->|"成功"| PD_TO["park_driver(handle, Some(duration))\n= epoll_wait(duration)\n超时后返回，处理 Timer 事件"]
    TryDriver2 -->|"失败"| PC_TO["park_condvar(Some(duration))\n= condvar.wait_timeout(lock, duration)\n超时后返回"]
```

**零超时 park（park_yield）**：

```rust
// worker.rs 中的 maintenance()
fn park_yield(&mut self, core: Box<Core>) -> Box<Core> {
    core.park_timeout(&self.worker, Some(Duration::ZERO))
    // duration=0 → epoll_wait(timeout=0) 或 condvar.wait_timeout(0)
    // 立即返回，但处理了所有待处理的 I/O 事件
}
```

零超时 park 的作用：在不真正休眠的情况下，让驱动器处理一轮 I/O 事件（`epoll_wait(0)` 立即返回所有就绪事件）。

---

## 9 4 worker 场景下的完整 park/unpark 时序

```mermaid
graph TD
    subgraph INIT["初始状态：所有 worker 活跃"]
        S0["Worker[0]: state=EMPTY"]
        S1["Worker[1]: state=EMPTY"]
        S2["Worker[2]: state=EMPTY"]
        S3["Worker[3]: state=EMPTY"]
    end

    subgraph PARK["队列空，worker 逐渐 park"]
        P0["Worker[0]: try_lock 成功\nstate: EMPTY→PARKED_DRIVER\nepoll_wait(None)"]
        P1["Worker[1]: try_lock 失败\nstate: EMPTY→PARKED_CONDVAR\ncondvar.wait()"]
        P2["Worker[2]: try_lock 失败\nstate: EMPTY→PARKED_CONDVAR\ncondvar.wait()"]
        P3["Worker[3]: try_lock 失败\nstate: EMPTY→PARKED_CONDVAR\ncondvar.wait()"]
        P0 --> P1 --> P2 --> P3
    end

    subgraph WAKE["新任务到来（远程 spawn）"]
        R1["push_remote_task(task)\nnotify_parked_remote()\n→ worker_to_notify() → Worker[1]\n→ Worker[1].unpark.unpark(driver)"]
        R1 --> W1["Worker[1].state: PARKED_CONDVAR→NOTIFIED\ncondvar.notify_one()\nWorker[1] 醒来"]
        W1 --> W1_RUN["Worker[1]: state: NOTIFIED→EMPTY\n执行任务\n若有更多任务: notify_parked_local()\n→ 唤醒 Worker[2]"]
    end

    subgraph IO_WAKE["I/O 事件到来"]
        IO1["epoll_wait 返回\nWorker[0] 处理事件\n唤醒 50 个任务"]
        IO1 --> IO2["Worker[0].state: PARKED_DRIVER→EMPTY\n返回 HadDriver::Yes\nnotify_parked_local() → 唤醒 Worker[2]"]
        IO2 --> IO3["Worker[0] 执行任务\nWorker[2] 醒来执行任务"]
    end

    INIT --> PARK
    PARK --> WAKE
    PARK --> IO_WAKE
```

---

## 10 数据结构快照：各状态下的 Parker

### 10.1 所有 worker 休眠（等待 I/O）

```
Worker[0].parker.inner:
  state:   PARKED_DRIVER (2)
  mutex:   unlocked
  condvar: -
  shared.driver: locked (Worker[0] 持有)

Worker[1].parker.inner:
  state:   PARKED_CONDVAR (1)
  mutex:   locked (condvar.wait 持有)
  condvar: waiting

Worker[2].parker.inner:
  state:   PARKED_CONDVAR (1)
  mutex:   locked
  condvar: waiting

Worker[3].parker.inner:
  state:   PARKED_CONDVAR (1)
  mutex:   locked
  condvar: waiting

Idle.state: num_unparked=0, num_searching=0
Idle.Synced.sleepers: [1, 2, 3]  (Worker[0] 不在 sleepers，它持有驱动器)
```

### 10.2 unpark(Worker[1]) 调用后

```
Worker[1].parker.inner:
  state:   NOTIFIED (3)  ← swap(NOTIFIED) 设置
  mutex:   unlocked  ← condvar.notify_one() 后 condvar.wait 返回，释放锁
  condvar: -

Idle.state: num_unparked=1, num_searching=1
Idle.Synced.sleepers: [2, 3]  ← Worker[1] 已从 sleepers 移除
```

### 10.3 Worker[1] 执行任务后

```
Worker[1].parker.inner:
  state:   EMPTY (0)  ← park() 快速路径 CAS(NOTIFIED→EMPTY)
  (Worker[1] 正在执行任务，不在 park 中)

Idle.state: num_unparked=2, num_searching=0
  (Worker[1] 完成 transition_from_searching，不再搜索)
```

---

## 11 与 park.rs（current_thread）的对比

| 特性 | `multi_thread/park.rs` | `park.rs` (current_thread) |
|------|----------------------|---------------------------|
| 驱动器集成 | ✅ 双模式（DRIVER/CONDVAR） | ✅ 单模式（直接持有驱动器） |
| 多线程竞争 | ✅ TryLock 竞争驱动器 | ❌ 单线程，无竞争 |
| HadDriver | ✅ 返回，用于 eager handoff | ❌ 不需要 |
| condvar | ✅ 无法获取驱动器时使用 | ❌ 不需要 |
| SeqCst | ✅ 防止 park/unpark 竞争 | ✅ 同样需要 |

---

## 12 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `Parker`/`Unparker` 结构体 | `scheduler/multi_thread/park.rs:41-57` |
| 状态常量 | `scheduler/multi_thread/park.rs:77-83` |
| `Inner::park` | `scheduler/multi_thread/park.rs:181-200` |
| `park_driver` | `scheduler/multi_thread/park.rs:253-300` |
| `park_condvar` | `scheduler/multi_thread/park.rs:205-250` |
| `Unparker::unpark` | `scheduler/multi_thread/park.rs:170-179` |
| `TryLock` | `util/try_lock.rs` |
| eager driver handoff | `scheduler/multi_thread/worker.rs:683` |
| `park_timeout` (park_yield) | `scheduler/multi_thread/park.rs:127-157` |
