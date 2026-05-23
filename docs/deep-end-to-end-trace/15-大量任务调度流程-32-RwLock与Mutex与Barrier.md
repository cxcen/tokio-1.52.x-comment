# 15 大量任务调度流程 — 32 RwLock、Mutex 与 Barrier

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 Tokio 的三个同步原语：`RwLock`（基于 Semaphore 的读写锁）、`Mutex`（基于 Semaphore 的互斥锁）、`Barrier`（基于 watch::channel 的屏障），追踪 1000 任务场景下的数据结构变化。

---

## 1 Mutex：基于 Semaphore 的互斥锁

### 1.1 数据结构

源码：`tokio/src/sync/mutex.rs:133-138`

```rust
pub struct Mutex<T: ?Sized> {
    s: Semaphore,      // permits=1 的信号量（1=未锁，0=已锁）
    c: UnsafeCell<T>,  // 受保护的数据
}
```

**设计**：`Mutex` 就是 `permits=1` 的 `Semaphore`。`lock()` = `semaphore.acquire(1)`，`unlock()` = `semaphore.release(1)`。

### 1.2 lock/unlock 流程

```mermaid
graph TD
    Lock["mutex.lock().await"] --> Acquire["semaphore.acquire(1)\n若 permits=1: 立即获取，permits→0\n若 permits=0: 加入等待队列，挂起"]
    Acquire -->|"获取成功"| RetGuard["返回 MutexGuard\n  lock: &Mutex"]
    RetGuard --> UseData["访问 *guard（独占访问）"]
    UseData --> DropGuard["drop(guard)\n= MutexGuard::drop()\n= semaphore.release(1)\n  permits: 0→1\n  唤醒等待队列中的第一个任务"]
```

### 1.3 与 std::sync::Mutex 的对比

| 特性 | `tokio::sync::Mutex` | `std::sync::Mutex` |
|------|---------------------|-------------------|
| 等待方式 | 异步（挂起任务） | 同步（阻塞线程） |
| 跨 await 持有 | ✅ 安全 | ⚠️ 可能死锁 |
| 性能（无竞争） | 略低（Semaphore 开销） | 极高（futex 快速路径） |
| 适用场景 | async 代码中的共享状态 | 同步代码或短暂持有 |

**重要建议**：若锁内不需要 `.await`，优先使用 `std::sync::Mutex`（性能更好）。`tokio::sync::Mutex` 主要用于需要跨 `.await` 持有锁的场景。

---

## 2 RwLock：基于 Semaphore 的读写锁

### 2.1 数据结构

源码：`tokio/src/sync/rwlock.rs:87-99`

```rust
pub struct RwLock<T: ?Sized> {
    mr: u32,           // 最大并发读者数（默认 MAX_READS = u32::MAX >> 3）
    s: Semaphore,      // permits=mr 的信号量
    c: UnsafeCell<T>,  // 受保护的数据
}
```

**设计**：`RwLock` 使用 `permits=MAX_READS` 的 `Semaphore`：
- `read()` = `semaphore.acquire(1)`（消耗 1 个 permit）
- `write()` = `semaphore.acquire(MAX_READS)`（消耗所有 permit）

```mermaid
graph TD
    subgraph PERMITS["Semaphore permits 状态"]
        P1["初始: permits = MAX_READS\n无锁"]
        P2["1 个读者: permits = MAX_READS - 1\n可以继续读"]
        P3["N 个读者: permits = MAX_READS - N\n可以继续读（若 N < MAX_READS）"]
        P4["1 个写者: permits = 0\n独占，无法读写"]
        P1 --> P2 --> P3 --> P4
    end
```

### 2.2 read/write 流程

```mermaid
graph TD
    Read["rwlock.read().await"] --> AcqRead["semaphore.acquire(1)\n消耗 1 个 permit"]
    AcqRead -->|"成功"| RetReadGuard["返回 RwLockReadGuard\n多个读者可并发持有"]
    RetReadGuard --> DropRead["drop(guard)\n= semaphore.release(1)\n  permits += 1"]

    Write["rwlock.write().await"] --> AcqWrite["semaphore.acquire(MAX_READS)\n消耗所有 permit（独占）"]
    AcqWrite -->|"成功（无其他读写者）"| RetWriteGuard["返回 RwLockWriteGuard\n独占访问"]
    RetWriteGuard --> DropWrite["drop(guard)\n= semaphore.release(MAX_READS)\n  permits = MAX_READS\n  唤醒所有等待的读者或下一个写者"]
```

### 2.3 公平性：写者不会被读者饿死

由于 `Semaphore` 使用 FIFO 等待队列，写者（需要 MAX_READS 个 permit）不会被持续到来的读者饿死：

```
时间线：
  t=0: 读者 A 持有锁（permits = MAX_READS - 1）
  t=1: 写者 W 等待（需要 MAX_READS 个 permit，加入等待队列）
  t=2: 读者 B 尝试 read()
       → semaphore.try_acquire(1) 成功（permits > 0）
       → 但 Semaphore 的公平性：若等待队列非空，新请求也需要排队
       → 读者 B 加入等待队列（在写者 W 之后）
  t=3: 读者 A 释放锁（permits = MAX_READS - 1 + 1 = MAX_READS - 0）
       → 写者 W 仍在等待（需要 MAX_READS 个 permit）
       → 读者 B 在写者 W 之后，不会先于写者获取锁
  t=4: 写者 W 获取锁（permits = 0）
  t=5: 写者 W 释放锁（permits = MAX_READS）
       → 读者 B 获取锁
```

---

## 3 Barrier：基于 watch::channel 的屏障

### 3.1 数据结构

源码：`tokio/src/sync/barrier.rs:42-55`

```rust
pub struct Barrier {
    state: Mutex<BarrierState>,  // 保护 arrived 计数和 generation
    wait: watch::Receiver<usize>, // 等待 generation 更新
    n: usize,                    // 需要等待的任务数
}

struct BarrierState {
    waker: watch::Sender<usize>, // 发送 generation 更新
    arrived: usize,              // 已到达的任务数
    generation: usize,           // 当前代次（每次所有任务到达后递增）
}
```

**设计**：`Barrier` 使用 `watch::channel` 广播"所有任务已到达"的信号。`generation` 用于支持可重用屏障（同一个 `Barrier` 可以多次使用）。

### 3.2 wait 流程

源码：`barrier.rs:139-200`

```mermaid
graph TD
    Wait["barrier.wait().await"] --> LockState["state.lock()"]
    LockState --> IncrArrived["arrived += 1"]
    IncrArrived --> CheckN{"arrived == n?"}
    CheckN -->|"是（最后一个到达）"| Leader["is_leader = true\nwaker.send(generation)\n  → 广播 generation 更新\narrived = 0\ngeneration += 1\n返回 BarrierWaitResult(true)"]
    CheckN -->|"否（非最后一个）"| SaveGen["generation_copy = generation\nunlock state"]
    SaveGen --> WaitWatch["wait.changed().await\n等待 generation 更新"]
    WaitWatch --> CheckGen{"*wait.borrow() >= generation_copy?"}
    CheckGen -->|"是（已更新）"| RetFollower["返回 BarrierWaitResult(false)"]
    CheckGen -->|"否（虚假唤醒）"| WaitWatch
```

### 3.3 数据结构变化：4 个任务的 Barrier

```
Barrier::new(4)：
  state: Mutex { arrived: 0, generation: 1 }
  wait: watch::Receiver { version: 0 }
  n: 4

任务 A 调用 wait()：
  arrived: 0 → 1
  generation_copy = 1
  等待 watch::changed()

任务 B 调用 wait()：
  arrived: 1 → 2
  generation_copy = 1
  等待 watch::changed()

任务 C 调用 wait()：
  arrived: 2 → 3
  generation_copy = 1
  等待 watch::changed()

任务 D 调用 wait()（最后一个）：
  arrived: 3 → 4 == n
  is_leader = true
  waker.send(1)  ← 广播 generation=1
    → watch::Sender version: 0 → 1
    → 唤醒 A、B、C 的 watch::Receiver
  arrived: 4 → 0
  generation: 1 → 2
  返回 BarrierWaitResult(true)

任务 A、B、C 被唤醒：
  *wait.borrow() = 1 >= generation_copy(1) → true
  返回 BarrierWaitResult(false)
```

---

## 4 1000 任务场景下的同步原语使用

### 4.1 Mutex：共享状态保护

```rust
let counter = Arc::new(tokio::sync::Mutex::new(0u64));

for _ in 0..1000 {
    let counter = counter.clone();
    tokio::spawn(async move {
        let mut guard = counter.lock().await;
        *guard += 1;
        // guard 在此 drop，释放锁
    });
}
```

**性能分析**：

```
1000 个任务竞争同一个 Mutex：
  Semaphore.permits = 1
  同一时刻只有 1 个任务持有锁
  其余 999 个任务在 Semaphore 等待队列中

每次 lock/unlock 的开销：
  lock: semaphore.acquire(1) → 若有竞争，加入等待队列
  unlock: semaphore.release(1) → 唤醒等待队列中的第一个任务
  → 1 次 Mutex 操作 ≈ 1 次 Semaphore 操作 ≈ 1 次 Waker::wake()

总操作：1000 次 lock + 1000 次 unlock = 2000 次 Semaphore 操作
```

### 4.2 RwLock：读多写少场景

```rust
let config = Arc::new(tokio::sync::RwLock::new(Config::default()));

// 990 个读者任务
for _ in 0..990 {
    let config = config.clone();
    tokio::spawn(async move {
        let guard = config.read().await;
        use_config(&*guard);
    });
}

// 10 个写者任务
for _ in 0..10 {
    let config = config.clone();
    tokio::spawn(async move {
        let mut guard = config.write().await;
        update_config(&mut *guard);
    });
}
```

**性能分析**：

```
Semaphore.permits = MAX_READS (≈ 536870911)

990 个读者并发：
  每个 read() 消耗 1 个 permit
  permits: MAX_READS → MAX_READS - 990
  所有读者可以并发执行（无等待）

10 个写者（在读者之后）：
  每个 write() 需要 MAX_READS 个 permit
  当前 permits = MAX_READS - 990 < MAX_READS
  写者加入等待队列

990 个读者完成：
  permits: MAX_READS - 990 → MAX_READS
  第一个写者获取锁（permits → 0）
  其余 9 个写者继续等待
```

### 4.3 Barrier：阶段同步

```rust
let barrier = Arc::new(tokio::sync::Barrier::new(1000));

for i in 0..1000 {
    let barrier = barrier.clone();
    tokio::spawn(async move {
        // 阶段 1：并行计算
        let result = compute(i).await;

        // 等待所有任务完成阶段 1
        let wait_result = barrier.wait().await;
        if wait_result.is_leader() {
            println!("All tasks completed phase 1");
        }

        // 阶段 2：使用阶段 1 的结果
        process(result).await;
    });
}
```

**数据结构变化**：

```
Barrier::new(1000)：
  state: { arrived: 0, generation: 1 }
  n: 1000

前 999 个任务调用 wait()：
  arrived: 0 → 999
  各自等待 watch::changed()

第 1000 个任务调用 wait()：
  arrived: 999 → 1000 == n
  waker.send(1)  ← 广播
  arrived: 1000 → 0
  generation: 1 → 2
  返回 BarrierWaitResult(true)

999 个等待的任务被唤醒：
  *wait.borrow() = 1 >= generation_copy(1) → true
  返回 BarrierWaitResult(false)
  继续执行阶段 2
```

---

## 5 三种同步原语的对比

```mermaid
graph TD
    subgraph COMPARISON2["同步原语对比"]
        M["Mutex\n  permits=1 的 Semaphore\n  独占访问\n  适用：写多读少或写操作复杂"]
        RW["RwLock\n  permits=MAX_READS 的 Semaphore\n  读并发，写独占\n  适用：读多写少"]
        B["Barrier\n  watch::channel + Mutex\n  等待所有任务到达同一点\n  适用：阶段同步"]
    end
```

| 特性 | `Mutex` | `RwLock` | `Barrier` |
|------|---------|----------|-----------|
| 并发读 | ❌ | ✅ | N/A |
| 并发写 | ❌ | ❌ | N/A |
| 底层实现 | Semaphore(1) | Semaphore(MAX_READS) | watch + Mutex |
| 公平性 | FIFO | FIFO（写者不饿死） | 所有任务同时释放 |
| 可重用 | ✅ | ✅ | ✅（generation 机制） |
| 适用场景 | 独占访问 | 读多写少 | 阶段同步 |

---

## 6 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `Mutex` 结构体 | `sync/mutex.rs:133-138` |
| `Mutex::lock` | `sync/mutex.rs:434` |
| `Mutex::try_lock` | `sync/mutex.rs:682` |
| `RwLock` 结构体 | `sync/rwlock.rs:87-99` |
| `RwLock::read` | `sync/rwlock.rs:436` |
| `RwLock::write` | `sync/rwlock.rs:780` |
| `MAX_READS` 常量 | `sync/rwlock.rs:24` |
| `Barrier` 结构体 | `sync/barrier.rs:42-48` |
| `BarrierState` 结构体 | `sync/barrier.rs:51-55` |
| `Barrier::wait_internal` | `sync/barrier.rs:139-200` |
| `BarrierWaitResult::is_leader` | `sync/barrier.rs:210` |
