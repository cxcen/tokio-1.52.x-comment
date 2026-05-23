# 15 大量任务调度流程 — 14 OwnedTasks 分片链表与任务所有权

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 `OwnedTasks` 的分片链表设计：如何通过分片减少锁竞争、`owner_id` 如何防止跨调度器执行、关闭时的并行取消策略，以及与 `LocalOwnedTasks` 的对比。

---

## 1 为什么需要 OwnedTasks

Tokio 需要在运行时关闭时取消所有活跃任务。若没有集中的所有权管理，就无法枚举所有任务。`OwnedTasks` 是运行时持有所有活跃任务所有权引用的容器。

```mermaid
graph TD
    subgraph WITHOUT["没有 OwnedTasks"]
        T1["Task A\n只有 JoinHandle 持有引用\nJoinHandle drop 后无法找到任务"]
        T2["Task B\n运行时关闭时无法取消"]
        T3["Task C\n内存泄漏风险"]
        T1 --> LEAK["无法枚举\n无法批量取消"]
        T2 --> LEAK
        T3 --> LEAK
    end

    subgraph WITH["有 OwnedTasks"]
        OT["OwnedTasks\n持有所有活跃任务的引用"]
        TA["Task A"] --> OT
        TB["Task B"] --> OT
        TC["Task C"] --> OT
        OT --> CANCEL["关闭时批量取消\n所有任务"]
    end
```

**三重所有权**：每个任务有三个引用持有者：
1. `OwnedTasks`（运行时所有权，用于关闭时取消）
2. `Notified`/调度队列（调度所有权，用于执行）
3. `JoinHandle`（用户所有权，用于等待结果）

---

## 2 数据结构全貌

源码：`tokio/src/runtime/task/list.rs`

```mermaid
graph TD
    OT["OwnedTasks(S)\n  list: ShardedList\n  id: NonZeroU64\n  closed: AtomicBool"]
    OT --> SL["ShardedList\n  lists: Box([Mutex(LinkedList); N])\n  shard_mask: usize\n  len: AtomicUsize"]
    SL --> S0["Shard 0\n  Mutex(LinkedList)\n  [Task_0, Task_4, Task_8, ...]"]
    SL --> S1["Shard 1\n  Mutex(LinkedList)\n  [Task_1, Task_5, Task_9, ...]"]
    SL --> S2["Shard 2\n  Mutex(LinkedList)\n  [Task_2, Task_6, ...]"]
    SL --> S3["Shard 3\n  Mutex(LinkedList)\n  [Task_3, Task_7, ...]"]
```

### 分片数量计算

源码：`list.rs:264-267`

```rust
fn gen_shared_list_size(num_cores: usize) -> usize {
    const MAX_SHARED_LIST_SIZE: usize = 1 << 16;  // 65536
    usize::min(MAX_SHARED_LIST_SIZE, num_cores.next_power_of_two() * 4)
}
```

| num_cores | next_power_of_two | × 4 | 实际分片数 |
|-----------|-------------------|-----|-----------|
| 1 | 1 | 4 | 4 |
| 4 | 4 | 16 | 16 |
| 8 | 8 | 32 | 32 |
| 16 | 16 | 64 | 64 |
| 128 | 128 | 512 | 512 |

**4 worker 场景**：分片数 = 16，每个分片有独立的 `Mutex<LinkedList>`。

### 分片选择：任务指针哈希

任务属于哪个分片由其指针地址决定：

```rust
// util/sharded_list.rs
fn shard_inner(&self, id: usize) -> MutexGuard<...> {
    unsafe { self.lists.get_unchecked(id & self.shard_mask).lock() }
}
```

`id` 来自 `Task::get_shard_id`，通常是任务指针的某些位。`shard_mask = shard_size - 1`（因为 shard_size 是 2 的幂），所以 `id & shard_mask` 等价于 `id % shard_size`，但更快。

---

## 3 任务绑定：bind_inner

源码：`list.rs:163-186`

```mermaid
graph TD
    BI["bind_inner(task, notified)"] --> SetOwner["task.header().set_owner_id(self.id)\n将容器 ID 写入 Header.owner_id"]
    SetOwner --> LockShard["list.lock_shard(&task)\n根据任务指针选择分片\n获取该分片的 Mutex 锁"]
    LockShard --> ClosedCheck{"self.closed.load(Acquire)?"}
    ClosedCheck -->|"true (已关闭)"| DropShard["drop(shard)\ntask.shutdown()\n返回 None"]
    ClosedCheck -->|"false (未关闭)"| PushTask["shard.push(task)\n将任务加入分片链表头部\n返回 Some(notified)"]
```

**关键设计：在持锁状态下检查 closed**

```
竞争窗口（若不在持锁状态下检查）：
  线程 A: closed.load() → false（未关闭）
  线程 B: close_and_shutdown_all() → closed.store(true)
  线程 B: 遍历所有分片，取消所有任务（此时 task 还未加入）
  线程 A: shard.push(task)  ← 任务加入后永远不会被取消！

正确做法（在持锁状态下检查）：
  线程 A: lock_shard() → 获取锁
  线程 B: close_and_shutdown_all() → 尝试 lock_shard() → 等待
  线程 A: closed.load() → false → push(task) → 释放锁
  线程 B: 获取锁 → pop_back() → 取消 task ✓
```

---

## 4 owner_id：防止跨调度器执行

每个任务的 `Header.owner_id` 记录其所属 `OwnedTasks` 的 ID。在 `assert_owner` 时验证：

```rust
pub(crate) fn assert_owner(&self, task: Notified<S>) -> LocalNotified<S> {
    debug_assert_eq!(task.header().get_owner_id(), Some(self.id));
    LocalNotified { task: task.0, _not_send: PhantomData }
}
```

**为什么需要 owner_id？**

在 `block_in_place` 场景中，Core 可能被转移到新线程。新线程需要验证从 run_queue 取出的任务确实属于当前调度器，防止执行属于其他运行时的任务。

```mermaid
graph TD
    subgraph NORMAL["正常场景"]
        W0["Worker[0]\n  OwnedTasks.id = 42"]
        T_A["Task A\n  owner_id = 42"]
        W0 -->|"assert_owner: 42 == 42 ✓"| T_A
    end

    subgraph WRONG["错误场景（被防止）"]
        W1["Worker[1] (Runtime B)\n  OwnedTasks.id = 99"]
        T_B["Task B (Runtime A)\n  owner_id = 42"]
        W1 -->|"assert_owner: 99 != 42 ✗\npanic!"| T_B
    end
```

---

## 5 任务移除：release

任务完成后，`Harness::complete()` 调用 `scheduler.release(task)` 将任务从 `OwnedTasks` 移除：

源码：`list.rs:247-258`

```rust
pub(crate) fn remove(&self, task: &Task<S>) -> Option<Task<S>> {
    let task_id = task.header().get_owner_id()?;
    // 若 owner_id 为 None，说明任务不在任何列表中
    if task_id != self.id {
        return None;  // 不属于此容器
    }
    // Safety: owner_id 匹配，任务在此容器的某个分片中
    unsafe { self.list.remove(task.header().into()) }
}
```

```mermaid
graph TD
    Release["scheduler.release(task)\n= OwnedTasks::remove(task)"] --> GetOwner["task.header().get_owner_id()"]
    GetOwner -->|"None"| RetNone["返回 None\n(任务不在任何列表)"]
    GetOwner -->|"Some(id)"| IdCheck{"id == self.id?"}
    IdCheck -->|"否"| RetNone2["返回 None\n(不属于此容器)"]
    IdCheck -->|"是"| LockShard2["list.remove(header_ptr)\n  get_shard_id(ptr) → 分片 ID\n  lock_shard(id)\n  linked_list.remove(ptr)"]
    LockShard2 --> RetTask["返回 Some(Task)\n(调用者减少引用计数)"]
```

---

## 6 关闭时的并行取消

源码：`list.rs:206-223`

```mermaid
graph TD
    CAS["close_and_shutdown_all(start)"] --> SetClosed["closed.store(true, Release)\n防止新任务绑定"]
    SetClosed --> ShardLoop["for i in start..shard_size+start:\n  loop:\n    task = list.pop_back(i)\n    match task:\n      Some(t) → t.shutdown()\n      None → break"]
```

**并行策略**：4 个 worker 各自从不同的随机起始分片开始，并行遍历所有分片：

```
Worker[0]: start=3  → 遍历分片 3,4,5,...,15,0,1,2
Worker[1]: start=7  → 遍历分片 7,8,9,...,15,0,1,...,6
Worker[2]: start=11 → 遍历分片 11,12,...,15,0,...,10
Worker[3]: start=1  → 遍历分片 1,2,3,...,15,0
```

每个分片有独立的锁，不同 worker 操作不同分片时完全并行，无竞争。同一分片被多个 worker 竞争时，只有一个 worker 能取到任务（`pop_back` 返回 `None` 后另一个 worker 跳过）。

### 数据结构变化（关闭时）

```
关闭前（1000 个任务，16 个分片）：
  Shard[0]:  [Task_0, Task_16, Task_32, ...]  ← 约 62 个任务
  Shard[1]:  [Task_1, Task_17, Task_33, ...]
  ...
  Shard[15]: [Task_15, Task_31, ...]
  closed: false
  len: 1000

Worker[0] 从 Shard[3] 开始取消：
  Shard[3]: pop_back() → Task_3 → task.shutdown()
  Shard[3]: pop_back() → Task_19 → task.shutdown()
  ...
  Shard[3]: pop_back() → None → 移到 Shard[4]

关闭后：
  所有分片: []
  closed: true
  len: 0
```

---

## 7 ShardedList 的侵入式链表

`OwnedTasks` 使用**侵入式双向链表**——链表指针直接存储在 `Trailer.owned` 字段中，无需额外分配节点：

```
Cell<T, S> 内存布局：
┌──────────────────────────────────────────┐
│  Header                                  │
│    state: AtomicUsize                    │
│    owner_id: UnsafeCell<Option<u64>>     │  ← 分片 ID 来源
│    ...                                   │
├──────────────────────────────────────────┤
│  Core<T, S>                              │
│    stage: Stage<T>                       │
│    ...                                   │
├──────────────────────────────────────────┤
│  Trailer                                 │
│    owned: linked_list::Pointers<Header>  │  ← 链表指针（prev + next）
│    waker: UnsafeCell<Option<Waker>>      │
│    ...                                   │
└──────────────────────────────────────────┘
```

**侵入式链表的优势**：
- 零额外分配——链表节点就是任务本身
- 从任务指针可以直接访问链表指针（固定偏移量）
- 从链表节点可以直接访问任务数据（同一块内存）

---

## 8 OwnedTasks vs LocalOwnedTasks

| 特性 | `OwnedTasks` | `LocalOwnedTasks` |
|------|-------------|-------------------|
| 线程安全 | ✅ Send + Sync | ❌ !Send + !Sync |
| 任务类型 | 仅 Send 任务 | Send + non-Send 任务 |
| 内部结构 | 分片链表（多 Mutex） | 单链表（UnsafeCell） |
| 使用场景 | 多线程调度器 | LocalSet、current_thread |
| 关闭并行度 | 多 worker 并行取消 | 单线程顺序取消 |
| 锁竞争 | 分片减少竞争 | 无锁（单线程） |

```mermaid
graph LR
    subgraph MT["多线程调度器"]
        OT2["OwnedTasks\n分片链表\n16 个 Mutex"]
        W0b["Worker[0]"] --> OT2
        W1b["Worker[1]"] --> OT2
        W2b["Worker[2]"] --> OT2
        W3b["Worker[3]"] --> OT2
    end

    subgraph ST["单线程调度器 / LocalSet"]
        LOT["LocalOwnedTasks\n单链表\nUnsafeCell"]
        WT["单个线程"] --> LOT
    end
```

---

## 9 完整生命周期：1000 个任务的 OwnedTasks 状态变化

### 9.1 spawn 阶段（0 → 1000 个任务）

```
初始状态：
  OwnedTasks { len: 0, closed: false }
  所有分片: []

spawn 第 1 个任务：
  new_task() → (Task_0, Notified_0, JoinHandle_0)
  bind_inner(Task_0, Notified_0):
    Task_0.header.owner_id = OwnedTasks.id
    shard_id = ptr(Task_0) & 0xF  (假设 = 7)
    lock Shard[7]
    closed? No
    Shard[7].push_front(Task_0)
    return Some(Notified_0)
  OwnedTasks.len: 0 → 1

spawn 第 2-1000 个任务：类似
  OwnedTasks.len: 1 → 1000
  各分片约有 62-63 个任务
```

### 9.2 执行阶段（任务逐渐完成）

```
Task_0 完成：
  Harness::complete():
    scheduler.release(Task_0)
    = OwnedTasks::remove(Task_0)
      get_owner_id() = OwnedTasks.id ✓
      shard_id = ptr(Task_0) & 0xF = 7
      lock Shard[7]
      linked_list.remove(Task_0)
      return Some(Task_0)
    num_release = 1 (OwnedTasks 引用)
    state.transition_to_terminal(1)
    → ref_count 减少
  OwnedTasks.len: 1000 → 999
```

### 9.3 关闭阶段（并行取消剩余任务）

```
假设 500 个任务已完成，500 个仍在等待 I/O：
  OwnedTasks.len: 500
  各分片约有 31-32 个任务

close_and_shutdown_all(start=3) [Worker[0]]:
  closed.store(true, Release)
  Shard[3]: pop_back() × 31 → 31 次 task.shutdown()
  Shard[4]: pop_back() × 32 → 32 次 task.shutdown()
  ...

close_and_shutdown_all(start=7) [Worker[1]]:
  closed.store(true, Release)  (幂等)
  Shard[7]: pop_back() × 31 → 31 次 task.shutdown()
  ...

最终：
  OwnedTasks.len: 0
  所有分片: []
  closed: true
```

---

## 10 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `OwnedTasks` 结构体 | `runtime/task/list.rs:67-74` |
| `OwnedTasks::new` | `runtime/task/list.rs:101-108` |
| `OwnedTasks::bind` | `runtime/task/list.rs:120-135` |
| `bind_inner` | `runtime/task/list.rs:163-186` |
| `OwnedTasks::remove` | `runtime/task/list.rs:247-258` |
| `close_and_shutdown_all` | `runtime/task/list.rs:206-223` |
| `gen_shared_list_size` | `runtime/task/list.rs:264-267` |
| `ShardedList` 结构体 | `util/sharded_list.rs:15-20` |
| `ShardedList::lock_shard` | `util/sharded_list.rs:95-99` |
| `ShardedList::pop_back` | `util/sharded_list.rs:65-68` |
| `ShardedList::remove` | `util/sharded_list.rs:82-90` |
| `Trailer.owned` 链表指针 | `runtime/task/core.rs:148-155` |
