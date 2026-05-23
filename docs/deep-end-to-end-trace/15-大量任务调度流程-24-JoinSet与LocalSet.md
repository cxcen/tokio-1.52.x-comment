# 15 大量任务调度流程 — 24 JoinSet 与 LocalSet

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 `JoinSet`（基于 `IdleNotifiedSet` 的任务集合）和 `LocalSet`（non-Send 任务的单线程执行环境）的内部实现，追踪 1000 任务场景下的数据结构变化。

---

## 1 JoinSet：任务集合管理

### 1.1 核心数据结构

源码：`tokio/src/task/join_set.rs:64-66`

```mermaid
graph TD
    JS["JoinSet(T)\n  inner: IdleNotifiedSet(JoinHandle(T))"]
    JS --> INS["IdleNotifiedSet(JoinHandle(T))\n  lists: Arc(Lists(JoinHandle(T)))\n  length: usize"]
    INS --> LISTS["Lists = Mutex(ListsInner)\n  notified: LinkedList(ListEntry)\n  idle: LinkedList(ListEntry)\n  waker: Option(Waker)"]
    LISTS --> LE["ListEntry(JoinHandle(T))\n  value: UnsafeCell(ManuallyDrop(JoinHandle(T)))\n  parent: Arc(Lists)\n  _pin: PhantomPinned"]
```

**两个链表的语义**：

| 链表 | 含义 | 何时移入 |
|------|------|---------|
| `notified` | 任务已完成，等待被 `join_next` 取走 | 任务完成时，waker 被调用 |
| `idle` | 任务仍在运行，等待完成 | `spawn` 时，或 `join_next` poll 后 |

### 1.2 spawn：将任务加入 JoinSet

源码：`join_set.rs:142-160`

```mermaid
graph TD
    Spawn["JoinSet::spawn(future)"] --> SpawnTask["tokio::spawn(future)\n返回 JoinHandle(T)"]
    SpawnTask --> InsertIdle["inner.insert_idle(join_handle)\n将 JoinHandle 加入 idle 链表"]
    InsertIdle --> SetWaker["entry.set_waker(lists_waker)\n设置 JoinHandle 的 waker\n= IdleNotifiedSet 的 waker"]
    SetWaker --> RetAbort["返回 AbortHandle"]
```

**关键设计**：每个 `JoinHandle` 的 waker 被替换为 `IdleNotifiedSet` 的 waker。当任务完成时，调用这个 waker，将 `ListEntry` 从 `idle` 链表移到 `notified` 链表，并唤醒 `join_next` 的调用者。

### 1.3 join_next：等待任意任务完成

源码：`join_set.rs:500-527`

```mermaid
graph TD
    JN["JoinSet::join_next()"] --> PollJN["poll_join_next(cx)"]
    PollJN --> PopNotified["inner.pop_notified(cx.waker())\n从 notified 链表取出一个条目"]
    PopNotified -->|"Some(entry)"| PollJH["entry.with_value_and_context(|jh, ctx|\n  Pin::new(jh).poll(ctx))"]
    PollJH -->|"Ready(res)"| RemoveEntry["entry.remove()\n从链表中移除\nlength -= 1\n返回 Poll::Ready(Some(res))"]
    PollJH -->|"Pending (coop 限制)"| WakeAndPend["cx.waker().wake_by_ref()\n返回 Poll::Pending"]
    PopNotified -->|"None + is_empty"| RetNone["返回 Poll::Ready(None)"]
    PopNotified -->|"None + 非空"| SetWaker2["waker 已设置\n返回 Poll::Pending"]
```

### 1.4 IdleNotifiedSet 的 waker 机制

```mermaid
graph TD
    subgraph WAKER_FLOW["任务完成时的通知流程"]
        T1["任务 A 完成\nHarness::complete()\n→ trailer.wake_join()"]
        T2["调用 JoinHandle 的 waker\n= IdleNotifiedSet 的 waker"]
        T3["IdleNotifiedSet::wake_by_ref()\n  lists.lock()\n  将 ListEntry 从 idle 移到 notified\n  唤醒 join_next 的 waker"]
        T4["join_next 被唤醒\npop_notified() 取出 ListEntry\npoll JoinHandle → Ready(result)"]
        T1 --> T2 --> T3 --> T4
    end
```

### 1.5 数据结构变化：1000 任务 JoinSet

```
初始状态：
  JoinSet { inner: IdleNotifiedSet { length: 0 } }
  Lists { notified: [], idle: [], waker: None }

spawn 1000 个任务后：
  JoinSet { inner: IdleNotifiedSet { length: 1000 } }
  Lists {
    notified: []
    idle: [Entry_0, Entry_1, ..., Entry_999]  ← 1000 个 JoinHandle
    waker: None  (join_next 尚未被 poll)
  }

join_next() 首次 poll：
  pop_notified(cx.waker()):
    notified 为空
    lists.waker = Some(cx.waker().clone())
    返回 None
  → Poll::Pending

任务 42 完成：
  wake_by_ref(lists_arc):
    lists.lock()
    Entry_42: idle → notified
    lists.waker.take().wake()  ← 唤醒 join_next

join_next() 再次 poll：
  pop_notified(cx.waker()):
    notified: [Entry_42]
    取出 Entry_42
    Entry_42: notified → (临时持有)
  poll JoinHandle_42 → Ready(Ok(result_42))
  entry.remove()
  length: 1000 → 999
  返回 Poll::Ready(Some(Ok(result_42)))
```

---

## 2 LocalSet：non-Send 任务的执行环境

### 2.1 核心数据结构

源码：`tokio/src/task/local.rs:224-276`

```mermaid
graph TD
    LS["LocalSet\n  tick: Cell(u8)\n  context: Rc(Context)\n  _not_send: PhantomData(*)"]
    LS --> CTX["Context\n  shared: Arc(Shared)\n  unhandled_panic: Cell(bool)"]
    CTX --> SH["Shared\n  local_state: LocalState\n  queue: Mutex(Option(VecDeque(Notified)))\n  waker: AtomicWaker"]
    SH --> LS2["LocalState (仅 owner 线程访问)\n  owner: ThreadId\n  local_queue: UnsafeCell(VecDeque(Notified))\n  owned: LocalOwnedTasks"]
```

**两个队列的区别**：

| 队列 | 类型 | 访问限制 | 用途 |
|------|------|---------|------|
| `local_queue` | `VecDeque` | 仅 owner 线程 | 本地 spawn 的任务 |
| `queue` | `Mutex<VecDeque>` | 任意线程 | 远程 spawn 的任务 |

### 2.2 spawn_local：在 LocalSet 中 spawn non-Send 任务

```mermaid
graph TD
    SL["tokio::task::spawn_local(future)"] --> GetCtx["CURRENT.with(|ctx| ctx.get())\n获取当前线程的 LocalSet 上下文"]
    GetCtx -->|"有上下文"| BindLocal["LocalOwnedTasks::bind_local(future)\n绑定到 LocalOwnedTasks（非线程安全）"]
    BindLocal --> PushLocal["local_queue.push_back(notified)\n推入本地队列（无锁）"]
    GetCtx -->|"无上下文"| Panic["panic!\n必须在 LocalSet 上下文中调用"]
```

**non-Send 任务的安全保证**：

```rust
// LocalOwnedTasks 使用 !Send + !Sync 标记
pub(crate) struct LocalOwnedTasks<S: 'static> {
    inner: UnsafeCell<OwnedTasksInner<S>>,
    id: NonZeroU64,
    _not_send_or_sync: PhantomData<*const ()>,  // !Send + !Sync
}
```

编译器确保 `LocalOwnedTasks` 不能跨线程传递，从而保证 non-Send 任务只在创建它的线程上执行。

### 2.3 run_until：驱动 LocalSet 执行

源码：`local.rs:711-753`

```mermaid
graph TD
    RU["LocalSet::run_until(future)"] --> Enter["self.enter()\n设置线程局部 CURRENT"]
    Enter --> RunUntilFut["RunUntil { local_set, future }.await"]
    RunUntilFut --> Poll["RunUntil::poll(cx)"]
    Poll --> Tick["local_set.tick()\n执行本地队列中的任务"]
    Tick --> PollFuture["future.poll(cx)\n驱动顶层 Future"]
    PollFuture -->|"Ready(v)"| Done["返回 v"]
    PollFuture -->|"Pending"| CheckQueue{"本地队列非空?"}
    CheckQueue -->|"是"| WakeSelf["cx.waker().wake_by_ref()\n立即重新 poll（处理更多任务）"]
    CheckQueue -->|"否"| RetPending["返回 Poll::Pending\n等待外部唤醒"]
```

### 2.4 tick：执行本地队列任务

源码：`local.rs:755-818`

```mermaid
graph TD
    Tick2["LocalSet::tick()"] --> DrainRemote["drain_remote_queue()\n将远程队列的任务移入本地队列"]
    DrainRemote --> Loop["loop (最多 MAX_TASKS_PER_TICK 次)"]
    Loop --> NextTask{"local_queue.pop_front()?"}
    NextTask -->|"Some(task)"| RunTask["coop::budget(|| task.run())\n执行任务"]
    RunTask --> Loop
    NextTask -->|"None"| Done2["返回 false（队列空）"]
    Loop -->|"达到上限"| Done3["返回 true（还有任务）"]
```

**MAX_TASKS_PER_TICK**：每次 tick 最多执行 `MAX_TASKS_PER_TICK`（默认 61）个任务，防止 LocalSet 独占 worker 线程。

### 2.5 远程 spawn：从其他线程向 LocalSet 提交任务

```mermaid
graph TD
    RemoteSpawn["其他线程: local_set.spawn_local(future)"] --> PushRemote["shared.queue.lock()\n推入远程队列\nshared.waker.wake()\n唤醒 LocalSet 所在的 worker"]
    PushRemote --> DrainOnTick["下次 tick() 时:\n  drain_remote_queue()\n  将远程队列任务移入本地队列"]
```

---

## 3 JoinSet vs 手动管理 JoinHandle 的对比

```mermaid
graph TD
    subgraph MANUAL["手动管理 JoinHandle"]
        M1["let mut handles = Vec::new();\nfor i in 0..1000 {\n  handles.push(tokio::spawn(task(i)));\n}"]
        M2["for h in handles {\n  h.await.unwrap();\n}\n// 按顺序等待，无法提前处理完成的任务"]
        M1 --> M2
    end

    subgraph JOINSET["JoinSet"]
        J1["let mut set = JoinSet::new();\nfor i in 0..1000 {\n  set.spawn(task(i));\n}"]
        J2["while let Some(res) = set.join_next().await {\n  // 任意顺序处理完成的任务\n  process(res);\n}"]
        J1 --> J2
    end
```

| 特性 | 手动 Vec<JoinHandle> | JoinSet |
|------|---------------------|---------|
| 等待顺序 | 固定（按 spawn 顺序） | 任意（先完成先处理） |
| 内存效率 | 需要存储所有 JoinHandle | 同上，但有额外链表开销 |
| 取消所有 | 需要手动 abort | `set.abort_all()` |
| 等待所有 | 需要手动循环 | `set.shutdown().await` |
| 任务数量 | 编译期不限 | 运行时动态 |

---

## 4 LocalSet vs current_thread 调度器

```mermaid
graph TD
    subgraph CT["current_thread 调度器"]
        CT1["整个运行时是单线程的"]
        CT2["所有任务（Send + non-Send）在同一线程"]
        CT3["block_on 驱动调度"]
        CT4["适用：整个应用单线程"]
        CT1 --> CT2 --> CT3 --> CT4
    end

    subgraph LS2["LocalSet + multi_thread"]
        LS1["运行时是多线程的"]
        LS2b["LocalSet 在某个 worker 线程上运行"]
        LS3["LocalSet 内的任务是 non-Send"]
        LS4["LocalSet 外的任务是 Send（多线程）"]
        LS5["适用：部分任务需要 non-Send，其余多线程"]
        LS1 --> LS2b --> LS3 --> LS4 --> LS5
    end
```

**典型用法**：

```rust
// 在多线程运行时中使用 LocalSet
let local = LocalSet::new();
local.run_until(async {
    // 这里可以 spawn non-Send 任务
    spawn_local(async {
        let rc = Rc::new(42);  // Rc 不是 Send
        println!("{}", rc);
    }).await.unwrap();
}).await;
```

---

## 5 数据结构变化：LocalSet 执行 1000 个 non-Send 任务

### 5.1 spawn 1000 个任务

```
LocalSet {
    tick: 0
    context: Rc(Context {
        shared: Arc(Shared {
            local_state: LocalState {
                owner: ThreadId(1)
                local_queue: VecDeque [T0, T1, ..., T999]  ← 1000 个任务
                owned: LocalOwnedTasks { len: 1000 }
            }
            queue: Mutex(Some(VecDeque []))  ← 远程队列为空
            waker: AtomicWaker { state: EMPTY }
        })
    })
}
```

### 5.2 run_until 执行

```
tick() 第 1 次：
  drain_remote_queue(): 远程队列为空，无操作
  执行 T0: T0.poll() → Pending（等待 I/O）
  执行 T1: T1.poll() → Pending
  ...
  执行 T60: T60.poll() → Pending
  达到 MAX_TASKS_PER_TICK(61) 上限，返回 true

future.poll(cx) → Pending（顶层 Future 等待所有任务完成）
CheckQueue: 本地队列非空 → wake_by_ref()

tick() 第 2 次：
  执行 T61..T121
  ...

tick() 第 N 次：
  所有 1000 个任务都已首次 poll，进入等待状态
  local_queue: []（空）
  返回 false

future.poll(cx) → Pending
CheckQueue: 本地队列为空 → 返回 Poll::Pending
等待 I/O 事件唤醒
```

### 5.3 I/O 事件到来，任务重新入队

```
I/O 事件到来，Task_42 的 waker 被调用：
  Schedule::schedule(notified_42)
  → 当前线程在 LocalSet 上下文中
  → local_queue.push_back(notified_42)
  → shared.waker.wake()  ← 唤醒 run_until

run_until 被唤醒：
  tick():
    local_queue.pop_front() → T42
    T42.poll() → Ready(result)
    LocalOwnedTasks::remove(T42)
    wake JoinHandle_42
  ...
```

---

## 6 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `JoinSet` 结构体 | `task/join_set.rs:64-66` |
| `JoinSet::spawn` | `task/join_set.rs:142-160` |
| `JoinSet::join_next` | `task/join_set.rs:296-315` |
| `JoinSet::poll_join_next` | `task/join_set.rs:500-527` |
| `JoinSet::abort_all` | `task/join_set.rs:463-469` |
| `JoinSet::shutdown` | `task/join_set.rs:381-461` |
| `IdleNotifiedSet` 结构体 | `util/idle_notified_set.rs:23-26` |
| `IdleNotifiedSet::pop_notified` | `util/idle_notified_set.rs:172-234` |
| `IdleNotifiedSet::insert_idle` | `util/idle_notified_set.rs:150-171` |
| `LocalSet` 结构体 | `task/local.rs:224-233` |
| `LocalSet::spawn_local` | `task/local.rs:591-620` |
| `LocalSet::run_until` | `task/local.rs:711-753` |
| `LocalSet::tick` | `task/local.rs:755-818` |
| `LocalState` 结构体 | `task/local.rs:267-276` |
| `Shared` 结构体 | `task/local.rs:247-263` |
