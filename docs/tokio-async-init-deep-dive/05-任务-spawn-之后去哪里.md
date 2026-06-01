# 第 5 章 · 一个任务被 spawn 之后去哪里

> **上一章我们卡在哪**：`tokio::spawn` 找到了 runtime，进入 `schedule_task` 路由。但任务最终要进"队列"——分享反复提到 `lifo_slot` / `run_queue` / `inject` / `steal` 四套机制。
> **这一章要解决的问题**：设计任务的"队列拓扑"——任务从 spawn 走到 worker 跑掉，要经过哪些队列？为什么要这么多？

---

## 30 秒预览

这一章会说清三件事：

1. 单全局 FIFO 队列会撞五个问题：**锁竞争 / 缓存局部性 / 动态平衡 / 消息接力 / 突发溢出**。
2. Tokio 用 **四级队列**解决：`lifo_slot`（单格优先槽）→ 本地 `run_queue`（256 SPSC 环形）→ 全局 `inject`（mutex + 侵入式链表）→ `steal` 跨 worker 偷一半。
3. 关键细节：LIFO ping-pong 防饥饿（`MAX_LIFO_POLLS_PER_TICK = 3`）、本地满了**搬后半段（128 个）+ 新任务**到 inject、`head` 双段编码（`steal`/`real`）做乐观锁、`should_notify` 节制唤醒。

读完之后你会知道：为什么 channel send/recv 之间不进队列、为什么偷一半而不是偷全部、`schedule_task` 三层判断怎么分流、Tokio 任务对象的三个"角色"是什么。

---

## 5.1 提出问题

第 4 章末尾我们看到 `schedule_task`（`scheduler/multi_thread/worker.rs:1417`）做路由判断——它其实是**三层条件层层收紧**，全部满足才走本地，最后归到"本地"或"远程"两个出口：

- **本地快路径**：当前线程是本调度器的 worker（有 worker 上下文）+ 同一 runtime（Handle 指针相等）+ 此刻仍持有 core → 进当前 worker 的队列
- **远程路径**：任意一层不满足 → 进 inject 全局队列 + 唤醒一个 sleeper

完整决策树留到 5.4 的「优化 7」再展开。

但分享强调实际还有更多：

> "task 是怎么在全局队列和本地队列之间分布的——首先呢每一个 worker 都有自己的一个 local 的 Q，然后呢同时呢别的 worker 也可以往 local 的 Q 上去传递自己的 task。"

> "当 local 的 Q 已经空了的时候，他会从别的 worker 上从他的队列里去偷一些过来，或者说呢这个 local q 呢，他会时不时的从 global q 上也拿一些东西过来。"

把"任务从 spawn 到执行"的路径拉直，至少有：

- 全局 inject 队列
- 每个 worker 的本地 run_queue
- 每个 worker 的 lifo_slot 单格优先槽
- 跨 worker 偷盗（steal）

**为什么要这么多？一个简单的全局 FIFO 不够吗？**

### 一点小背景：任务对象的三个"角色"

在动手设计队列之前，先说清一个细节：**一个 Tokio 任务在生命周期里有三种"角色"**——

```mermaid
flowchart LR
    TASK["Tokio 任务对象 - 堆上分配 Cell&lt;T,S&gt;"]

    TASK --> R1["角色 1 OwnedTasks - runtime 拥有 用于 shutdown 时批量取消"]
    TASK --> R2["角色 2 JoinHandle - 用户拿到的句柄 await 结果或 abort"]
    TASK --> R3["角色 3 Notified - 任务已唤醒待执行 调度器只看这个"]

    note["三个角色各持有一份引用 ref_count = 3 任意一份归零 不影响其他"]
    TASK -.-> note
```

| 角色 | 类型 | 谁持有 | 何时释放 |
|------|------|--------|----------|
| OwnedTasks | `Task<S>` | runtime 的 OwnedTasks 链表 | 任务跑完或 runtime shutdown |
| JoinHandle | `JoinHandle<T::Output>` | 用户代码 | 用户 drop 或 await 完成 |
| Notified | `Notified<S>` | 调度器队列 / Waker | 任务被取出执行 / wake 触发 |

**关键属性**：**调度器只搬运 `Notified` 句柄**——你看到的"任务进 lifo_slot""任务进 inject"都是指 `Notified` 在不同队列间流转。`NOTIFIED` 状态位（第 3 章 7.7 节）保证一个任务**最多有一份 Notified**——多次 wake 不会重复入队。

后面所有队列设计都建立在这个前提上。

### 任务对象的物理布局

讲清三角色之后，看看任务对象**在内存里**到底长什么样。这是后面理解"为什么 Header 指针就够用"的物理基础。

`Cell<T, S>` 用 `#[repr(C)]` 保证字段顺序，按缓存行对齐：

```mermaid
flowchart TB
    subgraph CELL["Cell&lt;T, S&gt; - 堆分配 按缓存行对齐 typically 128 字节"]
        H["Header offset 0 - 64 字节内"]
        C["Core&lt;T, S&gt; offset = sizeof Header"]
        TR["Trailer 末尾"]
    end

    subgraph HD["Header"]
        H1["state: AtomicUsize - 6 状态位 + 引用计数"]
        H2["queue_next: 链表指针 - inject / run_queue 等"]
        H3["vtable: 'static 函数指针表 - poll / drop / schedule / etc"]
        H4["owner_id: u64 - 验证任务归属哪个 OwnedTasks"]
    end

    subgraph CO["Core&lt;T, S&gt;"]
        C1["scheduler: S - typically Arc&lt;Handle&gt;"]
        C2["task_id: Id"]
        C3["stage: UnsafeCell&lt;Stage&lt;T&gt;&gt; - Running F 或 Finished Result 或 Consumed"]
    end

    subgraph TRS["Trailer"]
        T1["owned: 双向链表指针 - 挂在 OwnedTasks 上"]
        T2["waker: Option&lt;Waker&gt; - JoinHandle 用 等结果"]
        T3["hooks: 用户注册的 task hook"]
    end

    H --> HD
    C --> CO
    TR --> TRS
```

三个分区按访问频率分组：

| 区域 | 访问频率 | 谁会读 | 谁会写 |
|------|---------|--------|--------|
| **Header** | 极高（每次 wake / schedule / pop）| 所有调度器路径 | 状态位 CAS |
| **Core** | 中等（poll / 完成时）| Harness | poll 时改 stage |
| **Trailer** | 低（join / shutdown）| OwnedTasks 遍历、JoinHandle | 链表指针 / waker |

**关键不变量**：

1. **Header 必须是第一字段**——`*mut Cell<T,S>` 可以**零偏移**转成 `*mut Header`。这样调度队列、Waker、JoinHandle 全都只持有 `Header` 指针，**类型擦除完成**。
2. **scheduler 是 Core 的第一字段**——vtable 里写死 `scheduler_offset`，从 Header 加这个偏移就能拿到 `Arc<Handle>`，wake 时不依赖 thread_local。
3. **`Header.size() ≤ 8 * size_of::<*const ()>()`**——单测试 `header_lte_cache_line` 验证，Header 不超过一个缓存行（64 字节）。

#### 三种"指向同一个对象"的 handle 类型

```mermaid
flowchart LR
    TASK["Task&lt;S&gt; - OwnedTasks 持有"]
    NOTIFIED["Notified&lt;S&gt; - 调度器队列持有"]
    JOIN["JoinHandle&lt;T::Output&gt; - 用户持有"]
    ABORT["AbortHandle - 仅取消用"]
    WAKER["Waker - 通过 Header.state 引用计数"]

    HEADER["NonNull&lt;Header&gt; - 单一物理指针"]

    TASK --> HEADER
    NOTIFIED --> HEADER
    JOIN --> HEADER
    ABORT --> HEADER
    WAKER --> HEADER

    note["所有句柄类型都包装同一个 Header 指针 - 类型擦除靠 vtable 不同语义靠各自的方法集 不靠运行时类型信息"]
    HEADER -.-> note
```

这就是分享提到的"data 指向 Header 就够"的根本——一根指针 + vtable 偏移 = 一切信息可推导。

> **想更进一步？** 本节只讲了单个任务对象的内部布局。任务还会**同时**被 OwnedTasks（所有权维度）和 inject/run_queue（调度维度）引用——这三个容器为什么用三种不同的数据结构（分片双向链表 / 单向链表 / 环形数组）、它们如何借用任务对象里不同的指针字段而互不冲突，见 [第 5b 章 · 三种任务容器的物理与逻辑布局](05b-三种任务容器的物理与逻辑布局.md)。

---

## 5.2 朴素思路

最直白的方案：**一个全局 FIFO 队列，N 个 worker 抢着 pop**。

```rust
struct Runtime {
    global_queue: Mutex<VecDeque<Task>>,
}

impl Runtime {
    fn spawn(&self, task: Task) {
        self.global_queue.lock().unwrap().push_back(task);
        // 唤醒一个 worker
    }
}

// worker run loop
loop {
    let task = self.global_queue.lock().unwrap().pop_front();
    match task {
        Some(t) => t.run(),
        None    => self.park(),
    }
}
```

锁简单、语义清晰、好懂。

---

## 5.3 朴素方案的具体问题

```mermaid
flowchart TD
    NA["朴素方案 - 单全局 FIFO + Mutex"]

    Q1["问题 1 N 个 worker 抢同一把锁 - 锁竞争 O(N²)"]
    Q2["问题 2 缓存局部性 - worker A spawn 的任务被 worker D 拿走 缓存全冷"]
    Q3["问题 3 worker A 突然忙 - 任务死等没有动态平衡"]
    Q4["问题 4 消息传递场景 channel A.send → B.recv - 进队列再出队列两次锁"]
    Q5["问题 5 短时间 spawn 大量任务 - 队列瞬间膨胀其他 worker 仍空闲"]

    NA --> Q1 --> Q2 --> Q3 --> Q4 --> Q5
```

### 问题 1：锁竞争 O(N²)

worker 越多，每个 worker 要花在等锁的时间就越多。

```mermaid
flowchart LR
    subgraph WORKERS["N=8 个 worker"]
        W1["W1 取任务"]
        W2["W2 取任务"]
        W3["W3 取任务"]
        W4["W4 取任务"]
        W5["W5 取任务"]
        W6["W6 取任务"]
        W7["W7 取任务"]
        W8["W8 取任务"]
    end

    LOCK["全局 Mutex"]

    W1 --> LOCK
    W2 --> LOCK
    W3 --> LOCK
    W4 --> LOCK
    W5 --> LOCK
    W6 --> LOCK
    W7 --> LOCK
    W8 --> LOCK

    note["每次取任务都竞争同一把锁 N 越大代价越高 - 多核 scaling 失败"]
    LOCK -.-> note
```

实际多核机器上，单全局锁的吞吐被锁竞争压到极限。要 scale 必须**消除锁**或**减少争用频率**。

### 问题 2：缓存局部性

```mermaid
sequenceDiagram
    autonumber
    participant WA as "worker A"
    participant Q as "全局 FIFO"
    participant WD as "worker D"

    WA->>WA: 跑任务 T1
    WA->>WA: T1 内 spawn 子任务 T2
    WA->>Q: T2 入全局队列
    Note over WA: T2 数据在 W A 的 L1 cache 还热

    Q->>WD: pop T2
    Note over WD: 但 W D 在另一个 NUMA 节点
    WD->>WD: 跑 T2 触发 cache miss
    Note over WD: 从 W A 的 cache 跨核拉数据 慢一个数量级
```

经验数据：跨核 cache miss 一次 ~100ns，跨 NUMA 节点 ~1μs。如果每秒上百万次任务调度，这个开销吞掉巨大吞吐。

理想：**worker A 上 spawn 的任务，最好就近被 W A 处理**。

### 问题 3：动态平衡

只用本地队列又会撞上反向问题：

```mermaid
flowchart LR
    WA["worker A 任务堆积如山 来不及跑"]
    WB["worker B 完全空闲 没活干"]

    BAD["纯本地队列 - 没有平衡机制"]
    BAD --> WA
    BAD --> WB

    note["A 累死 B 闲死 整体吞吐还不如全局队列"]
    WA -.-> note
    WB -.-> note
```

需要 worker B 在空闲时**有办法去 worker A 那边"拉一些活"**——这就是工作窃取（work-stealing）的来源。

### 问题 4：消息传递场景的极致优化

```mermaid
sequenceDiagram
    autonumber
    participant TA as "Task A producer"
    participant CH as "Channel"
    participant TB as "Task B receiver 在 sleep"
    participant Q as "全局 FIFO"

    TA->>CH: send(msg)
    CH->>TB: 通知 receiver 从 wake 到 enqueue
    TB->>Q: 入全局队列等 worker pop

    Note over TA: A 的 poll 还没结束 继续干别的
    Note over Q: B 排队等机会
    Q->>TB: 终于被某个 worker pop
    TB->>TB: 处理 msg

    Note over Q,TB: A.send → B 进队列 → 排队等 → 被 pop 走完整个调度路径
```

实际 99% 的 channel 场景是 A 发完一个消息后**立刻**让 B 跑：B 的输入数据还在 A 的 cache 里、A 也不一定继续做事——直接接力是最优的。但全局 FIFO 必须经过完整的 enqueue/dequeue 循环。

### 问题 5：本地队列被打满

```mermaid
flowchart TD
    BURST["突发 worker A spawn 1000 个子任务 例如 fork-join"]
    Q1{"放哪里"}
    P1["全部放本地"]
    P2["全部放全局"]

    BURST --> Q1
    Q1 --> P1
    Q1 --> P2

    P1 --> R1["本地队列爆 单 worker 累死 别人没活"]
    P2 --> R2["缓存局部性丢了 + 退化成单全局锁竞争"]
```

需要某种"溢出策略"——本地队列满了把多余的任务**搬到全局**让其他 worker 接。

---

## 5.4 逐步优化：Tokio 的实际方案

按问题逐项给解。

### 优化 1：每 worker 一份本地队列

每个 worker 配一个**256 容量的环形缓冲**作为本地 run_queue（`scheduler/multi_thread/queue.rs`）：

```rust
// queue.rs:114 / :121
const LOCAL_QUEUE_CAPACITY: usize = 256;   // loom 测试下缩成 4
const MASK: usize = LOCAL_QUEUE_CAPACITY - 1;   // 255，& MASK 即环形取模
```

容量取 256（2 的幂）是为了让"环形下标取模"退化成一次 `& MASK` 的位运算，没有除法。索引类型故意开得比需要的宽——`UnsignedShort = u32`（实际只用低 8 位就能覆盖 0..256），`head` 打包成 `UnsignedLong = u64`。用更宽的整数是为了缓解 ABA（见 issue #5041）：窄类型回绕快，CAS 容易把"绕了一圈又回到同一个值"误判成"没变过"。

#### 什么叫 "SPSC + 多窃取者"

SPSC = Single Producer Single Consumer——单生产者、单消费者。Tokio 的本地队列是一个**特殊变体**：

```mermaid
flowchart LR
    subgraph LOCAL["worker A 的 run_queue 256 环形"]
        L1["push 端: 只有本 worker 写 tail"]
        L2["pop 端: 本 worker 自己 pop 推进 real"]
        L3["steal 端: 其他 worker 也能从 head 读"]
    end

    note["1 push 端单一 SP - 本 worker 独占写 tail <br/> 2 pop 端有两类 - 本 worker pop SC 其他 worker steal MC <br/> 3 steal 是只读 + 移动 head 指针 不与本 worker 的 pop 互相破坏 这就需要双段 head 编码"]
    LOCAL -.-> note
```

也就是说："SPSC" 是描述本 worker 自己看的视角（自己 push 自己 pop）；同时其他 worker 通过 `Steal` handle 也能从 head 读，但用一种**乐观锁**机制保证不冲突。

为什么这种角色划分能近似无锁？关键在于**写 tail 的只有一个线程**：

- `push_back_finish` 写完槽位后，用 `Release` 发布新 `tail`（`queue.rs:294`）；本线程读自己的 tail 甚至用 `unsync_load()`（`queue.rs:248`），连原子读都省了——因为没有别的线程会写它。
- `head` 才是真正多线程争用的字段：本地 `pop` 推进 `real`，窃取者声明 `steal`。所有对 `head` 的修改都走 `compare_exchange_weak`（`queue.rs:436` / `:567`），失败就重试，全程没有 mutex。

#### head 双段编码：一个 u64 装两个游标

`head` 用一个 `AtomicU64` 编码两个 `u32`（`queue.rs:654` 的 `unpack` / `:662` 的 `pack`）：

```rust
// head 高 32 位 = steal，低 32 位 = real
//   real:  本 worker 看到的真实头（下一个要 pop 的位置）
//   steal: 正在被窃取的起始位置
//   steal == real  →  没有 steal 在进行
fn unpack(n: u64) -> (u32 /*steal*/, u32 /*real*/) { (n >> 32, n as u32) }
fn pack(steal: u32, real: u32) -> u64 { (real as u64) | ((steal as u64) << 32) }
```

```mermaid
flowchart TB
    HEAD["head: AtomicU64 - 一次 CAS 原子更新两个游标"]
    HEAD --> HI["高 32 位 steal - 窃取声明起点"]
    HEAD --> LO["低 32 位 real - 本地真实头"]
    TAIL["tail: AtomicU32 - 只有本 worker 写 Release 发布"]

    HI --> ST1["steal == real - 无窃取 队列正常"]
    HI --> ST2["steal != real - 有窃取者声明了 real..steal 这段 别人跳过"]

    LEN["len = tail - real - wrapping_sub 处理回绕"]
    LO --> LEN
    TAIL --> LEN
```

为什么要双段？因为 steal 是"先声明再搬运"两步的乐观锁——`steal` 标记"我已经声明要拿 `real..steal` 这一段"，避免两个 stealer 同时搬同一批。`steal != real` 期间其他 stealer 自动跳过；连本地 `pop` 也只推进 `real`、不动 `steal`，从而和窃取者井水不犯河水（`queue.rs:425-430`）。

还有一个微妙处：判断"队列满没满"要用 `steal` 而不是 `real`（`queue.rs:172` 的 `remaining_slots`、`:252` 的容量检查）。因为 `steal` 可能领先 `real`，代表有窃取者已经先占住了一批槽位——用 `real` 算会高估可写空间，可能覆盖掉正在被搬走的任务。

**问题 1（锁竞争）+ 问题 2（缓存局部性）解决**：本 worker push/pop 完全无锁（写 tail 无同步、改 head 用 CAS），且任务自然留在 spawn 它的 worker 上。

### 优化 2：全局 inject 队列（兜底跨线程提交）

不是所有 spawn 都来自 worker——main 线程的 `block_on`、外部线程的 `Handle::spawn` 也要能投递。给一个全局队列做兜底（`scheduler/inject.rs` + `inject/*.rs`）。它刻意拆成两半：

```rust
// scheduler/inject/shared.rs:38 —— 可无锁读的部分
pub(crate) struct Shared<T: 'static> {
    len: AtomicUsize,        // 队列长度，Acquire/Release 配对，用于无锁判空
    _p: PhantomData<T>,
}

// scheduler/inject/synced.rs:22 —— 必须持锁访问的部分（注意：不带泛型！）
pub(crate) struct Synced {
    is_closed: bool,
    head: Option<task::RawTask>,   // 侵入式单链表头（下一个要弹出的）
    tail: Option<task::RawTask>,   // 链表尾，用于 O(1) 追加
}
```

链表是**侵入式**的：节点不另外分配，而是借任务 `Header` 里的 `queue_next` 字段把任务串起来（`head → task1.queue_next → … → tail`）。push 在 mutex 内把新任务接到 `tail` 后面（O(1)，`shared.rs:117`），pop 从 `head` 摘下（O(1)，`synced.rs:46`）。

为什么 `Shared` 和 `Synced` 要拆开？因为 multi-thread 调度器把 `Synced` 塞进了**调度器那把大锁**里（`worker.rs:237` 的 `struct Synced { idle, inject, … }`），让 inject 链表和 idle 休眠列表共用一个临界区，少一把锁；而 `Shared.len` 留在锁外，让"队列空不空"这种高频判断走无锁 `Acquire` load，根本不进临界区。current-thread 则直接用 `Inject<T>`（`inject.rs:43`），自带一把 `Mutex<Synced>`。

```mermaid
flowchart LR
    subgraph INJ["Inject 全局队列 (mutex + 侵入式链表)"]
        IS["Shared.len: AtomicUsize - 锁外无锁判空"]
        IY["Synced - is_closed + head/tail 链表 - 在调度器大锁内"]
    end

    PUSH["push / push_batch - lock 后接到 tail 尾插"]
    POP["pop / pop_n - is_empty 无锁快判 → 命中才 lock 从 head 摘"]

    PUSH --> IY
    POP -.无锁快路径.-> IS
    POP --> IY
```

注意有两条 push 路径：单个任务走 `push`（`shared.rs:117`），溢出批次走 `push_batch`（`inject/rt_multi_thread.rs:59`）——后者先在锁外把一串任务用 `queue_next` 串成链表，再**只进一次临界区**把整条链表接到尾部、一次性更新 `len`。这正是下面「优化 5」溢出搬运能便宜的原因。

**问题 1 部分解决**：跨线程提交仍走 mutex，但因为绝大多数任务进本地队列，加上无锁判空快路径挡掉了空队列的加锁，inject 锁竞争频率被压得很低。

### 优化 3：lifo_slot —— 单格 LIFO 优先槽

每个 worker 在 run_queue **之上**还有一个单格 LIFO slot（`worker.rs:140`）：

```rust
struct Core {
    lifo_slot: Option<Notified>,         // 单格优先槽
    lifo_enabled: bool,                  // 防饥饿时会被临时关掉
    run_queue: queue::Local<Arc<Handle>>,
    // ...
}
```

本地调度 `schedule_local`（`worker.rs:1455`）就在这里分流——注意它同时还要算一个 `should_notify`，决定要不要顺手唤醒别的 worker：

```rust
fn schedule_local(&self, core: &mut Core, task: Notified, is_yield: bool) {
    core.stats.inc_local_schedule_count();

    let should_notify = if is_yield || !core.lifo_enabled {
        // yield 或 LIFO 禁用 → 直接进 run_queue 尾部
        core.run_queue.push_back_or_overflow(task, self, &mut core.stats);
        true
    } else {
        // LIFO 优化：新任务进 lifo_slot，旧 lifo 任务下沉到 run_queue
        let prev = core.lifo_slot.take();
        let ret = prev.is_some();   // 只有挤出了旧任务，才值得叫人
        if let Some(prev) = prev {
            core.run_queue.push_back_or_overflow(prev, self, &mut core.stats);
        }
        core.lifo_slot = Some(task);
        ret
    };

    if should_notify && core.park.is_some() {
        self.notify_parked_local();
    }
}
```

效果：**最后被唤醒的任务下一次 next_task 立刻拿到，缓存仍热**。

这里顺带引出本章第二个"节制"细节——`should_notify`（呼应 30 秒预览）。为什么不是"只要来了任务就唤醒一个 sleeper"？因为新任务若只是进了**本线程私有的 lifo_slot**、没把旧任务挤到公共的 run_queue，那别的 worker 即便醒来也偷不到东西（lifo_slot 不可被窃取），白白唤醒一次纯属浪费。所以：

- 走 run_queue 尾部（`is_yield` 或 LIFO 关）→ 任务公开可偷 → `should_notify = true`
- 进 lifo_slot 且**挤出了**旧任务（旧任务落到 run_queue）→ `should_notify = true`
- 进 lifo_slot 但槽原本是空的 → 没有任何可偷的新增 → `should_notify = false`

外加一道闸：`core.park.is_some()`。park 期间 parker 被临时取走（见第 7 章），此时不便操作唤醒，于是推迟。

```mermaid
flowchart TD
    SL["schedule_local task is_yield"]
    Q1{"is_yield 或 lifo_enabled=false"}
    SL --> Q1
    Q1 -->|"是"| RQ["run_queue.push_back_or_overflow - 任务公开可偷"]
    RQ --> SN1["should_notify = true"]
    Q1 -->|"否 走 LIFO"| Q2{"lifo_slot 原本有任务吗"}
    Q2 -->|"有 prev"| SINK["旧任务下沉 run_queue - 新任务占 lifo_slot"]
    SINK --> SN2["should_notify = true 有可偷的"]
    Q2 -->|"空"| ONLY["新任务独占 lifo_slot - 没新增可偷任务"]
    ONLY --> SN3["should_notify = false 不白叫"]

    SN1 --> GATE{"should_notify &amp;&amp; core.park.is_some()"}
    SN2 --> GATE
    SN3 --> GATE
    GATE -->|"是"| NOTIFY["notify_parked_local 唤醒一个 sleeper"]
    GATE -->|"否"| SKIP["不唤醒"]
```

回到 LIFO 本身的收益，看消息传递场景：

```mermaid
sequenceDiagram
    autonumber
    participant W as "worker A"
    participant L as "lifo_slot"
    participant R as "run_queue"
    participant CH as "channel"
    participant B as "task B receiver"

    Note over W: Task A 在跑 send 一个消息
    W->>CH: tx.send(msg)
    CH->>B: 唤醒 B
    B->>L: schedule_local 把 B 塞 lifo_slot
    Note right of L: B 不进 run_queue 不进 inject

    Note over W: A 的 poll 完成或 yield
    W->>L: next_local_task lifo_slot.take
    W->>B: poll B
    Note over B: msg 引用还在 cache 里 直接接力
```

**问题 4（消息传递）解决**：channel send → recv 一次接力，不进队列。

### 优化 4：LIFO ping-pong 防饥饿（MAX_LIFO_POLLS_PER_TICK）

但单 lifo slot 有副作用：A 唤醒 B、B 又唤醒 A 时会形成 ping-pong 死循环。run_queue 里其他任务永远跑不到。

```mermaid
flowchart LR
    A1["A 跑 wake B"]
    A2["B 进 lifo_slot"]
    A3["run_task 内联拿 B 跑 B"]
    A4["B wake A"]
    A5["A 进 lifo_slot"]
    A6["run_task 内联拿 A 跑 A"]
    A7["..."]

    A1 --> A2 --> A3 --> A4 --> A5 --> A6 --> A7

    note["run_queue 里其他任务永远没机会 - 饥饿"]
    A7 -.-> note
```

关键在于：跑完一个任务后，`run_task` 不是回主循环，而是**就地把 lifo_slot 里的任务再 poll 一遍**（内联接力，省一次入队出队）。若不设限，这个内联循环会被 A↔B 永远占住。`scheduler/multi_thread/worker.rs:284`：

```rust
const MAX_LIFO_POLLS_PER_TICK: usize = 3;
```

`run_task` 的内联循环（`worker.rs:787` 起，简化）：

```rust
task.run();                        // 先跑刚调度进来的那个任务
let mut lifo_polls = 0;
loop {
    let mut core = match self.core.borrow_mut().take() {
        Some(core) => core,
        None => return Err(()),     // core 被 block_in_place 偷走了
    };
    let task = match core.lifo_slot.take() {
        Some(task) => task,
        None => { self.reset_lifo_enabled(&mut core); core.stats.end_poll(); return Ok(core); }
    };
    if !coop::has_budget_remaining() {
        // 协作预算耗尽：把 lifo 任务推回 run_queue 尾部，结束本 tick
        core.run_queue.push_back_or_overflow(task, &*self.worker.handle, &mut core.stats);
        return Ok(core);
    }
    lifo_polls += 1;
    if lifo_polls >= MAX_LIFO_POLLS_PER_TICK {
        core.lifo_enabled = false;          // 暂时禁用 LIFO 槽
    }
    *self.core.borrow_mut() = Some(core);
    let task = self.worker.handle.shared.owned.assert_owner(task);
    task.run();
}
```

有**两条**出口会终止内联接力，缺一不可：

- **次数闸**：连续 3 次内联后把 `lifo_enabled = false`。注意它并不立刻跳出循环，而是关掉开关——之后再被唤醒的任务在 `schedule_local` 里只能进 run_queue（不再进 lifo_slot），ping-pong 自然断开，积压任务获得机会。下一轮回主循环、从 park 返回时 `reset_lifo_enabled` 再开启（`worker.rs:856`）。
- **预算闸**：`coop::has_budget_remaining()` 为假时（任务在一个 tick 内 poll 太多次），直接把 lifo 任务推回 run_queue 尾部、结束本 tick。这条是兜底，防止单个任务即使没 ping-pong 也长时间霸占线程。

```mermaid
flowchart TD
    RUN["task.run 跑完一个任务"]
    L0["lifo_polls = 0"]
    LOOP{"lifo_slot 有任务吗"}
    RUN --> L0 --> LOOP
    LOOP -->|"无"| EXIT1["reset_lifo_enabled 回主循环"]
    LOOP -->|"有"| BUD{"协作预算还够吗"}
    BUD -->|"否"| EXIT2["push_back_or_overflow 推回 run_queue 结束 tick"]
    BUD -->|"够"| INC["lifo_polls += 1"]
    INC --> CAP{"lifo_polls ≥ 3"}
    CAP -->|"是"| DIS["lifo_enabled = false 后续新任务改走 run_queue"]
    CAP -->|"否"| KEEP["保持 LIFO"]
    DIS --> RUN2["内联 poll 这个 lifo 任务"]
    KEEP --> RUN2
    RUN2 --> LOOP
```

### 优化 5：本地队列满时溢出到 inject

突发 spawn 大量任务时，`push_back_or_overflow`（`queue.rs:238`）自动启动溢出。真实逻辑是一个**三分支重试循环**，不是简单的"满了就搬"：

```rust
pub(crate) fn push_back_or_overflow<O: Overflow<T>>(
    &mut self, mut task: Notified<T>, overflow: &O, stats: &mut Stats,
) {
    let tail = loop {
        let (steal, real) = unpack(self.inner.head.load(Acquire));
        let tail = unsafe { self.inner.tail.unsync_load() };

        if tail.wrapping_sub(steal) < LOCAL_QUEUE_CAPACITY as UnsignedShort {
            break tail;                 // 分支①：还有空位，走普通 push
        } else if steal != real {
            // 分支②：看着满了，但正好有窃取者在搬。不等它，直接把这一个任务丢 inject
            overflow.push(task);
            return;
        } else {
            // 分支③：真满且无人窃取 → 把后半段 + 当前任务批量搬走
            match self.push_overflow(task, real, tail, overflow, stats) {
                Ok(_) => return,
                Err(v) => task = v,     // CAS 失败（有人来偷了），重试整个循环
            }
        }
    };
    self.push_back_finish(task, tail);  // 写槽位并推进 tail
}
```

注意分支②和③的差别：**用 `steal` 而非 `real` 判满**（前面优化 1 讲过的原因）。当有窃取者已声明一批槽位时，本地 worker 是热路径，不值得停下来等 steal 结束，于是把当前这一个任务直接退给 inject（`overflow.push`，单个）；只有真满且无人捣乱时，才走代价更高的批量搬运 `push_overflow`。

`push_overflow`（`queue.rs:307`）搬多少？常量写死**容量的一半**：

```rust
// queue.rs:316
const NUM_TASKS_TAKEN: UnsignedShort = (LOCAL_QUEUE_CAPACITY / 2) as UnsignedShort;  // = 128
```

搬运分两步原子操作（`queue.rs:332` / `:346`）：先用一次 CAS 把 `head` 从 `(real, real)` 直接推到 `(tail, tail)`——等于宣告"队列里这些任务现在全归我处理，别人别碰"；再把 `tail` 回写成 `real + 128`，等于"前半段 128 个保留为新的本地队列内容"。最终送进 inject 的是：**后半段 128 个 + 当前这个新任务**，共 129 个，通过 `overflow.push_batch`（一次进锁）批量提交。

为什么搬"后半段"而不是前半段（`queue.rs:297` 的注释）？因为其他 worker 的 steal 会优先扫**头部**（`real` 一侧），从 inject 取回的任务也倾向回到本地队列**靠前**位置。把"后半段"溢出，能减少任务在本地与全局之间来回抖动。

```mermaid
flowchart TD
    NEW["新任务到达 push_back_or_overflow"]
    Q1{"tail - steal &lt; 256 还有空位"}
    NEW --> Q1
    Q1 -->|"是 分支①"| P1["push_back_finish 写 tail"]
    Q1 -->|"否"| Q2{"steal != real 有窃取者在搬"}
    Q2 -->|"是 分支②"| OV0["overflow.push 仅当前 1 个任务丢 inject 不等 steal"]
    Q2 -->|"否 分支③ 真满"| OVF["push_overflow 批量搬运"]
    OVF --> OV1["CAS head: real,real → tail,tail 声明整段归我"]
    OV1 --> OV2{"CAS 成功"}
    OV2 -->|"否 有人来偷"| NEW
    OV2 -->|"是"| OV3["tail 回写 real+128 前半段保留"]
    OV3 --> OV4["后半段 128 个 + 新任务 = 129 个 push_batch 进 inject"]
    OV4 --> OV5["其他 worker 经 next_task 或 steal 看到 inject 来取"]
```

**问题 5（本地队列爆）解决**：自然把负载分流到全局，给其他 worker 机会。

### 优化 6：工作窃取 —— 偷一半

worker B 空了，从 worker A 的 run_queue **取一半**到自己的队列（`steal_into`，`queue.rs:472`）。

这里要先纠正一个常见误解：**steal 偷的数量不是固定 128**。`NUM_TASKS_TAKEN = 128` 是上面「溢出」专用的常量，steal 的数量是按 A 当前**实际任务数**动态算的（`queue.rs:553`）：

```rust
// steal_into2 内：偷"现有任务的一半（向上取整）"
let n = src_tail.wrapping_sub(src_head_real);   // A 当前任务数
let n = n - n / 2;                              // 取一半，奇数时多拿一个
```

也就是 A 有 10 个就偷 5 个，有 3 个就偷 2 个，有 1 个偷 1 个。只有理论上限被 `capacity/2 = 128` 卡住（`queue.rs:577` 的 assert）。另外 `steal_into` 开头还会检查：B 自己的队列若已用掉超过一半空间就放弃这次窃取（`queue.rs:484`），免得把 B 也挤爆。偷到之后，**最后一个任务直接返回给 B 立刻执行**，其余才发布进 B 的 run_queue（`queue.rs:502`），省一次入队出队。

#### 用"取号机 + 公示牌"类比 steal 的双段 head 编码

想象一个银行取号机：

- **取号机**（run_queue）：有一沓号码牌
- **公示牌**（head）：写着"目前叫到几号 + 是不是有人在搬号码牌"
- **柜员**（本 worker）：自己也会从取号机最前面（real_head）拿一个出来叫号
- **保洁**（其他 worker stealer）：要把前面一半号码牌搬走清理掉

```mermaid
flowchart TD
    PUB["公示牌 head AtomicU64"]
    PUB --> RH["真实位 real - 下一个要叫的号"]
    PUB --> SH["搬运位 steal - 正在被搬的起始位 没人搬时和 real 相等"]

    SCN1["场景 1 - 没人搬 steal == real"]
    SCN2["场景 2 - 保洁 stealer 来了 - CAS 把 real 前移 n 位 - 但 steal 保持不动 - 说明这段在被搬"]
    SCN3["场景 3 - 别的保洁来了 - 看到 steal != real - 知道有人在搬 跳过"]
    SCN4["场景 4 - 搬完 - 再 CAS 把 steal 追平到 real - 释放搬运标记"]

    PUB -.-> SCN1
    PUB -.-> SCN2
    SCN2 -.-> SCN3
    SCN2 -.-> SCN4

    note["单 AtomicU64 双段编码 一次原子 CAS 实现 声明 + 搬运的同步 - 比真用 mutex 快得多"]
    PUB -.-> note
```

为什么偷一半？

```mermaid
flowchart LR
    Q["偷多少合适"]

    Q --> O1["偷 1"]
    Q --> O2["偷全部"]
    Q --> O3["偷一半 来自 Cilk Go 的经验"]

    O1 --> N1["立刻又回来偷 - 锁竞争频繁"]
    O2 --> N2["受害者突变空 - 又触发新一轮 steal 连锁反应"]
    O3 --> N3["每次成本被均摊到一半任务上 - 双方都还各持一半 平衡"]
```

steal 的乐观锁机制是**两阶段 CAS**（`steal_into2`，`queue.rs:536`）：

```mermaid
flowchart TD
    SI0["B 调 steal_into A 的 run_queue"]
    SI1["读 A.head 解出 steal,real"]
    SI2{"steal != real 已有别人在偷"}
    SI1 --> SI2
    SI2 -->|"是"| GIVE["返回 0 放弃"]
    SI2 -->|"否"| SI3["算 n = tail - real 再取一半"]
    SI3 --> SI4["阶段1 CAS: real 前移 n - steal 不动 声明区间"]
    SI4 --> SI5{"CAS 成功"}
    SI5 -->|"否 被抢"| SI1
    SI5 -->|"是"| COPY["从老 real 位置逐个 move n 个任务到 B 的 buffer 此时未发布"]
    COPY --> SI6["阶段2 CAS: steal 追平 real 释放窃取标记"]
    SI6 --> PUB2["发布 B.tail 最后一个任务直接返回给 B 跑"]
```

两阶段的意义：阶段 1 只动 `real`、把 `steal` 留在原地，制造出 `steal != real` 的"占用中"状态，让并发的其他 stealer 在 `queue.rs:546` 直接 return 0 退避；本地 `pop` 也只推进 `real`、绕开 `steal` 段。等任务都 move 完，阶段 2 再把 `steal` 追平 `real`，宣告"搬完了，欢迎再来偷"。整个过程零 mutex。

**问题 3（动态平衡）解决**。

### 优化 7：schedule_task 三层路由决策树

最后把第 4 章留下的尾巴补上。`schedule_task`（`worker.rs:1417`）决定一个任务进**本地**还是**远程 inject**，要连过三道关，任意一关失败都落到远程：

```rust
fn schedule_task(&self, task: Notified, is_yield: bool) {
    with_current(|maybe_cx| {
        if let Some(cx) = maybe_cx {                    // ① 当前线程在某个 worker 上
            if self.ptr_eq(&cx.worker.handle) {         // ② 且是「同一个」runtime
                if let Some(core) = cx.core.borrow_mut().as_mut() {  // ③ 且此刻仍持有 core
                    self.schedule_local(core, task, is_yield);   // → 本地（再分 lifo/run_queue）
                    return;
                }
            }
        }
        // 任意一层不满足 → 远程
        self.push_remote_task(task);     // lock + inject 尾插
        self.notify_parked_remote();     // 叫醒一个 sleeper
    });
}
```

第三层尤其容易被忽略：即使当前线程**就是**这个 worker，但若 core 已在 `block_in_place` 里被移交给替身线程（`cx.core` 是 `None`），也必须退回远程路径——因为没有 core 就没有本地队列可写。

```mermaid
flowchart TD
    ST["schedule_task task is_yield"]
    L1{"① 当前线程有 worker 上下文"}
    ST --> L1
    L1 -->|"否 外部/main 线程"| REMOTE
    L1 -->|"是"| L2{"② ptr_eq 同一个 runtime"}
    L2 -->|"否 跨 runtime 调 spawn"| REMOTE
    L2 -->|"是"| L3{"③ 当前仍持有 core"}
    L3 -->|"否 core 被 block_in_place 移走"| REMOTE
    L3 -->|"是"| LOCAL["schedule_local 进本地 lifo_slot 或 run_queue"]

    REMOTE["push_remote_task inject 尾插 + notify_parked_remote"]
```

---

## 5.5 任务流转拓扑：4 张拆分图

把这些机制拼起来。一张大图容易眼花，拆成 4 条独立路径看：

### 路径 A：本地 LIFO 接力（消息传递场景）

```mermaid
flowchart LR
    SP["worker 内 spawn 或 channel 唤醒"]
    SL["schedule_local is_yield=false"]
    LIFO["lifo_slot 单格"]
    NT["next_task 立刻取"]
    POLL["worker 直接 poll"]

    SP --> SL --> LIFO --> NT --> POLL

    note["最短路径 - 同 worker LIFO 不跨核 不进队列"]
    POLL -.-> note
```

### 路径 B：本地 run_queue（普通入队）

```mermaid
flowchart LR
    SP["worker 内 spawn 或 yield"]
    SL["schedule_local is_yield=true 或 lifo 禁用"]
    LRQ["run_queue.push_back_or_overflow 写 tail"]
    NT["worker next_task 走 head 读"]
    POLL["worker poll"]

    SP --> SL --> LRQ --> NT --> POLL

    note["FIFO 顺序 同 worker 跑 不跨核 满了则溢出 inject"]
    POLL -.-> note
```

### 路径 C：远程 inject（跨 worker 或 main 线程）

```mermaid
flowchart LR
    EXT["普通用户线程 或 main 线程 block_on 或 跨 runtime 调 spawn"]
    PR["push_remote_task - lock + 链表尾插"]
    INJ["Inject queue"]
    NPR["notify_parked_remote - 叫醒 sleeper"]
    WW["某 worker 醒来 next_task 走全局路径取"]

    EXT --> PR --> INJ --> NPR --> WW

    note["跨线程通信 mutex + condvar - 比本地慢一个数量级"]
    WW -.-> note
```

### 路径 D：steal（其他 worker 偷一半过来）

```mermaid
flowchart LR
    WB["worker B 自己本地空"]
    SEARCH["transition_to_searching - 检查搜索者不超过 N/2"]
    STEAL["steal_into - 双段 head CAS"]
    OTHER["从 worker A 的 run_queue 偷现有任务的一半 上限 128"]
    POLL["B 跑最后一个 剩下进 B 的 run_queue"]

    WB --> SEARCH --> STEAL --> OTHER --> POLL

    note["跨 worker 但比 inject 锁竞争少 因为 head CAS 是乐观锁"]
    POLL -.-> note
```

---

## 5.6 一个具体例子：channel send/recv 走完拓扑

```rust
let (tx, mut rx) = mpsc::channel(16);
let receiver = tokio::spawn(async move {
    while let Some(msg) = rx.recv().await {
        process(msg);
    }
});
tx.send("hello").await.unwrap();
```

```mermaid
sequenceDiagram
    autonumber
    participant W1 as "worker 1 跑 sender"
    participant L1 as "W1.lifo_slot"
    participant R1 as "W1.run_queue"
    participant W2 as "worker 2 receiver 上次 park 的 worker"
    participant CH as "channel"
    participant INJ as "inject 全局队列"

    Note over W1: sender 跑到 tx.send
    W1->>CH: send(hello) 把 msg 入 channel buffer
    CH->>W2: 通过 Waker 唤醒 receiver

    alt receiver 上次跑在 W1 lifo 启用
        W2->>L1: schedule_local 进 lifo_slot
        Note over W1: 下一次 next_local_task 立刻接力
    else receiver 跑在 W2 远程
        W2->>R1: ptr_eq 不在同 worker 不能进本地
        W2->>INJ: push_remote_task 进 inject 同时 notify_parked_remote
        Note over W2: W2 醒来取 receiver
    end
```

注意"原 worker LIFO 接力" vs "跨 worker inject" 的差异——**这是分享强调"热任务尽量不跨线程"的根因**：经过 inject 的路径要多走一次 mutex + condvar，慢一个数量级。

---

## 5.7 关键常量速查

| 常量 | 值 | 文件:行 | 含义 |
|------|----|---------|------|
| `LOCAL_QUEUE_CAPACITY` | 256 | `queue.rs:114` | 本地队列容量（loom 下为 4） |
| `MASK` | 255 | `queue.rs:121` | `capacity - 1`，环形取模用 `& MASK` |
| `MAX_LIFO_POLLS_PER_TICK` | 3 | `worker.rs:284` | LIFO 连续内联上限，超过则临时禁用 LIFO 槽 |
| `NUM_TASKS_TAKEN` | 128 | `queue.rs:316` | **溢出**时搬走的后半段数量 = capacity/2 |

> **易错点**：steal 一次偷的不是固定 128。`NUM_TASKS_TAKEN` 只服务于「本地满了溢出」；steal 偷的是受害者**当前任务数**的一半（`n - n/2`，`queue.rs:553`），仅理论上限被 capacity/2 卡住。

---

## 5.8 五个问题对应的机制全景

```mermaid
flowchart LR
    Q1["问题 1 锁竞争"]
    Q2["问题 2 缓存局部性"]
    Q3["问题 3 动态平衡"]
    Q4["问题 4 消息传递接力"]
    Q5["问题 5 本地队列爆"]

    M1["机制 1 每 worker 本地 run_queue 256 SPSC + 双段 head"]
    M2["机制 2 全局 inject 跨线程兜底 mutex + 侵入式链表"]
    M3["机制 3 lifo_slot 单格优先槽"]
    M4["机制 4 MAX_LIFO_POLLS_PER_TICK 防饥饿"]
    M5["机制 5 push_back_or_overflow 满了搬后半段到 inject"]
    M6["机制 6 工作窃取 偷一半 + 双段 head 乐观锁"]
    M7["机制 7 schedule_task 三层路由 + should_notify 节制唤醒"]

    Q1 --> M1
    Q1 --> M2
    Q1 --> M7
    Q2 --> M1
    Q2 --> M3
    Q3 --> M6
    Q4 --> M3
    Q4 --> M4
    Q5 --> M5
```

---

## 5.9 章末

我们解决了第五章的总问题：

> **Tokio 用四级队列拓扑解决"任务从 spawn 到执行"的所有矛盾：每 worker 一个本地 run_queue（256 SPSC + 多 stealer，写 tail 无同步、改 head 用双段编码 CAS，零锁热路径）；全局 inject 队列做跨线程兜底（mutex + 侵入式链表，无锁判空快路径）；lifo_slot 单格做消息传递接力；MAX_LIFO_POLLS_PER_TICK=3 防 ping-pong 饥饿；本地满了把后半段 128 个 + 新任务溢出到 inject；工作窃取偷"现有任务的一半"保动态平衡。外加两层节制：`schedule_task` 三层判断决定本地还是远程，`should_notify` 避免没必要的唤醒。**

任务进了某个 worker 的队列，但 worker 怎么取？同时盯着 lifo_slot / run_queue / inject / steal 四个来源——**按什么顺序拿才能既高效又公平？长期只盯本地会饿死全局任务；每次都查全局又会锁竞争爆炸；steal 太频繁会自相残杀。这个调度顺序怎么定？**

下一章就来设计 worker 取任务的策略。

---

## 自检小问

1. Tokio 任务对象的三个角色（OwnedTasks / JoinHandle / Notified）各自负责什么？为什么调度器只搬运 Notified？
2. 本地 run_queue 被宣称是"SPSC + 多窃取者"——push、pop、steal 三种操作的并发模型分别是什么？
3. `lifo_slot` 只有一个格——为什么不弄成 16 个格的小 LIFO 栈？（提示：考虑 ping-pong 饥饿）
4. steal 一次偷 128 个（一半），偷 1 个或偷全部各有什么缺陷？
5. `push_back_or_overflow` 把"本地后半部分 + 新任务"一起搬到 inject。为什么搬"后半部分"而不是"前半部分"？（提示：考虑其他 worker 的 steal 会优先扫哪一头）
