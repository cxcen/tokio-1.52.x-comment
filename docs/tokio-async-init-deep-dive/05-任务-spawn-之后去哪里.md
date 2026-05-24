# 第 5 章 · 一个任务被 spawn 之后去哪里

> **上一章我们卡在哪**：`tokio::spawn` 找到了 runtime，进入 `schedule_task` 路由。但任务最终要进"队列"——分享反复提到 `lifo_slot` / `run_queue` / `inject` / `steal` 四套机制。
> **这一章要解决的问题**：设计任务的"队列拓扑"——任务从 spawn 走到 worker 跑掉，要经过哪些队列？为什么要这么多？

---

## 30 秒预览

这一章会说清三件事：

1. 单全局 FIFO 队列会撞五个问题：**锁竞争 / 缓存局部性 / 动态平衡 / 消息接力 / 突发溢出**。
2. Tokio 用 **四级队列**解决：`lifo_slot`（单格优先槽）→ 本地 `run_queue`（256 SPSC）→ 全局 `inject` 队列 → `steal` 跨 worker 偷一半。
3. 关键细节：LIFO ping-pong 防饥饿、本地满了自动溢出、双段 head 编码做乐观锁。

读完之后你会知道：为什么 channel send/recv 之间不进队列、为什么偷一半而不是偷全部、Tokio 任务对象的三个"角色"是什么。

---

## 5.1 提出问题

第 4 章末尾我们看到 `schedule_task` 二分路由：

- **本地快路径**：在 worker 上 + 同 runtime + 持有 core → 进当前 worker 队列
- **远程路径**：其他场景 → 进 inject 全局队列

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

    note["A.send → B 进队列 → 排队等 → 被 pop 走完整个调度路径"]
    Q -.-> note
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
const LOCAL_QUEUE_CAPACITY: usize = 256;
const MASK: usize = LOCAL_QUEUE_CAPACITY - 1;
```

#### 什么叫 "SPSC + 多窃取者"

SPSC = Single Producer Single Consumer——单生产者、单消费者。Tokio 的本地队列是一个**特殊变体**：

```mermaid
flowchart LR
    subgraph LOCAL["worker A 的 run_queue 256 环形"]
        L1["push 端: 只有本 worker 写"]
        L2["pop 端: 本 worker 自己 pop"]
        L3["steal 端: 其他 worker 也能从这里读"]
    end

    note["1 push 端单一 SP - 本 worker 独占 push 2 pop 端有两类 - 本 worker pop SC 其他 worker steal MC 3 steal 是只读 + 移动 head 指针 不与本 worker 的 pop 互相破坏 这就需要双段 head 编码"]
    LOCAL -.-> note
```

也就是说："SPSC" 是描述本 worker 自己看的视角（自己 push 自己 pop）；同时其他 worker 通过 `Steal` handle 也能从 head 读，但用一种**乐观锁**机制保证不冲突。

`head` 用一个 `AtomicU64` 编码两个 `u32`：

```rust
// head = (steal_head << 32) | real_head
//   real_head:  本 worker 看到的真实头
//   steal_head: 正在被偷的起始位置
//   两者相等时 没有 steal 在进行
```

为什么要双段？因为 steal 是"先声明再搬运"两步的乐观锁——`steal_head` 标记"我已经声明要拿这一段"，避免两个 stealer 同时搬同一批。`steal_head ≠ real_head` 期间其他 stealer 自动跳过。

**问题 1（锁竞争）+ 问题 2（缓存局部性）解决**：本 worker push/pop 完全无锁（CAS），且任务自然留在 spawn 它的 worker 上。

### 优化 2：全局 inject 队列（兜底跨线程提交）

不是所有 spawn 都来自 worker——main 线程的 `block_on`、外部线程的 `Handle::spawn` 也要能投递。给一个全局队列做兜底：

```rust
// scheduler/inject/shared.rs
struct Shared<T> {
    len: AtomicUsize,
}
struct Synced<T> {
    is_closed: bool,
    head: Option<*mut Header>,
    tail: Option<*mut Header>,
}
```

**`Shared` 无锁**（持原子 `len` 用于快速判空），**`Synced` 持 mutex**（保护链表 head/tail）。push 用 mutex + 链表尾插（O(1)），pop 类似。

```mermaid
flowchart LR
    subgraph INJ["Inject 全局队列"]
        IS["Shared - len AtomicUsize 无锁判空"]
        IY["Synced - head + tail 链表 mutex 保护"]
    end

    note["快速路径 inject.is_empty 无锁 慢路径 lock + push pop 走链表"]
    INJ -.-> note
```

**问题 1 部分解决**：跨线程提交仍走 mutex，但因为绝大多数任务进本地队列，inject 锁竞争频率被压得很低。

### 优化 3：lifo_slot —— 单格 LIFO 优先槽

每个 worker 在 run_queue **之上**还有一个单格 LIFO slot：

```rust
struct Core {
    lifo_slot: Option<Notified>,
    run_queue: queue::Local<...>,
    // ...
}
```

新任务（非 yield 模式）的入队走这一段：

```rust
fn schedule_local(&self, core: &mut Core, task: Notified, is_yield: bool) {
    if is_yield || !core.lifo_enabled {
        // yield 或 LIFO 禁用 → 直接进 run_queue 尾部
        core.run_queue.push_back_or_overflow(task, ...);
    } else {
        // LIFO 优化：新任务进 lifo_slot，旧 lifo 任务下沉到 run_queue
        let prev = core.lifo_slot.take();
        if let Some(prev) = prev {
            core.run_queue.push_back_or_overflow(prev, ...);
        }
        core.lifo_slot = Some(task);
    }
}
```

效果：**最后被唤醒的任务下一次 next_task 立刻拿到，缓存仍热**。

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
    A3["next_task 拿 B 跑 B"]
    A4["B wake A"]
    A5["A 进 lifo_slot"]
    A6["next_task 拿 A 跑 A"]
    A7["..."]

    A1 --> A2 --> A3 --> A4 --> A5 --> A6 --> A7

    note["run_queue 里其他任务永远没机会 - 饥饿"]
    A7 -.-> note
```

`scheduler/multi_thread/worker.rs:284`：

```rust
const MAX_LIFO_POLLS_PER_TICK: usize = 3;
```

`run_task` 内部维护一个计数器：

```rust
let mut lifo_polls = 0;
loop {
    let task = match core.lifo_slot.take() {
        Some(t) => t,
        None    => return Ok(core),
    };
    if !coop::has_budget_remaining() {
        core.run_queue.push_back_or_overflow(task, ...);
        return Ok(core);
    }
    lifo_polls += 1;
    if lifo_polls >= MAX_LIFO_POLLS_PER_TICK {
        core.lifo_enabled = false;       // 暂时禁用 LIFO
    }
    *self.core.borrow_mut() = Some(core);
    let task = self.worker.handle.shared.owned.assert_owner(task);
    task.run();
}
```

连续 3 次 LIFO 内联后**临时关闭 LIFO 槽**，新任务只能进 run_queue，让积压的任务有机会跑。下一轮 `reset_lifo_enabled` 时再开启。

### 优化 5：本地队列满时溢出到 inject

突发 spawn 大量任务时，`push_back_or_overflow` 自动启动溢出：

```rust
// 简化逻辑
fn push_back_or_overflow(&mut self, task: Notified, scheduler: &Handle, ...) {
    if self.is_full() {
        // 本地满了：把队列后半部分 + 新任务一起搬到 inject
        let half = self.take_half();    // 取一半
        scheduler.shared.inject.push_batch(half.chain(once(task)));
    } else {
        self.push_back(task);
    }
}
```

```mermaid
flowchart TD
    NEW["新任务到达"]
    Q1{"本地队列满吗"}
    P1["push_back 写 tail"]
    OVF["溢出路径"]
    OV1["从本地 take 一半 128 个"]
    OV2["这 128 个 + 新任务一起进 inject"]
    OV3["其他 worker 通过 next_task 全局检查 或 steal 看到 inject 来取"]

    NEW --> Q1
    Q1 -->|"否"| P1
    Q1 -->|"是"| OVF --> OV1 --> OV2 --> OV3
```

**问题 5（本地队列爆）解决**：自然把负载分流到全局，给其他 worker 机会。

### 优化 6：工作窃取 —— 偷一半

worker B 空了，从 worker A 的 run_queue **取一半**到自己的队列。

```rust
const NUM_TASKS_TAKEN: UnsignedShort = (LOCAL_QUEUE_CAPACITY / 2) as UnsignedShort;  // 128
```

#### 用"取号机 + 公示牌"类比 steal 的双段 head 编码

想象一个银行取号机：

- **取号机**（run_queue）：有一沓号码牌
- **公示牌**（head）：写着"目前叫到几号 + 是不是有人在搬号码牌"
- **柜员**（本 worker）：自己也会从取号机最前面（real_head）拿一个出来叫号
- **保洁**（其他 worker stealer）：要把前面一半号码牌搬走清理掉

```mermaid
flowchart TD
    PUB["公示牌 head AtomicU64"]
    PUB --> RH["真实位 real_head - 下一个要叫的号"]
    PUB --> SH["搬运位 steal_head - 正在被搬的起始位 没人搬时和 real_head 相等"]

    SCN1["场景 1 - 没人搬 steal_head == real_head"]
    SCN2["场景 2 - 保洁 stealer 来了 - CAS 把 real_head 前移 128 位 - 但 steal_head 保持不动 - 说明这段在被搬"]
    SCN3["场景 3 - 别的保洁来了 - 看到 steal_head != real_head - 知道有人在搬 跳过"]
    SCN4["场景 4 - 搬完 - 再 CAS 把 steal_head = real_head - 释放搬运标记"]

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

steal 的乐观锁机制完整步骤：

```mermaid
flowchart TD
    SI0["B 调 steal_into(A 的 run_queue)"]
    SI1["读 A.head 当前编码 = steal_head | real_head"]
    SI2["计算可偷数量 n = (tail - real_head) / 2"]
    SI3["CAS A.head real_head 加 n - steal_head 不变"]
    SI4{"CAS 成功"}
    SI5["从 real_head 老位置开始读 n 个任务到 B 的本地队列"]
    SI6["CAS A.head steal_head = real_head 释放窃取标记"]
    SI7["返回第一个任务给 B 跑"]
    SI9["其他 stealer 抢先 重试"]

    SI0 --> SI1 --> SI2 --> SI3 --> SI4
    SI4 -->|"是"| SI5 --> SI6 --> SI7
    SI4 -->|"否"| SI9
```

**问题 3（动态平衡）解决**。

---

## 5.5 任务流转拓扑：4 张拆分图

把六个机制拼起来。一张大图容易眼花，拆成 4 条独立路径看：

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
    LRQ["run_queue.push_back 写 tail"]
    NT["worker next_task 走 head 读"]
    POLL["worker poll"]

    SP --> SL --> LRQ --> NT --> POLL

    note["FIFO 顺序 同 worker 跑 不跨核"]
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
    SEARCH["transition_to_searching - 检查 num_searching ≤ N/2"]
    STEAL["steal_into - 双段 head CAS"]
    OTHER["从 worker A 的 run_queue 偷一半 128 个"]
    POLL["B 跑第一个 剩下进 B 的 run_queue"]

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

    Note over W1: sender 跑到 tx.send
    W1->>CH: send(hello) 把 msg 入 channel buffer
    CH->>W2: 通过 Waker 唤醒 receiver

    alt receiver 上次跑在 W1 lifo 启用
        W2->>L1: schedule_local 进 lifo_slot
        Note over W1: 下一次 next_task 立刻接力
    else receiver 跑在 W2 远程
        W2->>R1: 失败 不在同 worker 走 push_remote_task
        W2->>INJ: 进 inject queue 同时 notify_parked_remote
        Note over W2: W2 醒来取 receiver
    end
```

注意"原 worker LIFO 接力" vs "跨 worker inject" 的差异——**这是分享强调"热任务尽量不跨线程"的根因**：经过 inject 的路径要多走一次 mutex + condvar，慢一个数量级。

---

## 5.7 关键常量速查

| 常量 | 值 | 文件:行 | 含义 |
|------|----|---------|------|
| `LOCAL_QUEUE_CAPACITY` | 256 | `queue.rs:114` | 本地队列容量 |
| `MAX_LIFO_POLLS_PER_TICK` | 3 | `worker.rs:284` | LIFO 连续命中上限 |
| `NUM_TASKS_TAKEN` | 128 | `queue.rs:316` | steal 一次取的最大任务数 = capacity/2 |

---

## 5.8 五个问题对应的六个机制

```mermaid
flowchart LR
    Q1["问题 1 锁竞争"]
    Q2["问题 2 缓存局部性"]
    Q3["问题 3 动态平衡"]
    Q4["问题 4 消息传递接力"]
    Q5["问题 5 本地队列爆"]

    M1["机制 1 每 worker 本地 run_queue 256 SPSC"]
    M2["机制 2 全局 inject 跨线程兜底"]
    M3["机制 3 lifo_slot 单格优先槽"]
    M4["机制 4 MAX_LIFO_POLLS_PER_TICK 防饥饿"]
    M5["机制 5 push_back_or_overflow 自动溢出"]
    M6["机制 6 工作窃取 偷一半 + 双段 head 乐观锁"]

    Q1 --> M1
    Q1 --> M2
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

> **Tokio 用四级队列拓扑解决"任务从 spawn 到执行"的所有矛盾：每 worker 一个本地 run_queue（256 SPSC + 多 stealer，零锁热路径）；全局 inject 队列做跨线程兜底；lifo_slot 单格做消息传递接力；MAX_LIFO_POLLS_PER_TICK 防 ping-pong 饥饿；本地满了自动溢出到 inject；工作窃取偷一半保动态平衡。**

任务进了某个 worker 的队列，但 worker 怎么取？同时盯着 lifo_slot / run_queue / inject / steal 四个来源——**按什么顺序拿才能既高效又公平？长期只盯本地会饿死全局任务；每次都查全局又会锁竞争爆炸；steal 太频繁会自相残杀。这个调度顺序怎么定？**

下一章就来设计 worker 取任务的策略。

---

## 自检小问

1. Tokio 任务对象的三个角色（OwnedTasks / JoinHandle / Notified）各自负责什么？为什么调度器只搬运 Notified？
2. 本地 run_queue 被宣称是"SPSC + 多窃取者"——push、pop、steal 三种操作的并发模型分别是什么？
3. `lifo_slot` 只有一个格——为什么不弄成 16 个格的小 LIFO 栈？（提示：考虑 ping-pong 饥饿）
4. steal 一次偷 128 个（一半），偷 1 个或偷全部各有什么缺陷？
5. `push_back_or_overflow` 把"本地后半部分 + 新任务"一起搬到 inject。为什么搬"后半部分"而不是"前半部分"？（提示：考虑其他 worker 的 steal 会优先扫哪一头）
