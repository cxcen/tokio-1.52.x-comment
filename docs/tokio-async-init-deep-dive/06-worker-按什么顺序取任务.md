# 第 6 章 · Worker 按什么顺序取任务

> **上一章我们卡在哪**：任务进了 lifo_slot / run_queue / inject 三个队列，worker 还能 steal——但按什么顺序取？
> **这一章要解决的问题**：worker 同时盯着多个任务来源，要设计一套**取任务策略**：既不饿死任何一头、也不让锁竞争爆炸。

---

## 30 秒预览

这一章会说清三件事：

1. 朴素 fallback（本地 → 全局 → 偷）会撞六个问题：**远程饥饿 / 锁竞争 / 偷多少 / steal 自相残杀 / 全员 park IO 没人接 / 最后 searcher 兜底**。
2. Tokio 用 **6 个机制**解决：周期性查 inject（自适应 ~31 tick）+ 批量拉摊销锁 + 偷一半 + Idle 限制 num_searching ≤ N/2 + retire-then-promote 保持搜索者 + 最后 searcher park 前再扫一遍。
3. 关键细节：**tick 是什么**、**默认 31 这个数怎么来的**、Idle 协调器的位编码。

读完之后你会知道：为什么 worker 不是"先本地再全局"那么简单、num_searching 上限是 N/2 不是 N 的理由、为什么找到任务的 worker 要叫醒别的 searcher。

---

## 6.1 提出问题

回到 worker 的事件循环。每跑一轮，它要回答一个问题：

> **下一个任务从哪里取？**

候选来源至少有四个：

| 来源 | 拿法 | 代价 |
|------|------|------|
| 本 worker 的 lifo_slot | `Option::take()` | 极低（一个原子读 + 一次赋值）|
| 本 worker 的 run_queue | 无锁 `pop`（CAS 一次）| 低 |
| 全局 inject 队列 | `mutex.lock + 链表 pop` | 中（mutex 竞争）|
| 其他 worker 的 run_queue | `steal_into`（CAS 双段 head）| 高（跨核 + 可能争抢）|

如果任意按顺序拿，会撞上一连串问题。本章就是设计这个顺序。

### 一点小背景：tick 是什么

`Core::next_task` 用到一个 `tick` 计数器（worker 自己持有的 `u32`）：

```rust
struct Core {
    tick: u32,
    // ...
}

fn tick(&mut self) {
    self.tick = self.tick.wrapping_add(1);   // 每跑一轮 +1，溢出回卷
}
```

`tick` 的语义就是 **"worker run loop 跑了第几圈"**——每次 worker 在 run loop 顶端跑一轮，先 `tick += 1`。它不直接关联到任务数量、时间或别的物理量，纯粹是 worker 自己的"心跳计数"。

后面会用 `tick % global_queue_interval == 0` 触发周期性行为——意思就是"每 N 圈做一次某动作"。

```mermaid
flowchart LR
    LOOP["worker run loop 一轮"]
    T1["tick += 1"]
    T2["maintenance 检查 shutdown 等"]
    T3["next_task 取任务"]
    T4["run_task 跑任务"]

    LOOP --> T1 --> T2 --> T3 --> T4 --> LOOP

    note["tick 是 worker 自己的圈数计数器 - 跟时间无关 跟绝对任务数无关"]
    T1 -.-> note
```

---

## 6.2 朴素思路

最直觉的策略：**先快的，再慢的**。

```rust
fn next_task(&mut self) -> Option<Task> {
    self.lifo_slot.take()
        .or_else(|| self.run_queue.pop())
        .or_else(|| self.inject.pop())
        .or_else(|| self.steal_from_others())
}
```

四级 fallback，看起来非常合理。

---

## 6.3 朴素方案的具体问题

```mermaid
flowchart TD
    NA["朴素方案 - lifo + run_queue + inject + steal 的简单 fallback"]

    Q1["问题 1 长期只盯本地 - 远程 spawn 进 inject 的任务被饿死"]
    Q2["问题 2 每次都查 inject - mutex 锁竞争爆炸"]
    Q3["问题 3 偷多少 - 偷 1 偷全 偷一半"]
    Q4["问题 4 N 个 worker 同时 steal - steal 锁本身成竞态焦点"]
    Q5["问题 5 全员 park - IO 没人 epoll_wait"]
    Q6["问题 6 最后一个 searcher 即将 park - 全局可能仍有积压"]

    NA --> Q1 --> Q2 --> Q3 --> Q4 --> Q5 --> Q6
```

### 问题 1：远程任务饥饿

朴素方案 lifo + run_queue 优先——只要本 worker 一直有任务，就永远不会去查 inject。

```mermaid
sequenceDiagram
    autonumber
    participant W as "worker A 持续忙"
    participant L as "lifo_slot"
    participant R as "run_queue"
    participant I as "inject 远程提交持续进入"
    participant U as "外部用户线程"

    U->>I: rt.handle.spawn(task1)
    Note over I: task1 进 inject
    U->>I: rt.handle.spawn(task2)
    U->>I: rt.handle.spawn(task3)

    Note over W: 一直在跑 task LIFO 接力
    loop 永远
        W->>L: take 接力
        L->>W: 又一个本地任务
    end

    Note over I: 远程任务永远没机会
```

外部线程通过 `Handle::spawn` 投递的任务、或者本 worker 自己 `push_back_or_overflow` 溢出到 inject 的任务，都可能被无限期拖延。

### 问题 2：每次都查 inject 锁竞争爆炸

朴素的反向修正——"每次取任务都先查 inject 再查本地"——又会让 mutex 成瓶颈：

```mermaid
flowchart TD
    NEXT["每次 next_task 都 lock(inject)"]
    N["N=8 worker"]
    LOCK["全局 mutex"]

    N --> NEXT --> LOCK

    note["每秒上百万次 next_task 全 N 个 worker 抢 mutex 性能崩溃"]
    LOCK -.-> note
```

需要一个**节制机制**：周期性查 inject，但不是每次。

### 问题 3：偷多少合适

工作窃取要在两个极端间找平衡：

| 偷的数量 | 缺陷 |
|----------|------|
| 偷 1 个 | 立刻又回来偷，锁竞争频繁 |
| 偷全部 | 受害者突变空，触发新一轮"被偷者去偷别人"的连锁反应 |
| 偷一半（128）| 既分摊偷的成本，又保证双方各持一半 |

但即使选定"偷一半"，还有一个隐含问题：**两个 stealer 同时偷同一个目标**——如果不做同步，会重复搬运。

### 问题 4：steal 锁竞争自相残杀

朴素 steal：每个空闲 worker 都去扫所有其他 worker。

```mermaid
flowchart LR
    subgraph WORKERS["8 个 worker 全部本地空"]
        W1["W1 准备 steal"]
        W2["W2 准备 steal"]
        W3["W3 ..."]
        W4["W4"]
        W5["W5"]
        W6["W6"]
        W7["W7"]
        W8["W8"]
    end

    note["8 个 worker 同时去扫所有其他 worker - steal CAS 大量冲突 实际工作做不了多少"]
    WORKERS -.-> note
```

需要限制"同时在搜索任务"的 worker 数——避免大家挤在一起做无用功。

### 问题 5：全员 park 时 IO 怎么办

如果所有 worker 都没活、都打算 park——但 runtime 还有 IO/timer/signal 在等。如果没人去 `epoll_wait`，IO 事件不会被分发到任务，runtime 死锁。

需要一个机制：**至少有一个 worker 在 park 期间承担 IO 监听**。

### 问题 6：最后一个 searcher 即将 park 的兜底

更微妙的场景：

#### 用"派对最后一个清场的人"类比

想象你和朋友们办了个派对，结束时大家陆续离开。**最后一个走的人有个特殊责任：临走前要再扫一眼房间，看有没有遗漏的物品或没关的灯**。

worker 也是同理——最后一个还在"搜索任务"的 worker 即将 park 时，必须**再扫一遍 inject 和其他 worker 的队列**：

```mermaid
sequenceDiagram
    autonumber
    participant W1 as "worker 1 最后 searcher"
    participant W2 as "worker 2 已 park"
    participant W3 as "worker 3 已 park"
    participant U as "用户线程刚 spawn"
    participant I as "inject 队列"

    U->>I: spawn(task_X)
    Note over U: 但通知 W2/W3 之前 W1 决定 park

    W1->>W1: 扫所有 worker run_queue 都空
    W1->>I: 检查 inject 这一刻是空
    Note over U,I: ⚠️ 时间窗口 用户的 spawn 在 W1 检查后 进队列
    W1->>W1: 决定 park
    U->>I: spawn 完成 通知谁 大家都睡了

    Note over W1,W3: 任务积压 没人醒
```

最后一个搜索者 park 之前必须**最后扫一遍**——保证不会出现"任务都进了队列但没人醒"。

---

## 6.4 逐步优化：Tokio 的实际方案

`Core::next_task`（`worker.rs:1160`）和 `steal_work`（`worker.rs:1222`）是核心实现。

### 优化 1：周期性查 inject（global_queue_interval）

不是每次都查 inject，也不是从不查——**按 tick 周期触发**：

```rust
fn next_task(&mut self, worker: &Worker) -> Option<Notified> {
    if self.tick % self.global_queue_interval == 0 {
        // 周期到了：先看 inject
        self.tune_global_queue_interval(worker);
        worker.handle.next_remote_task()
            .or_else(|| self.next_local_task())
    } else {
        // 平时：先看本地
        let maybe_task = self.next_local_task();
        if maybe_task.is_some() {
            return maybe_task;
        }
        if worker.inject().is_empty() {
            return None;
        }
        // ... 批量从 inject 拉一批 ...
    }
}
```

```mermaid
flowchart TD
    NT0["next_task 每轮调"]
    NT1["tick 加 1"]
    NT2{"tick mod global_queue_interval == 0"}
    NT3["周期到了 - 先 inject"]
    NT4["inject.pop 一个"]
    NT5{"拿到了"}
    NT6["返回"]
    NT7["fallback 本地"]
    NT8["平时路径 - 先本地"]
    NT9["lifo + run_queue pop"]
    NT10{"拿到了"}
    NT11["返回"]
    NT12{"inject 是空"}
    NT13["返回 None"]
    NT14["从 inject 批量拉一批"]

    NT0 --> NT1 --> NT2
    NT2 -->|"是"| NT3 --> NT4 --> NT5
    NT5 -->|"是"| NT6
    NT5 -->|"否"| NT7
    NT2 -->|"否"| NT8 --> NT9 --> NT10
    NT10 -->|"是"| NT11
    NT10 -->|"否"| NT12
    NT12 -->|"是"| NT13
    NT12 -->|"否"| NT14
```

#### 为什么默认是 31

`global_queue_interval` 默认 31（约每 31 个本地任务后扫一次全局）。

**为什么不是 32 或 64？**

这是个细节但有意为之：

```mermaid
flowchart TD
    Q["默认值选 31 而不是 32 或 64"]
    R1["1 31 是质数 - 不会和其他 2 的幂周期形成同步模式"]
    R2["2 比如 lifo MAX_LIFO_POLLS=3 维护周期 等"]
    R3["3 用质数作周期避免 - 多个周期叠加产生共振峰"]
    R4["4 类比 哈希表用质数桶大小 散列分布更均匀"]

    Q --> R1 --> R3
    Q --> R2 --> R3
    R3 --> R4
```

**问题 1（饥饿）+ 问题 2（锁竞争）一起解决**：周期 31 给 inject 留出窗口，但不至于让 mutex 锁成瓶颈。

### 优化 2：自适应 global_queue_interval

固定 31 不一定最优——每个工作负载特性不同：

- IO 密集：远程 spawn 少，应该把周期拉长
- channel 密集：远程提交多，周期应缩短

`stats.rs::tuned_global_queue_interval` 根据每周期实际命中率动态调整：

```mermaid
flowchart LR
    STATS["每周期统计 - 平均处理时间 平均循环间隔"]
    TUNE["tuned_global_queue_interval - 根据时间比例算出新周期"]
    NEXT_T["下个周期使用新值"]

    STATS --> TUNE --> NEXT_T

    note["原则 让查询 inject 的频率与处理时间成正比 - 处理时间越长 inject 检查间隔越大"]
    TUNE -.-> note
```

如果用户在 `Builder::global_queue_interval(N)` 里硬指定，就不再自适应。

### 优化 3：批量从 inject 拉

发现本地空且 inject 非空时，一次拉一批而不是只拿一个：

```rust
let cap = usize::min(
    self.run_queue.remaining_slots(),
    self.run_queue.max_capacity() / 2,
);
let n = usize::min(
    worker.inject().len() / worker.handle.shared.remotes.len() + 1,
    cap,
);
let n = usize::max(1, n);

let mut synced = worker.handle.shared.synced.lock();
let mut tasks = unsafe { worker.inject().pop_n(&mut synced.inject, n) };

let ret = tasks.next();          // 第一个直接返回执行
self.run_queue.push_back(tasks); // 剩下的塞本地队列
ret
```

为什么这么算 n？

```mermaid
flowchart TD
    RULE1["规则 1 不超过本地剩余空间的一半"]
    RULE2["规则 2 按 worker 数比例分摊 inject.len/N+1"]
    RULE3["规则 3 至少 1 个"]
    RES["实际取数 = min(规则 1 规则 2) max 规则 3"]

    RULE1 --> RES
    RULE2 --> RES
    RULE3 --> RES

    note1["规则 1 - 留一半空间给后续 steal 不让别人来偷不到"]
    note2["规则 2 - 不让一个 worker 抢光 全局给所有 worker 平均分配"]

    RULE1 -.-> note1
    RULE2 -.-> note2
```

第一个任务直接返回不入队，其余进 run_queue —— 一次 lock 摊销多个任务的开销。

### 优化 4：偷一半 + 双段 head 乐观锁

`steal_work`（`worker.rs:1222`）：

```rust
fn steal_work(&mut self, worker: &Worker) -> Option<Notified> {
    if !self.transition_to_searching(worker) {
        return None;          // 搜索者太多
    }
    let num = worker.handle.shared.remotes.len();
    let start = self.rand.fastrand_n(num as u32) as usize;     // 随机起点

    for i in 0..num {
        let i = (start + i) % num;
        if i == worker.index { continue; }
        let target = &worker.handle.shared.remotes[i];
        if let Some(task) = target.steal.steal_into(&mut self.run_queue, ...) {
            return Some(task);
        }
    }
    worker.handle.next_remote_task()    // 全部都偷不到 → 兜底再查 inject
}
```

四个细节：

```mermaid
flowchart LR
    R1["1 transition_to_searching - num_searching ≤ N/2 才允许"]
    R2["2 fastrand_n(N) 随机起点 - 避免所有 worker 都从同一目标偷"]
    R3["3 跳过自己 - 自己已经空了无意义"]
    R4["4 全部都偷不到再查 inject - 双重兜底"]

    R1 --> R2 --> R3 --> R4
```

偷的过程用双段 head 编码做乐观锁——上一章 5.4 节"优化 6"已经详细讲过。

### 优化 5：Idle 协调器 —— 限制搜索者数量

`scheduler/multi_thread/idle.rs`：

```rust
struct Idle {
    state: AtomicUsize,        // 低 16 位 num_searching 高 16 位 num_unparked
    num_workers: usize,
}
struct Synced {
    sleepers: Vec<usize>,      // 当前在睡的 worker 索引
}
```

#### 位编码可视化

```mermaid
flowchart TB
    subgraph STATE["Idle.state AtomicUsize 64-bit"]
        H["高 16 位 - num_unparked - 活跃即未 park 的 worker 数"]
        SEP["中间位段保留"]
        L["低 16 位 - num_searching - 当前在搜索任务的 worker 数"]
    end

    SLEEP["Synced.sleepers Vec usize - 具体哪些 worker idx 在睡 mutex 保护"]

    STATE -.-> note1["单 atomic CAS 同时改两个计数 - 不需要 mutex"]
    SLEEP -.-> note2["需要精确知道叫谁 才走 mutex 路径"]
```

`transition_worker_to_searching` 用 CAS 只允许 num_searching ≤ N/2：

```rust
pub(super) fn transition_worker_to_searching(&self) -> bool {
    let state = State::load(&self.state, SeqCst);
    if 2 * state.num_searching() >= self.num_workers {
        return false;          // 太多 searcher 了 拒绝
    }
    State::inc_num_searching(&self.state, SeqCst);
    true
}
```

worker 状态机（与 Idle 配合）：

```mermaid
stateDiagram-v2
    state "Working 跑任务" as WK
    state "Searching 本地空 try steal" as SR
    state "Parked 全部都空 睡了" as PK

    [*] --> WK
    WK --> SR : transition_to_searching - 仅 num_searching 不超过 N/2 才允许
    SR --> WK : 偷到任务 transition_from_searching - 减计数
    WK --> PK : transition_to_parked
    SR --> PK : transition_to_parked - 同时清 searching
    PK --> WK : 收到 unpark 信号
```

**问题 4（steal 自相残杀）解决**：最多 N/2 个 worker 同时搜索，其他都老实等通知。

### 优化 6：找到任务的 searcher 负责唤醒下一个 searcher

worker 找到任务后调 `transition_from_searching`（`worker.rs:1264`）：

```rust
fn transition_from_searching(&mut self, worker: &Worker) -> bool {
    if !self.is_searching {
        return false;
    }
    self.is_searching = false;
    worker.handle.transition_worker_from_searching()    // 返回值：是否唤醒了别人
}
```

逻辑：**如果我退出 searching 后，已经没有 searcher 了，那我必须叫醒一个 sleeper**——保证至少有一个 searcher 持续在工作。

```mermaid
sequenceDiagram
    autonumber
    participant W1 as "Worker 1 唯一 searcher"
    participant ID as "Idle.state"
    participant W2 as "Worker 2 sleeping"
    participant W3 as "Worker 3 sleeping"

    W1->>W1: 找到任务 准备退出 searching
    W1->>ID: transition_from_searching
    ID-->>W1: 检查 num_searching - 1 = 0 是最后 searcher
    W1->>W2: notify_parked_local 唤醒 W2 让它当 searcher
    W2->>W2: 醒来 next_task
    W2->>W2: 没活 transition_to_searching 成为新 searcher

    Note over W1,W3: 系统始终有 ≥ 1 个 searcher
```

**问题 5（IO 没人接）部分解决**：保证至少有一个 worker 在工作或搜索状态，可以接 IO 唤醒（详见第 7 章）。

### 优化 7：最后一个 searcher 的兜底

`transition_to_parked`（`worker.rs:1292`）：

```rust
fn transition_to_parked(&mut self, worker: &Worker) -> bool {
    if self.has_tasks() || self.is_traced {
        return false;     // 有任务 别 park
    }
    let is_last_searcher = worker.handle.shared.idle.transition_worker_to_parked(...);
    self.is_searching = false;
    if is_last_searcher {
        self.notify_if_work_pending(worker);   // ← 派对清场前再扫一遍
    }
    true
}
```

```mermaid
flowchart TD
    TP0["transition_to_parked - 派对清场"]
    TP1{"本地有任务 或 trace 中"}
    TP2["return false 不 park"]
    TP3["把自己加进 sleepers 列表"]
    TP4["is_searching = false"]
    TP5{"我是最后一个 searcher 即派对最后一个走的人"}
    TP6["notify_if_work_pending - 临走前再扫一遍房间 inject + 其他 worker 队列"]
    TP7["return true 真 park"]

    TP0 --> TP1
    TP1 -->|"是"| TP2
    TP1 -->|"否"| TP3 --> TP4 --> TP5
    TP5 -->|"是"| TP6 --> TP7
    TP5 -->|"否"| TP7
```

`notify_if_work_pending` 检查全局 inject + 所有 worker 的 run_queue，一旦发现仍有任务就 unpark 一个 sleeper——堵死"最后一个搜索者 park 后任务没人接"的窗口。

**问题 6（最后 searcher 兜底）解决**。

---

## 6.5 完整决策树（折叠版）

把所有逻辑折叠成 2 层。

### 顶层：next_task 主决策

```mermaid
flowchart TD
    A["next_task 入口"]
    B{"tick mod interval == 0"}
    C["先查 inject 周期路径"]
    D["先查本地 平时路径"]
    E["拿到 → 返回"]
    F["都空 → steal_work 见下方"]

    A --> B
    B -->|"是"| C
    B -->|"否"| D
    C --> E
    D --> E
    C --> F
    D --> F
```

### 下层：steal_work 细节

```mermaid
flowchart TD
    S0["steal_work 入口"]
    S1{"transition_to_searching 成功 num_searching ≤ N/2"}
    S2["返回 None park"]
    S3["随机起点扫所有 worker"]
    S4["target.steal_into 偷一半"]
    S5{"偷到了"}
    S6["返回任务"]
    S7["扫完所有 worker 都没"]
    S8["最后再查一次 inject"]
    S9{"inject 有"}
    SA["返回任务"]
    SB["返回 None - 准备 transition_to_parked - 派对清场扫一遍"]

    S0 --> S1
    S1 -->|"否"| S2
    S1 -->|"是"| S3 --> S4 --> S5
    S5 -->|"是"| S6
    S5 -->|"否 继续扫下一个"| S4
    S5 -->|"全扫完"| S7 --> S8 --> S9
    S9 -->|"是"| SA
    S9 -->|"否"| SB
```

---

## 6.6 找到任务后的协同：通知下一个 searcher

run_task 入口（`worker.rs:745`）：

```rust
fn run_task(&self, task: Notified, mut core: Box<Core>) -> RunResult {
    let task = self.worker.handle.shared.owned.assert_owner(task);
    let notified_parked_worker = core.transition_from_searching(&self.worker);
    // ... 跑任务 ...
}
```

返回值 `notified_parked_worker = true` 表示"我退 searching 时唤醒了一个 sleeper"——后续如果当前线程还持有 driver，可以触发 eager handoff（让别的 worker 接管 driver）。

整个协同闭环：

```mermaid
flowchart TD
    A["worker 1 处于 Searching"]
    B["扫到任务 拿到"]
    C["transition_from_searching"]
    D{"我是不是最后 searcher"}
    E["唤醒 sleeper W2 让它当 searcher"]
    F["不唤醒 还有别的 searcher"]
    G["W1 跑任务"]
    H["W2 醒 transition_to_searching"]
    I["W2 也找任务"]

    A --> B --> C --> D
    D -->|"是"| E --> G
    D -->|"否"| F --> G
    E --> H --> I
```

效果：**系统始终保持 ≥ 1 个 searcher**，新 spawn 的任务会被尽快发现。

---

## 6.7 关键常量速查

| 常量 | 值 | 文件:行 | 含义 |
|------|----|---------|------|
| `global_queue_interval` 默认 | 31（自适应）| `stats.rs::tuned_global_queue_interval` | 周期检查全局队列 |
| `MAX_LIFO_POLLS_PER_TICK` | 3 | `worker.rs:284` | 第 5 章已提，影响 next_local_task |
| `num_searching` 上限 | N/2 | `idle.rs::transition_worker_to_searching` | 同时搜索的 worker 上限 |
| `NUM_TASKS_TAKEN` | 128 | `queue.rs:316` | steal 一次 |

---

## 6.8 六个问题对应的七个机制

```mermaid
flowchart LR
    Q1["问题 1 远程任务饥饿"]
    Q2["问题 2 inject 锁竞争"]
    Q3["问题 3 偷多少"]
    Q4["问题 4 steal 自相残杀"]
    Q5["问题 5 全员 park IO 没人接"]
    Q6["问题 6 最后 searcher 兜底"]

    M1["机制 1 周期查 inject"]
    M2["机制 2 自适应 global_queue_interval"]
    M3["机制 3 批量拉 摊销 mutex 开销"]
    M4["机制 4 steal 偷一半"]
    M5["机制 5 num_searching 上限 N/2"]
    M6["机制 6 retire searcher 唤醒新 searcher"]
    M7["机制 7 transition_to_parked 兜底扫"]

    Q1 --> M1
    Q1 --> M3
    Q2 --> M1
    Q2 --> M2
    Q2 --> M3
    Q3 --> M4
    Q4 --> M5
    Q5 --> M6
    Q5 --> M7
    Q6 --> M7
```

---

## 6.9 章末

我们解决了第六章的总问题：

> **worker 取任务用四级金字塔（lifo / run_queue / inject / steal），但取的"顺序 + 频率 + 数量"都做了精细调校：周期性查全局（自适应 ~31 tick）+ 批量拉摊销锁开销 + steal 偷一半 + Idle 限制 num_searching ≤ N/2 + retire searcher 唤醒新 searcher + 最后 searcher 兜底扫 inject。**

但我们一直没回答：**worker 真没活时怎么"睡"？**

回想一下，分享提到 worker park 有三种姿势：

> "worker thread 它可能会 park 在就是 resource driver 上，比如说 IO 啊，就 epoll 那种；也可能比如说 park 在那个 timer driver 上；甚至说他可能 park 在就是 OS thread parker 上。"

为什么有三种？分享说：

> "TOKYO 里面，他这种 resource driver 都是全局只有一例的，就是你一个 runtime 不可能有两个那个 IO 的 driver。所以说当有其中一个 worker thread，它已经停在了 IO 上面了，那么别的 worker thread 就只能停到这个 OS thread parker 上。"

**全 runtime 一个 driver，被 worker 抢着用**——抢到的负责 IO/timer/signal 分发，没抢到的退化为普通 condvar 等待。

下一章就来设计这套 park 机制：四态机 + Driver 互斥。

---

## 自检小问

1. `tick` 是 worker 自己的什么？跟时间 / 任务数有没有直接关系？
2. `global_queue_interval` 默认是 31（不是 32 / 64）——这个数字的选择背后是什么考虑？
3. `num_searching` 上限设成 N/2 而不是 N——如果允许所有 worker 都同时搜索，会出什么问题？
4. "派对最后一个清场的人"对应代码里哪一个机制？它防住了什么死锁场景？
5. retire-then-promote（找到任务的 searcher 叫醒下一个 sleeper 当新 searcher）这个设计——为什么不能让"叫醒"由 spawn 方主动做？
