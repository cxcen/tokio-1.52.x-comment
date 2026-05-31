# 第 6 章 · Worker 按什么顺序取任务

> **上一章我们卡在哪**：任务进了 lifo_slot / run_queue / inject 三个队列，worker 还能 steal——但同一时刻盯着这么多来源，按什么顺序取？
> **这一章要解决的问题**：worker 要一套**取任务策略**，在「不饿死任何一头」和「不让锁竞争 / 跨核扫描爆炸」之间走钢丝。

---

## 30 秒预览

这一章会说清三件事：

1. 朴素 fallback（本地 → 全局 → 偷）会撞**六类问题**：远程饥饿 / inject 锁竞争 / 偷多少 / steal 自相残杀 / 全员 park 没人接 IO / 最后一个 searcher 兜底。
2. Tokio 用 **7 个机制**回应：周期性查 inject（按 `tick % global_queue_interval`）+ 自适应调周期 + 批量 `pop_n` 摊销锁 + steal 偷一半 + Idle 限制 `num_searching ≤ N/2` + 找到任务者「退役即提拔」唤醒下一个 searcher + 最后一个 searcher park 前再扫一遍。
3. 关键细节：`tick` 到底是什么、**多线程默认周期是 61 不是 31**（31 是 current-thread 的）、自适应区间 `[2, 127]`、Idle 协调器把两个计数压进一个 `AtomicUsize` 的位编码。

读完你会知道：为什么取任务不是「先本地再全局」那么简单、`num_searching` 上限为什么是 `N/2` 而不是 `N`、为什么找到任务的 worker 反而要去叫醒别人。

---

## 6.1 提出问题

回到 worker 的事件循环（`worker.rs:655` 的 `run`）。每跑一圈，它都要回答同一个问题：

> **下一个任务从哪里取？**

候选来源至少四个，代价差一个数量级：

| 来源 | 拿法 | 代价 |
|------|------|------|
| 本 worker 的 lifo_slot | `Option::take()` | 极低（一次本地读 + 赋值）|
| 本 worker 的 run_queue | 无锁 `pop`（本地 CAS）| 低 |
| 全局 inject 队列 | `synced.lock()` + 链表 `pop` | 中（全局 mutex 竞争）|
| 其他 worker 的 run_queue | `steal_into`（跨核 + 双段 head CAS）| 高（跨核 cache miss + 可能争抢）|

直觉上「先拿便宜的」没错，但只要按固定顺序硬取，就会一连串翻车。本章就是把这个顺序设计出来。

### 一点小背景：tick 是什么

`Core` 自己持有一个 `tick: u32`（`worker.rs:130`），run loop 每跑一圈在顶端 `tick += 1`（`worker.rs:671`）：

```rust
// worker.rs:1150
fn tick(&mut self) {
    self.tick = self.tick.wrapping_add(1);   // 每圈 +1，溢出回卷
}
```

`tick` 的语义就是 **「这个 worker 的 run loop 跑到第几圈」**——它不挂钩任务数、不挂钩时间，纯粹是 worker 自己的「心跳计数」。后面所有「每隔 N 圈做一次某事」的周期行为，都靠 `tick % interval == 0` 触发。

run loop 一圈的固定骨架是这样的：

```mermaid
flowchart LR
    LOOP["run loop 一圈开始"]
    T1["tick += 1"]
    T2["maintenance - 每 event_interval 圈零超时 park 检查 shutdown 追踪"]
    T3["next_task - 本地 加 周期查全局"]
    T4{"拿到任务"}
    T5["run_task 执行"]
    T6["steal_work - 去偷 兜底再查 inject"]
    T7{"偷到"}
    T8["park - 真睡 见第 7 章"]

    LOOP --> T1 --> T2 --> T3 --> T4
    T4 -->|"是"| T5 --> LOOP
    T4 -->|"否"| T6 --> T7
    T7 -->|"是"| T5
    T7 -->|"否"| T8 --> LOOP
```

注意：`next_task` 和 `steal_work` 是 run loop 里**两个独立的步骤**——先 `next_task`（本地 + 周期查全局），拿不到才进 `steal_work`（偷别人 + 最后兜底再查一次 inject）。本章 6.4 之后会把这两步拆开讲。

---

## 6.2 朴素思路

最直觉的策略：**先快的，再慢的**，四级 fallback 串起来。

```rust
fn next_task(&mut self) -> Option<Task> {
    self.lifo_slot.take()
        .or_else(|| self.run_queue.pop())
        .or_else(|| self.inject.pop())
        .or_else(|| self.steal_from_others())
}
```

读起来无懈可击：本地最便宜，先掏空；本地空了查全局；全局也空才去偷。问题是——这套顺序在多核高并发下会从好几个方向同时崩。

---

## 6.3 朴素方案的具体问题

```mermaid
flowchart TD
    NA["朴素 fallback - lifo 加 run_queue 加 inject 加 steal 固定顺序"]

    Q1["问题 1 远程饥饿 - 本地一直有活就永不查 inject"]
    Q2["问题 2 反向修正 每次都查 inject - 全局 mutex 竞争爆炸"]
    Q3["问题 3 偷多少 - 偷 1 偷全 偷一半 各有代价"]
    Q4["问题 4 N 个 worker 同时 steal - steal CAS 自相残杀"]
    Q5["问题 5 全员 park - 没人 epoll_wait IO 卡死"]
    Q6["问题 6 最后一个 searcher 即将 park - 全局可能刚进新任务"]

    NA --> Q1
    NA --> Q2
    NA --> Q3
    NA --> Q4
    NA --> Q5
    NA --> Q6
```

### 问题 1：远程任务饥饿（朴素方案的五种饿法）

朴素方案 lifo + run_queue 永远优先——只要本 worker 自己一直有活，就永远轮不到 inject。而「本 worker 一直有活」在真实负载里太常见了。这里至少有五种典型饿法：

```mermaid
flowchart TD
    ROOT["本地优先 永不主动查 inject 的五种饥饿"]

    S1["饿法 1 LIFO 接力 - 任务唤醒下一个任务 lifo_slot 永远满"]
    S2["饿法 2 本 worker run_queue 持续有积压 - pop 永远成功"]
    S3["饿法 3 外部线程 Handle spawn 持续灌 inject - 无人问津"]
    S4["饿法 4 本 worker 溢出 push_overflow 进 inject - 自己也不回头取"]
    S5["饿法 5 IO timer 唤醒的任务进 inject - 迟迟不分发"]

    ROOT --> S1
    ROOT --> S2
    ROOT --> S3
    ROOT --> S4
    ROOT --> S5

    S1 --> BAD["inject 里的任务被无限期拖延 - 尾延迟飙升 公平性崩坏"]
    S3 --> BAD
    S4 --> BAD
    S5 --> BAD
```

用一个时序把「LIFO 接力把 inject 饿死」演出来：

```mermaid
sequenceDiagram
    autonumber
    participant U as "外部用户线程"
    participant I as "inject 全局队列"
    participant W as "worker A 持续忙"
    participant L as "lifo_slot"

    U->>I: rt.handle.spawn(task1)
    U->>I: rt.handle.spawn(task2)
    U->>I: rt.handle.spawn(task3)
    Note over I: task1 task2 task3 在 inject 排队

    loop 朴素方案 本地永远优先
        W->>L: take 拿到上一个任务唤醒的新任务
        L-->>W: 又一个本地任务 立即接力
    end

    Note over I: inject 的三个任务 永远等不到 worker 回头看
```

**结论**：必须有个机制强制 worker「时不时回头看一眼 inject」，否则远程任务会饿死。

### 问题 2：每次都查 inject，锁竞争爆炸

那把问题 1 反过来修：**每次取任务都先查 inject**？于是 `synced.lock()` 立刻成为全局热点：

```mermaid
flowchart TD
    subgraph WS["N 个 worker 每秒上百万次 next_task"]
        W1["worker 1"]
        W2["worker 2"]
        W3["worker ..."]
        WN["worker N"]
    end
    LOCK["全局 synced mutex - inject 的唯一入口"]

    W1 --> LOCK
    W2 --> LOCK
    W3 --> LOCK
    WN --> LOCK

    LOCK --> BAD["每圈都抢同一把锁 - 缓存行乒乓 串行化 吞吐崩盘"]
```

inject 用一把 `synced` 互斥锁保护（`next_remote_task` 里 `self.shared.synced.lock()`，`worker.rs:1501`）。本地 run loop 的频率极高，如果每圈都去抢这把全局锁，多核直接被序列化。

**结论**：查 inject 是必要的，但**必须节制频率**——周期性查，而不是每次查。问题 1 和问题 2 是一对矛盾，正解夹在中间。

### 问题 3：偷多少合适

工作窃取在两个极端之间找平衡：

| 偷的数量 | 代价 |
|----------|------|
| 偷 1 个 | 偷完立刻又空，马上回来再偷，steal CAS 频繁、跨核往返多 |
| 偷全部 | 受害者瞬间被掏空，反过来又得去偷别人，引发「被偷者去偷」的连锁抖动 |
| 偷一半 | 摊薄单次 steal 的固定成本，又让双方各留一半，是 Cilk / Go 调度器验证过的经验值 |

```mermaid
flowchart LR
    subgraph A["偷 1 个"]
        A1["victim 8 个任务"]
        A2["thief 拿 1 留 7"]
        A3["thief 立刻又空 - 再来偷 高频 CAS"]
        A1 --> A2 --> A3
    end
    subgraph B["偷全部 8 个"]
        B1["victim 8 个任务"]
        B2["thief 拿 8 victim 归零"]
        B3["victim 反过来去偷别人 - 连锁抖动"]
        B1 --> B2 --> B3
    end
    subgraph C["偷一半 4 个"]
        C1["victim 8 个任务"]
        C2["thief 拿 4 victim 留 4"]
        C3["两边都有活干 - 一次 steal 摊到 4 个任务"]
        C1 --> C2 --> C3
    end
```

但即便选定「偷一半」，还埋着一个并发隐患：**两个 thief 同时盯上同一个 victim**——若不同步，会重复搬运同一段任务。这个由上一章讲过的「双段 head 乐观锁」解决，6.4 优化 4 会再点一下。

### 问题 4：steal 锁竞争自相残杀

朴素 steal 还有一层：所有空闲 worker 一起扑出去扫所有人。

```mermaid
flowchart TB
    subgraph WORKERS["8 个 worker 同时本地空 一起出去偷"]
        direction LR
        W1["W1 扫所有人"]
        W2["W2 扫所有人"]
        W3["W3 扫所有人"]
        W4["W4 扫所有人"]
        W5["W5 扫所有人"]
        W6["W6 扫所有人"]
        W7["W7 扫所有人"]
        W8["W8 扫所有人"]
    end
    WORKERS --> BAD["O(N^2) 次跨核扫描 - 大量 steal CAS 互相撞 - 真正搬到的任务寥寥"]
```

8 个 worker 同时去偷，绝大多数 CAS 都在互相碰撞，做的是无用功。

**结论**：需要给「同时在搜索」的 worker 数量设个上限——别让大家挤在一起空转。

### 问题 5：全员 park 时，谁来接 IO

如果所有 worker 都没活、都打算睡——但 runtime 还有 IO / timer / signal 在等。Tokio 的 resource driver 全 runtime 只有一份，如果没人去 `epoll_wait`，IO 事件不会被分发成任务唤醒，runtime 直接卡死。

**结论**：park 期间必须保证**至少有一个 worker 顶在 driver 上**接事件（具体的 driver 互斥怎么设计，是第 7 章的主题）。

### 问题 6：最后一个 searcher 即将 park 的兜底

最微妙的一种竞态：

> 用「派对最后一个清场的人」打比方——大家陆续离开，**最后走的人有个特殊责任：临走前再扫一眼房间，看有没有遗漏的东西或没关的灯**。

worker 同理。最后一个还在搜索的 worker 决定 park 时，必须**再扫一遍 inject 和所有 worker 的队列**，否则会撞上这个时间窗：

```mermaid
sequenceDiagram
    autonumber
    participant U as "用户线程"
    participant I as "inject 队列"
    participant W1 as "worker 1 最后一个 searcher"
    participant W2 as "worker 2 已 park"
    participant W3 as "worker 3 已 park"

    W1->>W1: 扫所有 worker run_queue 全空
    W1->>I: 查 inject 这一刻也空
    Note over U,I: 时间窗 用户的 spawn 恰好在 W1 检查之后落进队列
    U->>I: spawn(task_X) 入队
    U->>U: 通知谁 worker_to_notify 看到没人在搜索 想叫一个
    W1->>W1: 但 W1 此刻正决定 park
    Note over W1,W3: 若没有兜底 任务积压在 inject 但三个 worker 全睡死
```

**结论**：最后一个 searcher park 之前必须**最后兜底扫一遍**，堵死「任务进了队列却没人醒」的窗口。

---

## 6.4 逐步优化：Tokio 的实际方案

核心实现是 `Core::next_task`（`worker.rs:1160`）和 `Core::steal_work`（`worker.rs:1222`），配合 `idle.rs` 的 Idle 协调器与 `stats.rs` 的自适应逻辑。下面七个优化逐一对上前面六个问题。

### 优化 1：周期性查 inject（global_queue_interval）

不是每圈都查 inject，也不是从不查——**按 tick 周期触发**。这是 `next_task` 的真实结构：

```rust
// worker.rs:1160
fn next_task(&mut self, worker: &Worker) -> Option<Notified> {
    if self.tick % self.global_queue_interval == 0 {
        // 周期到了：先调一次自适应，再优先看 inject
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
            return None;             // 本地空 + inject 空 → 交给 steal_work
        }
        // ... 本地空但 inject 非空：批量 pop_n（优化 3）...
    }
}
```

注意两条路径的**顺序是反的**：周期到了「先全局后本地」，平时「先本地后全局」。这正是问题 1 + 问题 2 的折中——周期性给 inject 一个被优先看到的窗口，又不让全局锁每圈都被抢。

```mermaid
flowchart TD
    NT0["next_task 入口 每圈调一次"]
    NT1{"tick mod global_queue_interval == 0"}

    NT2["周期路径 - tune 自适应"]
    NT3["next_remote_task 先查 inject"]
    NT4{"inject 有"}
    NT5["返回该任务"]
    NT6["or_else next_local_task 退回本地"]

    NT7["平时路径 - next_local_task"]
    NT8["lifo_slot.take 再 run_queue.pop"]
    NT9{"本地有"}
    NTA["返回该任务"]
    NTB{"inject 是空"}
    NTC["返回 None 交给 steal_work"]
    NTD["批量 pop_n 一批 见优化 3"]

    NT0 --> NT1
    NT1 -->|"是 周期到"| NT2 --> NT3 --> NT4
    NT4 -->|"是"| NT5
    NT4 -->|"否"| NT6
    NT1 -->|"否 平时"| NT7 --> NT8 --> NT9
    NT9 -->|"是"| NTA
    NT9 -->|"否"| NTB
    NTB -->|"是"| NTC
    NTB -->|"否"| NTD
```

#### 默认周期到底是多少：61 不是 31

这是最容易记错的一处。两种调度器的默认值不一样：

| 调度器 | 默认 `global_queue_interval` | 出处 |
|--------|------------------------------|------|
| current-thread（单线程）| 固定 **31** | `current_thread/mod.rs:167` `DEFAULT_GLOBAL_QUEUE_INTERVAL = 31` |
| **multi-thread（本章）** | **自适应，初值 ≈ 61** | 由 `stats.tuned_global_queue_interval` 算出，无固定常量 |

多线程根本没有「31」这个常量。`Core` 初始化时 `global_queue_interval` 直接取 `stats.tuned_global_queue_interval(&config)`（`worker.rs:335`）。那这个初值为什么落在 61？看 `stats.rs` 的种子设定：

```rust
// stats.rs:66 / :74
const TARGET_GLOBAL_QUEUE_INTERVAL: f64 = Duration::from_micros(200).as_nanos() as f64; // 200_000
const TARGET_TASKS_POLLED_PER_GLOBAL_QUEUE_INTERVAL: u32 = 61;

// stats.rs:81 冷启动 EWMA 不从 0 起，而是反推一个「典型 poll 耗时」
let task_poll_time_ewma =
    TARGET_GLOBAL_QUEUE_INTERVAL / TARGET_TASKS_POLLED_PER_GLOBAL_QUEUE_INTERVAL as f64; // 200_000 / 61 ≈ 3279 ns
```

于是第一次 `tuned_global_queue_interval` 算出来就是 `200_000 / 3279 ≈ 61`。这个 61 不是凑出来的：它正好等于多线程的默认 `event_interval`（`builder.rs:364` `Builder::new(Kind::MultiThread, 61)`），两个周期对齐，语义统一。

```mermaid
flowchart LR
    TARGET["目标 一个全局间隔覆盖约 200 微秒 poll 时间预算"]
    SEED["种子 假定典型 poll = 200000 ns ÷ 61 ≈ 3279 ns"]
    CALC["首次 tuned = 200000 ÷ 3279 ≈ 61"]
    ALIGN["恰好对齐 event_interval 默认 61"]

    TARGET --> SEED --> CALC --> ALIGN
```

所以请记住：**多线程默认约 61 且会自适应；31 是 current-thread 的固定值。** 网上常见的「Tokio 默认 31」说法，针对的是单线程调度器或旧版本。

**问题 1（饥饿）+ 问题 2（锁竞争）一起解决**：周期 ~61 给 inject 留出被优先看到的窗口，又不至于让全局锁每圈被抢。

### 优化 2：自适应 global_queue_interval

固定一个数不可能对所有负载都最优：

- IO 密集、任务 poll 很慢：每圈干的活多、耗时长，应该**拉长**查 inject 的间隔，少碰全局锁；
- channel / 消息密集、任务 poll 很快：每圈很短，远程提交又多，应该**缩短**间隔，让 inject 任务尽快被看到。

`stats.rs::tuned_global_queue_interval`（`stats.rs:92`）就按「平均单次 poll 耗时」反算周期：

```rust
// stats.rs:92
pub(crate) fn tuned_global_queue_interval(&self, config: &Config) -> u32 {
    if let Some(configured) = config.global_queue_interval {
        return configured;          // 用户显式配置 → 完全尊重 不再自适应
    }
    // 目标时间预算 ÷ 平均单次 poll 时间 = 一个间隔大概能 poll 多少个任务
    let tasks_per_interval = (TARGET_GLOBAL_QUEUE_INTERVAL / self.task_poll_time_ewma) as u32;
    // 下限 2（值为 1 几乎等于每圈都查全局），上限 127
    tasks_per_interval.clamp(2, MAX_TASKS_POLLED_PER_GLOBAL_QUEUE_INTERVAL)
}
```

`task_poll_time_ewma` 是单次 poll 耗时的**指数滑动平均**，在每批 scheduled task 处理完后更新（`end_processing_scheduled_tasks`，`stats.rs:137`），而且权重按这一批的 poll 次数动态放大：

```rust
// stats.rs:154  alpha = 0.1，但批里 poll 越多，这批观测对 EWMA 影响越大
let weighted_alpha = 1.0 - (1.0 - TASK_POLL_TIME_EWMA_ALPHA).powf(num_polls);
self.task_poll_time_ewma =
    weighted_alpha * mean_poll_duration + (1.0 - weighted_alpha) * self.task_poll_time_ewma;
```

整个自适应是一个闭环负反馈：

```mermaid
flowchart LR
    MEASURE["每批处理完测量 - 平均单次 poll 耗时 mean_poll_duration"]
    EWMA["更新 task_poll_time_ewma - alpha 0.1 按 poll 数加权"]
    TUNE["tuned = 200000 ÷ ewma 再 clamp 2 到 127"]
    APPLY["next_task 周期路径里采用新值"]
    DAMP["抗抖动 差异不超过 2 就不改"]

    MEASURE --> EWMA --> TUNE --> APPLY --> DAMP
    DAMP -.->|"下一批"| MEASURE
```

最后那一步抗抖动很容易被忽略：周期路径里调的 `tune_global_queue_interval`（`worker.rs:1392`）只有当新值和旧值相差**超过 2** 时才真正改写，避免周期值在相邻整数间反复横跳：

```rust
// worker.rs:1392
fn tune_global_queue_interval(&mut self, worker: &Worker) {
    let next = self.stats.tuned_global_queue_interval(&worker.handle.shared.config);
    if u32::abs_diff(self.global_queue_interval, next) > 2 {
        self.global_queue_interval = next;
    }
}
```

只要用户在 `Builder::global_queue_interval(N)` 硬指定了值，上面整套自适应直接短路，永远返回 `N`。

### 优化 3：批量从 inject 拉（pop_n）

发现「本地空 + inject 非空」时，不是只捞一个，而是**一次锁拉一批**，把锁成本摊到多个任务上：

```rust
// worker.rs:1181 （平时路径的后半段）
let cap = usize::min(
    self.run_queue.remaining_slots(),       // 本地还能塞多少
    self.run_queue.max_capacity() / 2,      // 但最多只占本地容量的一半
);
let n = usize::min(
    worker.inject().len() / worker.handle.shared.remotes.len() + 1, // 按 worker 数分摊
    cap,
);
let n = usize::max(1, n);                    // 至少 1 个

let mut synced = worker.handle.shared.synced.lock();
let mut tasks = unsafe { worker.inject().pop_n(&mut synced.inject, n) };

let ret = tasks.next();                      // 第一个直接返回执行
self.run_queue.push_back(tasks);             // 其余塞本地队列
ret
```

这个 `n` 的三条约束各有用意：

```mermaid
flowchart TD
    RULE1["约束 1 cap = min 本地剩余空间 与 本地容量的一半 256 ÷ 2 = 128"]
    RULE2["约束 2 按比例 inject.len ÷ worker 数 + 1"]
    RULE3["约束 3 至少 1 个"]
    RES["n = max( min(约束1, 约束2), 1 )"]

    RULE1 --> RES
    RULE2 --> RES
    RULE3 --> RES

    RULE1 -.-> N1["只占本地前半 - 留后半给别人来 steal 也避免立刻 push_overflow 把任务又顶回 inject"]
    RULE2 -.-> N2["不让一个 worker 抢光全局 - 给所有 worker 留份额 雨露均沾"]
```

`remaining_slots` 与 `max_capacity()/2`（本地容量 256，半数 128）取小，是为了**只占本地队列的前半部分**——前半部分的任务不会被 `push_overflow` 又推回全局，避免任务在本地和 inject 之间反复抖动。第一个任务直接返回执行、其余进 `run_queue`，于是**一次 `synced.lock()` 摊销了一整批任务的入队开销**——这正是对问题 2 的进一步加固。

### 优化 4：steal 偷一半 + 双段 head 乐观锁

本地、inject 都空了，进 `steal_work`（`worker.rs:1222`）：

```rust
// worker.rs:1222
fn steal_work(&mut self, worker: &Worker) -> Option<Notified> {
    if !self.transition_to_searching(worker) {
        return None;                         // 搜索者太多（优化 5），不参与
    }
    let num = worker.handle.shared.remotes.len();
    let start = self.rand.fastrand_n(num as u32) as usize;   // 随机起点

    for i in 0..num {
        let i = (start + i) % num;
        if i == worker.index { continue; }   // 跳过自己
        let target = &worker.handle.shared.remotes[i];
        if let Some(task) = target.steal.steal_into(&mut self.run_queue, &mut self.stats) {
            return Some(task);
        }
    }
    worker.handle.next_remote_task()         // 全偷不到 → 兜底再查一次 inject
}
```

四个细节连起来看：

```mermaid
flowchart LR
    R1["1 transition_to_searching - num_searching ≤ N÷2 才放行 否则直接 None"]
    R2["2 fastrand_n 随机起点 - 避免所有 worker 都从同一个 victim 开偷"]
    R3["3 跳过自己 - 本地刚确认是空的"]
    R4["4 全 worker 都偷不到 - 再 next_remote_task 兜底查 inject 双保险"]

    R1 --> R2 --> R3 --> R4
```

至于「偷一半」具体偷多少，看 `queue.rs` 里 `steal_into2`（`queue.rs:536`）——它偷的是 victim **当前可偷数量的一半**（动态值），不是固定常数：

```rust
// queue.rs:553
let n = src_tail.wrapping_sub(src_head_real); // victim 当前任务数
let n = n - n / 2;                            // 偷一半（向上取整留给自己一半）
```

这里有两个常被搞混的数字，务必分清：

| 名字 | 值 | 出处 | 真正含义 |
|------|----|------|----------|
| `LOCAL_QUEUE_CAPACITY` | 256 | `queue.rs:114` | 每 worker 本地环形队列容量 |
| 单次 steal 上限 | 128 | `queue.rs:577` 断言 `n ≤ CAP/2` | 一次最多偷走半个队列 |
| `NUM_TASKS_TAKEN` | 128 | `queue.rs:316` | **是 `push_overflow` 溢出搬走的数量**，跟 steal 无关 |

也就是说：steal 偷的是「victim 现有任务的一半」，是个随队列长度浮动的动态值，只是被**封顶在 128（= 容量的一半）**。把它说成「固定偷 128」是不对的。

偷的并发协议——「声明阶段只动 real head、保持 steal head 不变，让其他 thief 看到 `steal ≠ real` 就跳过；完成阶段再把 steal head 追平」——是单 atomic 双段编码的乐观锁，上一章 5.4「优化 6」已经详讲，这里只放一张提醒图：

```mermaid
sequenceDiagram
    autonumber
    participant T1 as "thief 1"
    participant H as "victim.head 单 atomic 打包 steal 与 real 两段"
    participant T2 as "thief 2"

    T1->>H: CAS 声明 real 推进 N steal 不动 - 现在 steal ≠ real
    T2->>H: load 看到 steal ≠ real
    Note over T2: 判定有人正在偷 直接放弃 返回 0
    T1->>T1: 在窗口期把任务从 src 拷到 dst
    T1->>H: CAS 完成 把 steal 追平到 real - 队列重新开放
```

**问题 3（偷多少）+ 偷的并发安全一起解决**：偷一半摊薄成本、双段 head 防止两个 thief 重复搬运同一段。

### 优化 5：Idle 协调器 —— 把搜索并发压在 N/2 以下

`scheduler/multi_thread/idle.rs` 的核心是把两个计数器塞进**一个** `AtomicUsize`，绝大多数判断走无锁快路径：

```rust
// idle.rs:33
struct Idle {
    state: AtomicUsize,   // 一个原子里编码 num_searching 与 num_unparked
    num_workers: usize,
}
struct Synced {
    sleepers: Vec<usize>, // 具体哪些 worker idx 在睡 由 synced mutex 保护
}
```

#### 位编码可视化

位布局见 `idle.rs:61`：`UNPARK_SHIFT = 16`，低 16 位是 `num_searching`，**其余高位**（不只是 16 位）全归 `num_unparked`：

```mermaid
flowchart TB
    subgraph STATE["Idle.state - 一个 AtomicUsize"]
        direction LR
        HI["高位 bit16 及以上 - num_unparked 当前未 park 即活跃的 worker 数"]
        LO["低 16 位 bit0 到 bit15 - num_searching 当前在搜索任务的 worker 数"]
    end

    SLEEP["Synced.sleepers Vec usize - 具体哪些 worker 在睡 走 mutex"]

    STATE -.-> N1["两个计数同处一个 atomic - fetch_add fetch_sub 一次原子操作同时改 不用锁"]
    SLEEP -.-> N2["要精确叫醒某个 idx 才走 synced mutex 慢路径"]
```

为什么这么设计：**「该不该唤醒一个 worker」这种高频判断只看计数，能完全无锁**（`notify_should_wakeup` 里 `state.num_searching() == 0 && state.num_unparked() < num_workers`，`idle.rs:241`）；只有真的要「叫醒具体哪一个」时，才去碰 `sleepers` 这把锁。

#### N/2 上限

`transition_worker_to_searching`（`idle.rs:178`）用一个简单上限挡住搜索风暴：

```rust
// idle.rs:178
pub(super) fn transition_worker_to_searching(&self) -> bool {
    let state = State::load(&self.state, SeqCst);
    if 2 * state.num_searching() >= self.num_workers {
        return false;                  // 已有半数在搜索 → 拒绝再加
    }
    State::inc_num_searching(&self.state, SeqCst);
    true
}
```

判据是 `2 * num_searching >= num_workers`，即放行条件为 `num_searching < N/2`。注意源码注释明说这**只是性能启发式，不是硬正确性约束**——load 与 inc 不是一个原子事务，偶尔会有几个 worker 同时通过检查、让 `num_searching` 短暂略超 50%，无伤大雅。

为什么是 `N/2` 而不是 `N`：如果允许全部 worker 同时搜索，就退回了问题 4 的 O(N²) 自相残杀。压到半数，既保证「永远有人在找活」，又把跨核扫描与 steal CAS 冲突砍掉一半以上。

worker 在 Idle 配合下的三态机（用 `stateDiagram-v2`，转移标签里**不带括号**）：

```mermaid
stateDiagram-v2
    state "Working 手里有任务在跑" as WK
    state "Searching 本地空 尝试 steal" as SR
    state "Parked 全空 已休眠" as PK

    [*] --> WK
    WK --> SR : transition_to_searching 通过 仅 num_searching 小于 N÷2 才放行
    SR --> SR : 偷不到 继续扫下一个 victim
    SR --> WK : 偷到任务 transition_from_searching 减 searching 计数
    WK --> PK : transition_to_parked 本地确实空
    SR --> PK : transition_to_parked 同时清掉 searching 标志
    PK --> WK : 收到 unpark 且本地已被塞进任务
    PK --> SR : 被显式唤醒 但本地还空 重新进搜索
```

**问题 4（steal 自相残杀）解决**：最多约 `N/2` 个 worker 同时搜索，其余老实等通知。

### 优化 6：找到任务者「退役即提拔」——唤醒下一个 searcher

worker 一旦找到任务，会在 `run_task` 入口（`worker.rs:745`）调 `Core::transition_from_searching`（`worker.rs:1264`）退出搜索：

```rust
// worker.rs:1264
fn transition_from_searching(&mut self, worker: &Worker) -> bool {
    if !self.is_searching {
        return false;
    }
    self.is_searching = false;
    worker.handle.transition_worker_from_searching()   // ← 关键在这里
}
```

而真正的「退役即提拔」逻辑藏在它调用的 `Handle::transition_worker_from_searching`（`worker.rs:1619`）：

```rust
// worker.rs:1619
fn transition_worker_from_searching(&self) -> bool {
    if self.shared.idle.transition_worker_from_searching() {
        // idle 那边返回 true 表示「我是最后一个搜索者」
        self.notify_parked_local()     // 那就赶紧叫醒一个 sleeper 顶上
    } else {
        false
    }
}
```

逻辑串起来就是：**「我退出搜索后，如果发现已经没有别的 searcher 了，就必须叫醒一个 sleeper 来接班」**——保证系统里始终至少有一个 worker 在搜索，新 spawn 的任务能被及时发现。

```mermaid
sequenceDiagram
    autonumber
    participant W1 as "Worker 1 当前唯一 searcher"
    participant ID as "Idle.state"
    participant W2 as "Worker 2 sleeping"

    W1->>W1: 找到任务 准备退出搜索 run_task 入口
    W1->>ID: transition_worker_from_searching 即 num_searching -= 1
    ID-->>W1: 返回 true 减完为 0 你是最后一个搜索者
    W1->>W2: notify_parked_local 唤醒 W2 并把它登记为新的 searcher
    W2->>W2: 醒来 transition_from_parked 进入搜索
    W2->>W2: steal_work 接着找活
    Note over W1,W2: 系统始终保持 至少 1 个 searcher
```

这里有个对称的细节：被 `worker_to_notify` 选中唤醒的 worker，会在唤醒时同时 `num_unparked += 1` 且 `num_searching += 1`（`State::unpark_one(&state, 1)`，`idle.rs:125`），所以它**醒来就自带搜索者身份**，无需再抢一次 `transition_to_searching` 名额。

**问题 5（IO 没人接）部分解决**：保证至少有一个 worker 处于工作或搜索态，可以承接 IO 唤醒（完整的 driver 接管在第 7 章）。

### 优化 7：最后一个 searcher 的兜底扫

最后一块拼图是 `transition_to_parked`（`worker.rs:1292`，由 `park` 在 `worker.rs:902` 调用）：

```rust
// worker.rs:1292
fn transition_to_parked(&mut self, worker: &Worker) -> bool {
    if self.has_tasks() || self.is_traced {
        return false;                    // 还有任务 / 正在 trace → 别 park
    }
    let is_last_searcher = worker.handle.shared.idle.transition_worker_to_parked(
        &worker.handle.shared, worker.index, self.is_searching,
    );
    self.is_searching = false;
    if is_last_searcher {
        worker.handle.notify_if_work_pending();   // ← 派对清场前再扫一遍
    }
    true
}
```

```mermaid
flowchart TD
    TP0["transition_to_parked - 准备离场"]
    TP1{"本地有任务 或 正在 trace"}
    TP2["return false 不 park 回去干活"]
    TP3["idle.transition_worker_to_parked - 自己进 sleepers 扣 num_unparked"]
    TP4["is_searching = false"]
    TP5{"is_last_searcher 我是最后一个走的人"}
    TP6["notify_if_work_pending - 临走再扫一遍房间"]
    TP7["return true 真 park"]

    TP0 --> TP1
    TP1 -->|"是"| TP2
    TP1 -->|"否"| TP3 --> TP4 --> TP5
    TP5 -->|"是"| TP6 --> TP7
    TP5 -->|"否 还有别的 searcher 兜着"| TP7
```

`notify_if_work_pending`（`worker.rs:1600`）就是那个「再扫一眼房间」的动作——遍历所有 worker 的 steal 队列，再看一眼 inject，**一旦发现还有任务就 `notify_parked_local` 叫醒一个 sleeper**：

```rust
// worker.rs:1600
fn notify_if_work_pending(&self) {
    for remote in &self.shared.remotes[..] {
        if !remote.steal.is_empty() {
            self.notify_parked_local();
            return;
        }
    }
    if !self.shared.inject.is_empty() {
        self.notify_parked_local();
    }
}
```

只有「最后一个搜索者」才需要做这件事：在它之前 park 的 worker，背后都还有别的 searcher 兜着；唯独最后这个走了，才可能出现问题 6 的「任务进队列却全员睡死」。

**问题 6（最后 searcher 兜底）解决。**

---

## 6.5 完整决策树（折叠版）

把整章逻辑折叠成两层来看。

### 顶层：run loop 一圈

```mermaid
flowchart TD
    A["run loop 一圈 - tick += 1 maintenance"]
    B["next_task"]
    C{"tick mod interval == 0"}
    D["周期路径 先 inject 再本地"]
    E["平时路径 先本地 空则批量 pop_n inject"]
    F{"拿到任务"}
    G["run_task 执行 顺带 transition_from_searching"]
    H["steal_work"]
    I{"偷到 或 兜底 inject 命中"}
    J["park - 见第 7 章"]

    A --> B --> C
    C -->|"是"| D
    C -->|"否"| E
    D --> F
    E --> F
    F -->|"是"| G --> A
    F -->|"否"| H --> I
    I -->|"是"| G
    I -->|"否"| J --> A
```

### 下层：steal_work 细节

```mermaid
flowchart TD
    S0["steal_work 入口"]
    S1{"transition_to_searching 成功 num_searching 小于 N÷2"}
    S2["返回 None - 准备 transition_to_parked"]
    S3["fastrand 随机起点 环形扫所有 worker"]
    S4["跳过自己 对 victim 调 steal_into 偷一半"]
    S5{"偷到了"}
    S6["返回任务 → run_task"]
    S7["扫完一圈都没偷到"]
    S8["next_remote_task 最后兜底查 inject"]
    S9{"inject 有"}
    SA["返回任务 → run_task"]
    SB["返回 None → transition_to_parked 若是最后 searcher 再 notify_if_work_pending"]

    S0 --> S1
    S1 -->|"否 搜索者已满"| S2
    S1 -->|"是"| S3 --> S4 --> S5
    S5 -->|"是"| S6
    S5 -->|"否 下一个 victim"| S4
    S5 -->|"全扫完"| S7 --> S8 --> S9
    S9 -->|"是"| SA
    S9 -->|"否"| SB
```

---

## 6.6 找到任务后的协同闭环

把优化 6 放回完整上下文。`run_task`（`worker.rs:745`）一进门就退役搜索身份：

```rust
// worker.rs:745
fn run_task(&self, task: Notified, mut core: Box<Core>) -> RunResult {
    let task = self.worker.handle.shared.owned.assert_owner(task);
    // 退出 searching；返回值表示「我退役时是否唤醒了一个 sleeper」
    let notified_parked_worker = core.transition_from_searching(&self.worker);
    // ... eager driver handoff / coop budget 内执行任务 ...
}
```

`notified_parked_worker == true` 意味着「我作为最后一个 searcher 退役时，刚叫醒了一个 sleeper 接班」——若此刻本线程还占着 driver，这就是触发 **eager driver handoff**（把 driver 让给刚醒的 worker）的时机，细节留到第 7 章。

整个协同闭环：

```mermaid
flowchart TD
    A["Worker 1 处于 Searching"]
    B["扫到任务 拿到"]
    C["transition_from_searching"]
    D{"减完 num_searching 是否归零 即我是不是最后 searcher"}
    E["是 → notify_parked_local 唤醒 W2 并登记为新 searcher"]
    F["否 → 不唤醒 还有别的 searcher 兜着"]
    G["W1 安心 run_task"]
    H["W2 醒来 transition_from_parked 进 Searching"]
    I["W2 接着 steal_work 找活"]

    A --> B --> C --> D
    D -->|"是"| E --> G
    D -->|"否"| F --> G
    E --> H --> I
```

效果：**系统始终维持 ≥ 1 个 searcher**，新 spawn 的任务总有人在第一时间发现。

---

## 6.7 关键常量与符号速查

| 名字 | 值 | 出处 | 含义 |
|------|----|------|------|
| current-thread 默认周期 | 31（固定）| `current_thread/mod.rs:167` `DEFAULT_GLOBAL_QUEUE_INTERVAL` | 单线程调度器，非本章主角 |
| multi-thread 默认周期 | ≈ 61（自适应）| `worker.rs:335` 取自 `stats.tuned_global_queue_interval` | 本章主角，初值锚 61 |
| `TARGET_GLOBAL_QUEUE_INTERVAL` | 200 µs | `stats.rs:66` | 一个间隔覆盖的 poll 时间预算 |
| `TARGET_TASKS_POLLED_..._INTERVAL` | 61 | `stats.rs:74` | EWMA 种子 / 初值锚点 |
| `MAX_TASKS_POLLED_..._INTERVAL` | 127 | `stats.rs:69` | 自适应周期上限（下限 2）|
| `TASK_POLL_TIME_EWMA_ALPHA` | 0.1 | `stats.rs:56` | EWMA 基础权重 |
| `MAX_LIFO_POLLS_PER_TICK` | 3 | `worker.rs:284` | 第 5 章已讲，影响 next_local_task |
| `num_searching` 上限 | `N/2` | `idle.rs:178` `transition_worker_to_searching` | 同时搜索的 worker 上限（软）|
| `UNPARK_SHIFT` | 16 | `idle.rs:61` | 低 16 位 searching，其余高位 unparked |
| `LOCAL_QUEUE_CAPACITY` | 256 | `queue.rs:114` | 每 worker 本地队列容量 |
| 单次 steal 上限 | 128 | `queue.rs:577` | victim 现有任务的一半，封顶 `CAP/2` |
| `NUM_TASKS_TAKEN` | 128 | `queue.rs:316` | **是 push_overflow 溢出量，与 steal 无关** |

---

## 6.8 六类问题 → 七个机制

```mermaid
flowchart LR
    Q1["问题 1 远程任务饥饿"]
    Q2["问题 2 inject 锁竞争"]
    Q3["问题 3 偷多少"]
    Q4["问题 4 steal 自相残杀"]
    Q5["问题 5 全员 park 没人接 IO"]
    Q6["问题 6 最后 searcher 兜底"]

    M1["机制 1 周期查 inject - tick mod interval"]
    M2["机制 2 自适应 interval - clamp 2 到 127"]
    M3["机制 3 批量 pop_n - 摊销 synced 锁"]
    M4["机制 4 steal 偷一半 - 双段 head 乐观锁"]
    M5["机制 5 num_searching ≤ N÷2"]
    M6["机制 6 退役即提拔 唤醒下一个 searcher"]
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

第六章的总问题解决了：

> **worker 取任务用四级金字塔（lifo_slot / run_queue / inject / steal），但取的「顺序 + 频率 + 数量」都经过精细调校：周期性查全局（多线程自适应，初值 ≈ 61，区间 [2, 127]）+ 批量 `pop_n` 摊销 synced 锁 + steal 偷一半（双段 head 乐观锁）+ Idle 把 `num_searching` 压在 N/2 以下 + 找到任务者退役即提拔唤醒下一个 searcher + 最后一个 searcher park 前兜底扫一遍 inject 与所有队列。**

但我们一路把一个关键动作推到了「下一章」：**worker 真没活时，到底怎么「睡」？**

回想分享里的说法，worker park 有三种姿势：

> 「worker thread 它可能会 park 在 resource driver 上，比如 IO 那种 epoll；也可能 park 在 timer driver 上；甚至可能 park 在 OS thread parker 上。」

为什么是三种而不是一种？

> 「Tokio 里这种 resource driver 都是全局只有一份的，一个 runtime 不可能有两个 IO driver。所以当其中一个 worker thread 已经停在 IO 上了，别的 worker thread 就只能停到 OS thread parker 上。」

**全 runtime 一份 driver，被 worker 抢着用**——抢到的那个负责 IO / timer / signal 分发（也就是本章问题 5 里「至少一个人顶上去」的最终落地），没抢到的退化成普通 condvar 等待。这恰好接上本章反复提到却没展开的两件事：`transition_to_parked` 之后真正的阻塞长什么样、以及「最后一个 searcher」park 时怎么和 driver 协作。

下一章就来设计这套 park 机制：四态机 + Driver 互斥 + condvar / driver / OS parker 三种栖息地。

---

## 自检小问

1. `tick` 是 worker 的什么？它和时间、绝对任务数有没有直接关系？run loop 一圈里 `next_task` 和 `steal_work` 是同一步吗？
2. 多线程的默认 `global_queue_interval` 是多少？这个数怎么来的？为什么不是常被误传的 31？
3. 自适应周期被 `clamp` 在哪个区间？为什么下限要设成 2 而不是 1？`tune_global_queue_interval` 里那个「差异 > 2 才更新」防的是什么？
4. steal「偷一半」偷的是固定 128 个吗？`queue.rs:316` 的 `NUM_TASKS_TAKEN = 128` 到底是谁的常量？
5. `num_searching` 上限设成 `N/2` 而不是 `N`——若允许全部 worker 同时搜索，会退回哪个问题？这个上限是硬约束还是软启发式？
6. 「派对最后一个清场的人」对应哪个函数？它和「退役即提拔」（优化 6）分别堵住了什么竞态？为什么「唤醒下一个 searcher」不能交给 spawn 方主动做？
