# 异步初响：从 `#[tokio::main]` 感知调度脉搏

> 基于 Tokio **1.52.3** / 分支 `tokio-1.52.x`
> 灵感来源：「异步初响：从 #[tokio::main] 感知调度脉搏」分享（Apache APISIX，琪琪）

---

## 这本书要做什么

这不是 API 教程，也不是分模块讲解的源码导览。它是一份**"跟着读者一起发明 Tokio"** 的书：每一章先抛出一个问题，给出最朴素的解法，再让读者亲眼看着这个朴素解法在哪里崩塌，逼出 Tokio 实际采用的工程方案。

读完之后你不只知道"Tokio 是这样的"，更知道"换我来设计，我也会一步步走到这里"。

---

## 写作模板

每一章固定四段式：

```mermaid
flowchart LR
    A["1 提出问题"] --> B["2 朴素思路"] --> C["3 朴素方案的 3-5 个具体问题"] --> D["4 逐步优化 - 对照 Tokio 源码"]
    D --> E["章末悬念 - 留给下一章的问题"]
```

每章额外有：

- **30 秒预览**：3-4 句话告诉你这章会读到什么
- **一点小背景**：在引入新概念前先用生活类比铺垫
- **自检小问**：章末 5 道不带答案的问题

> 写作蓝图见 [`00-讲解大纲.md`](00-讲解大纲.md)。

---

## 章节问题接力图

```mermaid
flowchart TD
    Q1["第 1 章 用户写下 &#35;[tokio::main] 后 编译器要怎么把它跑起来"]
    Q2["第 2 章 怎么阻塞地跑一个 Future"]
    Q3["第 3 章 怎么把 叫醒能力 封装成可传递对象"]
    Q4["第 4 章 tokio::spawn 没有 self 怎么找到运行时"]
    Q5["第 5 章 一个任务 spawn 之后去哪里"]
    Q6["第 6 章 worker 按什么顺序取任务才不饥饿"]
    Q7["第 7 章 worker 没活时怎么睡 IO 事件谁来 epoll"]
    Q8["第 8 章 把所有零件拼起来 + 工程陷阱"]

    Q1 -->|"末尾 block_on 是什么"| Q2
    Q2 -->|"末尾 future 怎么按需唤醒"| Q3
    Q3 -->|"末尾 spawn 怎么定位 runtime"| Q4
    Q4 -->|"末尾 任务进哪个队列"| Q5
    Q5 -->|"末尾 worker 按什么顺序取"| Q6
    Q6 -->|"末尾 没活时怎么睡"| Q7
    Q7 -->|"末尾 拼一次端到端"| Q8
```

---

## 章节地图

| 章 | 文件 | 总问题 |
|----|------|--------|
| 大纲 | [00-讲解大纲.md](00-讲解大纲.md) | 写作蓝图（先看这个）|
| 1 | [01-从一行宏到一个-runtime.md](01-从一行宏到一个-runtime.md) | `#[tokio::main]` 背后到底要做什么 |
| 2 | [02-怎么阻塞地跑一个-Future.md](02-怎么阻塞地跑一个-Future.md) | 怎么让当前线程"卡在这里"驱动一个 Future |
| 3 | [03-Waker-怎么封装叫醒能力.md](03-Waker-怎么封装叫醒能力.md) | 怎么把"叫醒"封装成可传递对象 |
| 4 | [04-spawn-怎么找到运行时.md](04-spawn-怎么找到运行时.md) | `spawn` 没有 self 怎么定位 runtime |
| 5 | [05-任务-spawn-之后去哪里.md](05-任务-spawn-之后去哪里.md) | 任务从 spawn 走到 worker 跑掉的路径 |
| 5b | [05b-三种任务容器的物理与逻辑布局.md](05b-三种任务容器的物理与逻辑布局.md) | OwnedTasks / inject / run_queue 三者的物理布局、逻辑维度与选型动因 |
| 6 | [06-worker-按什么顺序取任务.md](06-worker-按什么顺序取任务.md) | 多源队列下 worker 的取任务策略 |
| 7 | [07-没活干怎么睡-怎么醒.md](07-没活干怎么睡-怎么醒.md) | worker 怎么 park 才能不丢 IO 事件 |
| 8 | [08-端到端追踪与工程陷阱.md](08-端到端追踪与工程陷阱.md) | 一次 accept 的完整链路 + 写好 Tokio 程序的关键 |
| 附录 A | [附录A-术语速查.md](附录A-术语速查.md) | future / poll / Waker 等核心术语 |
| 附录 B | [附录B-源码索引.md](附录B-源码索引.md) | 按文件分组的源码入口 |
| 附录 C | [附录C-取消-Panic-Shutdown.md](附录C-取消-Panic-Shutdown.md) | abort / panic 处理 / runtime 优雅关闭 |
| 附录 D | [附录D-实战调试与调优.md](附录D-实战调试与调优.md) | tokio-console / flamegraph / metrics 实战 |
| 附录 E | [附录E-FAQ.md](附录E-FAQ.md) | 高频问题速查 链回章节 |
| 附录 F | [附录F-学习难点地图.md](附录F-学习难点地图.md) | 学源码时反直觉/易卡壳的设计 按卡壳类型分组 |
| 难点详解 1 | [难点详解1-概念颠覆.md](难点详解1-概念颠覆.md) | 惰性 Future / Waker 控制反转 / 状态机 / Pin（源码级） |
| 难点详解 2 | [难点详解2-一物多义.md](难点详解2-一物多义.md) | 三角色 ref=3 / Header+vtable 类型擦除 / Waker 两路径 / 两套指针 |
| 难点详解 3 | [难点详解3-并发诡计.md](难点详解3-并发诡计.md) | State 位域 / 双段 head / unpark swap / 丢唤醒窗口 / JOIN_WAKER |
| 难点详解 4 | [难点详解4-隐形机制.md](难点详解4-隐形机制.md) | thread_local CONTEXT / coop budget / main≠worker / Driver 互斥 / LIFO |

---

## 知识依赖图

每章在第一次出现某概念时依赖前面哪些章的哪些机制：

```mermaid
flowchart LR
    C1["第 1 章 宏 + Builder"]
    C2["第 2 章 ParkThread 三态机 + condvar 丢唤醒"]
    C3["第 3 章 Waker 双指针 + 静态 vtable + 引用计数"]
    C4["第 4 章 thread_local CONTEXT + enter_runtime"]
    C5["第 5 章 lifo + run_queue + inject + steal"]
    C6["第 6 章 next_task + Idle 协调器"]
    C7["第 7 章 Parker 四态机 + Driver 互斥"]
    C8["第 8 章 端到端追踪"]

    C1 --> C2
    C2 --> C3
    C3 --> C4
    C4 --> C5
    C5 --> C6
    C6 --> C7

    C2 -.->|"7 章复用三态机思想"| C7
    C3 -.->|"5 章任务级 Waker 与 NOTIFIED 位"| C5
    C4 -.->|"4 章 CONTEXT.scheduler 决定本地路由"| C5
    C5 -.->|"6 章用上 5 章的队列拓扑"| C6
    C7 -.->|"8 章串起所有零件"| C8
    C6 -.-> C8
    C5 -.-> C8
    C4 -.-> C8
    C3 -.-> C8
    C2 -.-> C8
    C1 -.-> C8
```

---

## 一张总览图

```mermaid
flowchart TB
    subgraph U["用户代码"]
        UM["&#35;[tokio::main] async fn main"]
    end

    subgraph M["第 1 章 宏展开"]
        MX["Builder + block_on"]
    end

    subgraph BO["第 2 章 block_on 阻塞驱动"]
        BL["loop poll + park"]
        BP["ParkThread 三态机"]
    end

    subgraph WK["第 3 章 Waker 双指针"]
        WV["RawWaker = data + vtable"]
    end

    subgraph CTX["第 4 章 thread_local CONTEXT"]
        CC["enter_runtime + EnterRuntimeGuard"]
    end

    subgraph QQ["第 5 章 任务队列拓扑"]
        QL["lifo_slot 256 run_queue"]
        QI["Inject 全局队列"]
    end

    subgraph WR["第 6 章 Worker 取任务"]
        WN["next_task 周期性 + steal 一半"]
        WI["Idle 协调器 num_searching"]
    end

    subgraph PK["第 7 章 Parker + Driver"]
        PS["四态机 EMPTY / PARKED_DRIVER / PARKED_CONDVAR / NOTIFIED"]
        PD["TryLock Driver 抢 mio epoll_wait"]
    end

    UM --> MX --> BL
    BL --> BP
    BL --> WV
    MX --> CC
    CC --> QQ
    QL --> WN
    QI --> WN
    WN --> PS
    PD --> WV
```

---

## 怎么读 —— 三条路径任选

```mermaid
flowchart LR
    START["你想干什么"]

    START --> P1["最短路径 1 小时"]
    START --> P2["完整路径 4-6 小时"]
    START --> P3["定向查询 按需"]
    START --> P4["实战调优 / 排查问题"]

    P1 --> P1_["README + 第 1 章 + 第 8 章 - 看清宏 + 跑一次完整流程 + 工程建议"]

    P2 --> P2_["顺序读 00 → 01 → 08 + 五个附录 - 完整理解 Tokio 的设计哲学"]

    P3 --> P3_["按 章节地图 跳到对应章 - 看每章末尾的 自检小问 反查理解"]

    P4 --> P4_["附录 E FAQ + 附录 D 调优 + 附录 C 关闭 - 不用读正文也能解决大部分问题"]
```

---

## 关键源码索引（速查）

| 关注点 | 文件 | 入口 |
|--------|------|------|
| 宏展开 | `tokio-macros/src/entry.rs` | `parse_knobs` |
| `Runtime::block_on` | `tokio/src/runtime/runtime.rs:494` | `block_on / block_on_inner` |
| `block_on` 真事件循环 | `tokio/src/runtime/park.rs:341` | `CachedParkThread::block_on` |
| 任务 Waker | `tokio/src/runtime/task/waker.rs:37` | `waker_ref / WAKER_VTABLE` |
| Worker run loop | `tokio/src/runtime/scheduler/multi_thread/worker.rs:655` | `Context::run` |
| 任务获取策略 | `tokio/src/runtime/scheduler/multi_thread/worker.rs:1160` | `Core::next_task` |
| Parker 四态机 | `tokio/src/runtime/scheduler/multi_thread/park.rs:125` | `Parker::park` |
| 阻塞区域 | `tokio/src/runtime/context/blocking.rs:103` | `BlockingRegionGuard::block_on` |
| 上下文 | `tokio/src/runtime/context.rs` | `CONTEXT / with_current` |

更完整的源码索引见 [附录 B](附录B-源码索引.md)。

如果你只想"快速能用"，跳过正文也行——直接看 **[附录 E FAQ](附录E-FAQ.md)** + **[附录 D 调优](附录D-实战调试与调优.md)**。

如果你的任务遇到 panic / cancel / 关不掉 等生命周期问题，看 **[附录 C](附录C-取消-Panic-Shutdown.md)**。

---

## 全书结构一图

```mermaid
flowchart TB
    subgraph THEORY["主线 8 章 - 从问题到设计"]
        T1["1 宏"]
        T2["2 block_on"]
        T3["3 Waker"]
        T4["4 CONTEXT"]
        T5["5 队列拓扑"]
        T6["6 取任务策略"]
        T7["7 park 与 driver"]
        T8["8 端到端 + 陷阱"]
        T1 --> T2 --> T3 --> T4 --> T5 --> T6 --> T7 --> T8
    end

    subgraph REF["参考 5 份附录 - 按需查阅"]
        A1["附录 A 术语"]
        A2["附录 B 源码索引"]
        A3["附录 C 取消/panic/shutdown"]
        A4["附录 D 调试/调优"]
        A5["附录 E FAQ"]
    end

    OUTLINE["00 讲解大纲 - 写作蓝图"]

    OUTLINE -.-> THEORY
    THEORY -.-> REF
```

---

> 准备好就翻开第 1 章——从一个看似无害的 attribute 开始。
