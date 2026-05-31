# 第 4 章 · `tokio::spawn` 怎么找到运行时

> **上一章我们卡在哪**：Waker 设计完了，`block_on` 可以驱动一个 future 了。但分享说 `block_on` 内还能 `tokio::spawn`——这个函数居然不带 self，它怎么定位 runtime？
> **这一章要解决的问题**：设计 `tokio::spawn(future)` 这个函数——它没有 `&self`、没有 `&Runtime`，可它能把任务投递到当前正在运行的 runtime。怎么做？

---

## 30 秒预览

这一章会说清三件事：

1. `tokio::spawn` 不带 self，靠 **thread_local 变量 `CONTEXT`** 找到当前 runtime——每个线程独立一份"身份证"（`CONTEXT.current`）。
2. `enter_runtime` 在 `block_on` 入口和每个 worker 入口都把"身份证"写进去，离开时 RAII（`EnterRuntimeGuard` + `SetCurrentGuard`）自动撤销。
3. spawn 路由分两层：先靠 `CONTEXT.current`（身份证）决定投到哪个 runtime；再靠 `CONTEXT.scheduler`（工牌）决定能否走本地快路径。

读完之后你会知道：thread_local 为什么比全局静态更适合、`HandleCell` 怎么用"RefCell + 深度计数"实现栈式覆盖、嵌套 runtime 为什么 `block_on` 禁止而 `Handle::enter()` 允许、`block_in_place` 为什么要让渡 core。

---

## 4.1 提出问题

`tokio::spawn` 的签名：

```rust
pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
```

注意里面**没有任何运行时引用**：

- 没有 `&self`
- 没有 `&Runtime`
- 没有 `&Handle`

可它必须能正确投递。否则你写 `tokio::spawn(child)` 之后 child 怎么跑得起来？

更让人困惑的是分享提到的两点行为：

> "如果你在 tokio runtime 之外去调这个 `tokio::spawn`，它实际上是会直接 panic 性退出的。"

> "tokio spawn 的调度实际上和 block_on 的调度是不太一样的。"

也就是说：

- **在 runtime 里调用 → 正常工作**
- **在 runtime 外调用 → panic**
- **在 worker 线程内调用 → 走"本地"路径**
- **在 main 线程的 `block_on` 内调用 → 走"远程"路径**

同一个函数，**四种行为**。怎么做到的？

### 一点小背景：thread_local 是什么

如果你没用过 `thread_local`，先一句话：

> **thread_local 变量是每个线程独立一份的变量**。线程 A 写入的值，线程 B 看不到。

```rust
thread_local! {
    static COUNTER: Cell<u32> = Cell::new(0);
}

// 线程 A 跑
COUNTER.with(|c| c.set(100));
// 线程 B 跑
COUNTER.with(|c| println!("{}", c.get()));   // 输出 0 而不是 100
```

它本质是 OS 提供的 TLS（Thread Local Storage）——每个线程在自己栈外有一片"私房"内存。读写没锁、不需要 atomic，速度跟普通变量一样。

这是 `tokio::spawn` 不带 self 的关键基础。

---

## 4.2 朴素思路

第一直觉：**用一个全局变量保存当前 runtime 引用**。

```rust
static CURRENT_RUNTIME: OnceCell<Arc<Runtime>> = OnceCell::new();

pub fn spawn<F>(future: F) -> JoinHandle<F::Output> {
    let rt = CURRENT_RUNTIME.get().expect("not in runtime");
    rt.handle().spawn_inner(future)
}
```

Runtime 初始化时把自己写进去，spawn 从里面读。简单粗暴。

---

## 4.3 朴素方案的具体问题

全局变量方案的五连击：

```mermaid
flowchart TD
    NA["朴素方案 - static OnceCell Runtime"]

    Q1["问题 1 同进程多 runtime - 测试隔离 业务多池"]
    Q2["问题 2 哪些线程算 在 runtime 里 - block_on 调用方 worker 普通线程"]
    Q3["问题 3 嵌套切换 runtime - A 内临时切换到 B"]
    Q4["问题 4 runtime 退出后 spawn 怎么办"]
    Q5["问题 5 跨 runtime 误投 - spawn 时拿到的不是自己的 runtime"]

    NA --> Q1 --> Q2 --> Q3 --> Q4 --> Q5
```

### 问题 1：同进程多 runtime

典型场景：

```rust
let rt_io = Builder::new_multi_thread().worker_threads(4).build()?;
let rt_compute = Builder::new_multi_thread().worker_threads(16).build()?;

// 想让 IO 任务在 rt_io 跑、计算任务在 rt_compute 跑
```

`OnceCell<Arc<Runtime>>` 全局只能存一份——第二个 runtime 进来就 panic。

测试也类似：每个 `#[tokio::test]` 都建一个 runtime 跑完销毁，全局变量自然不行。

### 问题 2：哪些线程算"在 runtime 里"

仔细想 spawn 的实际调用场景：

```mermaid
flowchart TD
    SP["谁会调 tokio::spawn"]

    SP --> S1["main 线程 - 在 block_on 内调用 future 中"]
    SP --> S2["worker 线程 - 跑某个任务时再 spawn 子任务"]
    SP --> S3["普通用户线程 - 没经过 block_on - 想给 runtime 投任务"]
    SP --> S4["spawn_blocking 的阻塞线程 - 内部 Handle::current 后 spawn"]

    S1 --> R1["应该成功 - 走 远程投递 进 inject 队列"]
    S2 --> R2["应该成功 - 走 本地快速通道 进 worker 自己的队列"]
    S3 --> R3["应该 panic - 因为它压根不属于任何 runtime"]
    S4 --> R4["应该成功 - blocking pool 是 runtime 的一部分"]
```

全局变量分不清这四种情况——它要么"始终能找到 runtime"（→ S3 不会 panic，违反约束），要么"始终找不到"（→ S1/S2/S4 全失败）。

### 问题 3：嵌套切换

经常需要的写法：

```rust
rt_a.block_on(async {
    // 在 rt_a 里跑
    let _g = rt_b.handle().enter();    // 临时切换 current 为 rt_b
    tokio::spawn(some_task);           // 期望投到 rt_b
    drop(_g);                           // 切回 rt_a
    tokio::spawn(another_task);        // 期望投到 rt_a
});
```

或者：

```rust
rt.block_on(async {
    // 试图嵌套 block_on
    rt.block_on(async { ... });        // 这应该 panic 还是允许？
});
```

全局变量只能记一个"当前 runtime"，无法区分"嵌套切换 ok"和"嵌套 block_on 不 ok"。

### 问题 4：runtime 退出后 spawn

```rust
let h = rt.handle().clone();
drop(rt);            // runtime 已经关闭
h.spawn(future);     // 投到一个已经死的 runtime
```

朴素方案没法判断 runtime 是否还在运行。要么默默成功（任务永远跑不了，泄漏内存），要么所有 spawn 都得 atomic check（性能损失）。

### 问题 5：跨 runtime 误投

worker 线程 W 属于 rt_a。它正在跑某个任务时，user code 拿到了 rt_b 的 Handle 并调 `rt_b_handle.spawn(...)`。

- 直觉：应该投到 rt_b
- 但 worker W 当下的"本地路径"会路由到 rt_a 的本地队列

需要 spawn 自己判断"我现在拿到的 runtime 是不是当前线程所属那个"。

---

## 4.4 逐步优化：Tokio 的实际方案

核心思想：**用 `thread_local` 取代全局变量**。每个线程独立维护自己的"当前所属 runtime"，全局变量的五个问题全部迎刃而解。

### 优化 1：用 thread_local 而非全局静态

先把两种方案的取舍摆在一起看。全局静态是"一个进程一份、所有线程共享、读写要 atomic/锁"；thread_local 是"一个线程一份、互不可见、读写无锁"。spawn 要回答的"我现在属于哪个 runtime"本质上是**线程级别的问题**——同一时刻，main 线程可能在 rt_a 的 block_on 里，而某个 worker 线程属于 rt_b。这天然就该存在线程上，而不是进程上。

```mermaid
flowchart TB
    subgraph G["方案 A：全局 static - 进程一份"]
        GA["所有线程共享同一格子"]
        GB["只能记一个 当前 runtime"]
        GC["多 runtime / 嵌套 / 测试隔离 全都塞不下"]
        GD["读写要 atomic 或锁 - 热路径有开销"]
        GA --> GB --> GC
        GA --> GD
    end

    subgraph L["方案 B：thread_local - 每线程一份"]
        LA["每个线程私有格子 - 互不可见"]
        LB["main 线程记 rt_a worker 线程记 rt_b - 各记各的"]
        LC["天然支持多 runtime / 测试隔离"]
        LD["读写无锁 - 跟普通变量一样快"]
        LA --> LB --> LC
        LA --> LD
    end
```

为什么"线程级别"恰好够用？因为 Tokio 的执行模型里，**一个线程在任一时刻只可能在驱动一个 runtime**：要么是 main 线程在某个 `block_on` 中，要么是某个 worker 线程在跑它所属 runtime 的任务。把"当前 runtime"挂在线程上，既精确又零成本——这正是 `tokio::spawn` 敢不带 `self` 的底气。

`runtime/context.rs:124`：

```rust
tokio_thread_local! {
    static CONTEXT: Context = const {
        Context {
            thread_id: Cell::new(None),
            current: current::HandleCell::new(),                 // 身份证：当前活跃 Handle
            scheduler: Scoped::new(),                            // 工牌：worker 内部 Context
            current_task_id: Cell::new(None),
            runtime: Cell::new(EnterRuntime::NotEntered),        // 是否在驱动 runtime
            rng: Cell::new(None),
            budget: Cell::new(coop::Budget::unconstrained()),
        }
    }
}
```

> 上面是简化展示。真实的 `Context`（`context.rs:66`）多数字段都带 `#[cfg(feature = "rt")]`，并在 taskdump 特性下额外有一个 `trace` 字段；这里只列与 spawn 定位相关的核心字段。

各字段各司其职（按 `struct Context` 真实字段名）：

```mermaid
flowchart TB
    subgraph CTX["thread_local CONTEXT - 每线程一份"]
        F1["thread_id Cell&lt;Option&lt;ThreadId&gt;&gt; - 懒分配线程 ID 首次读取才分配"]
        F2["current HandleCell - 身份证 当前 scheduler::Handle 支持嵌套栈"]
        F3["scheduler Scoped&lt;scheduler::Context&gt; - 工牌 worker 内部 Context Core + defer"]
        F4["current_task_id Cell&lt;Option&lt;Id&gt;&gt; - 当前正在 poll 的任务 ID 供 task::id()"]
        F5["runtime Cell&lt;EnterRuntime&gt; - NotEntered 或 Entered allow_block_in_place"]
        F6["rng Cell&lt;Option&lt;FastRand&gt;&gt; - select! 随机分支用的线程局部种子"]
        F7["budget Cell&lt;coop::Budget&gt; - coop 预算 TLS 初值 unconstrained 每次 poll 重置为 128"]
    end
```

注意 `budget` 这一行的细节：TLS 里的**初始值是 `unconstrained()`（无限制）**，只有真正进入一次任务 poll 时才会被 `coop::budget` 重置为 `Budget::initial()`（即 `128`，见 `task/coop/mod.rs:100`）。这就是为什么"运行时之外"的代码不会受 coop 预算约束。

#### 用"身份证 + 工牌"类比理解 current vs scheduler

这两个字段最容易混。换个类比：

| 字段 | 类比 | 含义 |
|------|------|------|
| `current` (HandleCell) | **身份证** | "我属于哪个 runtime" |
| `scheduler` (Scoped) | **工牌** | "我现在正在某 worker 工作中" |

- **身份证**：所有"在 runtime 里"的线程都有——main 线程在 block_on 期间也有
- **工牌**：只有 worker 线程在执行任务期间才有——main 线程从来不挂工牌

```mermaid
flowchart LR
    subgraph T1["worker 线程 W3 跑任务时"]
        T1A["身份证 current = rt_a"]
        T1B["工牌 scheduler = W3 上下文"]
    end

    subgraph T2["main 线程 block_on 中"]
        T2A["身份证 current = rt_a"]
        T2B["工牌 scheduler = 无"]
    end

    subgraph T3["普通用户线程"]
        T3A["身份证 current = 无"]
        T3B["工牌 scheduler = 无"]
    end

    OP1["spawn 时怎么决策"]
    OP1 --> R1["靠身份证决定 投到哪个 runtime"]
    OP1 --> R2["靠工牌决定 能不能走本地快路径"]
```

- 没身份证 → spawn panic
- 有身份证没工牌 → 走"远程路径"（inject 队列）
- 有身份证且工牌属于同 runtime → 走"本地路径"（lifo_slot / run_queue）

后面所有路由判断都建立在这两个字段上。

### 优化 2：`HandleCell` 用 `RefCell + 深度计数`实现栈式覆盖

`runtime/context/current.rs:52`，`HandleCell` 只有两个字段：

```rust
pub(super) struct HandleCell {
    handle: RefCell<Option<scheduler::Handle>>,   // 当前活跃 Handle
    depth: Cell<usize>,                            // 嵌套深度（只用于校验 drop 顺序）
}
```

这里有个容易误解的点：**`depth` 不是栈、也不保存任何 Handle**。真正的"栈元素"——上一层的 Handle——保存在每个 `SetCurrentGuard` 的 `prev` 字段里（在调用方的栈上）。`HandleCell` 只持有"最顶层那一个"Handle，`depth` 仅仅是个计数器，用来在 drop 时校验 guard 是否按 LIFO 顺序释放。换句话说，**嵌套栈是由"TLS 顶格 + 一串 guard 的 prev"共同构成的**，这是一种很轻量的链式覆盖。

`try_set_current` 返回 `Option`（TLS 已销毁时为 `None`），核心逻辑在 `Context::set_current`（`current.rs:93`）：

```rust
pub(super) fn set_current(&self, handle: &scheduler::Handle) -> SetCurrentGuard {
    // 替换顶格 Handle，把旧的存进 guard。clone 只克隆 Arc 引用句柄，不复制 runtime。
    let old_handle = self.current.handle.borrow_mut().replace(handle.clone());
    let depth = self.current.depth.get();

    assert!(depth != usize::MAX, "reached max `enter` depth");

    let depth = depth + 1;
    self.current.depth.set(depth);

    SetCurrentGuard { prev: old_handle, depth, _p: PhantomData }
}
```

`scheduler::Handle` 是个枚举（`CurrentThread(Arc<…>)` / `MultiThread(Arc<…>)`，见 `scheduler/mod.rs:62`），所以 `handle.clone()` 只是 `Arc` 引用计数 +1，开销极小——这让"压栈/弹栈"成本几乎可以忽略。

`Drop` 时按栈还原，并且**带一道 LIFO 顺序校验**（`current.rs:128`）：

```rust
impl Drop for SetCurrentGuard {
    fn drop(&mut self) {
        CONTEXT.with(|ctx| {
            let depth = ctx.current.depth.get();
            if depth != self.depth {
                if !std::thread::panicking() {
                    panic!("`EnterGuard` values dropped out of order. ...");
                } else {
                    // 已经在 panic 展开中：不再触发二次 panic（否则进程直接 abort）
                    return;
                }
            }
            *ctx.current.handle.borrow_mut() = self.prev.take();   // 弹回上一层
            ctx.current.depth.set(depth - 1);
        });
    }}
```

**关键**：guard 必须按 LIFO 顺序 drop，否则 `depth` 对不上就 panic。注意它还特意判断了 `std::thread::panicking()`——如果当前已经在 panic 展开过程中，就不再触发新 panic（避免 double-panic 直接 abort 进程），代价是此时 Handle 栈会留在不一致状态（但反正线程要挂了）。这道校验保证了正常路径上嵌套切换严格遵守栈语义。

下面的时序图展示嵌套 `Handle::enter()` 如何逐层弹回：

```mermaid
sequenceDiagram
    autonumber
    participant U as "用户代码"
    participant CTX as "thread_local CONTEXT"
    participant G1 as "guard_a depth=1"
    participant G2 as "guard_b depth=2"

    U->>CTX: rt_a.handle.enter
    CTX->>G1: 创建 prev=None depth=1
    Note over CTX: handle=handle_a depth=1

    U->>CTX: rt_b.handle.enter
    CTX->>G2: 创建 prev=handle_a depth=2
    Note over CTX: handle=handle_b depth=2

    U->>U: tokio::spawn 投到 rt_b

    U->>G2: drop guard_b 校验 depth==2
    G2->>CTX: 还原 handle=handle_a depth=1

    U->>U: tokio::spawn 投到 rt_a

    U->>G1: drop guard_a 校验 depth==1
    G1->>CTX: 还原 handle=None depth=0
```

**问题 1（多 runtime）+ 问题 3（嵌套切换）一起解决**。

### 优化 3：`enter_runtime` —— 一套机制覆盖两种角色

worker 线程和 block_on 调用方都要"写身份证"，但行为略有不同。Tokio 把它们统一到 `enter_runtime`（`runtime/context/runtime.rs:77`）：

```rust
pub(crate) fn enter_runtime<F, R>(
    handle: &scheduler::Handle,
    allow_block_in_place: bool,
    f: F,
) -> R
where F: FnOnce(&mut BlockingRegionGuard) -> R,
{
    let maybe_guard = CONTEXT.with(|c| {
        if c.runtime.get().is_entered() {
            None                                // 已经在 runtime 里 → 嵌套 block_on
        } else {
            // 先打上 entered 标志，f 执行期间所有 TLS 查询都能看到“正在驱动 runtime”
            c.runtime.set(EnterRuntime::Entered { allow_block_in_place });

            // 用 runtime 的种子派生新的 rng，保存旧种子（drop 时还原）
            let rng_seed = handle.seed_generator().next_seed();
            let mut rng = c.rng.get().unwrap_or_else(FastRand::new);
            let old_seed = rng.replace_seed(rng_seed);
            c.rng.set(Some(rng));

            Some(EnterRuntimeGuard {
                blocking: BlockingRegionGuard::new(),
                handle: c.set_current(handle),  // 压栈 current（复用优化 2 的机制）
                old_seed,
            })
        }
    });

    if let Some(mut guard) = maybe_guard {
        return f(&mut guard.blocking);
    }
    panic!("Cannot start a runtime from within a runtime. ...");
}
```

四个动作合并在一起：

```mermaid
flowchart TD
    E0["enter_runtime(handle, allow_block_in_place, f)"]
    E1{"CONTEXT.runtime 已经 Entered"}
    E2["panic - 嵌套 block_on 禁止"]
    E3["runtime = Entered allow_block_in_place"]
    E4["replace_seed 替换 rng 种子 保留旧种子"]
    E5["set_current(handle) - 压栈 current"]
    E6["生成 EnterRuntimeGuard - blocking handle old_seed"]
    E7["调 f(guard.blocking)"]
    E8["guard drop - 见下方还原图"]

    E0 --> E1
    E1 -->|"是"| E2
    E1 -->|"否"| E3 --> E4 --> E5 --> E6 --> E7 --> E8
```

注意 `EnterRuntimeGuard`（`runtime.rs:51`）这个结构本身就把三样东西打包成 RAII：`blocking`（阻塞驱动器守卫）、`handle`（一个 `SetCurrentGuard`，即优化 2 的 current 栈守卫）、`old_seed`（旧 rng 种子）。它的 `drop` 顺序很讲究——**`EnterRuntimeGuard::drop` 先跑，把 `runtime` 标志和 rng 种子还原；之后才轮到 `handle` 字段（`SetCurrentGuard`）析构，把 current 弹栈**：

```mermaid
flowchart TD
    D0["EnterRuntimeGuard 离开作用域"]
    D1["EnterRuntimeGuard::drop 先执行"]
    D2["assert runtime 仍是 Entered"]
    D3["runtime = NotEntered 退出驱动模式"]
    D4["replace_seed old_seed 还原 rng 不污染外层 select! 序列"]
    D5["字段按声明逆序析构 → handle: SetCurrentGuard::drop"]
    D6["校验 depth 匹配 → current 弹回上一层 Handle"]
    D7["blocking: BlockingRegionGuard 析构"]

    D0 --> D1 --> D2 --> D3 --> D4 --> D5 --> D6 --> D7
```

为什么要分两步还原？因为 `runtime` 标志和 `current` 栈是**两件分离的事**（下一段详述）：`EnterRuntimeGuard` 只负责前者（标志 + 种子），后者完全交给 `SetCurrentGuard` 这套独立的栈机制。两者解耦，才能让"嵌套 `Handle::enter()` 改 current 但不改 runtime 标志"成为可能。

**注意 `runtime` 标志 vs `current` 栈是分离的两件事**：

- `runtime` 标志：是否处于"驱动 runtime 模式"——嵌套 `block_on` 触发 panic 就靠它
- `current` 栈：当前任务投到哪个 runtime——可以嵌套切换

这是分享提到的"嵌套 `block_on` panic 但 `Handle::enter()` 允许"的实现根因。一句话区分：**`block_on` 是"重入驱动"（一个线程不能同时驱动两个 runtime），`Handle::enter()` 是"切换语境"（只改 spawn 投向哪里，不重入驱动）**。前者动 `runtime` 标志，后者不动：

```mermaid
flowchart LR
    BO["Runtime::block_on(future)"]
    BO -->|"调 enter_runtime"| BOX["写 runtime=Entered 同时压栈 current"]

    HE["Handle::enter()"]
    HE -->|"只调 try_set_current"| HEX["仅压栈 current 不碰 runtime 标志"]

    note["嵌套 block_on 看到 runtime 已 Entered → panic 重入驱动 嵌套 Handle::enter 不动 runtime 标志 → 允许 切换语境"]
    BOX -.-> note
    HEX -.-> note
```

### 优化 4：worker 线程同样调 `enter_runtime`

worker 线程入口在 `scheduler/multi_thread/worker.rs:616` 的 `run(worker)`（简化）：

```rust
fn run(worker: Arc<Worker>) {
    // ...拿到 core、记录 thread_id...
    let handle = scheduler::Handle::MultiThread(worker.handle.clone());

    // 第一步：把当前线程接入运行时上下文（写 runtime 标志 + 压栈 current）
    crate::runtime::context::enter_runtime(&handle, true, |_| {
        let cx = scheduler::Context::MultiThread(Context {
            worker,
            core: RefCell::new(None),
            defer: Defer::new(),
        });
        // 第二步：再把 worker 的 Context 挂进 CONTEXT.scheduler（戴上工牌）
        context::set_scheduler(&cx, || {
            let cx = cx.expect_multi_thread();
            assert!(cx.run(core).is_err());   // 跑 worker 主循环
        });
    });
    // 离开闭包：guard drop，清掉 runtime 标志 + 弹栈 current
}
```

注意这里是**两层写入**：`enter_runtime` 写身份证（`current` + `runtime` 标志），`set_scheduler` 戴工牌（`scheduler`）。main 线程的 `block_on` 只做第一层、不做第二层——这正是后面"有身份证没工牌"的来源。

**同一套机制覆盖两种角色**——worker 启动时和 main 线程 `block_on` 进入时都用 `enter_runtime` 写入 `CONTEXT`，离开时 RAII 还原。多线程 runtime 因此会调用 `enter_runtime` 很多次：1 次在 block_on 入口（main 线程），外加每个 worker 线程各 1 次。

```mermaid
flowchart TD
    subgraph PATH_A["路径 A main 线程 block_on"]
        A1["main 调 rt.block_on(future)"]
        A2["Runtime::block_on_inner"]
        A3["self.enter 仅压栈 current 用于 spawn 路由"]
        A4["MultiThread::block_on(handle, future)"]
        A5["enter_runtime(handle, true, ...) - 写 runtime 标志 + 再次压栈 current"]
        A6["blocking.block_on(future) 当前线程只等结果 不戴工牌"]
        A1 --> A2 --> A3 --> A4 --> A5 --> A6
    end

    subgraph PATH_B["路径 B worker 线程"]
        B1["Builder build 时 Launch::launch"]
        B2["spawn_blocking 每个 worker 一个线程 跑 run(worker)"]
        B3["enter_runtime(handle, true, |_| ...) 写身份证"]
        B4["set_scheduler(cx, ...) 戴工牌 再 cx.run(core)"]
        B1 --> B2 --> B3 --> B4
    end

    A6 -.->|"future 内调 tokio::spawn 能找到 current 走远程"| OK1["spawn 成功"]
    B4 -.->|"worker 跑任务时 任务内调 spawn 能找到 current + 工牌 走本地"| OK1
```

### 优化 5：spawn 入口的查表逻辑

很多人以为 `tokio::spawn` 会先 `Handle::current()` 再 `.spawn()`，其实**它直接调 `context::with_current` 拿当前 Handle**（`task/spawn.rs:89`）：

```rust
pub(super) fn spawn_inner<T>(future: T, meta: SpawnMeta<'_>) -> JoinHandle<T::Output> {
    let id = task::Id::next();
    let task = crate::util::trace::task(future, "task", meta, id.as_u64());

    // 直接查 thread_local 的 current Handle；查不到就 panic（fail-fast）
    match context::with_current(|handle| handle.spawn(task, id, meta.spawned_at)) {
        Ok(join_handle) => join_handle,
        Err(e) => panic!("{}", e),
    }
}
```

而 `with_current`（`runtime/context/current.rs:78`）是整个定位机制的"查表函数"，它有**三种返回**：

```rust
pub(crate) fn with_current<F, R>(f: F) -> Result<R, TryCurrentError>
where F: FnOnce(&scheduler::Handle) -> R,
{
    match CONTEXT.try_with(|ctx| ctx.current.handle.borrow().as_ref().map(f)) {
        Ok(Some(ret)) => Ok(ret),                                    // 有身份证
        Ok(None)      => Err(TryCurrentError::new_no_context()),     // 在线程上但没身份证
        Err(_)        => Err(TryCurrentError::new_thread_local_destroyed()), // TLS 已销毁
    }
}
```

| 返回 | 何时 | 含义 |
|------|------|------|
| `Ok(R)` | TLS 存在且 `current = Some` | 正常 spawn |
| `Err(NoContext)` | TLS 存在但 `current = None` | 不在任何 runtime 中 |
| `Err(ThreadLocalDestroyed)` | 线程正在退出，CONTEXT 已析构 | 析构顺序错乱（罕见） |

`NoContext` 的错误文案就是大家熟悉的那句（`util/error.rs:6`）：

> `there is no reactor running, must be called from the context of a Tokio 1.x runtime`

#### fail-fast vs 宽容：`spawn` 的 panic 与 `try_current` 的 Result

同一个 `with_current`，被两类调用方用出了两种态度：

- **`tokio::spawn` / `Handle::current()`：fail-fast**。`spawn_inner` 把 `Err` 直接 `panic!`；`scheduler::Handle::current()`（`scheduler/mod.rs:134`）也是 `match … Err(e) => panic!("{}", e)`。理由：spawn 不到 runtime 是个**编程错误**，越早炸越好，免得任务静默丢失。
- **`Handle::try_current()`：宽容**。它把 `with_current` 的 `Result` 原样返回（`runtime/handle.rs:175`），让调用方自己决定"没 runtime 时怎么办"。库代码想"有 runtime 就用、没有就降级"时用它。

```rust
// fail-fast：runtime 外调用直接 panic
pub fn current() -> Self {
    Handle { inner: scheduler::Handle::current() }   // 内部 Err => panic
}
// 宽容：把三态 Result 交还调用方
pub fn try_current() -> Result<Self, TryCurrentError> {
    context::with_current(|inner| Handle { inner: inner.clone() })
}
```

**问题 4（runtime 退出后 spawn）解决**——身份证（`current`）随 `EnterRuntimeGuard` 一起被弹掉，runtime 一退出，当前线程的 `current` 就回到 `None`，再 spawn 立刻 panic 而不是静默泄漏。

```mermaid
sequenceDiagram
    autonumber
    actor U as "用户代码"
    participant SP as "spawn_inner"
    participant WC as "context::with_current"
    participant CTX as "CONTEXT thread_local"
    participant SH as "scheduler::Handle"

    U->>SP: tokio::spawn(future) 任意线程
    SP->>WC: with_current(|h| h.spawn(...))
    WC->>CTX: try_with 读 current.handle

    alt 普通用户线程 current=None
        CTX-->>WC: Ok(None)
        WC-->>SP: Err(NoContext)
        SP-->>U: panic - there is no reactor running
    else worker 或 block_on 线程 current=Some
        CTX-->>WC: Ok(Some(&amp;handle))
        WC->>SH: handle.spawn(task, id, ...)
        SH-->>WC: JoinHandle
        WC-->>SP: Ok(JoinHandle)
        Note over SH: 绑定任务后调 schedule_task 进入第 5 章
    end
```

### 优化 6：schedule_task 的三层判断 —— 处理跨 runtime 误投

任务绑定后，调度入口在 `scheduler/multi_thread/worker.rs:1417`：

```rust
pub(super) fn schedule_task(&self, task: Notified, is_yield: bool) {
    with_current(|maybe_cx| {              // 这里的 with_current 是本文件的局部函数
        if let Some(cx) = maybe_cx {
            // 第二层：当前 worker 的 handle 是否就是我这个 runtime
            if self.ptr_eq(&cx.worker.handle) {
                // 第三层：worker 此刻是否真的持有 core（没让渡给 block_in_place）
                if let Some(core) = cx.core.borrow_mut().as_mut() {
                    self.schedule_local(core, task, is_yield);   // 本地快路径
                    return;
                }
            }
        }
        // 否则一律远程
        self.push_remote_task(task);
        self.notify_parked_remote();
    });
}
```

这里有个容易混的点：`schedule_task` 里调的 `with_current` **不是** `context::with_current`（那个查身份证、返回 `Handle`），而是 `worker.rs:1710` 的一个**同名局部函数**——它本质是 `context::with_scheduler` 的薄封装，专门查"工牌"（`scheduler::Context`），并且只在多线程 flavor 上返回 `Some`：

```rust
fn with_current<R>(f: impl FnOnce(Option<&Context>) -> R) -> R {
    use scheduler::Context::MultiThread;
    context::with_scheduler(|ctx| match ctx {
        Some(MultiThread(ctx)) => f(Some(ctx)),
        _ => f(None),
    })
}
```

而 `context::with_scheduler`（`context.rs:249`）内部还有一道前置闸门：只有当 `CONTEXT.runtime` 处于 `Entered` 时才会去取 `scheduler` 指针，否则直接给 `None`。所以"查工牌"实际上层层设防。三个递进判断连起来：

```mermaid
flowchart TD
    S0["schedule_task(task is_yield)"]
    S1{"工牌存在 - with_scheduler 给出 Some(MultiThread cx) 即 runtime Entered 且挂了 scheduler"}
    S2{"self.ptr_eq(cx.worker.handle) - 当前 worker 属于我这个 runtime"}
    S3{"cx.core.borrow_mut().as_mut() = Some - worker 当前持有 core"}
    SL["schedule_local - 本地快路径 LIFO 或 run_queue"]
    PR["push_remote_task + notify_parked_remote - 远程路径 inject 队列"]

    S0 --> S1
    S1 -->|"否 例如 main 线程 block_on 没戴工牌"| PR
    S1 -->|"是"| S2
    S2 -->|"否 跨 runtime"| PR
    S2 -->|"是"| S3
    S3 -->|"否 core 已让渡 block_in_place"| PR
    S3 -->|"是"| SL
```

注意第二层 `self.ptr_eq(&cx.worker.handle)` —— **如果当前线程是 rt_a 的 worker，但 user code 拿到 rt_b 的 Handle 调 `rt_b_handle.spawn(...)`，这里 `self`（rt_b 的 handle）和 `cx.worker.handle`（rt_a 的 handle）指针不等，判断失败，自动退回远程路径投到 rt_b**。**问题 5（跨 runtime 误投）解决**。

第三层 `cx.core.borrow_mut().as_mut()` 处理 `block_in_place` 场景——这是个独立的话题，下面单独讲。

### 优化 7：`block_in_place` —— worker 让渡 core 的特殊路径

`block_in_place` 是一个让人迷惑的 API：

```rust
tokio::task::block_in_place(|| {
    // 同步阻塞调用，比如 std::fs::read
    let data = std::fs::read("/big/file")?;
});
```

它的作用：**在 worker 线程上执行同步阻塞代码，但不让其他任务饿死**。

#### 为什么需要这个 API

正常的 worker run loop 是"取任务 → poll → 取下一个 → poll"。如果某个任务里调了 `std::fs::read` 这种同步阻塞调用，**worker 线程会被卡住几十毫秒**，这段时间它的本地队列 + lifo_slot 里的所有任务都跑不了。

```mermaid
flowchart LR
    subgraph BAD["不用 block_in_place"]
        B1["Worker 跑任务 X"]
        B2["X 调 std::fs::read 同步阻塞"]
        B3["Worker 被卡"]
        B4["Worker 的本地队列里其他任务 全部等待"]
        B1 --> B2 --> B3 --> B4
    end

    subgraph GOOD["用 block_in_place"]
        G1["Worker 跑任务 X"]
        G2["X 调 block_in_place(...)"]
        G3["让渡 core 给新线程 - 由新线程接管 worker 角色"]
        G4["原线程在同步阻塞 但已不再是 worker"]
        G5["新线程继续跑其他任务"]
        G1 --> G2 --> G3 --> G4
        G3 --> G5
    end
```

具体怎么"让渡"？看 `block_in_place`（`worker.rs:408`）的实现：

1. 当前 worker 通过 `cx.core.borrow_mut().take()` 把自己的 `core` 取出
2. 先把 `lifo_slot` 里的任务挪回 `run_queue`（lifo_slot 不可被窃取，留着会卡住），再 `cx.worker.core.set(core)` 把 core 放回共享槽
3. `spawn_blocking(move || run(worker))` 拉起一个替身线程接管 worker 主循环
4. 当前线程 `exit_runtime(f)` 临时退出 runtime 上下文、跑用户的同步闭包
5. 闭包结束后 `Reset` guard 尝试 `cx.worker.core.take()` 把 core 偷回；若替身已接管就拿不回，当前线程放弃 worker 身份退出

#### 跟 schedule_task 判断的关系

回到 schedule_task 第三层判断：

```rust
if let Some(core) = cx.core.borrow_mut().as_mut() {
    self.schedule_local(core, task, is_yield);   // 走本地
    return;
}
// 否则走远程
```

`cx.core.borrow_mut()` 在 `block_in_place` 期间是 **None**——因为 core 已被 `take()` 走交给替身线程。这时即使当前线程仍在 worker 上下文里（`cx` 存在、`ptr_eq` 也成立），也必须**走远程路径**，否则会把任务放进一个"没有 core 撑着"的本地队列，永远不会被执行。第三层判断就是为这个边界兜底。

#### current_thread flavor 为什么不允许 block_in_place

`enter_runtime` 调用时带 `allow_block_in_place` 参数，这个 bool 被存进 `EnterRuntime::Entered { allow_block_in_place }`：

- multi_thread → `true`（`scheduler/multi_thread/mod.rs:163`、`worker.rs:616` 都传 `true`）
- current_thread → `false`（`scheduler/current_thread/mod.rs:244` 传 `false`）

如果 current_thread 允许 block_in_place，整个 runtime 只有一个驱动线程，让渡 core 之后 runtime 就**没人继续跑任务了**。所以直接禁止：`block_in_place` 在 `worker.rs:485` 检测到 `allow_block_in_place == false` 时返回错误串，最终在 `worker.rs:549` 变成 panic，文案是：

> `can call blocking only when running on the multi-threaded runtime`

```mermaid
flowchart TD
    USR["用户调 block_in_place"]
    Q1{"current_enter_context 的 EnterRuntime"}
    Q2{"allow_block_in_place"}
    A1["走让渡 core 流程 had_entered=true exit_runtime 跑闭包"]
    A2["panic - can call blocking only when running on the multi-threaded runtime"]
    A3["不在 runtime 内 - 直接跑闭包 无需让渡"]

    USR --> Q1
    Q1 -->|"Entered"| Q2
    Q1 -->|"NotEntered"| A3
    Q2 -->|"true multi_thread"| A1
    Q2 -->|"false current_thread / LocalSet"| A2
```

这是 Tokio 通过 `EnterRuntime::Entered { allow_block_in_place: bool }` 这个 enum 变体精确控制的——也是 `enter_runtime` 第二个参数存在的原因。顺带一提，`LocalSet` 这类"任务不可迁移"的上下文也会临时把它压成 `false`（见 `runtime.rs:40` 的注释）。

---

## 4.5 完整全景

把三种线程 + spawn 路径串起来：

```mermaid
flowchart TB
    subgraph T1["线程 T1 - rt_a 的 worker 跑任务时"]
        T1A["current.handle = Arc rt_a 身份证"]
        T1B["scheduler = Some rt_a Worker3 工牌"]
        T1C["runtime = Entered"]
    end

    subgraph T2["线程 T2 - main 线程 block_on rt_a 内"]
        T2A["current.handle = Arc rt_a 身份证"]
        T2B["scheduler = None 无工牌"]
        T2C["runtime = Entered"]
    end

    subgraph T3["线程 T3 - 普通用户线程"]
        T3A["current.handle = None 没身份证"]
        T3B["scheduler = None"]
        T3C["runtime = NotEntered"]
    end

    OP1["在 T1 调 tokio::spawn"]
    OP2["在 T2 调 tokio::spawn"]
    OP3["在 T3 调 tokio::spawn"]

    OP1 -.->|"3 条件都满足"| R1["schedule_local 走 LIFO 或 run_queue 同 worker"]
    OP2 -.->|"scheduler=None 不满足"| R2["push_remote_task 走 rt_a 的 inject 队列"]
    OP3 -.->|"current=None"| R3["panic"]

    T1 --> OP1
    T2 --> OP2
    T3 --> OP3
```

---

## 4.6 一个常见的误解：嵌套 runtime 行不行

```rust
// 这样行吗？
rt1.block_on(async {
    rt2.block_on(async { ... });    // 嵌套 block_on
});
```

不行——`enter_runtime` 进门第一件事就是查 `runtime` 标志：

```rust
if c.runtime.get().is_entered() {
    None     // 返回 None → 函数尾部 panic
}
```

`is_entered()` 即 `matches!(self, EnterRuntime::Entered { .. })`。一旦命中，闭包返回 `None`，函数走到尾部那句 `panic!("Cannot start a runtime from within a runtime. ...")`。

但**`Handle::enter()` 是允许嵌套的**——它只调 `try_set_current` 压栈 `current`，根本不碰 `runtime` 标志：

```rust
// 这样可以
rt1.block_on(async {
    let _g = rt2.handle().enter();    // 只切换 current 不再次 block
    tokio::spawn(async { ... });       // 投到 rt2
});
```

两者用同样的 `set_current` 写 current，区别在**前者还会调 `runtime.set(Entered)` 标记"我在驱动 runtime"，后者不会**。

```mermaid
flowchart LR
    BO["Runtime::block_on"]
    HE["Handle::enter"]

    BO --> BOX1["调 enter_runtime"]
    BOX1 --> BOX2["写 runtime = Entered"]
    BOX1 --> BOX3["压栈 current"]

    HE --> HEX1["调 try_set_current"]
    HEX1 --> HEX2["仅压栈 current"]

    NOTE1["嵌套 block_on 看到 runtime 已 Entered panic"]
    NOTE2["嵌套 Handle::enter 不动 runtime 标志 允许"]

    BOX2 -.-> NOTE1
    HEX2 -.-> NOTE2
```

---

## 4.7 五个问题对应的七个机制

```mermaid
flowchart TD
    Q1["问题 1 同进程多 runtime"]
    Q2["问题 2 哪些线程算 在 runtime 里"]
    Q3["问题 3 嵌套切换"]
    Q4["问题 4 runtime 退出后 spawn"]
    Q5["问题 5 跨 runtime 误投"]

    M1["机制 1 thread_local 代替全局静态"]
    M2["机制 2 HandleCell 嵌套栈 + RAII guard"]
    M3["机制 3 enter_runtime 一套机制覆盖 worker 与 block_on"]
    M4["机制 4 with_current 返回 NoContext panic"]
    M5["机制 5 schedule_task 三层判断"]
    M6["机制 6 身份证 + 工牌 双字段路由"]
    M7["机制 7 block_in_place 让渡 core 第三层判断兜底"]

    Q1 --> M1
    Q3 --> M2
    Q2 --> M3
    Q2 --> M6
    Q4 --> M4
    Q5 --> M5
    Q5 --> M7
```

---

## 4.8 章末

我们解决了第四章的总问题：

> **`tokio::spawn` 不带 self，是因为运行时身份存在 `thread_local CONTEXT.current` 里——每个线程独立一份"身份证"。这个字段由 `enter_runtime` 在 `block_on` 入口和每个 worker 入口写入；离开运行时调用 panic 是设计选择。`current` 字段是栈结构（嵌套 `Handle::enter()` 可以切换），与 `runtime` 标志（决定是否允许嵌套 `block_on`）分离。**

> **schedule 时还有第二个 thread_local —— `CONTEXT.scheduler`（"工牌"），它决定能否走"本地快路径"：在 worker 上 + 同 runtime + 持有 core，三条都满足才能 LIFO/run_queue；否则一律走远程 inject 队列。`block_in_place` 是让渡 core 的特殊路径，第三层判断就是为它兜底。**

但 spawn 把任务投递到了"某个队列"——分享强调有"lifo_slot""run_queue""inject""窃取"四套机制。**任务从 spawn 走到 worker 跑掉这一路上要经过哪些队列？为什么要有这么多种队列？**

下一章就来设计 Tokio 的任务队列拓扑。

---

## 自检小问

1. 为什么 `tokio::spawn` 用 `thread_local` 而不用全局 `static` 变量？前者解决了哪些后者解决不了的问题？
2. `current`（身份证）和 `scheduler`（工牌）是 `CONTEXT` 里两个不同字段——它们分别决定 spawn 路由的哪一步？
3. `Runtime::block_on` 内能嵌套调 `Handle::enter()`，但不能嵌套调 `block_on`——这两个 API 在 thread_local 上的写入有什么本质区别？
4. `block_in_place` 在 multi_thread flavor 上工作，在 current_thread flavor 上 panic——根因是什么？
5. 普通用户线程调 `tokio::spawn` panic，但 `tokio::spawn_blocking` 创建的阻塞线程内调 `tokio::spawn` 却能工作——为什么？（提示：blocking 线程也会被 `enter_runtime` 写入 CONTEXT）
