# 第 4 章 · `tokio::spawn` 怎么找到运行时

> **上一章我们卡在哪**：Waker 设计完了，`block_on` 可以驱动一个 future 了。但分享说 `block_on` 内还能 `tokio::spawn`——这个函数居然不带 self，它怎么定位 runtime？
> **这一章要解决的问题**：设计 `tokio::spawn(future)` 这个函数——它没有 `&self`、没有 `&Runtime`，可它能把任务投递到当前正在运行的 runtime。怎么做？

---

## 30 秒预览

这一章会说清三件事：

1. `tokio::spawn` 不带 self，靠 **thread_local 变量 `CONTEXT`** 找到当前 runtime——每个线程独立一份"身份证"。
2. `enter_runtime` 在 `block_on` 入口和每个 worker 入口都把"身份证"写进去，离开时 RAII 自动撤销。
3. spawn 路由分两层：先靠 `CONTEXT.current` 决定投到哪个 runtime；再靠 `CONTEXT.scheduler` 决定能否走本地快路径。

读完之后你会知道：thread_local 是什么、为什么用它而不是全局变量、嵌套 runtime 怎么工作、`block_in_place` 为什么要让出 core。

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

`runtime/context.rs:115`：

```rust
tokio_thread_local! {
    static CONTEXT: Context = const {
        Context {
            thread_id: Cell::new(None),
            current: HandleCell::new(),                          // 当前活跃 Handle
            scheduler: Scoped::new(),                            // worker 内部 Context
            current_task_id: Cell::new(None),
            runtime: Cell::new(EnterRuntime::NotEntered),        // 进入状态
            rng: Cell::new(None),
            budget: Cell::new(coop::Budget::unconstrained()),
        }
    }
}
```

七个字段各司其职：

```mermaid
flowchart TB
    subgraph CTX["thread_local CONTEXT - 每线程一份"]
        F1["thread_id - 懒分配线程 ID"]
        F2["current HandleCell - 当前 scheduler Handle 支持嵌套栈"]
        F3["scheduler Scoped - worker 内部 Context Core + Defer"]
        F4["current_task_id - 当前正在 poll 的任务 ID"]
        F5["runtime EnterRuntime - NotEntered 或 Entered allow_block_in_place"]
        F6["rng - 随机数种子"]
        F7["budget - coop 预算 默认 128"]
    end
```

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

### 优化 2：`HandleCell` 支持嵌套栈

`runtime/context/current.rs`：

```rust
pub(super) struct HandleCell {
    handle: RefCell<Option<scheduler::Handle>>,
    depth: Cell<usize>,             // 嵌套深度
}

pub(crate) fn try_set_current(handle: &scheduler::Handle) -> Option<SetCurrentGuard> {
    CONTEXT.try_with(|ctx| ctx.set_current(handle)).ok()
}

impl Context {
    pub(super) fn set_current(&self, handle: &scheduler::Handle) -> SetCurrentGuard {
        let old_handle = self.current.handle.borrow_mut().replace(handle.clone());
        let depth = self.current.depth.get();
        self.current.depth.set(depth + 1);
        SetCurrentGuard {
            prev: old_handle,
            depth: depth + 1,
            _p: PhantomData,
        }
    }
}
```

每次 `set_current` 把旧 handle 保存到 guard，depth +1。`Drop` 时还原：

```rust
impl Drop for SetCurrentGuard {
    fn drop(&mut self) {
        CONTEXT.with(|ctx| {
            let depth = ctx.current.depth.get();
            if depth != self.depth {
                panic!("EnterGuard values dropped out of order ...");
            }
            *ctx.current.handle.borrow_mut() = self.prev.take();
            ctx.current.depth.set(depth - 1);
        });
    }
}
```

**关键**：guard 必须按 LIFO 顺序 drop，否则 panic——这保证了嵌套切换的栈语义。

```mermaid
sequenceDiagram
    autonumber
    participant U as "用户代码"
    participant CTX as "thread_local CONTEXT"
    participant G1 as "guard_a depth=1"
    participant G2 as "guard_b depth=2"

    U->>CTX: rt_a.handle.enter
    CTX->>G1: 创建 prev=None depth=1
    Note over CTX: current=handle_a depth=1

    U->>CTX: rt_b.handle.enter
    CTX->>G2: 创建 prev=handle_a depth=2
    Note over CTX: current=handle_b depth=2

    U->>U: tokio::spawn → 投到 rt_b

    U->>G2: drop guard_b
    G2->>CTX: 还原 current=handle_a depth=1

    U->>U: tokio::spawn → 投到 rt_a

    U->>G1: drop guard_a
    G1->>CTX: 还原 current=None depth=0
```

**问题 1（多 runtime）+ 问题 3（嵌套切换）一起解决**。

### 优化 3：`enter_runtime` —— 一套机制覆盖两种角色

worker 线程和 block_on 调用方都要"写身份证"，但行为略有不同。Tokio 把它们统一到 `enter_runtime`（`runtime/context/runtime.rs:72`）：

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
            c.runtime.set(EnterRuntime::Entered { allow_block_in_place });
            // 替换 rng 种子，保存旧种子
            let rng_seed = handle.seed_generator().next_seed();
            let mut rng = c.rng.get().unwrap_or_else(FastRand::new);
            let old_seed = rng.replace_seed(rng_seed);
            c.rng.set(Some(rng));

            Some(EnterRuntimeGuard {
                blocking: BlockingRegionGuard::new(),
                handle: c.set_current(handle),  // 写 current
                old_seed,
            })
        }
    });

    if let Some(mut guard) = maybe_guard {
        return f(&mut guard.blocking);
    }
    panic!("Cannot start a runtime from within a runtime ...");
}
```

四个动作合并在一起：

```mermaid
flowchart TD
    E0["enter_runtime(handle, allow_block_in_place, f)"]
    E1{"CONTEXT.runtime 已经 Entered"}
    E2["panic - 嵌套 block_on 禁止"]
    E3["runtime = Entered allow_block_in_place"]
    E4["替换 rng 种子 保留旧种子"]
    E5["set_current(handle) - 压栈 current"]
    E6["生成 EnterRuntimeGuard - blocking handle old_seed"]
    E7["调 f(guard.blocking)"]
    E8["guard drop - runtime 还 NotEntered current 弹栈 rng 还原"]

    E0 --> E1
    E1 -->|"是"| E2
    E1 -->|"否"| E3 --> E4 --> E5 --> E6 --> E7 --> E8
```

**注意 `runtime` 标志 vs `current` 栈是分离的两件事**：

- `runtime` 标志：是否处于"驱动 runtime 模式"——嵌套 `block_on` 触发 panic 就靠它
- `current` 栈：当前任务投到哪个 runtime——可以嵌套切换

这是分享提到的"嵌套 `block_on` panic 但 `Handle::enter()` 允许"的实现根因：

```mermaid
flowchart LR
    BO["Runtime::block_on(future)"]
    BO -->|"调 enter_runtime"| BOX["写 runtime=Entered 加 current"]

    HE["Handle::enter()"]
    HE -->|"只调 try_set_current"| HEX["仅写 current 不改 runtime 标志"]

    note["嵌套 block_on 看到 runtime 已 Entered panic 嵌套 Handle::enter 不动 runtime 标志 允许"]
    BOX -.-> note
    HEX -.-> note
```

### 优化 4：worker 线程同样调 `enter_runtime`

worker 线程入口（简化）：

```rust
fn worker_thread_main(handle: Arc<scheduler::Handle>, worker: Arc<Worker>) {
    enter_runtime(&handle, true, |_blocking_guard| {
        // worker run loop
        run_worker(worker);
    });
    // guard drop → 清 thread_local
}
```

**同一套机制覆盖两种角色**——worker 启动时和 main 线程 `block_on` 进入时都写入 `CONTEXT`，离开时 RAII 还原。

```mermaid
flowchart TD
    subgraph PATH_A["路径 A main 线程"]
        A1["main 调 rt.block_on(future)"]
        A2["Runtime::block_on_inner"]
        A3["self.enter 仅压栈 current 用于 spawn 路由"]
        A4["scheduler.block_on(handle, future)"]
        A5["enter_runtime(handle, true, ...) - 写 runtime + 再次压栈 current"]
        A1 --> A2 --> A3 --> A4 --> A5
    end

    subgraph PATH_B["路径 B worker 线程"]
        B1["Builder build 时 launch.launch"]
        B2["blocking_spawner spawn 每个 worker 一个线程"]
        B3["worker thread fn run"]
        B4["enter_runtime(handle, true, |_| run_worker(...))"]
        B1 --> B2 --> B3 --> B4
    end

    A5 -.->|"f 内调 tokio::spawn 能找到 current"| OK1["spawn 成功"]
    B4 -.->|"worker 跑任务时 任务内调 spawn 能找到 current"| OK1
```

### 优化 5：spawn 入口的查表逻辑

`tokio::spawn` 实际经过 `Handle::current()` 拿到 handle：

```rust
pub fn spawn<F>(future: F) -> JoinHandle<F::Output> { ... }
// 内部最终：
// → Handle::current().spawn(future)
// → context::with_current(|h| Handle{inner: h.clone()})
```

`runtime/context/current.rs:72`：

```rust
pub(crate) fn with_current<F, R>(f: F) -> Result<R, TryCurrentError>
where F: FnOnce(&scheduler::Handle) -> R,
{
    match CONTEXT.try_with(|ctx| ctx.current.handle.borrow().as_ref().map(f)) {
        Ok(Some(ret)) => Ok(ret),
        Ok(None)      => Err(TryCurrentError::new_no_context()),
        Err(_)        => Err(TryCurrentError::new_thread_local_destroyed()),
    }
}
```

三种返回：

| 返回 | 何时 | 调用方反应 |
|------|------|-----------|
| `Ok(R)` | thread_local 存在且 current = Some | 正常 spawn |
| `Err(NoContext)` | thread_local 存在但 current = None | 不在 runtime 中 |
| `Err(ThreadLocalDestroyed)` | thread 正在退出，CONTEXT 已销毁 | 析构顺序错乱 |

`Handle::current()` 把这两种 Err 都翻成 panic：

```rust
pub fn current() -> Self {
    Handle { inner: scheduler::Handle::current() }    // 内部 panic
}
pub fn try_current() -> Result<Self, TryCurrentError> {
    context::with_current(|inner| Handle { inner: inner.clone() })   // 返回 Result
}
```

**`tokio::spawn` 用的是 `Handle::current()` 路径**——runtime 外调用直接 panic。**问题 4（runtime 退出后 spawn）解决**。

```mermaid
sequenceDiagram
    autonumber
    actor U as "用户代码"
    participant SP as "tokio::spawn(future)"
    participant HC as "Handle::current"
    participant WC as "context::with_current"
    participant CTX as "CONTEXT thread_local"
    participant SH as "scheduler::Handle"

    U->>SP: 任意线程调用
    SP->>HC: Handle::current
    HC->>WC: with_current
    WC->>CTX: try_with

    alt 普通用户线程 current=None
        CTX-->>WC: Ok None
        WC-->>HC: Err NoContext
        HC-->>U: panic - there is no reactor running
    else worker 或 block_on 线程 current=Some
        CTX-->>WC: Ok Some handle
        WC-->>SP: 拿到 Arc Handle
        SP->>SH: handle.spawn(future)
        Note over SH: 进入第 5 章 - 任务路由 + 投递
    end
```

### 优化 6：schedule_task 的三层判断 —— 处理跨 runtime 误投

任务调度入口 `scheduler/multi_thread/worker.rs:1417`：

```rust
pub(super) fn schedule_task(&self, task: Notified, is_yield: bool) {
    with_current(|maybe_cx| {        // 注意这个 with_current 是 with_scheduler 别名
        if let Some(cx) = maybe_cx {
            if self.ptr_eq(&cx.worker.handle) {
                if let Some(core) = cx.core.borrow_mut().as_mut() {
                    self.schedule_local(core, task, is_yield);
                    return;
                }
            }
        }
        // 否则远程
        self.push_remote_task(task);
        self.notify_parked_remote();
    });
}
```

三个递进判断：

```mermaid
flowchart TD
    S0["schedule_task(task is_yield)"]
    S1{"CONTEXT.scheduler 存在 - 我现在是某 worker 的执行上下文"}
    S2{"scheduler.worker.handle == self - 当前 worker 属于我这个 runtime"}
    S3{"cx.core.borrow_mut = Some - worker 当前持有 core 没让渡给 block_in_place"}
    SL["schedule_local - 本地快路径 LIFO 或 run_queue"]
    PR["push_remote_task + notify_parked_remote - 远程路径 inject 队列"]

    S0 --> S1
    S1 -->|"否 例如 main 线程"| PR
    S1 -->|"是"| S2
    S2 -->|"否 跨 runtime"| PR
    S2 -->|"是"| S3
    S3 -->|"否 core 已让渡"| PR
    S3 -->|"是"| SL
```

注意第二条判断 `self.ptr_eq(&cx.worker.handle)` —— **如果当前线程是 rt_a 的 worker 但 user code 拿到 rt_b 的 Handle 调 spawn，这里判断失败，自动走远程路径投到 rt_b**。**问题 5（跨 runtime 误投）解决**。

第三条判断 `cx.core.borrow_mut().as_mut()` 处理 `block_in_place` 场景——这是个独立的话题，下面单独讲。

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

具体怎么"让渡"？看 `block_in_place` 的实现：

1. 当前 worker 把自己的 `core` 从 `CONTEXT.scheduler.core` 中取出
2. spawn 一个新线程，把 `core` 交给它，让它继续 worker run loop
3. 当前线程继续跑用户传入的同步闭包
4. 闭包结束后，当前线程**尝试拿回 core**——如果新线程已经接管，当前线程就放弃 worker 身份退出

#### 跟 schedule_task 判断的关系

回到 schedule_task 第三层判断：

```rust
if let Some(core) = cx.core.borrow_mut().as_mut() {
    self.schedule_local(core, task, is_yield);   // 走本地
    return;
}
// 否则走远程
```

`cx.core.borrow_mut()` 在 `block_in_place` 期间是 **None**——因为 core 已被让渡给新线程。这时即使当前线程仍在 worker 上下文里（`cx` 存在），也必须**走远程路径**，否则会把任务放到"无 core 状态"的本地队列里，永远不会被执行。

#### current_thread flavor 为什么不允许 block_in_place

`enter_runtime` 调用时带 `allow_block_in_place` 参数：

- multi_thread → `true`
- current_thread → `false`

如果 current_thread 允许 block_in_place，整个 runtime 只有一个 worker，让渡 core 之后 runtime 就**死了**——没人继续跑任务。所以直接禁止，用户调用时 panic。

```mermaid
flowchart TD
    USR["用户调 block_in_place"]
    Q1{"CONTEXT.runtime.allow_block_in_place"}
    A1["走让渡 core 流程"]
    A2["panic - block_in_place not allowed in current_thread"]

    USR --> Q1
    Q1 -->|"true multi_thread"| A1
    Q1 -->|"false current_thread"| A2
```

这是 Tokio 通过 `EnterRuntime::Entered { allow_block_in_place: bool }` 这个 enum 变体精确控制的——也是 `enter_runtime` 的第二个参数存在的原因。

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

不行——`enter_runtime` 的第一行：

```rust
if c.runtime.get().is_entered() {
    None     // 触发 panic
}
```

但**`Handle::enter()` 是允许嵌套的**——它只压栈 `current`，不改 `runtime` 标志：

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
