# 附录 A · 术语速查

> 本系列文档中出现的所有核心术语，按类别分组，每个一两句话讲清"是什么 + 怎么用"。
> 阅读正文时遇到不熟悉的词回这里翻一翻。

---

## A.1 Rust 基础类型

### `Future` (trait)
"还在跑的任务"——一个状态机。`poll` 一次推进一步，返回 `Ready(out)` 或 `Pending`。**第 2 章**详讲。

### `Poll<T>` (enum)
`Ready(T)` 或 `Pending`。`Future::poll` 的返回类型。

### `Context<'a>` (struct)
传给 `Future::poll` 的上下文，里面装一个 `&Waker`。future 通过 `cx.waker()` 拿到叫醒钥匙。

### `Pin<&mut T>` (smart pointer)
"被钉住的引用"——保证 T 在内存中不会被移动。`Future::poll` 用它防止状态机自引用被破坏。

### `Box<F>` / `Box::pin(f)`
把 future 移到堆。Tokio 在 future 大小超过 16 KB（release）/ 2 KB（debug）时自动装箱，避免栈膨胀。**第 2 章**。

### `Arc<T>`
原子引用计数智能指针。多线程共享所有权用它。

### `Mutex<T>` / `Condvar`
标准库的互斥锁和条件变量。Tokio ParkThread 用它们实现"按需唤醒"。

### `thread_local!`
线程局部变量宏。每个线程独立一份的全局变量，写入读取都没有锁。**第 4 章**。

### `PhantomData<T>`
零大小标记类型，仅用于在类型系统中"假装"持有 T。Tokio 用 `PhantomData<Rc<()>>` 把结构体标记为 !Send。

### `ManuallyDrop<T>`
内存布局和 T 一样，但**不会自动调用 Drop**。Tokio `WakerRef` 用它"借而不取"避免引用计数抖动。**第 3 章**。

### `AtomicUsize`
原子整数。用于无锁状态机（如 Tokio Parker 的 EMPTY/PARKED/NOTIFIED 状态）。

### `compare_exchange` / `swap` / `fetch_add`
原子操作。CAS（compare-and-swap）是 Tokio 状态机迁移的核心机制。

---

## A.2 Tokio 入口 API

### `#[tokio::main]` / `#[tokio::test]`
过程宏，把 `async fn` 改成同步 `fn` + 自动构造 runtime + `block_on` 包装。**第 1 章**。

### `tokio::runtime::Builder`
配置对象，链式调用设置 flavor / worker_threads / start_paused 等，最后 `.build()` 得到 `Runtime`。

### `Runtime`
完整运行时对象，包含调度器 + driver + blocking pool。drop 时关闭所有资源。

### `Handle` / `Handle::current()`
runtime 的"句柄"，可跨线程克隆。`Handle::current()` 从 `CONTEXT.current` 拿当前 runtime 的 Handle，runtime 外调用会 panic。

### `tokio::spawn(future)`
全局函数，把 future 投到当前 runtime。靠 thread_local `CONTEXT.current` 找运行时。**第 4 章**。

### `JoinHandle<T>`
`spawn` 返回的句柄。可 `.await` 拿结果、`.abort()` 取消。

### `tokio::task::block_in_place(f)`
在 worker 线程上跑同步阻塞 f，让渡 core 给新线程接管 worker 角色。仅 multi_thread flavor 可用。**第 4 章**。

### `tokio::task::spawn_blocking(f)`
把同步阻塞 f 投到 blocking pool（独立的线程池）。

### `Runtime::block_on(future)`
当前线程阻塞执行 future 直到 Ready。**第 2 章**。

---

## A.3 Tokio 内部数据结构

### `Cell<T, S>` (Tokio 内部)
任务对象的物理载体。`repr(C)` 布局：Header + Core<T,S> + Trailer。详见 `tokio-task-scheduler-deep-dive/01`。

### `Header`
任务对象前 64 字节。含 `state: AtomicUsize`（含引用计数 + 6 个状态位）、vtable 指针、链表指针。

### `Notified<S>`
"任务已唤醒待执行"——调度器搬运的句柄。NOTIFIED 状态位保证一个任务最多有一份 Notified。**第 5 章**。

### `OwnedTasks`
runtime 持有所有任务的链表，shutdown 时批量取消用。

### `RawWaker` / `RawWakerVTable`
标准库类型。Tokio 用它们手卷虚函数表实现类型擦除的 Waker。**第 3 章**。

### `WakerRef`
Tokio 的"借用型 Waker"，用 `ManuallyDrop<Waker>` 包装，poll 热路径零原子操作。**第 3 章**。

### `WAKER_VTABLE` (static)
所有任务共享的 vtable，让 `Waker::will_wake` 能正确比较。**第 3 章**。

### `CONTEXT` (thread_local)
每线程一份的运行时上下文。含 7 个字段（current / scheduler / runtime / budget / rng / current_task_id / thread_id）。**第 4 章**。

### `HandleCell`
`CONTEXT.current` 的内部类型，支持嵌套压栈（`Handle::enter()`）。

### `EnterRuntime` (enum)
`CONTEXT.runtime` 的取值：`NotEntered` 或 `Entered { allow_block_in_place }`。决定 `block_on` 嵌套是否 panic、`block_in_place` 是否允许。

### `EnterRuntimeGuard`
`enter_runtime` 返回的 RAII guard，drop 时还原所有 thread_local 状态。

### `BlockingRegionGuard`
RAII guard，表示当前线程"进入了 block_on 阻塞区域"。`!Send + !Sync`。防止在 worker 内套娃 block_on。

### `Schedule` (trait)
任务调度器需要实现的核心接口：`schedule(task) / release(task) / yield_now(task) / hooks()`。

---

## A.4 调度器内部

### `Worker` / `Core`
每个 worker 线程对应一个 `Worker` 和 `Core`：Worker 是不可变的"配置"，Core 是可变的"状态"（lifo_slot / run_queue / stats / tick 等）。

### `lifo_slot` (`Option<Notified>`)
worker 的单格 LIFO 优先槽。channel send/recv 接力的关键。**第 5 章**。

### `run_queue` (Local)
worker 的本地 256 容量环形缓冲。SPSC + 多 stealer。**第 5 章**。

### `Inject` (Shared + Synced)
全局注入队列。mutex 保护链表 head/tail，atomic len 快速判空。**第 5 章**。

### `Idle` (struct)
worker 协调器，用单个 atomic 编码 `num_searching` + `num_unparked`，限制同时搜索的 worker 数 ≤ N/2。**第 6 章**。

### `Parker` / `Unparker`
worker 线程的阻塞/唤醒原语。Parker 含四态机 + 共享 Driver。**第 7 章**。

### `Driver` (struct)
runtime 的统一 IO/timer/signal 驱动器，链式包装 `TimeDriver → IoStack → IoDriver → mio::Poll`。**第 7 章**。

### `Steal` (handle)
其他 worker 用来从本 worker 偷任务的句柄。基于 `run_queue` 的双段 head 编码。

### `Defer` (`RefCell<Vec<Waker>>`)
worker 上 `yield_now` 暂存的 waker，park 时一起 wake。

### `coop::Budget`
协作预算（初值 128）。每次 `await` 点扣 1，耗尽时让 poll 返回 Pending 让出 CPU。

### `tick`
worker run loop 的圈数计数器。**第 6 章**用 `tick % global_queue_interval == 0` 触发周期性检查。

---

## A.5 OS 与底层

### `mio`
Rust 跨平台 IO 多路复用库，把 Linux 的 epoll、BSD 的 kqueue、Windows 的 IOCP 封装成统一接口。Tokio 所有 IO 都基于它。**第 7 章**。

### `mio::Poll`
mio 的核心结构，注册 fd + 等事件就绪。

### `Token`
mio 给注册的 fd 分配的标识符。事件就绪时通过 Token 找到对应的 Waker。

### `epoll_wait`
Linux 系统调用，阻塞当前线程直到一组 fd 之一就绪或超时。

### `eventfd` / self-pipe trick
Linux 特殊 fd（macOS 用 pipe 等价）。把它注册到 mio，**任何线程往它写一字节就能让 `epoll_wait` 立刻返回**——经典唤醒技巧。**第 7 章**。

### CAS (Compare-And-Swap)
原子操作。读旧值，如果等于预期值则写新值，否则失败。无锁数据结构的基础。

### MPSC / SPSC / SPMC
多生产者单消费者 / 单生产者单消费者 / 单生产者多消费者。Tokio 的本地 run_queue 是 SPSC + 多 stealer 的特殊变体。

### NUMA
Non-Uniform Memory Access——多核机器上跨 NUMA 节点访问内存比同节点慢一个数量级。这是 Tokio 设计本地队列保留缓存局部性的物理动机。

---

## A.6 关键常量

| 常量 | 值 | 文件 | 含义 |
|------|----|------|------|
| `LOCAL_QUEUE_CAPACITY` | 256 | `queue.rs` | worker 本地队列容量 |
| `MAX_LIFO_POLLS_PER_TICK` | 3 | `worker.rs` | LIFO 连续命中上限（防 ping-pong 饥饿）|
| `NUM_TASKS_TAKEN` | 128 | `queue.rs` | steal 一次取的最大任务数 = capacity/2 |
| `BOX_FUTURE_THRESHOLD` (release) | 16384 | `runtime/mod.rs` | spawn/block_on 自动装箱阈值 |
| `BOX_FUTURE_THRESHOLD` (debug) | 2048 | `runtime/mod.rs` | debug 模式更激进装箱 |
| `coop::Budget` 初值 | 128 | `task/coop/mod.rs` | 单次 poll 协作预算 |
| `global_queue_interval` 默认 | 31（自适应）| `stats.rs` | 每 31 个 tick 检查一次全局队列 |
| `num_searching` 上限 | N/2 | `idle.rs` | 同时搜索任务的 worker 上限 |
| `Parker` 状态 | 0/1/2/3 | `park.rs` | EMPTY/PARKED_CONDVAR/PARKED_DRIVER/NOTIFIED |

---

## A.7 Tokio Flavor

### `current_thread`
单线程 runtime。main 线程**就是** worker。支持 `!Send` future。开销最小，但只用一个核。

### `multi_thread` (默认)
N 个 worker 的线程池 runtime。main 线程不是 worker，只是 `block_on` 入口。

### `local` (unstable)
基于 `current_thread`，但返回 `LocalRuntime` 类型，支持 `spawn_local(future)`。

---

## A.8 容易混淆的对子

| 一对 | 区别 |
|------|------|
| `Runtime::block_on` vs `Handle::block_on` | 行为基本一致；都不能在运行时内嵌套调用 |
| `Runtime::block_on` vs `Handle::enter()` | 前者驱动 runtime + 写 `EnterRuntime::Entered`；后者只压栈 `current`，不动 runtime 标志 |
| `current` (HandleCell) vs `scheduler` (Scoped) | 身份证 vs 工牌——前者决定 spawn 投到哪个 runtime；后者决定能不能走本地快路径 |
| `wake` vs `wake_by_ref` | 前者消耗 self（不再用，省一次 ref_dec）；后者借用 self（还能继续用，内部 ref_inc 给新引用）|
| `OwnedTasks` vs `JoinHandle` vs `Notified` | 任务的三个角色：runtime 持有 / 用户持有 / 队列持有；任意一个归零不影响其他 |
| `block_in_place` vs `spawn_blocking` | 前者：在当前 worker 线程跑同步代码 + 让渡 core；后者：投到独立 blocking pool |
| `PARKED_CONDVAR` vs `PARKED_DRIVER` | worker 没抢到 driver vs 抢到 driver；unpark 路径不同 |
| `notify_one` vs `eventfd 写` | condvar 唤醒（针对 PARKED_CONDVAR）vs mio 唤醒（针对 PARKED_DRIVER）|
| inject 队列 vs run_queue | 全局（mutex 保护链表）vs 本地（256 环形 + 双段 head）|
| `tokio::spawn` vs `tokio::task::spawn_local` | 全局到 runtime / 本地（仅 current_thread / LocalRuntime 支持，可跑 !Send future）|

---

## A.9 章节交叉引用

| 想搞清楚的术语 | 主要章节 |
|---------------|----------|
| proc-macro 展开 | 第 1 章 |
| Future / poll / Pin | 第 2 章 |
| condvar 丢唤醒 | 第 2 章 |
| RawWaker / vtable | 第 3 章 |
| `will_wake` / `WakerRef` | 第 3 章 |
| thread_local CONTEXT | 第 4 章 |
| `enter_runtime` / EnterRuntimeGuard | 第 4 章 |
| `block_in_place` | 第 4 章 |
| 任务三角色 (OwnedTasks / JoinHandle / Notified) | 第 5 章 |
| LIFO / SPSC / 双段 head | 第 5 章 |
| LIFO ping-pong / overflow | 第 5 章 |
| `next_task` / 自适应 interval | 第 6 章 |
| Idle 协调器 / num_searching | 第 6 章 |
| Parker 四态机 | 第 7 章 |
| mio / epoll_wait / eventfd | 第 7 章 |
| Driver 链 / Token / Waker | 第 7 章 |
| main ≠ worker 的代价 | 第 8 章 |
| 推荐的 main 骨架 | 第 8 章 |
