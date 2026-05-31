# 第 3 章 · Waker：怎么把"叫醒能力"封装成可传递对象

> **上一章我们卡在哪**：`block_on` 在 Pending 时调 `self.park()` 真睡了——但 future 怎么把"叫醒"这个能力拿到手？
> **这一章要解决的问题**：设计一个**通用的"叫醒回调对象"**——future 拿到它注册到事件源，事件就绪时事件源调它把 future 重新激活。

---

## 30 秒预览

这一章会说清三件事：

1. Waker 需要同时满足 **类型擦除 + 可 clone + 可比较 + Send+Sync + 多场景共用**——任何一个属性朴素方案都搞不定。
2. 标准库的答案是 **`RawWaker = data + vtable`**——一个手卷的虚函数表。`data` 编码"叫醒谁"、`vtable` 编码"如何叫醒"。
3. Tokio 用同一个 `RawWaker` 结构同时支撑 `block_on`（data = `Arc<Inner>`）和任务调度（data = `*const Header`）；clone 通过引用计数避免堆分配；静态共享 vtable 让 `will_wake` 正确比较。

读完之后你会知道：为什么 Waker 用 `void*` 风格的设计、`wake` 和 `wake_by_ref` 为什么是两个函数、`WakerRef` 为什么用 `ManuallyDrop`。

---

## 3.1 提出问题

回到 `Future::poll` 的签名：

```rust
fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output>;
```

future 收到一个 `Context`，从中可以取出 `cx.waker()`——这就是它的"叫醒钥匙"：

```rust
// 典型 future 内部
let waker = cx.waker().clone();
io_driver.register(my_fd, waker);   // 注册到 IO 事件源
return Poll::Pending;
```

事件就绪时，IO driver 调用 `waker.wake()`，让 runtime 重新调度这个 future。

**问题来了：这个 Waker 长什么样？**

它至少要满足这些性质：

| 要求 | 为什么 |
|------|--------|
| **类型擦除** | `Future::poll` 签名里 `Context` 拿到的是统一的 `&Waker`，不能让不同 runtime/事件源各搞一种类型 |
| **可 clone** | 一个 future 可能同时注册到多个事件源（如 `select!` 等 IO 又等 timer），每条路径都要一份 |
| **可比较 (`will_wake`)** | future 要能判断"这次 poll 给的 waker 跟上次一样吗"，省一次重新注册 |
| **`Send + Sync`** | wake 可能从任意线程调用（典型场景：epoll 事件来自 IO 线程） |
| **零成本传递** | 每次 poll 都要传 `&Waker`，不能太重 |

**一个对象同时满足这五个属性**——这就是 Waker 设计的核心约束。

Tokio 还要更进一步：**同一个 Waker 类型既要支撑 `block_on`（叫醒一个等待的线程），又要支撑任务调度（把任务塞回调度队列）**。

### 一点小背景：为什么 `Context` 不能用泛型

读到这里你可能会想：直接写成 `Future<W: Waker>::poll(..., cx: &mut Context<W>)` 不就行了？

不行，这里有两层障碍。

**第一层：async fn 的状态机不能依赖 W。** async/await 编译器把每个 async 函数编译成**一个**状态机类型。如果 `poll` 签名带泛型 `W`，那状态机里嵌套的子 future 也要透传 `W`，整条 future 链的类型都被 `W` 污染——同一个 async fn 被不同 `W` 调用时会单态化成不同类型。结果就是 async fn 和运行时彻底耦合：你不能在 Tokio runtime 里跑 async-std 的 future，反之亦然。

**第二层：`Future` 必须是对象安全（dyn-compatible）的 trait。** runtime 要把成千上万个不同类型的 future 统一塞进调度队列，靠的是 `Box<dyn Future>` / `*const Header` 这种类型擦除手段。一个 trait 只有当它的方法**不带额外泛型参数**时才能做成 trait object。`poll<W: Waker>(..)` 一旦带泛型 `W`，`Future` 就不再对象安全，`dyn Future` 直接编译不过——整个任务系统的类型擦除地基就塌了。

```mermaid
flowchart TD
    Q["假想签名 poll cx: &amp;mut Context&lt;W&gt;"]

    P1["后果 1 - async fn 状态机类型依赖 W - 同一函数按 W 单态化成多个类型"]
    P2["后果 2 - Future 带泛型方法 - 不再对象安全 - dyn Future 无法成立"]
    P3["后果 3 - 跨 runtime 不兼容 - future 与执行器死锁绑定"]

    FIX["Rust 的选择 - Waker 是唯一固定类型 std::task::Waker - 行为差异下沉到 data + vtable"]

    Q --> P1
    Q --> P2
    Q --> P3
    P1 --> FIX
    P2 --> FIX
    P3 --> FIX
```

Rust 团队的选择是：**`Waker` 是唯一的固定类型 `std::task::Waker`**——所有 runtime 共用这一个类型，把"不同 runtime 行为不同"这件事**下沉到运行期的 data + vtable**，而不是上浮到编译期的泛型参数。这正是下面要拆解的设计。

---

## 3.2 朴素思路

Rust 程序员的第一反应通常是用 **`Box<dyn Fn()>` 或 trait object**：

```rust
// 朴素方案 A：传一个闭包
struct Waker(Box<dyn Fn() + Send + Sync>);

impl Waker {
    fn wake(self) { (self.0)(); }
}
```

或者干脆定义一个 trait：

```rust
// 朴素方案 B：每个 runtime 自己实现 Waker trait
trait Waker: Send + Sync {
    fn wake(self: Box<Self>);
    fn clone(&self) -> Box<dyn Waker>;
}
```

但很快会撞墙。

---

## 3.3 朴素方案的具体问题

```mermaid
flowchart TD
    NA["朴素方案 - Box dyn Fn 或 trait object"]

    Q1["问题 1 Future::poll 的 Context 不能持有泛型 Waker"]
    Q2["问题 2 一个 future 要同时注册到多个事件源 - clone 怎么做"]
    Q3["问题 3 future 想知道 waker 是否换了 - 要支持 will_wake"]
    Q4["问题 4 wake 可能跨线程触发 - 需要 Send + Sync"]
    Q5["问题 5 不同语义两条 wake 路径 - block_on 与任务调度"]

    NA --> Q1
    NA --> Q2
    NA --> Q3
    NA --> Q4
    NA --> Q5
```

### 问题 1：Context 不能带泛型 Waker

如 3.1 末尾分析，`Future::poll` 必须用统一的 `Context` 类型。朴素方案 A `Box<dyn Fn>` 似乎能解——但每次 wake 都要堆分配，每次 clone 又要堆分配，性能完全无法接受（Tokio 每秒可能 wake 上亿次）。

### 问题 2：clone 怎么做

经典场景：`tokio::select!`

```rust
select! {
    res = socket.read(...) => { ... }
    _ = sleep(Duration::from_secs(5)) => { ... }
}
```

实际上 `select!` 在内部会**把同一个 waker 注册到多个事件源**：

```mermaid
sequenceDiagram
    autonumber
    participant T as "用户 future select!"
    participant W as "Waker"
    participant IO as "IO driver"
    participant TM as "TimerWheel"

    T->>W: cx.waker() 拿 ref
    T->>W: clone 得到 wakerA
    T->>IO: 注册 wakerA - 等 socket 可读
    T->>W: clone 得到 wakerB
    T->>TM: 注册 wakerB - 等 5 秒超时

    alt timer 先到
        TM->>W: wakerB.wake
    else IO 先就绪
        IO->>W: wakerA.wake
    end
    Note over T: 任务被重新调度 select 决议
```

`Box<dyn Fn>` 实现 clone 必须重新分配——一次 clone 一次 alloc，热路径上无法接受。

### 问题 3：`will_wake` 比较

`Waker::will_wake(&self, other: &Waker) -> bool` 让 future 知道"这次 poll 拿到的 waker 跟我上次注册的是不是同一个"。如果是，**就不用重新注册到事件源**——这是大量 future 实现的关键优化（参考 `mio` 的 fd 注册成本：每次 `epoll_ctl` 都是系统调用）。

朴素方案 B `Box<dyn Waker>` 怎么实现 will_wake？比较两个 trait object 的指针？两个 trait object 的 vtable 各不相同（编译器可能为每个实例生成不同 vtable），无法稳定比较。

### 问题 4：Send + Sync

事件源（特别是 IO driver）跑在另一个线程上，`wake` 调用从那个线程发起。Waker 必须能跨线程持有（`Send`）和跨线程调用（`Sync`）。

朴素 `Box<dyn Fn() + Send + Sync>` 满足，但闭包要捕获什么？如果捕获了 future 自身的引用（指向"我要叫醒的对象"），那个引用必须是 `Send + Sync`——朴素方案没回答"被 wake 的对象怎么找"。

### 问题 5：两条不同语义的 wake 路径

Tokio 的 Waker 实际要服务**两种不同场景**：

```mermaid
flowchart LR
    subgraph BO["场景 A block_on"]
        BO1["main 线程在 condvar wait"]
        BO2["wake 的真实动作 = unpark 那个线程"]
    end

    subgraph TS["场景 B 任务调度"]
        TS1["worker 池在跑任务"]
        TS2["wake 的真实动作 = 把任务重新塞进调度队列"]
    end

    NOTE["两条路径 wake 的具体动作完全不同 但都得叫 Waker"]
    BO -.-> NOTE
    TS -.-> NOTE
```

朴素方案要么针对一种场景写死，要么用两种类型——但 `Future::poll` 的 `Context` 只接受一种 Waker 类型。

---

## 3.4 逐步优化：Tokio 的实际方案

标准库给出的答案是 **`RawWaker = data + vtable`**——一个手卷的虚函数表。

### 用"快递柜"类比理解 data + vtable

直接讲 vtable 对没接触过 C 的读者太抽象。换个生活类比：

**Waker 就像一个快递柜的取件凭证**：

| Waker 字段 | 快递柜类比 |
|-----------|-----------|
| `data: *const ()` | 取件柜号（指向放在柜子里的"被叫醒对象"）|
| `vtable: &'static RawWakerVTable` | 取件操作面板（按"开柜门"对应 wake、按"复印凭证"对应 clone）|

**关键属性**：

- 不同**快递柜公司**（block_on / 任务调度）有不同的**操作面板**——但**取件凭证的样式一模一样**
- 所有用户拿到的都是"一张取件凭证"，不需要关心是哪家公司
- 凭证本身**轻**（两根指针，16 字节）—— 可以塞进任何 API

```mermaid
flowchart TD
    YOU["用户拿到取件凭证 std::task::Waker"]
    SLOT["柜号 data: *const () - 指向具体的'被叫醒对象'"]
    PANEL["操作面板 vtable: &amp;'static RawWakerVTable - 4 个按钮 clone wake wake_by_ref drop"]
    OBJ["对象 - block_on 的 Arc Inner 或 任务的 Header"]

    YOU --> SLOT --> OBJ
    YOU --> PANEL

    note["不同快递柜公司有不同操作面板 - 但凭证规格统一"]
    PANEL -.-> note
```

### 优化 1：手卷虚函数表

标准库的 `RawWaker`：

```rust
pub struct RawWaker {
    data: *const (),                       // 8 字节 像 C 的 void*
    vtable: &'static RawWakerVTable,       // 8 字节 静态指针
}

pub struct RawWakerVTable {
    clone: unsafe fn(*const ()) -> RawWaker,
    wake: unsafe fn(*const ()),
    wake_by_ref: unsafe fn(*const ()),
    drop: unsafe fn(*const ()),
}
```

整个 Waker 就是**两根指针**。下面这张图把"双指针布局 + 四项分发"画在一起——`data` 喂给每一个 vtable 函数当第一个参数，`vtable` 决定具体跳到哪段代码：

```mermaid
flowchart LR
    subgraph WAKER["std::task::Waker 16 字节"]
        R1["data: *const () - 谁要被叫醒"]
        R2["vtable: &amp;'static RawWakerVTable - 怎么叫醒"]
    end

    subgraph VT["RawWakerVTable 4 个函数指针"]
        V1["clone: fn(*const ()) -&gt; RawWaker"]
        V2["wake: fn(*const ())"]
        V3["wake_by_ref: fn(*const ())"]
        V4["drop: fn(*const ())"]
    end

    OBJ["被叫醒对象 - block_on 的 Arc Inner 或 任务的 Header"]

    R1 --> OBJ
    R2 --> VT

    V1 -. "data 作第一个实参" .-> OBJ
    V2 -. "data 作第一个实参" .-> OBJ
    V3 -. "data 作第一个实参" .-> OBJ
    V4 -. "data 作第一个实参" .-> OBJ
```

调用 `waker.wake()` 的真实控制流只有两跳：先解引用 `vtable` 拿到 `wake` 函数指针，再把 `data` 当参数调进去。**没有 match、没有动态分配、没有虚表查找之外的开销**——和 C++ 虚函数调用一个量级。

**这就解决了问题 1（类型擦除）**：

- `RawWaker` 是**具体类型**，所有 Waker 都长一样
- 通过 `data + vtable` 编码任意"被叫醒对象"和"叫醒方式"
- 不需要泛型，不需要堆分配

**也解决了问题 4（Send + Sync）**：

- `data: *const ()` 本身既不 Send 也不 Sync（裸指针默认两者都不是），但 `std::task::Waker` 这个**包装类型**手动实现了 `Send + Sync`。代价转移给了实现者：构造 `RawWaker` 的人必须保证 vtable 里的四个回调在任意线程调用都安全。Tokio 两条路径都满足——下面会看到它们要么基于 `Arc`（线程安全引用计数），要么基于任务 `Header.state` 的原子操作。

#### data + vtable 就是"手卷一张 `dyn` 胖指针"

值得点明：`RawWaker` 在内存上跟一个 `&dyn Trait`（trait object 胖指针）**几乎一模一样**——都是 `(数据指针, vtable 指针)` 两根字宽。区别只有两点：

| | `&dyn Trait`（编译器生成）| `RawWaker`（手卷）|
|---|---|---|
| vtable 谁造的 | 编译器为每个 `impl Trait for T` 自动生成 | **实现者手写**那张 `RawWakerVTable` |
| vtable 内容 | drop + size + align + 各 trait 方法 | 固定四项：`clone` / `wake` / `wake_by_ref` / `drop` |
| 为何手卷 | —— | 标准库不能假设"叫醒对象"是 `Box` 还是 `Arc` 还是裸 `Header`，干脆让实现者自己定义这四个动作 |

所以 `Waker` 的本质就是：**标准库定死了 trait object 的"形状"（四个方法的签名），但把 vtable 的"内容"交给运行时填**。这比真正的 `dyn Trait` 更灵活——`data` 可以是 `Arc` 裸指针、可以是 `*const Header`，甚至可以是一个整数 token，标准库一概不关心。

#### vtable 四项各自的 unsafe 语义

四个函数指针签名都是 `unsafe fn(*const ()) -> ...`，`*const ()` 永远是当初 `RawWaker::new(data, vtable)` 里那个 `data`。`unsafe` 的契约统一是：**传进来的 `data` 必须是本 vtable 配套的构造逻辑产生的那个指针**，否则四个函数把它 cast 回具体类型时就是未定义行为。逐项看它们对引用计数/所有权的影响：

| vtable 项 | 签名 | 对"那一份引用"做什么 | 调用后 data 还有效吗 |
|-----------|------|---------------------|---------------------|
| `clone` | `fn(*const ()) -> RawWaker` | **多造一份**所有权（ref +1），返回新 `RawWaker` | 有效（现在有两份）|
| `wake` | `fn(*const ())` | **消费**调用者这一份，唤醒后即归还/转移 | 失效（所有权已被 take 走）|
| `wake_by_ref` | `fn(*const ())` | **借用**，自己不消费；内部若要入队则另造一份 | 有效（调用者仍持有）|
| `drop` | `fn(*const ())` | **销毁**调用者这一份（ref -1，归零则释放）| 失效 |

标准库 `Waker` 的安全方法正是对这四项的薄封装：`waker.clone()` → `clone`，`waker.wake()`（消费 `self`）→ `wake`，`waker.wake_by_ref()` → `wake_by_ref`，`drop(waker)` → `drop`。所有 `unsafe` 都被关在 vtable 实现里，**用户侧 `Waker` 是 100% 安全的**——这正是类型擦除想要的封装。

### 优化 2：为什么 vtable 有 wake 和 wake_by_ref 两个函数

这是个容易忽视的细节。先看签名：

```rust
wake:        unsafe fn(*const ()),    // 消耗 Waker
wake_by_ref: unsafe fn(*const ()),    // 借用 Waker
```

两者都是"叫醒"，区别在 Waker 调用之后**还能不能再用**：

| 函数 | 调用方代码 | 调用后 Waker 状态 | 性能特点 |
|------|-----------|------------------|---------|
| `wake(self)` | `waker.wake()` 消耗 self | 不能再用 | **不需要再 ref_inc + drop**——直接消耗这一份引用，省一次原子操作 |
| `wake_by_ref(&self)` | `waker.wake_by_ref()` 仅借用 | 还能继续 wake | 需要内部 ref_inc 给调度队列，然后调用者继续持有 |

```mermaid
flowchart LR
    subgraph WAKE["wake 消耗版"]
        W1["调用者持有一份 ref"]
        W2["waker.wake 消耗这一份"]
        W3["wake 内部直接用这份 ref 入队 不需要 ref_inc"]
        W4["调用者不能再用 waker"]
    end

    subgraph WBR["wake_by_ref 借用版"]
        B1["调用者持有一份 ref"]
        B2["waker.wake_by_ref 借用"]
        B3["内部需要 ref_inc 多出一份给调度队列"]
        B4["调用者继续持有原 ref"]
    end

    NOTE["两个函数同时存在 是因为 - 当调用者反正不打算再用 waker 时 用 wake 省一次 ref_inc + drop - 当调用者还要用 时 用 wake_by_ref"]
    WAKE -.-> NOTE
    WBR -.-> NOTE
```

例如 IO driver 派发事件：

```rust
// 派发完就丢弃 → 用 wake
let waker = self.registry.take_waker(token);
waker.wake();          // 消耗，最快

// 反复触发同一个 waker → 用 wake_by_ref
let waker = &self.cached_waker;
waker.wake_by_ref();   // 借用，下次还能再用
```

### 优化 3：clone 通过引用计数

Tokio 给任务对象内嵌一个 `state: AtomicUsize`，**低 6 位是状态标志位，bit 6 及以上才是引用计数**（每加一份引用就是 `+= 1 << 6`，源码里叫 `REF_ONE`）。clone 就是 `ref_inc`：

```rust
unsafe fn clone_waker(ptr: *const ()) -> RawWaker {
    let header = NonNull::new_unchecked(ptr as *mut Header);
    header.as_ref().state.ref_inc();        // 引用计数 +1（即 state += REF_ONE）
    raw_waker(header)                        // 返回相同 data + vtable 的新 RawWaker
}
```

把引用计数和状态位塞进**同一个** `AtomicUsize` 是个有意思的设计：clone/drop 改高位、wake 改低位的 NOTIFIED，它们用的是同一个原子变量，但因为操作的是不相交的位段，配合 CAS/fetch_update 能各自正确推进而不互相破坏。这样一个任务的"还有几个 Waker 引用着我"和"我现在是不是已经入队了"只需一次原子读就能同时拿到。

**注意 clone 不分配任何堆**——只一次原子加一。这跟 `Box<dyn Fn>` 每 clone 一次 alloc 一次形成天壤之别。

```mermaid
sequenceDiagram
    autonumber
    participant T as "用户任务 select!"
    participant H as "Header.state ref_count"
    participant W as "Waker"
    participant IO as "IO driver"
    participant TM as "TimerWheel"

    T->>W: cx.waker
    T->>W: waker.clone 得到 wakerA
    W->>H: ref_inc 加 1
    T->>W: waker.clone 得到 wakerB
    W->>H: ref_inc 加 1
    T->>IO: 注册 wakerA
    T->>TM: 注册 wakerB

    alt timer 先到
        TM->>W: wakerB.wake
        W->>H: ref_dec 减 1 同时 schedule
    else IO 先就绪
        IO->>W: wakerA.wake
        W->>H: ref_dec 减 1 同时 schedule
    end
```

`drop_waker` 对应做 `ref_dec`：

```rust
unsafe fn drop_waker(ptr: *const ()) {
    let header = NonNull::new_unchecked(ptr as *mut Header);
    let raw = RawTask::from_raw(header);
    raw.drop_reference();        // 引用计数减 1，归零则释放任务内存
}
```

**问题 2 解决**：clone 是廉价的引用计数操作。

### 优化 4：静态共享 vtable —— 让 will_wake 工作

`Waker::will_wake` 标准库实现是这样的：

```rust
// 简化版
fn will_wake(&self, other: &Waker) -> bool {
    self.raw.data == other.raw.data
        && std::ptr::eq(self.raw.vtable, other.raw.vtable)
}
```

它**比较 vtable 指针的地址**（`ptr::eq`），外加 data 指针相等。注意它比的是**指针地址**而非函数指针内容：哪怕两张 vtable 里四个函数指针逐一相等，只要它们是两个不同的 `RawWakerVTable` 实例，地址不同，`will_wake` 就返回 false。

这正是 rust-lang/rust#66281 的真实历史 bug：当年标准库的某些 `Waker` 实现每次构造时新建一份 vtable（哪怕内容相同），导致 `will_wake` 几乎永远返回 false，把"省一次重新注册"的优化彻底废掉。修复办法就是**让 vtable 成为唯一的 `'static` 实例**。

Tokio 在 `task/waker.rs:162` 的解决方案：

```rust
// waker.rs:162 —— 全 runtime 唯一的一份 static
static WAKER_VTABLE: RawWakerVTable =
    RawWakerVTable::new(clone_waker, wake_by_val, wake_by_ref, drop_waker);

// waker.rs:168
fn raw_waker(header: NonNull<Header>) -> RawWaker {
    let ptr = header.as_ptr() as *const ();
    RawWaker::new(ptr, &WAKER_VTABLE)        // ← 永远指向同一个 static
}
```

**所有任务共用同一个 `static WAKER_VTABLE`**——区分任务靠 `data` 指针（即任务的 Header 地址），区分实现靠静态 vtable。`&WAKER_VTABLE` 取的是同一个静态变量的地址，所以同一任务的原 Waker 和它 clone 出来的 Waker，`data` 相同（同一 Header）、`vtable` 也相同（同一 static），`will_wake` 必然为 true。

```mermaid
flowchart LR
    subgraph BAD["错误设计 每任务一份 vtable"]
        B1["taskA Waker - vtable @ 0xAAA"]
        B2["taskA Waker.clone - vtable @ 0xBBB"]
        B3["will_wake 比较 vtable 地址"]
        B4["返回 false 即使 data 相同"]
        B5["select 等无法识别同一 waker - 反复重新注册"]
        B1 --> B3
        B2 --> B3
        B3 --> B4 --> B5
    end

    subgraph GOOD["Tokio 设计 static 共享 vtable"]
        G1["taskA Waker - vtable = &amp;WAKER_VTABLE"]
        G2["taskA Waker.clone - vtable = &amp;WAKER_VTABLE 同一地址"]
        G3["will_wake 比较 vtable 地址"]
        G4["返回 true"]
        G5["注册一次即可"]
        G1 --> G3
        G2 --> G3
        G3 --> G4 --> G5
    end
```

**问题 3 解决**：will_wake 通过比较"data 指针 + 静态 vtable 地址"得出正确答案。

### 优化 5：两条 Waker 路径共用同一个 RawWaker 结构

Tokio 的两个 wake 场景，分别在不同文件：

| 场景 | 文件 | data 指向 | wake 真实动作 |
|------|------|-----------|---------------|
| **block_on 线程级** | `runtime/park.rs:390` `unparker_to_raw_waker` | `Arc<Inner>` 的裸指针（`Inner` 含 condvar）| `unpark` —— 把线程从 condvar 上叫醒 |
| **任务调度级** | `runtime/task/waker.rs:168` `raw_waker` | `*const Header`（任务对象头部）| 把任务推回 `Schedule::schedule` 队列 |

一个关键差别：**block_on 路径的 vtable 不是具名 static**。`park.rs` 是在 `unparker_to_raw_waker` 内部**内联**构造的：

```rust
// park.rs:390
unsafe fn unparker_to_raw_waker(unparker: Arc<Inner>) -> RawWaker {
    RawWaker::new(
        Inner::into_raw(unparker),                                    // data
        &RawWakerVTable::new(clone, wake, wake_by_ref, drop_waker),   // vtable
    )
}
```

这里 `&RawWakerVTable::new(...)` 看似每次都新建，实则不然——它是一个**常量表达式**，编译器会做 const-promotion，把它提升成一个隐藏的 `'static`，全程序只有一份地址。所以 block_on 路径的 `will_wake` 同样成立，只是它不像任务级那样有个**显式具名**的 `static WAKER_VTABLE`。两条路径殊途同归：vtable 必须是 `'static` 且唯一。

```mermaid
flowchart LR
    subgraph BO["block_on 线程级 Waker - park.rs"]
        BO1["data = Arc Inner 裸指针 - Inner 持有 condvar"]
        BO2["vtable = 内联常量 - 经 const-promotion 成隐藏 'static"]
        BO3["wake 实现 - Inner::from_raw 重组 Arc 然后 unpark - swap NOTIFIED + condvar notify_one"]
        BO4["叫醒目标 = 阻塞在 block_on 的那个线程 - 不依赖 runtime"]
        BO1 --> BO2 --> BO3 --> BO4
    end

    subgraph TASK["任务调度级 Waker - task/waker.rs"]
        T1["data = *const Header 任务头部"]
        T2["vtable = &amp;WAKER_VTABLE 具名 static 全 runtime 共享"]
        T3["wake 实现 - transition_to_notified_by_val 设 NOTIFIED 然后 Schedule::schedule"]
        T4["叫醒目标 = 把任务塞回调度队列 - 经 vtable scheduler_offset 找到 Arc Handle"]
        T1 --> T2 --> T3 --> T4
    end

    note["同一个 RawWaker 结构 - 不同 data + 不同 vtable 实现 - 编码两套截然不同的 wake 语义"]
    BO -.-> note
    TASK -.-> note
```

#### block_on 的 Waker 实现

```rust
unsafe fn unparker_to_raw_waker(unparker: Arc<Inner>) -> RawWaker {
    RawWaker::new(
        Inner::into_raw(unparker),                                    // data
        &RawWakerVTable::new(clone, wake, wake_by_ref, drop_waker),   // vtable
    )
}

unsafe fn wake(raw: *const ()) {
    let unparker = Inner::from_raw(raw);
    unparker.unpark();                  // 把当前 main 线程从 condvar 上叫醒
}
```

`data` 直接是 `Arc<Inner>` 的裸指针——`Inner` 持有 condvar，wake 就是把 Arc 重组回来调 `unpark`。这条 Waker **完全不依赖 Tokio runtime**：跨线程发送、任意线程调用 `wake` 都安全。

#### 任务级 Waker 实现

```rust
unsafe fn wake_by_val(ptr: *const ()) {
    let ptr = NonNull::new_unchecked(ptr as *mut Header);
    let raw = RawTask::from_raw(ptr);
    raw.wake_by_val();                 // 内部 → state CAS → Schedule::schedule(task)
}
```

`data` 是任务对象 `Cell<T,S>` 的 Header 地址。任务对象是 `repr(C)` 布局（详见 `tokio-task-scheduler-deep-dive` 系列），`Header` 是 `Cell` 的第一个字段，所以 `*mut Cell` 与 `*mut Header` 零偏移互转。通过 vtable 里写死的 `scheduler_offset`（`raw.rs` 在编译期按 `repr(C)` 规则算好），可以从 Header 找到 `Core` 字段中的 `scheduler: S`（多线程下即 `Arc<Handle>`）——也就是说，wake 的目标 runtime 是**直接挂在任务自身上**。

#### 任务级 Waker 为什么是 `Send + Sync`，且不依赖 thread_local

这是任务级路径和 block_on 路径最深的一处区别，也是很多人误解的地方：**唤醒一个任务，不需要知道"当前线程在哪个 runtime 里"**。

`wake_by_val(ptr)` 只拿到一个 `*const Header`。它要把任务塞回调度队列，靠的是这条链：

```mermaid
flowchart LR
    A["wake 收到 data = *const Header"]
    B["Header.vtable.scheduler_offset - 编译期算好的字节偏移"]
    C["Header 地址 + offset - 定位 Core.scheduler: S"]
    D["S = Arc Handle - 任务自带的调度器句柄"]
    E["Schedule::schedule(task) - 入队到那个 runtime"]
    A --> B --> C --> D --> E
```

关键点：**调度器句柄是顺着 `data` 指针在堆上的任务对象里取出来的，不查任何 thread_local**。这就是任务级 Waker 能安全 `Send + Sync` 的根本原因——

- IO driver 线程、定时器线程、甚至另一个 runtime 的线程，拿到这个 Waker 调 `wake()`，都能正确把任务投回它**原本所属**的 runtime；
- 反观 block_on 路径：它的 `data` 是 `Arc<Inner>`（condvar），叫醒的是"那个具体在 park 的线程"，同样不查 thread_local，所以也 `Send + Sync`。

两条路径都做到"叫醒目标完全编码在 `data` 里，不依赖调用线程的上下文"——这正是 `Waker: Send + Sync` 这个约定能成立的实现前提。对比一下：如果 wake 时需要 `current_runtime()` 之类的 thread_local，那从 IO 线程调 wake 就会找错 runtime，`Send` 就成了假的。

**问题 5 解决**：Waker 是统一的接口，data + vtable 编码两套不同语义，且两套都把"叫醒谁"完整塞进了 `data`。

### 优化 6：WakerRef —— 避免热路径上的引用计数抖动

任务执行时，Harness 要给 future 传一个 `Context`，里面包了 Waker。最朴素的写法：

```rust
fn poll_task(header: NonNull<Header>) {
    let waker = unsafe { Waker::from_raw(raw_waker(header)) };
    let mut cx = Context::from_waker(&waker);
    // ... future.poll(&mut cx) ...
    // waker 离开 scope drop → ref_dec 一次
}
```

但这里有个浪费：**poll 入口不需要"拥有"Waker**——它只是借给 future 看一眼。如果 future 不 clone（只是 wake_by_ref 或者根本没用到），那个 ref_inc/ref_dec 完全白做。

注意：上面这段朴素写法里 `Waker::from_raw` 本身**并不** ref_inc（它只是把已有的一份所有权包进 `Waker`）。真正多余的原子操作是结尾 `waker` 离开作用域时 `drop_waker` 触发的那次 ref_dec——它配的是一份"凭空"的所有权。`WakerRef` 要消掉的正是这次 drop。

`task/waker.rs:26` 的 `WakerRef`：

```rust
pub(super) struct WakerRef<'a, S: 'static> {
    waker: ManuallyDrop<Waker>,
    _p: PhantomData<(&'a Header, S)>,
}

pub(super) fn waker_ref<S>(header: &NonNull<Header>) -> WakerRef<'_, S> {
    let waker = unsafe { ManuallyDrop::new(Waker::from_raw(raw_waker(*header))) };
    WakerRef { waker, _p: PhantomData }
}
```

#### `ManuallyDrop` 在内存上跟 `Waker` 一样

理解 `ManuallyDrop` 的关键：它**只改 drop 行为，不改内存布局**。

```mermaid
flowchart TD
    subgraph A["普通 Waker 局部变量"]
        A1["内存: data + vtable 16 字节"]
        A2["离开 scope - Rust 自动调 Drop"]
        A3["调用 vtable.drop"]
        A4["ref_dec 一次"]
    end

    subgraph B["ManuallyDrop&lt;Waker&gt; 局部变量"]
        B1["内存: data + vtable 16 字节 完全相同"]
        B2["离开 scope - 编译器 跳过 Drop 调用"]
        B3["不调 vtable.drop"]
        B4["不做 ref_dec"]
    end

    NOTE["ManuallyDrop 是零成本包装 - 只是告诉编译器 别帮我自动 drop"]
    A -.-> NOTE
    B -.-> NOTE
```

`waker_ref` 函数中也没调 `ref_inc`——所以从头到尾**没有一次原子操作**。这条路径就是**借而不取**。

```mermaid
flowchart TD
    P0["Harness::poll 任务调度热路径"]

    subgraph BAD2["朴素 - Waker::from_raw"]
        N1["from_raw 不调 ref_inc"]
        N2["Context::from_waker(&amp;w)"]
        N3["future.poll(cx)"]
        N4["w 离开 scope drop_waker"]
        N5["ref_dec 多余的原子操作"]
        N1 --> N2 --> N3 --> N4 --> N5
    end

    subgraph GOOD2["Tokio 优化 - WakerRef"]
        G1["waker_ref 不调 ref_inc"]
        G2["Context::from_waker(&amp;wref)"]
        G3["future.poll(cx)"]
        G4["WakerRef 离开 scope ManuallyDrop 不触发 drop"]
        G5["热路径零原子操作"]
        G1 --> G2 --> G3 --> G4 --> G5
    end

    P0 --> BAD2
    P0 --> GOOD2
```

future 内部如果真要 `cx.waker().clone()`，那次 clone 仍正常 ref_inc，新 Waker 离开作用域时正常 ref_dec——只有"借而不取"的场景被优化掉了。

每秒上亿次的 poll，节省一次原子操作 = 几个百分点的吞吐提升。这是 Tokio 在 wake 热路径上微优化的典型例子。

### 优化 7：状态位 NOTIFIED 让 wake 幂等

任务对象的 `Header.state` 是个 `AtomicUsize`，低 6 位编码状态标志，bit 6 及以上是 ref_count（见 `task/state.rs`）：

```
bit 0  RUNNING        任务正在被 poll（充当互斥锁）
bit 1  COMPLETE       future 已完成并 drop
bit 2  NOTIFIED       存在一个 Notified 句柄（任务已入队，等待被 poll）
bit 3  JOIN_INTEREST  JoinHandle 仍存活
bit 4  JOIN_WAKER     JoinHandle 的 waker 已注册
bit 5  CANCELLED      任务被请求取消
bit 6+ ref_count      引用计数（每份 = REF_ONE = 1 << 6）
```

`wake_by_val` 不是简单"CAS 设 NOTIFIED 位就完事"——它走的是 `transition_to_notified_by_val`，根据当前生命周期分三种情况决定**要不要真正入队**。这正是幂等的来源：

```mermaid
flowchart TD
    W0["wake_by_val - 调用者持有一份引用计数"]
    W1["fetch_update 读当前 state 快照"]
    Q1{"任务在 RUNNING 中"}
    Q2{"已 COMPLETE 或 已 NOTIFIED"}

    R1["设 NOTIFIED 位 - 消费调用者引用 - 让正在 poll 的线程负责重新调度 - DoNothing 不入队"]
    R2["消费调用者引用 - 已完成或已在队列里 不重复入队 - 引用归零则 Dealloc"]
    R3["Idle 且未通知 - 设 NOTIFIED + ref_inc - Submit 真正入队"]

    SUB["schedule(Notified) - 进 LIFO slot / run_queue / inject"]

    W0 --> W1 --> Q1
    Q1 -->|"是"| R1
    Q1 -->|"否"| Q2
    Q2 -->|"是"| R2
    Q2 -->|"否 Idle"| R3 --> SUB
```

三条分支里**只有最后一条（Idle 且未通知）会真正 `schedule` 入队**。效果：

- 任务**正在被 poll** 时来的 wake：只置 NOTIFIED 位，由当前 poll 结束后的 `transition_to_idle` 看到这个位再重新入队——避免一边 poll 一边又入队造成两个线程同时跑同一任务。
- 任务**已经在队列里**（NOTIFIED 已置）时来的 wake：直接跳过，不重复入队。
- 所以**对同一个任务连续 wake 多次，最多只有一次实际 enqueue**，多余的 wake 被状态位吸收。这就是"wake 幂等"的精确含义。

---

## 3.5 把所有零件拼回去

回顾 Waker 的五个要求 + 七个优化的对应关系：

```mermaid
flowchart TD
    REQ1["要求 1 类型擦除"]
    REQ2["要求 2 可 clone"]
    REQ3["要求 3 will_wake 比较"]
    REQ4["要求 4 Send + Sync"]
    REQ5["要求 5 两套语义共用接口"]

    OPT1["优化 1 RawWaker = data + vtable"]
    OPT2["优化 2 wake vs wake_by_ref 区分语义"]
    OPT3["优化 3 clone = state.ref_inc 引用计数"]
    OPT4["优化 4 静态共享 WAKER_VTABLE"]
    OPT5["优化 5 data 编码 Arc Inner 或 Header"]
    OPT6["优化 6 WakerRef ManuallyDrop 借而不取"]
    OPT7["优化 7 NOTIFIED 位让 wake 幂等"]

    REQ1 --> OPT1
    REQ2 --> OPT3
    REQ2 --> OPT2
    REQ3 --> OPT4
    REQ5 --> OPT5
    REQ4 --> OPT5
    REQ2 --> OPT6
    REQ5 --> OPT7
```

---

## 3.6 给第 2 章的 block_on 装上 Waker

第 2 章我们写到这里：

```rust
pub(crate) fn block_on<F: Future>(&mut self, f: F) -> Result<F::Output, AccessError> {
    let waker = self.waker()?;        // ← 这一行还没解释
    let mut cx = Context::from_waker(&waker);
    pin!(f);
    loop {
        if let Ready(v) = crate::task::coop::budget(|| f.as_mut().poll(&mut cx)) {
            return Ok(v);
        }
        self.park();
    }
}
```

`self.waker()` 在做的事：

```rust
pub(crate) fn waker(&self) -> Result<Waker, AccessError> {
    self.unpark().map(UnparkThread::into_waker)
}

impl UnparkThread {
    pub(crate) fn into_waker(self) -> Waker {
        unsafe {
            let raw = unparker_to_raw_waker(self.inner);   // 第 3.4 节优化 5 介绍过
            Waker::from_raw(raw)
        }
    }
}
```

把 `Arc<Inner>`（即 ParkThread 的 condvar 状态）包装成一个 `Waker`，data 指向 Arc，vtable 是 `unparker_to_raw_waker` 里那张内联常量 vtable（const-promotion 成 `'static`，见优化 5）。当 future 拿到这个 Waker 调 `wake()`，最终走到 `Inner::unpark`——把 main 线程从 `condvar.wait` 上叫醒。

注意一个容易混淆的点：这里 `Inner.state` 里的 `NOTIFIED` 是 **park 模块自己的线程状态**（`EMPTY` / `PARKED` / `NOTIFIED` 三态，见 park.rs 顶部），和任务级 `Header.state` 里那个 `NOTIFIED` 位**完全是两回事**——一个管"线程睡没睡"，一个管"任务入没入队"。两条 Waker 路径连"NOTIFIED"这个名字都撞了，但语义独立。

完整时序：

```mermaid
sequenceDiagram
    autonumber
    participant T as "main 线程 block_on 中"
    participant CPT as "CachedParkThread"
    participant W as "Waker - data Arc Inner"
    participant FUT as "用户 future"
    participant EVT as "事件源 IO timer ..."
    participant CV as "Inner condvar + state"

    T->>CPT: park.block_on(f)
    CPT->>CPT: waker = self.waker
    CPT->>FUT: poll(cx)
    FUT->>W: cx.waker.clone
    Note over W: Arc strong_count 加 1
    FUT->>EVT: 注册 cloned waker
    FUT-->>CPT: Pending

    CPT->>CV: park - 慢路径 state 设 PARKED 后 condvar wait
    Note over T: 线程进 OS wait 队列 CPU 完全空闲

    Note over EVT: 事件就绪
    EVT->>W: waker.wake - Inner::from_raw 重组 Arc
    W->>CV: state.swap NOTIFIED 加 condvar notify_one
    CV->>T: 唤醒
    T->>FUT: 重新 poll
    FUT-->>CPT: Ready(out)
    CPT-->>T: 返回 out
```

到此为止，`block_on` + Waker 这套就完全自洽了。

---

## 3.7 章末

我们解决了第三章的总问题：

> **Waker 是一根 fat pointer：data 编码"叫醒谁"、vtable 编码"如何叫醒"。Tokio 用同一个 `RawWaker` 结构同时支撑 `block_on`（data = Arc<Inner>）和任务调度（data = Header）；wake 与 wake_by_ref 区分消耗/借用语义；clone 通过引用计数避免堆分配；静态共享 vtable 让 `will_wake` 正确比较；`WakerRef` 让 poll 热路径零原子操作；NOTIFIED 位让 wake 幂等。**

但我们一直假装"`block_on` 内部用一个 future 跑就够了"。实际场景中，分享反复强调：

> "block_on 你可以在里面做两件事情：第一就是你可以跑 `tokio::spawn`，你可以去运行一个新的异步任务并且和当前的线程 detach。"

`tokio::spawn` 这个函数**没有 self、没有 Runtime 引用**——它怎么知道要把任务投到哪个 runtime？分享说"如果你在 tokio runtime 之外去调这个 `tokio::spawn`，它实际上是会直接 panic 性退出的"——这个判定怎么做？

下一章就来设计 `spawn` 怎么找到 runtime。

---

## 自检小问

1. 为什么 `Future::poll` 的 `Context` 不能持有泛型 Waker 类型？这与 async/await 状态机有什么关系？
2. `wake(self)` 和 `wake_by_ref(&self)` 都是"叫醒任务"——为什么 vtable 要同时提供两个？省一个不行吗？
3. 为什么 Tokio 所有任务必须共用同一个 `static WAKER_VTABLE`？如果每个任务都生成一份独立 vtable，`Waker::will_wake` 会出什么问题？
4. `WakerRef` 用 `ManuallyDrop<Waker>` 包装——它和直接传 `Waker` 在内存布局上有什么区别？运行时省了什么？
5. 任务对象的 `Header.state` 里有个 `NOTIFIED` 位——它的作用是让 wake 变成"幂等"。具体怎么"幂等"？多次 wake 会发生什么？
