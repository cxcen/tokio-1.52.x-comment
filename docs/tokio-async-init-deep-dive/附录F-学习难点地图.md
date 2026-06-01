# 附录 F · 学习 Tokio 的难点地图：那些反直觉的设计

> 这份附录不讲"怎么用"（那是附录 E FAQ），而是回答另一个问题：**读 Tokio 源码、理解它的设计时，哪些地方最容易卡住、最反直觉？**
>
> 每一条都按同样的结构拆：**难在哪 → 为什么这么设计 → 关键澄清**，并链回正文章节深入。
>
> 这些难点是按"初学者第一次读到时会愣住"的程度排的，不是按源码模块。如果你正在啃 Tokio 源码而某处卡住，先来这里找对应条目。
>
> **想看源码级深挖？** 本附录是"地图"（每条一段速记）。每个卡壳类型都有一份配套的**源码级详解**，带真实源码引用和更细的 mermaid：
> - 类型一 → [难点详解 1 · 概念颠覆](难点详解1-概念颠覆.md)（#1 惰性 / #2 Waker 控制反转 / #3 状态机 / #4 Pin）
> - 类型二 → [难点详解 2 · 一物多义](难点详解2-一物多义.md)（#5 三角色 / #6 类型擦除 / #7 Waker 两路径 / #8 两套指针）
> - 类型三 → [难点详解 3 · 并发诡计](难点详解3-并发诡计.md)（#9 State / #10 双段 head / #11 swap / #12 丢唤醒 / #13 JOIN_WAKER）
> - 类型四 → [难点详解 4 · 隐形机制](难点详解4-隐形机制.md)（#14 CONTEXT / #15 coop / #16 main≠worker / #17 Driver / #18 LIFO）

---

## 速览：难点按"卡壳类型"分组

```mermaid
flowchart TB
    subgraph T1["类型一 概念颠覆 - 和直觉相反"]
        A1["1 Future 是惰性的 不 poll 就什么都不发生"]
        A2["2 是 future 把 Waker 交出去 不是 runtime 来拉"]
        A3["3 async fn 编译成状态机 不是协程"]
        A4["4 Pin 到底在防什么"]
    end

    subgraph T2["类型二 一物多义 - 同一个东西多重身份"]
        B1["5 一个任务三个角色 + 引用计数从 3 开始"]
        B2["6 一个 Header 指针 + vtable 擦掉所有类型"]
        B3["7 Waker 的两条实现路径"]
        B4["8 同一任务同时在 OwnedTasks 和调度队列"]
    end

    subgraph T3["类型三 并发诡计 - 用位运算/乐观锁省同步"]
        C1["9 State 把 6 个状态位 + 引用计数塞进一个原子整数"]
        C2["10 run_queue 的双段 head 乐观锁"]
        C3["11 unpark 用 swap 不用 CAS"]
        C4["12 丢唤醒窗口 与 先 lock 再 CAS"]
        C5["13 JOIN_WAKER 位的四态访问协议"]
    end

    subgraph T4["类型四 隐形机制 - 看不见但一直在起作用"]
        D1["14 thread_local CONTEXT 凭空找到 runtime"]
        D2["15 coop budget 偷偷限制 poll 次数"]
        D3["16 main 不是 worker 这条边界"]
        D4["17 Driver 互斥 - 谁来 epoll"]
        D5["18 LIFO ping-pong 防饥饿"]
    end

    T1 --> T2 --> T3 --> T4
```

---

## 类型一：概念颠覆——和直觉相反的根基

这一类是**学异步本身**的难点，不限于 Tokio，但 Tokio 的实现把它们具象化了。卡在这里，后面全看不懂。

### 难点 1：Future 是惰性的——不 poll 就什么都不发生

**难在哪**：从同步世界来的人默认"调用一个函数它就执行了"。但 `let fut = async { do_something() };` **什么都没发生**——`do_something` 一行都没跑。直到有人 `.await` 或 runtime `poll` 它，代码才动。

最经典的翻车：

```rust
async fn send_request() { /* 发网络请求 */ }

// ❌ 以为请求发出去了
send_request();   // 编译器警告 unused，实际啥也没干

// ✅ 必须 await 或 spawn
send_request().await;
```

**为什么这么设计**：惰性是"零成本抽象"的前提。一个 `async fn` 编译成一个状态机结构体，构造它（创建 future）只是填了初始字段，不碰任何逻辑。这让组合子（`select!`、`join!`、`timeout`）能在不实际执行的前提下**先组装再统一驱动**，并且任何一个 future 都可以被丢弃而不留副作用（取消即 drop）。如果 future 一创建就跑，取消就无从谈起。

**关键澄清**：`tokio::spawn(fut)` 之所以"立刻开始跑"，不是因为 future 不惰性，而是因为 spawn 把它交给了调度器、调度器会去 poll 它。惰性没变，只是"谁来 poll"换人了。**详见第 2 章。**

### 难点 2：是 future 把"叫醒能力"交出去，不是 runtime 主动来拉

**难在哪**：直觉是"runtime 像 OS 调度器一样，轮询所有任务看谁能跑"。错。Tokio **从不主动轮询**一个 Pending 的任务。是任务自己在 `poll` 返回 `Pending` 之前，把 `Waker`（一张"回头叫我"的名片）**注册**到它正在等的事件源（IO、timer、channel）上。事件就绪时，事件源拿这张名片 `wake()`，任务才重新入队。

```mermaid
sequenceDiagram
    autonumber
    participant T as "任务 future"
    participant EV as "事件源 IO/timer/channel"
    participant RT as "runtime 调度器"

    RT->>T: poll(cx)
    T->>EV: 把 cx.waker() 注册进来 我等你
    T-->>RT: 返回 Pending
    Note over RT: runtime 不再管这个任务 去跑别的
    Note over RT: 关键 runtime 没有 任务列表 在轮询

    EV->>EV: 事件就绪
    EV->>RT: 用刚才那张 Waker 名片 wake
    RT->>T: 重新入队 再 poll
```

**为什么这么设计**：因为 runtime **不可能知道**一个任意 future 在等什么——它可能等 socket、等定时器、等另一个任务的锁。让 future 自己注册 Waker，把"我在等什么"这个知识留在最了解它的地方。runtime 只提供一个通用的"被叫醒后重新入队"的回调。这是**控制反转**：不是 runtime 拉，是 future 推。

**关键澄清**：这解释了为什么"忘记保存 Waker"或"保存了旧 Waker"会导致任务永久挂起——没人会来叫它。**详见第 3 章。**

### 难点 3：`async fn` 编译成状态机，不是协程/绿色线程

**难在哪**：很多人以为 `async fn` 里有个"魔法栈"能随时挂起恢复。实际上编译器把每个 `async fn` 重写成一个**enum 状态机**：每个 `.await` 点是一个状态，await 之间的局部变量被提升为 enum 变体的字段。`poll` 一次 = 从当前状态推进到下一个 await 点。

这直接解释了三个否则莫名其妙的现象：
- **future 有大小**（`size_of` 不为零），且大小 = 所有 await 点局部变量的最大集合。`select!` 分支多、跨 await 的大对象，都会让 future 膨胀（附录 E Q10）。
- **没有独立的栈**——所以"栈溢出"在深度递归 async 里表现不同。
- **跨 await 持有 `!Send` 类型会让整个 future `!Send`**——因为那个类型变成了状态机的字段。

**为什么这么设计**：无栈协程（状态机）相比有栈协程（绿色线程），不需要为每个任务预留一整块栈内存，单机能开几百万个任务。代价是实现复杂度全压给编译器和 `Pin`。

**关键澄清**：你写的 `async { a().await; b().await; }` ≈ 编译器生成的 `enum { Start, AfterA, AfterB, Done }` + 一个 `poll` 大 match。理解这一点，难点 4（Pin）就顺理成章了。

### 难点 4：`Pin` 到底在防什么

**难在哪**：`Pin<&mut F>` 是劝退重灾区。问题在于："为什么 future 不能移动？"

答案藏在难点 3 里：状态机的字段之间可能有**自引用**。比如 `async { let x = 5; let r = &x; foo(r).await; }`——状态机里同时存了 `x` 和指向 `x` 的引用 `r`。如果这个 future 在内存里被 move 到别处，`x` 的地址变了，但 `r` 还指向旧地址——**悬垂指针**。

```mermaid
flowchart LR
    subgraph BEFORE["future 在地址 0x1000"]
        X1["x = 5 在 0x1000"]
        R1["r = &x 指向 0x1000"]
    end
    subgraph AFTER["move 到 0x2000 后"]
        X2["x = 5 现在在 0x2000"]
        R2["r 仍指向 0x1000 ← 悬垂"]
    end
    BEFORE -->|"如果允许 move"| AFTER
    note["Pin 的唯一职责 一旦 future 开始被 poll 就保证它的内存地址不再改变 <br/> 让自引用指针始终有效"]
    AFTER -.-> note
```

**为什么这么设计**：Rust 默认所有类型可自由 move（move 语义是语言根基）。但自引用 future 不能 move。`Pin` 是一个**类型层面的封印**：把一个值 `Pin` 住，就承诺"我不会再给你 `&mut` 让你 move 它"（除非该类型 `Unpin`）。它不是运行时机制，是编译期契约。

**关键澄清**：你几乎从不需要手写 `Pin` 逻辑——`tokio::pin!`、`Box::pin`、`.await` 都替你处理了。但**读源码时**到处是 `Pin<&mut T>`，知道它"只是在防 move、保护自引用"就够了。Tokio 任务的 future 被 pin 在堆上的 `Cell` 里（永不 move），正是为了满足这个契约。**详见第 2 章 + 第 5 章任务对象布局。**

---

## 类型二：一物多义——同一个东西的多重身份

这一类的难点是 Tokio 特有的：**为了省内存和省间接层，一个对象/指针被赋予了多重身份**。不理清身份就会看晕。

### 难点 5：一个任务三个角色，引用计数从 3 开始

**难在哪**：第一次看到 `INITIAL_STATE = REF_ONE * 3 | ...`（`task/state.rs:84`）会困惑——为什么新任务的引用计数是 **3** 不是 1？

因为一个任务对象（堆上的 `Cell<T,S>`）一出生就被**三个角色**同时持有：

```mermaid
flowchart TB
    TASK["新建任务 ref_count = 3"]
    TASK --> R1["Task&lt;S&gt; - OwnedTasks 持有 用于 shutdown"]
    TASK --> R2["Notified&lt;S&gt; - 进调度队列 等着被 poll"]
    TASK --> R3["JoinHandle - 用户拿到 等结果"]
    note["三份引用 谁都不知道别人何时释放 <br/> 所以引用计数是它们的最大公约数管理方式 <br/> 任意一份归零不影响其他 全部归零才释放内存"]
    TASK -.-> note
```

**为什么这么设计**：这三个角色生命周期完全独立——`Notified` 被 poll 后可能消失，`JoinHandle` 可能被用户提前 drop，`Task`（OwnedTasks 那份）活到任务彻底完成。三者没有主从关系，引用计数是唯一能正确管理"最后一个走的人关灯"的机制。

**关键澄清**：引用计数和"状态位"挤在同一个原子整数里（见难点 9）。`spawn` 一个任务的初始状态还带 `JOIN_INTEREST`（有人要结果）和 `NOTIFIED`（已入队待跑）。**详见第 5 章 5.1。**

### 难点 6：一个 `Header` 指针 + vtable，擦掉所有具体类型

**难在哪**：`tokio::spawn` 能接受**任意** `Future` 类型，但调度队列、Waker、JoinHandle 内部却只存一个 `NonNull<Header>`（裸指针）。具体的 `T`（future 类型）和 `S`（调度器类型）哪去了？

被 **vtable 擦除**了。任务对象 `Cell<T,S>` 用 `#[repr(C)]` 保证 `Header` 是第一个字段，所以 `*mut Cell<T,S>` 可以**零偏移**转成 `*mut Header`。`Header` 里有个 `vtable: &'static Vtable`，存着 `poll::<T,S>`、`drop::<T,S>`、`schedule` 等具体类型的函数指针。需要进入具体逻辑时，通过 vtable 调用 + 偏移量还原回 `Cell<T,S>`。

```mermaid
flowchart LR
    HANDLE["调度器/Waker/JoinHandle - 都只存 NonNull&lt;Header&gt;"]
    HANDLE --> HEADER["Header 零偏移 = Cell 起始"]
    HEADER --> VT["vtable - poll/drop/schedule 函数指针"]
    VT -->|"调用时还原具体类型"| CELL["Cell&lt;T,S&gt; 完整任务"]
    note["类型擦除靠 vtable 不靠泛型单态化传播 <br/> 否则 调度器代码要为每种 future 类型生成一份 代码爆炸"]
    HANDLE -.-> note
```

**为什么这么设计**：如果调度器对每种 future 类型单态化，几千个 `async fn` 就有几千份调度器代码，二进制爆炸。用 `Header` 指针 + vtable，调度器代码**只有一份**，对所有任务通用。这是手卷的"trait object"，但比 `dyn Future` 更紧凑（一个指针 + 一张静态表，不是胖指针）。

**关键澄清**：这和难点 7（Waker 的 vtable）、难点 9（State）是同一种"用一个指针 + 一张表/一个整数压缩信息"的哲学。**详见第 5 章任务对象物理布局 + 第 3 章。**

### 难点 7：Waker 有两条完全不同的实现路径

**难在哪**：读 `RawWakerVTable` 时会发现 Tokio 里 Waker 不止一种实现。`wake()` 到底干什么，取决于这个 Waker 是谁造的：

| 场景 | data 指针指向 | `wake()` 实际做什么 |
|------|--------------|---------------------|
| `block_on` 阻塞驱动 | `Arc<park::Inner>` | `unpark` 唤醒**那个被 park 的线程** |
| 任务调度 | `*const Header`（任务） | `Schedule::schedule(task)` **把任务重新入队** |

同样叫 `wake()`，一个叫醒线程，一个把任务塞回队列——完全不同的两件事，靠 vtable 区分。

**为什么这么设计**：`block_on` 场景下"被等的东西"是一个线程（main 卡在 `block_on` 里睡着了），叫醒它就是 `unpark`；而一个 spawn 出来的任务被 wake 时，没有线程在专门等它，正确动作是把它放回调度队列让任意 worker 拣起来。`Waker` 是统一抽象，但两种角色的"叫醒"语义天然不同。

**关键澄清**：这就是为什么 `Waker` 必须是 vtable 驱动而不是写死一个函数——同一个 `poll(cx)` 接口，`cx.waker()` 拿到的可能是任意一种。**详见第 3 章 3.4。**

### 难点 8：同一个任务同时在 OwnedTasks 和调度队列里

**难在哪**：任务既"挂在 OwnedTasks 链表上"（所有权），又"排在 inject/run_queue 里"（调度）。如果两个都是侵入式链表，都要用任务身上的 `next` 指针——不就冲突了？

不冲突。因为任务对象里有**两套独立的指针字段**：
- `Header.queue_next`（一个 next）→ inject **单**链表借这个
- `Trailer.owned`（一对 prev+next）→ OwnedTasks **双**链表借这个

而 run_queue 干脆**不碰**任务的指针——它把 `Notified` 句柄按值拷进环形数组的槽位。

**为什么这么设计**：所有权维度和调度维度是两条独立的生命周期（任务反复进出调度队列，但只挂一次 OwnedTasks）。物理上预留两套指针，让两个维度互不干扰。

**关键澄清**：这是 [第 5b 章](05b-三种任务容器的物理与逻辑布局.md) 的核心。如果你被"一个任务怎么同时进两个容器"卡住，那一整章就是为这个问题写的。

---

## 类型三：并发诡计——用位运算和乐观锁省掉同步

这一类是 Tokio **性能魔法**最密集的地方，也是最难读的无锁代码。难点在于：它们都在"用一个原子操作完成本该多步的事"。

### 难点 9：`State` 把 6 个状态位 + 引用计数塞进一个原子整数

**难在哪**：`task/state.rs` 里一个 `AtomicUsize` 同时编码了生命周期、调度、join、取消状态**和**引用计数：

```rust
const RUNNING:       usize = 0b0001;   // 正在被 poll
const COMPLETE:      usize = 0b0010;   // 已完成
const NOTIFIED:      usize = 0b0100;   // 已入队待跑
const JOIN_INTEREST: usize = 0b1000;   // 有 JoinHandle 等结果
const JOIN_WAKER:    usize = 0b10000;  // JoinHandle 的 waker 已注册
const CANCELLED:     usize = 0b100000; // 被取消
// 高位全部是引用计数
const REF_ONE: usize = 1 << REF_COUNT_SHIFT;
```

**为什么这么设计**：任务的状态转换经常要"同时改好几件事"——比如 wake 一个任务：要么设 `NOTIFIED` 位**且**引用计数 +1（成功入队），要么发现已经 `NOTIFIED` 就放弃。如果状态位和引用计数是分开的原子变量，这个"检查+设置"就不是原子的，会出现竞态。塞进一个整数，一次 CAS 就能原子地完成"读旧状态→判断→改多个位+改计数"。

**关键澄清**：`NOTIFIED` 位是理解"为什么多次 wake 不会重复入队"的钥匙——一个任务最多有一份 `Notified`，第二次 wake 看到 `NOTIFIED` 已置位就直接返回。**详见第 3 章 7.7 节关于 NOTIFIED。**

### 难点 10：run_queue 的双段 head——一个 u64 装两个游标做乐观锁

**难在哪**：本地队列的 `head` 是一个 `AtomicU64`，高 32 位是 `steal`、低 32 位是 `real`。本 worker pop 推进 `real`，窃取者声明时移动 `real` 但保持 `steal` 不动，制造 `steal != real` 的"占用中"状态。

```mermaid
flowchart TB
    HEAD["head: AtomicU64"]
    HEAD --> HI["高32位 steal - 窃取声明起点"]
    HEAD --> LO["低32位 real - 本地真实头"]
    ST1["steal == real - 无人窃取"]
    ST2["steal != real - 有窃取者声明了一段 别人跳过"]
    HI --> ST1
    HI --> ST2
    note["两阶段 CAS <br/> 阶段1 只动 real 制造 steal≠real 占位 <br/> 阶段2 任务搬完 把 steal 追平 real 释放 <br/> 全程零 mutex"]
    HEAD -.-> note
```

**为什么这么设计**：本地队列要同时支持"本 worker 无锁 pop"和"其他 worker 并发 steal 一半"。用 mutex 会拖慢热路径。双段编码让"声明一批任务归我搬"和"搬运中防止别人插手"这个两步操作，靠一个原子变量的乐观锁完成。判满时还必须用 `steal` 而非 `real`，否则会高估可写空间、覆盖正在被搬的任务。

**关键澄清**：这是全 Tokio 最精巧的无锁结构之一。读不懂细节没关系，记住三件事：①写 tail 的永远只有一个线程（所以 tail 能 `unsync_load`）；②head 的所有修改走 CAS 重试；③steal 偷的是"当前任务数的一半"，不是固定值。**详见第 5 章 5.4 优化 1 + 优化 6。**

### 难点 11：`unpark` 用 `swap` 而不是 `CAS`

**难在哪**：park/unpark 状态机里，`unpark` 改状态用的是 `swap(NOTIFIED)` 而不是 `compare_exchange`。初看觉得"不检查旧值不会出错吗"？

**为什么这么设计**：恰恰相反，`swap` 是为了**保证 Release 写一定发生**。`unpark` 的语义是"无论当前什么状态，都强制置为 NOTIFIED 并发布我之前的所有写入"。如果用 CAS，CAS 失败时那次 Release 写就没发生，可能丢掉内存可见性保证。`swap` 无条件成功，Release 语义稳稳生效。

**关键澄清**：这是个微妙的内存序技巧——选 swap 不是图方便，是为了正确性。**详见第 2 章 2.4 + 第 7 章。**

### 难点 12：丢唤醒窗口——为什么必须"先 lock 再 CAS state"

**难在哪**：park_condvar 的代码顺序很讲究：必须先 `mutex.lock()` 再检查/修改 state，再 `condvar.wait`。换个顺序就有 bug。

经典的丢唤醒（lost wakeup）：

```mermaid
sequenceDiagram
    autonumber
    participant P as "要 park 的线程"
    participant U as "要 unpark 的线程"
    Note over P,U: ❌ 错误顺序
    P->>P: 检查 state = EMPTY 决定要睡
    U->>U: 设 state = NOTIFIED
    U->>U: condvar.notify 但没人在 wait 信号丢了
    P->>P: condvar.wait ← 永远醒不来
```

**为什么这么设计**：正确顺序（先 lock 再判断 state 再 wait）让"检查状态"和"进入等待"在同一个临界区里原子完成。unpark 方要 notify 也得先拿同一把锁，于是要么在 park 方 wait 之前改了 state（park 方看到 NOTIFIED 不睡），要么在 wait 之后 notify（信号不丢）。锁把这个 TOCTOU 窗口堵死了。

**关键澄清**：这是所有 condvar 编程的通用陷阱，不是 Tokio 独有。但 Tokio 的三态/四态 parker 把它玩到了极致。**详见第 2 章 2.4 + 第 7 章。**

### 难点 13：`JOIN_WAKER` 位的四态访问协议

**难在哪**：`Trailer.waker`（JoinHandle 等结果用的 Waker）这个字段，谁能读、谁能写，取决于 `JOIN_WAKER` 和 `COMPLETE` 两个位的组合，有**四种**情况（`core.rs:370` 附近）：

| JOIN_WAKER | COMPLETE | 谁有权访问 waker 字段 |
|:---:|:---:|---|
| 0 | - | JoinHandle 独占写 |
| 1 | 0 | JoinHandle 共享读（`will_wake` 优化用） |
| 1 | 1 | 完成任务的线程可读并唤醒 JoinHandle |
| INTEREST=0 | 1 | runtime 独占清理 waker |

**为什么这么设计**：这个字段被两方并发访问——JoinHandle 想注册/更新它的 waker，任务完成时 runtime 想读它来唤醒 JoinHandle。没有锁，全靠状态位划分"此刻谁有权碰这个字段"。位的转换用 CAS 串行化，保证任意时刻只有一方有访问权。

**关键澄清**：这是 Tokio 里最烧脑的访问协议之一。普通学习者**不需要**完全吃透每个转换，但要理解它的设计动机：用状态位代替锁，把"字段所有权"编码进原子状态。**详见 task/mod.rs 模块注释 + 附录 C。**

---

## 类型四：隐形机制——看不见但一直在起作用

这一类难点的共同点：**代码里没有显式调用，但它一直在背后运作**，不知道它存在就会对某些行为完全摸不着头脑。

### 难点 14：`thread_local CONTEXT`——`tokio::spawn` 凭空找到 runtime

**难在哪**：`tokio::spawn(fut)` 没有 `&self`、没有 `&Runtime` 参数，它怎么知道要 spawn 到哪个 runtime？

靠**线程局部变量** `CONTEXT`。每个被 runtime "进入"过的线程（worker 线程、调用 `block_on` 的线程、调了 `Handle::enter()` 的线程）的 TLS 里都存了当前 runtime 的 `Handle`。`spawn` 读这个 TLS 拿到 Handle。普通线程没进入过 runtime，TLS 是空的，`spawn` 就 panic。

```mermaid
flowchart LR
    SPAWN["tokio spawn(fut) 无参数"]
    SPAWN --> TLS["读 thread_local CONTEXT.current"]
    TLS --> Y["有 Handle - 投递到那个 runtime"]
    TLS --> N["空 - panic: 不在 runtime 上下文里"]
    note["enter_runtime 在 block_on 和每个 worker 入口都调用 <br/> 把 Handle 塞进 TLS - 离开时 RAII guard 还原"]
    TLS -.-> note
```

**为什么这么设计**：备选方案是全局静态 `RUNTIME` 或要求用户到处传 `Handle`。前者不支持多 runtime（测试隔离、嵌套）；后者让库代码极其难写。TLS 天然支持"每线程一份 + 嵌套覆盖 + 自动还原"。

**关键澄清**：这解释了一大批 panic——"普通 `std::thread` 里调 `tokio::spawn`""runtime drop 后还用 Handle"。它们都是 TLS 里没有（或不该有）Handle。**详见第 4 章。**

### 难点 15：coop budget——任务被偷偷限制了 poll 次数

**难在哪**：你的任务在一个 `loop { something.await }` 里疯狂收消息，跑着跑着突然"主动让出"了一次，即使消息还没收完。没人写过让出代码，谁干的？

是**协作式调度预算**（coop budget，`task/coop/mod.rs`）。每个任务每次被调度有一个初始预算（128）。Tokio 的资源类型（channel recv、socket read 等）每次成功操作都偷偷扣 1。预算耗尽时，即使数据还就绪，操作也会**假装返回 Pending**（但立刻重新 wake 自己），强制让出 worker。

```rust
const fn initial() -> Budget {
    Budget(Some(128))   // 每次调度给 128 点预算
}
```

**为什么这么设计**：防止一个"永远有活干"的任务（比如一个高流量的 channel 接收循环）霸占 worker，把同 worker 上其他任务饿死。没有 coop，一个忙任务可以让整个 worker 上的其他任务永远跑不到。

**关键澄清**：这就是为什么有时任务行为看起来"莫名让出"。要关掉它（极少需要）用 `tokio::task::unconstrained`。它和 LIFO 的 `MAX_LIFO_POLLS_PER_TICK`（难点 18）是两道独立的防饥饿闸。**详见第 5 章 5.4 优化 4（run_task 里检查 `has_budget_remaining`）。**

### 难点 16：`main` 不是 worker——这条边界解释一半的性能问题

**难在哪**：在 `#[tokio::main]` 的 multi_thread 模式下，`main` 函数体（根 future）**不在任何 worker 线程上跑**。它在调用 `block_on` 的那个线程（main 线程）上跑，而 main 线程**不是**调度器的成员。

这意味着：在 main 的根 future 里写的热循环（`loop { accept().await; spawn(...) }`），每次 `accept` 就绪要唤醒 main，都是一次**跨线程**唤醒（worker → main），走 inject + condvar，比同 worker 的 LIFO 接力慢一个数量级。

```mermaid
flowchart TB
    subgraph BAD["反模式 热循环在 block_on 的根 future"]
        M["main 线程 非 worker"]
        W["worker 线程"]
        W -->|"每次 wake 跨线程 mutex+condvar μs 级"| M
    end
    subgraph GOOD["正模式 热循环 spawn 出去"]
        WK["worker 线程"]
        WK -->|"同 worker LIFO 接力 ~50ns"| WK
    end
    note["main ≠ worker 是 Tokio 最重要的工程边界 <br/> 把 等结果 留给 main 把 干活 spawn 给 worker"]
    BAD -.-> note
```

**为什么这么设计**：`block_on` 的设计目标是"在任意线程上同步驱动一个 future 直到完成"，它不需要那个线程是 worker。让 main 也变成 worker 会破坏 `block_on` 的通用性（它也能在普通线程上用）。代价就是这条容易踩的性能边界。

**关键澄清**：这是分享反复强调"热任务放 spawn 不放 block_on"的物理根因。**详见第 8 章。**

### 难点 17：Driver 互斥——谁负责 epoll，怎么轮换

**难在哪**：N 个 worker 都没活干要睡觉时，IO 事件谁来 `epoll_wait`？如果都睡了，IO 永远不就绪，死锁。如果专设一个 IO 线程，浪费一个核还要传任务。

Tokio 的解法：整个 runtime **共享一个 Driver**，用 `TryLock<Driver>` 包着。worker 要 park 时**先抢 driver 锁**：
- 抢到的那个 worker 成为临时"IO 调度者"，钻进 `mio::Poll::poll` 阻塞等 IO（同时也在睡，但睡在 epoll 上）。
- 没抢到的 worker 退化到普通 condvar 睡眠。
- 抢到 driver 的 worker 被唤醒方式也不同：写 eventfd 让 epoll 返回，而不是 condvar.notify。

**为什么这么设计**：让"睡觉"和"守 IO"合二为一——反正要睡，不如睡在 epoll 上顺便守着 IO。谁醒着谁守，不需要专职线程。这是 worker 数量 = 守 IO 能力的弹性设计。

**关键澄清**：这就是 parker 为什么是**四态**（EMPTY/PARKED_CONDVAR/PARKED_DRIVER/NOTIFIED）而不是两态——必须区分"睡在 condvar 上"和"睡在 epoll 上"，因为唤醒方式不同。**详见第 7 章。**

### 难点 18：LIFO ping-pong 饥饿与 `MAX_LIFO_POLLS_PER_TICK`

**难在哪**：`lifo_slot` 单格优先槽让"刚被唤醒的任务立刻接力执行"（缓存热）。但若任务 A 唤醒 B、B 又唤醒 A，会形成 A↔B 内联接力的死循环，run_queue 里其他任务永远跑不到。

Tokio 设了个计数闸：连续走 lifo_slot 接力 3 次（`MAX_LIFO_POLLS_PER_TICK = 3`）后，临时**关掉** lifo_slot，强制后续任务进 run_queue（公开可偷、排队公平）。下一轮从 park 返回时再开启。

**为什么这么设计**：LIFO 接力是性能优化（省入队出队 + 缓存热），但不能无限。3 次是"享受局部性收益"和"不饿死其他任务"之间的折中。它和 coop budget（难点 15）是两道独立的闸：coop 防单任务霸占，LIFO 计数防两任务互相霸占。

**关键澄清**：注意它不是"立刻跳出循环"，而是"关掉开关让后续任务改道",ping-pong 自然断开。**详见第 5 章 5.4 优化 4。**

---

## 难点之间的依赖关系

这些难点不是孤立的，理解顺序很重要——前面的没通，后面的看不懂：

```mermaid
flowchart TD
    F1["惰性 Future #1"]
    F3["状态机 #3"]
    F4["Pin #4"]
    F2["Waker 控制反转 #2"]
    F6["Header + vtable 类型擦除 #6"]
    F5["三角色 ref=3 #5"]
    F9["State 位域 #9"]
    F7["Waker 两条路径 #7"]
    F8["两套指针 #8"]
    F10["双段 head #10"]
    F14["thread_local #14"]
    F16["main≠worker #16"]
    F17["Driver 互斥 #17"]

    F1 --> F3 --> F4
    F1 --> F2 --> F7
    F3 --> F6 --> F5 --> F9
    F6 --> F7
    F5 --> F8
    F8 --> F10
    F2 --> F14 --> F16
    F16 --> F17

    note["建议学习顺序 先吃透 类型一概念颠覆 #1-4 <br/> 再看 类型二身份 #5-8 <br/> 类型三四 可按需查阅 不必一次啃完"]
    F4 -.-> note
```

---

## 一句话索引：卡在哪 → 看哪条

| 你卡在这个现象 | 看难点 | 链回 |
|---------------|:---:|------|
| "我调了 async fn 怎么没执行" | #1 | 第 2 章 |
| "runtime 怎么知道任务能跑了" | #2 | 第 3 章 |
| "future 为什么有大小 / 为什么 !Send" | #3 | 第 2 章 |
| "Pin 到底防什么" | #4 | 第 2、5 章 |
| "引用计数为什么从 3 开始" | #5 | 第 5 章 |
| "具体 future 类型哪去了" | #6 | 第 3、5 章 |
| "wake 到底做什么" | #7 | 第 3 章 |
| "一个任务怎么同时在两个容器" | #8 | 第 5b 章 |
| "一个原子整数怎么编码这么多东西" | #9 | 第 3 章 |
| "本地队列的无锁 steal 怎么做到的" | #10 | 第 5 章 |
| "unpark 为什么用 swap" | #11 | 第 2、7 章 |
| "park/unpark 顺序为什么这么讲究" | #12 | 第 2、7 章 |
| "JoinHandle 的 waker 谁管" | #13 | 附录 C |
| "spawn 没参数怎么找到 runtime" | #14 | 第 4 章 |
| "任务为什么会莫名让出" | #15 | 第 5 章 |
| "为什么热循环不能写在 main 里" | #16 | 第 8 章 |
| "全睡了谁守 IO" | #17 | 第 7 章 |
| "lifo_slot 会不会饿死别人" | #18 | 第 5 章 |

---

## 给学习者的三条总建议

1. **先理解"惰性 + 状态机 + Waker 控制反转"这三件事**（难点 1/2/3），它们是整个异步模型的地基。地基不稳，看调度器细节全是天书。

2. **遇到无锁代码（难点 9-13）不要硬啃每一行内存序**。先理解它"想原子地完成什么操作"，再看它用什么技巧（位域 / 双段编码 / swap / 状态位代替锁）压缩同步成本。Tokio 的无锁代码几乎都是"用一个原子操作完成本该多步的事"。

3. **隐形机制（难点 14-18）要专门记住它们的存在**。它们不在你的代码里显式出现，但解释了大量"为什么会这样"的困惑。知道 coop budget、main≠worker、Driver 互斥这些东西在背后跑，调试时才不会抓瞎。

> 这份难点地图是"逆向"的——它假设你已经在读源码、已经卡住了。如果你还没开始，建议先顺着第 1→8 章走一遍，再回来用这份地图查漏补缺。
