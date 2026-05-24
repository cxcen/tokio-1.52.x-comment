# 第 2 章 · 怎么"阻塞地"跑一个 Future

> **上一章我们卡在哪**：宏展开的核心调用是 `rt.block_on(body)`。`block_on` 到底"block"了什么？
> **这一章要解决的问题**：手上有一个 future，怎么让当前线程"卡在这里"直到它返回 Ready？

---

## 30 秒预览

这一章会说清三件事：

1. **future 是一个状态机**——`poll` 一次推进一步；`Pending` 表示"没好"，`Ready` 表示"好了"。
2. `block_on` 的本质是 `loop { poll(); if Pending { 真睡一觉等叫醒 } }`——核心难点在"怎么睡得既省 CPU 又不丢信号"。
3. Tokio 用 **三态机 + Mutex + Condvar** 实现"按需唤醒"——并用一招 `mutex.lock + 立即 drop` 堵住经典的"丢唤醒窗口"。

读完之后你会知道：为什么不能用 `thread::yield_now`、condvar 为什么会丢信号、`BlockingRegionGuard` 为什么存在。

---

## 2.1 提出问题

经过第 1 章的宏展开，我们站在这一行：

```rust
return Builder::new_multi_thread()
    .enable_all()
    .build()
    .expect("Failed building the Runtime")
    .block_on(body);
```

宏帮我们把 `async fn main` 变成了一个 future，现在交给 `block_on` 去跑。问题是：

> **`block_on` 到底要怎么把这个 future 跑完？**

### 一点小背景：future 是个状态机

回顾 Rust 的 `Future` 定义：

```rust
pub trait Future {
    type Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output>;
}

pub enum Poll<T> {
    Ready(T),
    Pending,
}
```

通俗讲，**future 就是一个"还在跑的任务"**。你"戳"它一下（`poll`），它要么说"我好了，结果是 X"（`Ready`），要么说"我还在等某个事件"（`Pending`）。

一个极简的 timer future 内部状态机：

```mermaid
stateDiagram-v2
    state "Init 还没注册 timer" as INIT
    state "Waiting 已注册 timer 等到期" as WAIT
    state "Done 已到期" as DONE

    [*] --> INIT
    INIT --> WAIT : 首次 poll - 把 cx.waker 注册到时间轮 返回 Pending
    WAIT --> WAIT : 再次 poll - 还没到期 返回 Pending
    WAIT --> DONE : timer 到期 调 waker.wake
    DONE --> [*] : 下次 poll - 返回 Ready
```

注意：**两次 `poll` 之间的"等"**——future 不会自己定时唤醒自己。它依靠**外部事件源**（时间轮、IO driver 等）在事件就绪时调 `waker.wake()`，让 runtime 重新 poll 它。

`block_on` 的工作就是反复 poll 这个根 future，直到 Ready，**期间当前线程不能继续做别的事**——这就是 "block" 的含义。

听起来非常直接。但魔鬼藏在"反复 poll"的细节里。

---

## 2.2 朴素思路

最朴素的 `block_on` 三行就能写出来：

```rust
fn block_on_naive<F: Future>(future: F) -> F::Output {
    pin!(future);
    let waker = noop_waker();        // 先用一个什么也不做的 waker 占位
    let mut cx = Context::from_waker(&waker);
    loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(v) => return v,
            Poll::Pending  => {
                // ⚠️ 这里要做什么？
            }
        }
    }
}
```

整个故事的核心就是空缺那一行：**Pending 时怎么办？**

分享里有一句精准的提示：

> "如果一个 future 它返回 pending，说明它实际上正在等待某个事件的发生。如果是 timer 的话，那么它实际上正在等的事情就是等 timer 过期；如果他正在读 socket 的话，它实际上就是在等对端的那个数据发过来。"

future 自己知道在等什么，但 `block_on` 看不到 future 内部——它只看到 `Pending` 这个返回值。**`block_on` 该怎么办？**

---

## 2.3 朴素方案的具体问题

朴素方案在那个 `Pending` 分支撞上五个层层递进的问题：

```mermaid
flowchart TD
    NA["朴素方案 - loop poll Pending 怎么办"]

    Q1["问题 1 Pending 时的几个候选方案各有什么代价"]
    Q2["问题 2 选 真阻塞 之后 谁来叫醒线程"]
    Q3["问题 3 用什么 OS 原语来真阻塞"]
    Q4["问题 4 如果叫醒先于阻塞到达 怎么不丢信号"]
    Q5["问题 5 每次 block_on 都新建一份状态吗 太浪费"]

    NA --> Q1 --> Q2 --> Q3 --> Q4 --> Q5
```

### 问题 1：Pending 时的三个候选方案

如果不知道事件什么时候来，`block_on` 在 Pending 时有三种"等"的策略：

```mermaid
flowchart TD
    P["loop { poll(); if Pending then ? }"]

    P --> C1["候选 A 死循环 - 立即再 poll"]
    P --> C2["候选 B thread::yield_now - 让 OS 调度别人"]
    P --> C3["候选 C 真阻塞 - 把线程挂起 等事件叫醒"]

    C1 --> R1["CPU 100% - 进程全程跑满"]
    C2 --> R2["CPU 仍然占用 - OS 切回来还得继续轮询 - 事件何时来仍是猜"]
    C3 --> R3["CPU 完全空闲 - 但需要 叫醒 机制"]
```

分享原话非常精准：

> "yield 并不是告诉操作系统我正在等待什么事件。yield 的意思只是说你先去调度别人，等你回过神来再调度给我。"

意思是 `yield_now` 治标不治本：CPU 不真闲，事件来没来仍要靠轮询猜。唯一可接受的方案是 **C：真阻塞 + 事件叫醒**。

### 问题 2：谁来叫醒线程？

真阻塞意味着当前线程进入"睡眠"状态，OS 不再调度它。**那谁负责把它叫醒？**

```mermaid
flowchart LR
    Q["真阻塞了 谁来叫醒"]

    Q --> O1["future 自己叫"]
    Q --> O2["runtime 写死回调"]
    Q --> O3["future 把 叫醒函数 传出去"]

    O1 --> N1["future 不知道 OS 怎么挂线程 - 也跨不了线程"]
    O2 --> N2["runtime 不知道 future 在等什么 - 没法判断 现在 该叫醒了"]
    O3 --> N3["唯一可行的设计 - 但叫醒函数 长什么样"]
```

正确答案是 O3：**future 在 poll 时拿到一个"叫醒函数"，future 自己把它注册到事件源（IO/timer/channel）上**。事件就绪时事件源调用那个函数，把线程叫醒。

这个"叫醒函数"在 Rust 标准库里叫 **Waker**——但 Waker 本身的设计有一连串细节，那是第 3 章的内容。本章先假设我们已经有一个**能用的 Waker**，只关心"真阻塞"这一侧怎么实现。

### 问题 3：用什么 OS 原语真阻塞？

候选有几个：

| 原语 | 行为 | 问题 |
|------|------|------|
| `std::thread::park()` | 把当前线程挂起，等 `unpark` 叫醒 | 跨线程 ✓，但需要 `Thread` handle |
| `std::sync::Condvar::wait` | 在条件变量上等待，配 `notify_one` 叫醒 | 跨线程 ✓，但有"丢唤醒窗口" |
| `epoll_wait` / `kqueue` | 在 fd 上阻塞 | 只能给 IO 用，纯通用阻塞不合适 |
| 自旋 + 原子变量 | 内存语义最简单 | CPU 不空闲，违背初衷 |

最常见的选法是 **Condvar + Mutex**——它语义清晰，标准库直接提供，且能扩展支持超时。

### 问题 4：丢唤醒窗口

Condvar 有一个经典坑：**`notify_one` 在 `wait` 之前到达，信号会丢失**。

#### 类比：挂电话留言

想象一下你给朋友打电话：

- 朋友在家但没睡（**EMPTY**）：你打过去他直接接到，正常聊
- 朋友睡了（**PARKED**）：你打电话他听不见，需要敲门或闹钟
- 朋友不在家或正在睡，你贴张纸条挂门上（**NOTIFIED**）：他回来或醒来看到纸条，知道有事

condvar 默认的 `notify_one` 就像"喊一嗓子"——朋友没在听就喊空了。

```mermaid
sequenceDiagram
    autonumber
    participant P as "park 线程 朋友"
    participant U as "unpark 线程 你"
    participant C as "Condvar 听觉"

    P->>P: 检查条件 没事
    Note over P: 准备进 condvar.wait 还没进
    U->>U: 事件就绪
    U->>C: notify_one 喊一嗓子
    Note over C: 朋友还没戴上耳机 信号在空中飞走
    P->>C: condvar.wait 戴上耳机
    Note over P: 永远等不到 死锁
```

需要一个**辅助状态**记住"通知已到"：即使没人在 `wait`，通知也要记下；真进 `wait` 之前最后看一眼状态，避免错过。这就要一个三态机 + Mutex 同步状态读写。

### 问题 5：状态对象的生命周期

每个线程都可能调 `block_on`，每次 `block_on` 都需要一份"Mutex + Condvar + 状态"。

```mermaid
flowchart LR
    NA["朴素 - 每次 block_on 都新建 Arc Inner"]
    N1["第 1 次 alloc Arc"]
    N2["第 2 次 alloc Arc"]
    N3["第 N 次 alloc Arc"]
    N4["热路径浪费"]

    NA --> N1 --> N2 --> N3 --> N4
```

注意：`block_on` 在用户代码中可能被频繁调用（特别是测试场景），每次重新分配 Arc 既慢又浪费。需要缓存。

---

## 2.4 逐步优化：Tokio 的实际方案

按问题逐个对照源码看。

### 优化 1：选定方案 C—— 真阻塞 + Waker 叫醒

`runtime/park.rs:341` 的 `CachedParkThread::block_on`：

```rust
pub(crate) fn block_on<F: Future>(&mut self, f: F) -> Result<F::Output, AccessError> {
    let waker = self.waker()?;
    let mut cx = Context::from_waker(&waker);
    pin!(f);
    loop {
        if let Ready(v) = crate::task::coop::budget(|| f.as_mut().poll(&mut cx)) {
            return Ok(v);
        }
        self.park();        // ← 真阻塞
    }
}
```

骨架和朴素版几乎一样，只是 `Pending` 分支换成了 `self.park()`——把当前线程交给 OS 挂起，等 Waker 叫醒。

旁边还多了一个 `coop::budget`：每次 poll 都套一层 128 的协作预算。这是给"巨型根 Future"的兜底（例如根 future 内部 `join!` 等了 10 万个子 future），保证一次 poll 不会无止境跑下去。

### 优化 2：三态机 + Mutex + Condvar

`runtime/park.rs` 定义 `ParkThread` 内部状态：

```rust
struct Inner {
    state: AtomicUsize,   // EMPTY / PARKED / NOTIFIED
    mutex: Mutex<()>,
    condvar: Condvar,
}

const EMPTY:    usize = 0;
const PARKED:   usize = 1;
const NOTIFIED: usize = 2;
```

#### 用"电话留言"的类比理解三态：

```mermaid
stateDiagram-v2
    state "EMPTY 0 在家清醒" as E
    state "PARKED 1 睡了戴耳机" as P
    state "NOTIFIED 2 门上有留言条" as N

    [*] --> E
    E --> P : park 慢路径 - CAS EMPTY to PARKED 然后 condvar.wait 戴上耳机
    P --> N : unpark - swap NOTIFIED 加 condvar.notify_one 在门上贴留言 摇醒
    N --> E : park 快路径 - 看到留言条 撕掉 直接回家干活
    E --> N : 通知先到 - 还在家清醒 unpark 看到 swap 标记 NOTIFIED
    N --> E : 下次 park - 直接消费留言条 不阻塞
```

转换语义：

| 当前态 | 动作 | 转移到 | 意义 |
|--------|------|--------|------|
| EMPTY | park 慢路径（先没留言）| PARKED | 戴上耳机睡，等 condvar |
| EMPTY | unpark 先到 | NOTIFIED | 贴留言条，下次 park 看到 |
| PARKED | unpark | NOTIFIED | 摇醒 + 贴留言条 |
| NOTIFIED | park 快路径 | EMPTY | 看到留言条直接消费，根本不进 wait |

`Inner::park` 完整实现：

```rust
fn park(&self) {
    // 快路径：通知已经到，直接消费
    if self.state.compare_exchange(NOTIFIED, EMPTY, SeqCst, SeqCst).is_ok() {
        return;
    }
    // 慢路径：拿 mutex，再 CAS 到 PARKED
    let mut m = self.mutex.lock().unwrap();
    if self.state.compare_exchange(EMPTY, PARKED, SeqCst, SeqCst).is_err() {
        // 拿锁过程中通知到达，消费返回
        let old = self.state.swap(EMPTY, SeqCst);
        debug_assert_eq!(old, NOTIFIED);
        return;
    }
    loop {
        m = self.condvar.wait(m).unwrap();
        if self.state.compare_exchange(NOTIFIED, EMPTY, SeqCst, SeqCst).is_ok() {
            return;
        }
        // 虚假唤醒，继续等
    }
}
```

几个细节：

- 快路径**完全无锁**——只一个 CAS。绝大多数 `block_on` 没真睡过的 future 都走这条路。
- 慢路径**先 lock mutex 再 CAS state**——这是堵丢唤醒窗口的关键，下面 2.4.3 单独讲。
- `condvar.wait` 后还要检查 state——OS 允许"虚假唤醒"，没拿到 NOTIFIED 就继续等。

### 优化 3：堵丢唤醒窗口

`Inner::unpark`：

```rust
fn unpark(&self) {
    match self.state.swap(NOTIFIED, SeqCst) {
        EMPTY    => return,    // 线程未休眠 通知已记录
        NOTIFIED => return,    // 已有通知 幂等
        PARKED   => {}         // 真睡着 需要 condvar 信号
        _ => panic!("inconsistent state"),
    }
    drop(self.mutex.lock());          // ← 关键：堵窗口
    self.condvar.notify_one();
}
```

`drop(self.mutex.lock())` 这一行看起来很奇怪——拿了锁立刻丢，到底图什么？

#### 用"敲门 + 闹钟"类比理解

想象一下：朋友说"我去睡觉了，你有事就来敲门叫我"。

**错误顺序**：朋友刚把门锁上但还没进卧室戴耳机，你就来敲门。你敲完走了，朋友进卧室戴耳机睡——他永远听不到你刚才的敲门声。

**正确顺序**：朋友进卧室前必须**先把客厅门留着**（持有 mutex），你来敲门必须**先走到客厅**（也要拿 mutex）——这样朋友戴耳机时你已经在客厅等着了，他一闭眼你立刻能敲到他卧室门。

```mermaid
sequenceDiagram
    autonumber
    participant P as "park 线程"
    participant ST as "state"
    participant M as "mutex 客厅门"
    participant C as "condvar 卧室门"
    participant U as "unpark 线程"

    Note over P,U: 错误顺序 - 先 CAS 再拿锁
    P->>ST: CAS EMPTY to PARKED 成功
    Note over P: 此时还没拿 mutex 也没 wait
    U->>ST: swap NOTIFIED 看到 PARKED
    U->>M: lock 立即拿到 客厅没人
    U->>M: drop
    U->>C: notify_one 敲门
    Note over C: 没人在 wait 信号丢失
    P->>M: lock
    P->>C: wait 戴耳机
    Note over P: 永远等不到 死锁
```

正确顺序的关键时序：

```mermaid
sequenceDiagram
    autonumber
    participant P as "park 线程"
    participant ST as "state"
    participant M as "mutex 客厅门"
    participant C as "condvar 卧室门"
    participant U as "unpark 线程"

    P->>M: lock 进客厅
    P->>ST: CAS EMPTY to PARKED 成功
    Note over P: 还没 wait 但持有 mutex 在客厅
    U->>ST: swap NOTIFIED 看到 PARKED
    U->>M: lock 阻塞 - P 还在客厅
    P->>C: condvar.wait 进卧室戴耳机 顺便交出客厅
    Note over U: 终于拿到客厅锁
    U->>M: drop
    U->>C: notify_one 敲卧室门
    C->>P: 唤醒 P
    P->>ST: 拿回 mutex 检查 state NOTIFIED
    P->>ST: swap EMPTY 返回
```

**关键不变量**：unpark 端必须先抢 mutex，才能保证 park 端要么"还在客厅"（mutex 没释放，说明还没 wait），要么"已经在 condvar.wait 上"（mutex 被 wait 内部释放了）——两种情况下 notify 都不会丢。

### 优化 4：thread_local 缓存 Inner

`runtime/park.rs:68`：

```rust
tokio_thread_local! {
    static CURRENT_PARKER: ParkThread = ParkThread::new();
}
```

`CachedParkThread` 是 `CURRENT_PARKER` 的薄封装：

```rust
pub(crate) struct CachedParkThread {
    _anchor: PhantomData<Rc<()>>,    // 标记 !Send
}

impl CachedParkThread {
    fn with_current<F, R>(&self, f: F) -> Result<R, AccessError>
    where F: FnOnce(&ParkThread) -> R,
    {
        CURRENT_PARKER.try_with(|inner| f(inner))
    }
}
```

`PhantomData<Rc<()>>` 是个常用 trick：`Rc<()>` 自身 !Send，让结构体也 !Send。这保证 `CachedParkThread` 不会被错误地跨线程移动——thread_local 是线程私有的，跨线程使用会导致 UB。

效果：**同一线程的所有 `block_on` 复用同一份 `Arc<Inner>`**，热路径零分配。

```mermaid
flowchart TD
    T1["线程 T"]
    TL["thread_local CURRENT_PARKER - Arc Inner 一份"]
    B1["block_on 第 1 次"]
    B2["block_on 第 2 次"]
    BN["block_on 第 N 次"]

    T1 --> TL
    B1 -->|"with_current"| TL
    B2 -->|"with_current"| TL
    BN -->|"with_current"| TL

    note["所有 block_on 复用同一份 Inner 无重复 alloc"]
    TL -.-> note
```

### 优化 5：把整个 block_on 链路串起来

到此为止，单独的 `CachedParkThread::block_on` 已经能跑了。但 Tokio 的实际 `Runtime::block_on` 还要做一些额外工作：

```mermaid
sequenceDiagram
    autonumber
    participant U as "用户 main"
    participant RT as "Runtime block_on"
    participant RTI as "block_on_inner"
    participant SCHED as "MultiThread block_on"
    participant ER as "enter_runtime"
    participant BRG as "BlockingRegionGuard block_on"
    participant CPT as "CachedParkThread block_on"
    participant FUT as "用户 future"

    U->>RT: rt.block_on(body)
    RT->>RTI: 大 future 自动 Box::pin
    RTI->>RTI: self.enter 写入 CONTEXT.current
    RTI->>SCHED: scheduler.block_on(handle, future)
    SCHED->>ER: enter_runtime(handle, true, ...)
    Note over ER: 标记当前线程 已进入 runtime
    ER->>BRG: blocking.block_on(future)
    BRG->>CPT: park.block_on(f)
    loop until Ready
        CPT->>FUT: poll(cx)
        alt Pending
            CPT->>CPT: self.park 进 condvar wait
        else Ready out
            CPT-->>BRG: Ok(out)
        end
    end
    BRG-->>U: F::Output
```

中间多了一个 `BlockingRegionGuard`——它**不仅仅是 RAII 标记**，还有非常具体的工程目的。下一节单独讲。

### 优化 6：`BlockingRegionGuard` —— 防止运行时内套娃 block_on

为什么不直接调 `CachedParkThread::block_on`，要先经过 `BlockingRegionGuard`？

考虑下面的代码：

```rust
async fn some_task() {
    rt.block_on(async { ... });   // 在异步任务里调 block_on
}
```

这是**严重错误**——`some_task` 正跑在 worker 线程上，调 `block_on` 会让这个 worker 线程被卡在新的根 future 上，无法继续跑其他任务。如果新根 future 的就绪依赖于"这个 worker 跑其他任务"，会**直接死锁**。

`BlockingRegionGuard` 就是来防止这件事的（`runtime/context/blocking.rs`）：

```rust
pub(crate) fn try_enter_blocking_region() -> Option<BlockingRegionGuard> {
    CONTEXT
        .try_with(|c| {
            if c.runtime.get().is_entered() {
                None                          // 在 runtime 里 → 拒绝
            } else {
                Some(BlockingRegionGuard::new())
            }
        })
        .unwrap_or_else(|_| Some(BlockingRegionGuard::new()))
}
```

逻辑：检查 thread_local `CONTEXT.runtime` 标志——

- 当前线程**不在 runtime 中** → 给你 guard，允许 block_on
- 当前线程**在 runtime 中**（worker 线程跑任务）→ 返回 None，**拒绝**

`Runtime::block_on` 也通过这个机制提示用户：直接套娃 block_on 会被 `enter_runtime` 检测到并 panic（细节见第 4 章）。

```mermaid
flowchart TD
    A["调用 rt.block_on(future)"]
    B{"当前线程 CONTEXT.runtime 是否已 Entered"}
    C["允许 - 创建 BlockingRegionGuard 进入 CachedParkThread::block_on"]
    D["panic - Cannot start a runtime from within a runtime"]

    A --> B
    B -->|"否"| C
    B -->|"是"| D

    note["worker 线程跑任务时 CONTEXT.runtime = Entered 此时 block_on 套娃直接 panic 避免死锁"]
    D -.-> note
```

`BlockingRegionGuard` 还标记为 `!Send + !Sync`（通过 `PhantomData<NotSendOrSync>`），保证不能跨线程传递——这是 RAII 的第二道保险。

### 优化 7：大 Future 自动装箱

```rust
pub fn block_on<F: Future>(&self, future: F) -> F::Output {
    let fut_size = mem::size_of::<F>();
    if fut_size > BOX_FUTURE_THRESHOLD {
        self.block_on_inner(Box::pin(future), ...)
    } else {
        self.block_on_inner(future, ...)
    }
}
```

阈值（`runtime/mod.rs:673`）：

```rust
pub(crate) const BOX_FUTURE_THRESHOLD: usize = if cfg!(debug_assertions) {
    2048    // debug 模式更激进
} else {
    16384   // release 模式
};
```

为什么要装箱？

```mermaid
flowchart LR
    BIG["大 future - async fn 嵌套很深 状态机大"]
    NO["不装箱"]
    YES["Box::pin 后传入"]

    BIG --> NO
    BIG --> YES

    NO --> N1["每次 await 中间状态在栈上反复 move"]
    NO --> N2["栈帧膨胀 甚至栈溢出"]
    NO --> N3["block_on 内部多次拷贝 F 巨大开销"]

    YES --> Y1["block_on 只搬 16 字节的 Box"]
    YES --> Y2["F 整个搬到堆 稳定"]
    YES --> Y3["运行时与编译时双优化"]
```

`tokio::spawn` 走同样的阈值策略，保持两条路径行为一致。

---

## 2.5 完整流程总览

把所有零件拼回去：

```mermaid
flowchart TD
    A["rt.block_on(body)"]
    B["block_on_inner - 按 size 决定是否 Box::pin"]
    C["self.enter 写 CONTEXT.current"]
    D["scheduler.block_on(handle, future)"]
    E["enter_runtime(handle, true, ...)"]
    F["BlockingRegionGuard::block_on(f) - 防 runtime 内套娃"]
    G["CachedParkThread::block_on(f)"]
    H["loop poll + park"]
    I["with_current 拿 thread_local 的 Arc Inner"]

    A --> B --> C --> D --> E --> F --> G --> H
    G -.-> I

    subgraph LOOP["poll + park 循环细节"]
        L1["coop::budget 包住 poll"]
        L2["Future::poll(cx)"]
        L3{"Ready 还是 Pending"}
        L4["返回 Ok(v)"]
        L5["self.park - 三态机慢路径"]
        L6["condvar.wait"]
        L7["被 Waker.wake 唤醒"]
        L8["回到 L2 再 poll"]

        L1 --> L2 --> L3
        L3 -->|"Ready"| L4
        L3 -->|"Pending"| L5 --> L6 --> L7 --> L8 --> L1
    end

    H -.-> LOOP
```

---

## 2.6 顺便回答一个常见疑问

读到这里你可能会想："`Runtime::block_on` 为什么是 `&self` 不是 `self`？"

答案三条：

```mermaid
flowchart TD
    Q["block_on 用 &amp;self 不用 self"]

    Q --> R1["1 block_on 内还能 tokio::spawn - spawn 内部需要 Arc Handle"]
    Q --> R2["2 block_on 退出后 runtime 还能用 - 可以再次 block_on"]
    Q --> R3["3 显式 drop 才关闭 - shutdown 时机可控"]

    R1 --> X["若 self 第一次 block_on 就消费 runtime spawn 出去的任务无 runtime 可投"]
    R2 --> Y["典型场景 - 测试反复调 rt.block_on(...) - 同一 runtime 跑多次"]
    R3 --> Z["Builder 可重试 - 业务可控关闭顺序"]
```

---

## 2.7 章末

我们解决了第二章的总问题：

> **`block_on` 就是手写的 `loop { poll(); if Pending { park(); } }`，其中 `park` 用 Mutex + Condvar + 三态机实现"按需唤醒"。三态机精确处理"unpark 先于 park 到达"的丢唤醒窗口；thread_local 缓存让热路径零分配；`Runtime::block_on` 是 `&self` 保证可重入和可复用；`BlockingRegionGuard` 防止在 runtime 内套娃 block_on 死锁。**

但我们一直假装"已经有一个能用的 Waker"——`self.waker()?` 这一行的细节没展开。

那么：

> **future 怎么把"叫醒"这个能力**拿到手？分享提到 Waker 有"data + vtable"——这个看似随便的设计，为什么必须长这样？怎么用同一个 Waker 既能唤醒 `block_on`、又能唤醒任务调度？

下一章就来设计 Waker 这个对象。

---

## 自检小问

1. `thread::yield_now()` 和 `condvar.wait()` 在 CPU 占用上有什么本质区别？
2. condvar 的"丢唤醒窗口"是什么？为什么 `mutex.lock + 立即 drop` 能堵住它？
3. `CachedParkThread` 为什么要用 `PhantomData<Rc<()>>` 标记 !Send？跨线程会出什么问题？
4. 在 worker 线程内的异步任务里调 `Runtime::block_on` 会发生什么？为什么？
5. `Runtime::block_on` 用 `&self` 而不是 `self`，给用户带来了什么具体的好处？
