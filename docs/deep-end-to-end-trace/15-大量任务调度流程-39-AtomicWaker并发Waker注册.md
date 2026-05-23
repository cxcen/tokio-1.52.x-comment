# 15 大量任务调度流程 — 39 AtomicWaker 与并发 Waker 注册

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 `AtomicWaker` 的实现：三状态机（WAITING/REGISTERING/WAKING）、register 与 wake 的并发安全协议、TOCTOU 竞争的处理，以及在 mpsc channel、ScheduledIo 等场景中的应用对比。

---

## 1 AtomicWaker 的设计目标

`AtomicWaker` 解决的核心问题：**一个生产者（wake 调用者）和一个消费者（register 调用者）并发访问同一个 Waker 存储**。

```mermaid
graph TD
    subgraph PROBLEM["并发问题"]
        P1["消费者（任务）：\n  register(cx.waker())\n  检查条件\n  若未就绪：返回 Pending"]
        P2["生产者（I/O 线程）：\n  条件就绪\n  wake()"]
        P3["竞争窗口：\n  生产者在消费者 register 之前 wake\n  → 消费者永远不会被唤醒！"]
        P1 --> P3
        P2 --> P3
    end

    subgraph SOLUTION["AtomicWaker 的解决方案"]
        S1["register 和 wake 通过状态位协调\n  确保不会丢失唤醒通知"]
        S2["若 wake 在 register 之前：\n  register 时检测到 WAKING 状态\n  立即 wake 自己"]
        S3["若 register 在 wake 之前：\n  wake 取出 waker 并调用"]
        S1 --> S2 --> S3
    end
```

---

## 2 数据结构

源码：`tokio/src/sync/task/atomic_waker.rs:27-30`

```rust
pub(crate) struct AtomicWaker {
    state: AtomicUsize,           // 状态机（WAITING/REGISTERING/WAKING）
    waker: UnsafeCell<Option<Waker>>,  // 存储的 Waker
}
```

### 状态常量

```rust
const WAITING:     usize = 0;     // 空闲状态，无操作进行
const REGISTERING: usize = 0b01;  // 正在注册新 waker（消费者持有锁）
const WAKING:      usize = 0b10;  // 正在唤醒（生产者持有锁）
```

**状态机**：

```mermaid
stateDiagram-v2
    direction LR
    WAITING --> REGISTERING: register()\nCAS(WAITING→REGISTERING)
    WAITING --> WAKING: wake()\nfetch_or(WAKING)
    REGISTERING --> WAITING: 注册完成\nCAS(REGISTERING→WAITING)
    REGISTERING --> WAITING: 注册完成+检测到WAKING\n取出waker并wake\nswap(WAITING)
    WAKING --> WAITING: 唤醒完成\nswap(WAITING)
    note right of REGISTERING
        消费者持有"注册锁"
        可以安全写入 waker 字段
    end note
    note right of WAKING
        生产者持有"唤醒锁"
        可以安全读取 waker 字段
    end note
```

---

## 3 register 流程详解

源码：`atomic_waker.rs:175-295`

```mermaid
graph TD
    Reg["do_register(waker)"] --> CAS["state.compare_exchange\n(WAITING, REGISTERING, Acquire, Acquire)"]

    CAS -->|"成功 (WAITING→REGISTERING)"| WriteWaker["waker.with_mut(|ptr| *ptr = Some(waker))\n写入新 waker"]
    WriteWaker --> TryCAS2["state.compare_exchange\n(REGISTERING, WAITING, AcqRel, Acquire)"]

    TryCAS2 -->|"成功 (REGISTERING→WAITING)\n无并发 wake"| Done["注册完成\n下次 wake() 会唤醒此 waker"]

    TryCAS2 -->|"失败 (state=REGISTERING|WAKING)\n有并发 wake"| HandleWaking["取出刚写入的 waker\nwaker.wake()\n（代替并发 wake 执行唤醒）\nstate.swap(WAITING)"]

    CAS -->|"失败 (state=WAKING)\n生产者正在唤醒"| WakeImmediately["waker.wake()\n（立即唤醒自己，因为生产者\n可能已经取走了旧 waker）\nhint::spin_loop()"]

    CAS -->|"失败 (state=REGISTERING)\n并发 register（通常是 bug）"| WakeImmediately2["waker.wake()\n（保守处理）"]
```

**关键路径：register 检测到并发 wake**

```
时间线：
  消费者: CAS(WAITING→REGISTERING) 成功
  生产者: fetch_or(WAKING) → state = REGISTERING|WAKING
  消费者: 写入 waker
  消费者: CAS(REGISTERING→WAITING) 失败（state = REGISTERING|WAKING）
  消费者: 取出 waker，调用 waker.wake()
  消费者: state.swap(WAITING)

结果：消费者自己唤醒自己，确保不丢失唤醒通知
```

---

## 4 wake / take_waker 流程详解

源码：`atomic_waker.rs:300-342`

```mermaid
graph TD
    Wake["wake()"] --> TakeWaker["take_waker()"]
    TakeWaker --> FetchOr["state.fetch_or(WAKING, AcqRel)"]

    FetchOr -->|"prev=WAITING\n(无并发 register)"| TakeAndWake["waker.with_mut(|ptr| (*ptr).take())\n取出 waker\nstate.swap(WAITING, Release)\nwaker.wake()"]

    FetchOr -->|"prev=REGISTERING\n(消费者正在注册)"| SetWakingBit["WAKING 位已设置\n消费者会检测到并自行唤醒\n返回 None（不直接 wake）"]

    FetchOr -->|"prev=REGISTERING|WAKING\n或 prev=WAKING"| AlreadyWaking["已有并发 wake\n返回 None（幂等）"]
```

**关键路径：wake 检测到并发 register**

```
时间线：
  生产者: fetch_or(WAKING) → prev = REGISTERING
  消费者: 正在写入 waker（持有 REGISTERING 锁）
  生产者: 返回 None（不直接 wake）
  消费者: 写入完成，CAS(REGISTERING→WAITING) 失败（state=REGISTERING|WAKING）
  消费者: 取出 waker，调用 waker.wake()

结果：消费者代替生产者执行唤醒，确保不丢失
```

---

## 5 与 ScheduledIo::waiters 的对比

`ScheduledIo` 使用 `Mutex<Waiters>` 存储 waker，而 `AtomicWaker` 使用无锁状态机。两者的适用场景不同：

| 特性 | `AtomicWaker` | `ScheduledIo::waiters` |
|------|--------------|----------------------|
| 并发写入者 | 1（单生产者） | 多（多个 I/O 事件） |
| 并发读取者 | 1（单消费者） | 1（单任务等待） |
| 锁机制 | 无锁（状态机） | Mutex |
| 适用场景 | mpsc rx_waker、channel 通知 | I/O 就绪通知 |
| 内存开销 | 8+16=24 字节 | Mutex + Waiters |

---

## 6 AtomicWaker 在 mpsc channel 中的应用

源码：`sync/mpsc/chan.rs:57`

```rust
pub(super) struct Chan<T, S> {
    tx: CachePadded<list::Tx<T>>,
    rx_waker: CachePadded<AtomicWaker>,  // ← 接收端的 waker
    // ...
}
```

**send 时唤醒接收端**：

```rust
// chan.rs 中的 send 路径
fn send(&self, value: T) {
    // 1. 将值推入无锁队列
    self.tx.push(value);
    // 2. 唤醒接收端（若在等待）
    self.rx_waker.wake();
}
```

**recv 时注册 waker**：

```rust
// chan.rs 中的 recv 路径
fn recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
    // 1. 尝试从队列取值
    if let Some(value) = self.rx_fields.list.try_pop() {
        return Poll::Ready(Some(value));
    }
    // 2. 注册 waker（若队列空）
    self.rx_waker.register_by_ref(cx.waker());
    // 3. 再次检查（防止 TOCTOU）
    if let Some(value) = self.rx_fields.list.try_pop() {
        return Poll::Ready(Some(value));
    }
    Poll::Pending
}
```

**TOCTOU 防护**：

```
竞争场景（若不做双重检查）：
  接收端: try_pop() → None（队列空）
  发送端: push(value) + rx_waker.wake()（此时 waker 未注册，wake 是空操作）
  接收端: register_by_ref(waker)
  → 接收端永远不会被唤醒！

双重检查解决：
  接收端: try_pop() → None
  发送端: push(value) + rx_waker.wake()
  接收端: register_by_ref(waker)
  接收端: try_pop() → Some(value)  ← 第二次检查发现值
  → 直接返回 Ready，不挂起
```

---

## 7 1000 任务场景：AtomicWaker 的并发行为

### 7.1 1000 个发送者，1 个接收者

```rust
let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<u32>();

// 1000 个发送者任务
for i in 0..1000 {
    let tx = tx.clone();
    tokio::spawn(async move {
        tx.send(i).unwrap();
    });
}

// 1 个接收者任务
tokio::spawn(async move {
    while let Some(val) = rx.recv().await {
        process(val);
    }
});
```

**AtomicWaker 的状态变化**：

```
初始状态：
  rx_waker.state = WAITING
  rx_waker.waker = None

接收者首次 recv()（队列空）：
  try_pop() → None
  rx_waker.register_by_ref(cx.waker())
    CAS(WAITING→REGISTERING) 成功
    waker = Some(cx.waker().clone())
    CAS(REGISTERING→WAITING) 成功
  try_pop() → None（双重检查）
  返回 Poll::Pending

发送者 1 send(0)：
  tx.push(0)
  rx_waker.wake()
    fetch_or(WAKING) → prev=WAITING
    waker.take() → Some(waker)
    state.swap(WAITING)
    waker.wake() → 接收者任务重新入队

接收者被唤醒，recv()：
  try_pop() → Some(0)
  返回 Poll::Ready(Some(0))

发送者 2..1000 并发 send：
  若接收者正在 register：
    fetch_or(WAKING) → prev=REGISTERING
    返回 None（接收者会自行唤醒）
  若接收者已注册 waker：
    fetch_or(WAKING) → prev=WAITING
    取出 waker，唤醒接收者
```

---

## 8 AtomicWaker 的内存序分析

```
register 的内存序：
  CAS(WAITING→REGISTERING, Acquire, Acquire)
    Acquire：确保看到 wake 之前的所有写入
  写入 waker（在 REGISTERING 锁内）
  CAS(REGISTERING→WAITING, AcqRel, Acquire)
    AcqRel：确保 waker 写入对 wake 可见

wake 的内存序：
  fetch_or(WAKING, AcqRel)
    AcqRel：确保看到 register 写入的 waker
  读取 waker（在 WAKING 锁内）
  swap(WAITING, Release)
    Release：确保 waker 读取对后续操作可见
```

**为什么需要 AcqRel？**

```
若 register 用 Relaxed：
  线程 A: waker = Some(cx.waker())  [Relaxed 写]
  线程 B: fetch_or(WAKING)          [AcqRel 读]
  线程 B: 可能看不到 waker 的写入！

AcqRel 建立 happens-before 关系：
  register 的 AcqRel CAS → wake 的 AcqRel fetch_or
  确保 waker 写入对 wake 可见
```

---

## 9 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `AtomicWaker` 结构体 | `sync/task/atomic_waker.rs:27-30` |
| 状态常量 | `sync/task/atomic_waker.rs:131-138` |
| `do_register` | `sync/task/atomic_waker.rs:175-295` |
| `wake` | `sync/task/atomic_waker.rs:300-309` |
| `take_waker` | `sync/task/atomic_waker.rs:311-342` |
| mpsc `rx_waker` | `sync/mpsc/chan.rs:57` |
| mpsc `send` 中的 `wake` | `sync/mpsc/chan.rs:~190` |
| mpsc `recv` 中的 `register` | `sync/mpsc/chan.rs:~300` |
