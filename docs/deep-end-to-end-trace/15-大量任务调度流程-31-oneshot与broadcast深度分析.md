# 15 大量任务调度流程 — 31 oneshot 与 broadcast 深度分析

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 `oneshot::channel`（单次值传递）和 `broadcast::channel`（多接收者广播）的内部实现：状态机位域、无锁 send/recv 路径、broadcast 的环形缓冲区与引用计数，以及 1000 任务场景下的典型用法。

---

## 1 oneshot channel：单次值传递

### 1.1 数据结构

源码：`tokio/src/sync/oneshot.rs:386-409`

```mermaid
graph TD
    subgraph ONESHOT["oneshot::channel()"]
        TX["Sender(T)\n  inner: Arc(Inner(T))"]
        RX["Receiver(T)\n  inner: Option(Arc(Inner(T)))"]
        INNER["Inner(T)\n  state: AtomicUsize\n  value: UnsafeCell(Option(T))\n  tx_task: Task (UnsafeCell(MaybeUninit(Waker)))\n  rx_task: Task (UnsafeCell(MaybeUninit(Waker)))"]
        TX --> INNER
        RX --> INNER
    end
```

### 1.2 state 位域

源码：`oneshot.rs:1486-1585`

```
AtomicUsize 位布局：

bit 0  RX_TASK_SET  = 0b00001  rx_task 字段已初始化（Receiver 已注册 waker）
bit 1  VALUE_SENT   = 0b00010  值已发送（Sender::send 已调用）
bit 2  CLOSED       = 0b00100  channel 已关闭（Receiver 已 drop）
bit 3  TX_TASK_SET  = 0b01000  tx_task 字段已初始化（Sender 已注册 waker）
bit 4  RX_CLOSED    = 0b10000  Receiver 已关闭（Sender::closed() 等待时）
```

### 1.3 send 流程

源码：`oneshot.rs:622-726`

```mermaid
graph TD
    Send["Sender::send(value)"] --> WriteValue["inner.value.with_mut(|ptr|\n  *ptr = Some(value))\n写入值（无锁）"]
    WriteValue --> SetValueSent["state.fetch_or(VALUE_SENT, AcqRel)\n设置 VALUE_SENT 位"]
    SetValueSent --> CheckRxTask{"prev & RX_TASK_SET?"}
    CheckRxTask -->|"是（Receiver 已注册 waker）"| WakeRx["inner.rx_task.wake()\n唤醒 Receiver"]
    CheckRxTask -->|"否（Receiver 尚未 poll）"| Done["返回 Ok(())\n（Receiver 下次 poll 时直接读取）"]
    WakeRx --> Done
    SetValueSent -->|"prev & CLOSED\n(Receiver 已 drop)"| RetErr["返回 Err(SendError(value))\n取回值"]
```

**关键设计**：`send` 是无锁的——直接写入 `UnsafeCell`，然后原子设置 `VALUE_SENT` 位。若 Receiver 已注册 waker，则唤醒它；否则 Receiver 下次 poll 时会直接看到 `VALUE_SENT` 位。

### 1.4 recv 流程（poll 实现）

源码：`oneshot.rs:1315-1383`

```mermaid
graph TD
    PR["Receiver::poll_recv(cx)"] --> LoadState["state.load(Acquire)"]
    LoadState --> CheckValue{"VALUE_SENT 位?"}
    CheckValue -->|"是（快速路径）"| ReadValue["inner.value.with_mut(|ptr|\n  (*ptr).take())\n读取值（无锁）"]
    ReadValue --> RetReady["返回 Poll::Ready(Ok(value))"]
    CheckValue -->|"否"| CheckClosed{"CLOSED 位?"}
    CheckClosed -->|"是（Sender 已 drop）"| RetNone["返回 Poll::Ready(Err(RecvError))"]
    CheckClosed -->|"否"| RegisterWaker["inner.rx_task.store(cx.waker())\nstate.fetch_or(RX_TASK_SET, AcqRel)\n设置 RX_TASK_SET 位"]
    RegisterWaker --> DoubleCheck["再次检查 VALUE_SENT\n（防止 TOCTOU）"]
    DoubleCheck -->|"已发送"| ReadValue
    DoubleCheck -->|"未发送"| RetPending["返回 Poll::Pending"]
```

### 1.5 数据结构变化追踪

```
初始状态：
  Inner { state: 0b00000, value: None, tx_task: uninit, rx_task: uninit }

Receiver::poll（值未发送）：
  state.fetch_or(RX_TASK_SET) → state: 0b00001
  rx_task = cx.waker().clone()
  返回 Poll::Pending

Sender::send(42)：
  value = Some(42)
  state.fetch_or(VALUE_SENT) → state: 0b00011
  prev & RX_TASK_SET → true
  rx_task.wake() → Receiver 任务重新入队

Receiver::poll（值已发送）：
  state.load() → 0b00011
  VALUE_SENT 位 → true
  value.take() → Some(42)
  返回 Poll::Ready(Ok(42))

最终状态：
  Inner { state: 0b00011, value: None }
  （Arc 引用计数归零，Inner 被释放）
```

---

## 2 broadcast channel：多接收者广播

### 2.1 数据结构

源码：`tokio/src/sync/broadcast.rs:341-408`

```mermaid
graph TD
    subgraph BROADCAST["broadcast::channel(capacity)"]
        TX2["Sender(T)\n  shared: Arc(Shared(T))"]
        RX2["Receiver(T)\n  shared: Arc(Shared(T))\n  next: u64 (下一个要读取的位置)"]
        SHARED["Shared(T)\n  buffer: Box([Mutex(Slot(T)); capacity])\n  mask: usize (capacity - 1)\n  tail: Mutex(Tail)\n  num_tx: AtomicUsize\n  num_weak_tx: AtomicUsize\n  notify_last_rx_drop: Notify"]
        TAIL["Tail\n  pos: u64 (下一个写入位置)\n  rx_cnt: usize (活跃接收者数)\n  closed: bool\n  waiters: LinkedList(Waiter)"]
        SLOT["Slot(T)\n  rem: AtomicUsize (剩余读取者数)\n  pos: u64 (此槽的写入位置)\n  val: Option(T)"]
        TX2 --> SHARED
        RX2 --> SHARED
        SHARED --> TAIL
        SHARED --> SLOT
    end
```

**关键设计**：broadcast 使用**环形缓冲区**（`buffer`），容量必须是 2 的幂（用 `mask` 快速取模）。每个槽有 `rem` 计数器，记录还有多少接收者需要读取该值。

### 2.2 send 流程

源码：`broadcast.rs:631-690`

```mermaid
graph TD
    Send2["Sender::send(value)"] --> LockTail["tail.lock()"]
    LockTail --> CalcSlot["slot_idx = tail.pos & mask\n计算写入槽位"]
    CalcSlot --> CheckOldSlot{"slot.rem > 0?\n(旧值未被所有接收者读取)"}
    CheckOldSlot -->|"是（慢速路径）"| WaitOrDrop["等待或丢弃最慢的接收者\n（取决于 RecvError::Lagged 策略）"]
    CheckOldSlot -->|"否（快速路径）"| WriteSlot["slot.val = Some(value)\nslot.rem = rx_cnt\nslot.pos = tail.pos\ntail.pos += 1"]
    WriteSlot --> WakeWaiters["唤醒所有等待的接收者\n(tail.waiters 链表)"]
    WakeWaiters --> UnlockTail["unlock tail"]
    UnlockTail --> RetOk["返回 Ok(rx_cnt)"]
```

### 2.3 recv 流程

源码：`broadcast.rs:1223-1330`

```mermaid
graph TD
    Recv2["Receiver::recv()"] --> LockTail2["tail.lock()"]
    LockTail2 --> CheckPos{"self.next <= tail.pos?"}
    CheckPos -->|"否（无新值）"| RegisterWaiter["创建 Waiter\n加入 tail.waiters 链表\n返回 Poll::Pending"]
    CheckPos -->|"是（有新值）"| CalcSlot2["slot_idx = self.next & mask"]
    CalcSlot2 --> LockSlot["slot.lock()"]
    LockSlot --> CheckSlotPos{"slot.pos == self.next?"}
    CheckSlotPos -->|"否（值已被覆盖）"| RetLagged["返回 Err(RecvError::Lagged(n))\n更新 self.next 跳过错过的值"]
    CheckSlotPos -->|"是"| CloneValue["value = slot.val.clone()\nslot.rem -= 1\n若 rem == 0: slot.val = None"]
    CloneValue --> IncrNext["self.next += 1"]
    IncrNext --> RetReady2["返回 Poll::Ready(Ok(value))"]
```

**注意**：broadcast 的值是 `Clone` 的——每个接收者都会 clone 一份值。当最后一个接收者读取后（`rem == 0`），值被 drop。

### 2.4 Lagged 错误：慢速接收者

```mermaid
graph TD
    subgraph LAGGED["Lagged 场景"]
        L1["capacity = 4\nSender 发送了 10 个值\nReceiver 只读了 2 个"]
        L2["buffer 状态:\n  slot[0]: val=7, rem=1\n  slot[1]: val=8, rem=1\n  slot[2]: val=9, rem=1\n  slot[3]: val=10, rem=1"]
        L3["Receiver.next = 2\ntail.pos = 10\n错过了 val=3..6"]
        L4["recv() 返回 Err(Lagged(4))\nReceiver.next 更新为 7\n继续从 val=7 开始读"]
        L1 --> L2 --> L3 --> L4
    end
```

---

## 3 oneshot vs broadcast vs mpsc vs watch 对比

```mermaid
graph TD
    subgraph COMPARISON["Tokio channel 对比"]
        C1["oneshot\n  1 sender, 1 receiver\n  单次传值\n  无锁 send/recv\n  适用：任务完成通知、请求-响应"]
        C2["mpsc\n  N senders, 1 receiver\n  多次传值（有界/无界）\n  分块无锁队列\n  适用：工作队列、事件流"]
        C3["broadcast\n  N senders, M receivers\n  多次传值（环形缓冲区）\n  每个接收者独立位置\n  适用：配置更新、事件广播"]
        C4["watch\n  1 sender, N receivers\n  只保留最新值\n  适用：状态同步、配置推送"]
    end
```

| 特性 | oneshot | mpsc | broadcast | watch |
|------|---------|------|-----------|-------|
| 发送者数量 | 1 | N | N | 1 |
| 接收者数量 | 1 | 1 | N | N |
| 历史值 | 无 | 全部 | 有限（capacity） | 只有最新 |
| 值类型约束 | Send | Send | Send + Clone | Send + Clone |
| 背压 | 无 | 有界时有 | 无（Lagged） | 无 |
| 内存分配 | Arc<Inner> | 分块链表 | 环形缓冲区 | Arc<Inner> |

---

## 4 数据结构变化：1000 任务使用 oneshot

### 4.1 场景：请求-响应模式

```rust
// 1000 个请求任务，各自等待响应
let mut handles = Vec::new();
for i in 0..1000 {
    let (tx, rx) = tokio::sync::oneshot::channel::<u32>();
    // 发送请求
    request_queue.send((i, tx)).await.unwrap();
    // 等待响应
    handles.push(tokio::spawn(async move {
        rx.await.unwrap()
    }));
}
```

```
1000 个 oneshot::Inner 被分配：
  每个 Inner: 约 64 字节（state + value + tx_task + rx_task）
  总计: 1000 × 64 = 64 KB

每个 Receiver 任务 poll 后：
  state: 0b00001 (RX_TASK_SET)
  rx_task: Some(Waker)

处理线程 send 响应后：
  state: 0b00011 (RX_TASK_SET | VALUE_SENT)
  rx_task.wake() → 1000 个任务被唤醒
  → 1000 次 schedule_task 调用
  → 注入队列或本地队列
```

### 4.2 场景：broadcast 配置更新

```rust
let (tx, _) = tokio::sync::broadcast::channel::<Config>(16);

// 1000 个任务订阅配置更新
for i in 0..1000 {
    let mut rx = tx.subscribe();
    tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(config) => apply_config(i, config),
                Err(RecvError::Lagged(n)) => warn!("Missed {} updates", n),
                Err(RecvError::Closed) => break,
            }
        }
    });
}

// 发送配置更新
tx.send(new_config).unwrap();
// → 1000 个接收者都会收到通知
```

```
broadcast::Shared 状态（capacity=16）：
  buffer: [Slot; 16]
  tail: { pos: 0, rx_cnt: 1000, closed: false }
  waiters: [Waiter_0, Waiter_1, ..., Waiter_999]

send(new_config) 后：
  slot[0]: { rem: 1000, pos: 0, val: Some(new_config) }
  tail.pos: 0 → 1
  唤醒所有 1000 个 Waiter
  → 1000 次 waker.wake()
  → 1000 个任务重新入队

每个 Receiver recv() 后：
  slot[0].rem: 1000 → 999 → ... → 0
  最后一个接收者读取后：slot[0].val = None（drop config）
```

---

## 5 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `oneshot::Inner` 结构体 | `sync/oneshot.rs:386-409` |
| `oneshot::Sender::send` | `sync/oneshot.rs:622-726` |
| `oneshot::Receiver::poll_recv` | `sync/oneshot.rs:1315-1383` |
| oneshot 状态位常量 | `sync/oneshot.rs:1486-1585` |
| `broadcast::Shared` 结构体 | `sync/broadcast.rs:341-359` |
| `broadcast::Tail` 结构体 | `sync/broadcast.rs:362-374` |
| `broadcast::Slot` 结构体 | `sync/broadcast.rs:377-394` |
| `broadcast::Sender::send` | `sync/broadcast.rs:631-690` |
| `broadcast::Receiver::recv_ref` | `sync/broadcast.rs:1223-1330` |
| `broadcast::MAX_RECEIVERS` | `sync/broadcast.rs:451` |
