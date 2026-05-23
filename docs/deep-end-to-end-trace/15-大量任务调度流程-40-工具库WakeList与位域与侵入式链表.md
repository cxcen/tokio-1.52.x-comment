# 15 大量任务调度流程 — 40 工具库：WakeList、bit::Pack 与侵入式链表

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 Tokio 内部三个关键工具：`WakeList`（批量唤醒防死锁）、`bit::Pack`（编译期位域计算）、`LinkedList`（侵入式双向链表），追踪它们在调度器和同步原语中的具体应用。

---

## 1 WakeList：批量唤醒防死锁

### 1.1 问题背景

在持有 `Mutex` 锁的情况下调用 `Waker::wake()` 可能导致死锁：

```mermaid
graph TD
    subgraph DEADLOCK["死锁场景"]
        D1["线程 A: 持有 Mutex 锁\n调用 waker.wake()"]
        D2["waker.wake() 触发 schedule_task\n→ 任务重新入队\n→ Worker 执行任务"]
        D3["任务尝试获取同一个 Mutex 锁\n→ 死锁！"]
        D1 --> D2 --> D3
    end

    subgraph SOLUTION2["WakeList 解决方案"]
        S1["持有 Mutex 锁时：\n  将 waker 收集到 WakeList\n  不立即调用 wake()"]
        S2["释放 Mutex 锁后：\n  WakeList::wake_all()\n  批量调用 wake()"]
        S1 --> S2
    end
```

### 1.2 数据结构

源码：`tokio/src/util/wake_list.rs`

```rust
const NUM_WAKERS: usize = 32;

pub(crate) struct WakeList {
    inner: [MaybeUninit<Waker>; NUM_WAKERS],  // 固定大小数组，避免堆分配
    curr: usize,                               // 当前有效元素数量
}
```

**设计要点**：
- 固定大小（32 个），无堆分配
- `MaybeUninit<Waker>` 避免不必要的初始化
- `wake_all` 使用 `DropGuard` 确保 panic 时也能正确 drop

### 1.3 wake_all 的 panic 安全实现

```rust
pub(crate) fn wake_all(&mut self) {
    struct DropGuard {
        start: *mut Waker,
        end: *mut Waker,
    }

    impl Drop for DropGuard {
        fn drop(&mut self) {
            // 若 wake() 中途 panic，DropGuard 确保剩余 waker 被 drop
            let len = unsafe { self.end.offset_from(self.start) } as usize;
            let slice = ptr::slice_from_raw_parts_mut(self.start, len);
            unsafe { ptr::drop_in_place(slice) };
        }
    }

    let mut guard = DropGuard { start: ..., end: ... };

    while guard.start != guard.end {
        let waker = unsafe { guard.start.read() };
        guard.start = unsafe { guard.start.add(1) };
        waker.wake();  // 若 panic，DropGuard 清理剩余 waker
    }

    mem::forget(guard);  // 正常完成，不需要 DropGuard 清理
    self.curr = 0;
}
```

### 1.4 WakeList 在 ScheduledIo 中的应用

源码：`runtime/io/scheduled_io.rs`（`wake` 方法）

```mermaid
graph TD
    Wake["ScheduledIo::wake(ready)"] --> LockWaiters["waiters.lock()"]
    LockWaiters --> CollectWakers["for waiter in waiters:\n  if waiter.interest & ready:\n    waker_list.push(waiter.waker.take())"]
    CollectWakers --> CheckFull{"waker_list.can_push()?"}
    CheckFull -->|"满了（32 个）"| DropLock["drop(lock)\nwaker_list.wake_all()\n重新 lock"]
    DropLock --> CollectWakers
    CheckFull -->|"未满"| Continue["继续收集"]
    Continue --> FinalWake["drop(lock)\nwaker_list.wake_all()"]
```

**为什么是 32 个？**

32 是经验值，平衡了：
- 栈内存占用（32 × 24 字节 ≈ 768 字节）
- 持锁时间（收集 32 个 waker 后释放锁）
- 批量唤醒效率（减少锁的获取次数）

---

## 2 bit::Pack：编译期位域计算

### 2.1 数据结构

源码：`tokio/src/util/bit.rs`

```rust
#[derive(Clone, Copy, PartialEq)]
pub(crate) struct Pack {
    mask: usize,   // 位掩码（标识哪些位属于此字段）
    shift: u32,    // 右移量（将字段移到最低位）
}
```

### 2.2 构建位域

```rust
// 构建连续的位域布局
let readiness = Pack::least_significant(16);  // 低 16 位
let tick = readiness.then(15);                // 接下来 15 位
let shutdown = tick.then(1);                  // 再接下来 1 位

// 等价于：
// readiness: bits 0..15  (mask=0x0000FFFF, shift=0)
// tick:      bits 16..30 (mask=0x7FFF0000, shift=16)
// shutdown:  bit  31     (mask=0x80000000, shift=31)
```

**`then` 方法的实现**：

```rust
pub(crate) const fn then(&self, width: u32) -> Pack {
    // 找到当前字段的最高位位置
    let shift = usize::BITS - self.mask.leading_zeros();
    // 新字段从下一位开始
    let mask = mask_for(width) << shift;
    Pack { mask, shift }
}
```

### 2.3 pack / unpack 操作

```rust
// 将值写入位域
pub(crate) fn pack(&self, value: usize, base: usize) -> usize {
    assert!(value <= self.max_value());
    (base & !self.mask) | (value << self.shift)
    // 清除对应位，然后写入新值
}

// 从位域读取值
pub(crate) fn unpack(&self, src: usize) -> usize {
    (src & self.mask) >> self.shift
    // 提取对应位，右移到最低位
}
```

### 2.4 在 ScheduledIo 中的应用

源码：`runtime/io/scheduled_io.rs:287-294`

```rust
// readiness 原子整数的位域定义
const READINESS: bit::Pack = bit::Pack::least_significant(16);
// tick 紧接 readiness 之后的 15 位
const TICK: bit::Pack = READINESS.then(15);
// shutdown 紧接 tick 之后的 1 位
const SHUTDOWN: bit::Pack = TICK.then(1);
```

**位域布局可视化**：

```
AtomicUsize (32 位示例)：
 31      16 15       1  0
 ┌─────────┬──────────┬──────────────────┐
 │shutdown │   tick   │    readiness     │
 │ (1 bit) │ (15 bit) │    (16 bits)     │
 └─────────┴──────────┴──────────────────┘

READINESS.mask  = 0x0000FFFF
READINESS.shift = 0

TICK.mask  = 0x7FFF0000
TICK.shift = 16

SHUTDOWN.mask  = 0x80000000
SHUTDOWN.shift = 31
```

**使用示例**：

```rust
// 读取 tick 值
let tick = TICK.unpack(readiness.load(Acquire));

// 设置 readiness 位
let new_val = READINESS.pack(ready.as_usize(), TICK.pack(new_tick, 0));
```

### 2.5 在 Local Queue head 中的应用

源码：`scheduler/multi_thread/queue.rs`

```rust
// head 字段同时编码 steal 和 real 两个 16 位索引
fn unpack(n: UnsignedLong) -> (UnsignedShort, UnsignedShort) {
    let real  = n & UnsignedShort::MAX as UnsignedLong;
    let steal = n >> (mem::size_of::<UnsignedShort>() * 8);
    (steal as UnsignedShort, real as UnsignedShort)
}

fn pack(steal: UnsignedShort, real: UnsignedShort) -> UnsignedLong {
    (real as UnsignedLong) | ((steal as UnsignedLong) << (mem::size_of::<UnsignedShort>() * 8))
}
```

---

## 3 侵入式双向链表（LinkedList）

### 3.1 设计原理

源码：`tokio/src/util/linked_list.rs`

**侵入式链表**：链表指针直接存储在节点数据结构内部，无需额外分配节点包装器。

```mermaid
graph TD
    subgraph INTRUSIVE["侵入式链表（Tokio）"]
        N1["Cell(T,S)\n  Trailer.owned: Pointers { prev, next }"]
        N2["Cell(T,S)\n  Trailer.owned: Pointers { prev, next }"]
        N3["Cell(T,S)\n  Trailer.owned: Pointers { prev, next }"]
        N1 -->|"next"| N2
        N2 -->|"next"| N3
        N2 -->|"prev"| N1
        N3 -->|"prev"| N2
    end

    subgraph EXTERNAL["外部链表（std::collections::LinkedList）"]
        E1["Box(Node { value: T, prev, next })"]
        E2["Box(Node { value: T, prev, next })"]
        E3["Box(Node { value: T, prev, next })"]
        E1 -->|"next"| E2
        E2 -->|"next"| E3
    end
```

**侵入式链表的优势**：
- 零额外分配（指针存储在数据结构内部）
- 从节点指针可以直接访问数据（同一块内存）
- 从数据指针可以直接访问链表指针（固定偏移量）

### 3.2 Link trait

```rust
pub(crate) unsafe trait Link {
    type Handle;   // 节点的所有权句柄（如 Arc<T>）
    type Target;   // 节点的目标类型（链表指针存储在此）

    fn as_raw(handle: &Self::Handle) -> NonNull<Self::Target>;
    unsafe fn from_raw(ptr: NonNull<Self::Target>) -> Self::Handle;
    unsafe fn pointers(target: NonNull<Self::Target>) -> NonNull<Pointers<Self::Target>>;
}
```

**`pointers` 方法**：从节点指针获取链表指针（`Pointers { prev, next }`）的位置。通常通过固定偏移量实现：

```rust
// OwnedTasks 中的 Link 实现
unsafe fn pointers(target: NonNull<Header>) -> NonNull<Pointers<Header>> {
    // Trailer.owned 字段在 Cell 中的偏移量
    let offset = vtable.trailer_offset + offset_of!(Trailer, owned);
    let ptr = (target.as_ptr() as *mut u8).add(offset);
    NonNull::new_unchecked(ptr as *mut Pointers<Header>)
}
```

### 3.3 LinkedList 操作

```rust
pub(crate) struct LinkedList<L, T> {
    head: Option<NonNull<T>>,
    tail: Option<NonNull<T>>,
    _marker: PhantomData<*const L>,
}

impl<L: Link> LinkedList<L, L::Target> {
    // O(1) 头部插入
    pub(crate) fn push_front(&mut self, val: L::Handle) {
        let ptr = L::as_raw(&val);
        mem::forget(val);  // 转移所有权给链表
        // 更新 ptr.prev = None, ptr.next = head
        // 更新 head.prev = ptr
        // head = ptr
    }

    // O(1) 尾部弹出
    pub(crate) fn pop_back(&mut self) -> Option<L::Handle> {
        let tail = self.tail?;
        // 更新 tail.prev.next = None
        // tail = tail.prev
        Some(unsafe { L::from_raw(tail) })
    }

    // O(1) 任意位置删除（需要知道节点指针）
    pub(crate) unsafe fn remove(&mut self, node: NonNull<L::Target>) -> Option<L::Handle> {
        // 更新 node.prev.next = node.next
        // 更新 node.next.prev = node.prev
        Some(L::from_raw(node))
    }
}
```

### 3.4 侵入式链表在 Tokio 中的应用

```mermaid
graph TD
    subgraph USES["侵入式链表的使用场景"]
        U1["OwnedTasks\n  ShardedList(LinkedList)\n  存储所有活跃任务"]
        U2["inject::Synced\n  通过 Header.queue_next 串联\n  全局注入队列"]
        U3["ScheduledIo::waiters\n  LinkedList(Waiter)\n  等待 I/O 就绪的任务"]
        U4["Semaphore::waiters\n  LinkedList(Waiter)\n  等待 permit 的任务"]
        U5["broadcast::Tail::waiters\n  LinkedList(Waiter)\n  等待广播消息的接收者"]
        U1 --> U2 --> U3 --> U4 --> U5
    end
```

---

## 4 综合示例：1000 任务场景下的工具使用

### 4.1 WakeList 在 1000 个 I/O 事件中的应用

```
1000 个任务等待 I/O，同时 1000 个 I/O 事件到来：

Driver::turn():
  for event in events[0..1000]:
    io.set_readiness(READABLE)
    io.wake(READABLE):
      waiters.lock()
      waker_list.push(waiter.waker.take())
      if !waker_list.can_push():  // 每 32 个
        drop(lock)
        waker_list.wake_all()     // 批量唤醒 32 个任务
        lock = waiters.lock()
      waiters.unlock()
  waker_list.wake_all()           // 唤醒剩余任务

总计：1000 / 32 ≈ 32 次 lock/unlock 循环
每次循环：32 次 wake() 调用（在锁外）
```

### 4.2 bit::Pack 在 ScheduledIo 中的应用

```
1000 个 ScheduledIo，每个 readiness 字段：

初始状态：
  readiness = 0x00000000
  READINESS.unpack(0) = 0 (无就绪位)
  TICK.unpack(0) = 0 (tick=0)
  SHUTDOWN.unpack(0) = 0 (未关闭)

I/O 事件到来（READABLE）：
  set_readiness(Tick::Set, |r| r | READABLE):
    curr = readiness.load(Acquire) = 0x00000000
    tick = TICK.unpack(0) = 0
    new_tick = (0 + 1) % MAX_TICK = 1
    new_val = TICK.pack(1, READINESS.pack(READABLE, 0))
            = TICK.pack(1, 0x00000001)
            = 0x00010001
    readiness.store(0x00010001)

任务读取就绪状态：
  curr = readiness.load(Acquire) = 0x00010001
  ready = READINESS.unpack(0x00010001) = 0x0001 = READABLE
  tick = TICK.unpack(0x00010001) = 1
  返回 ReadyEvent { ready: READABLE, tick: 1 }

任务清除就绪状态：
  set_readiness(Tick::Clear(1), |r| r & !READABLE):
    curr = 0x00010001
    tick = TICK.unpack(0x00010001) = 1
    Tick::Clear(1): tick as u8 == 1 → 匹配，执行清除
    new_val = TICK.pack(1, READINESS.pack(0, 0))
            = 0x00010000
    readiness.store(0x00010000)
```

### 4.3 侵入式链表在 OwnedTasks 中的应用

```
1000 个任务的 OwnedTasks（16 个分片）：

Shard[7] 的 LinkedList：
  head → Cell_7 ← → Cell_23 ← → Cell_39 ← → ... ← → Cell_999
  tail ──────────────────────────────────────────────────────↑

每个 Cell 的 Trailer.owned：
  Cell_7.Trailer.owned = Pointers { prev: None, next: Some(Cell_23) }
  Cell_23.Trailer.owned = Pointers { prev: Some(Cell_7), next: Some(Cell_39) }
  ...

任务完成，从链表移除 Cell_23：
  OwnedTasks::remove(Cell_23):
    shard_id = ptr(Cell_23) & 0xF = 7
    lock Shard[7]
    linked_list.remove(Cell_23):
      Cell_7.next = Cell_39
      Cell_39.prev = Cell_7
    return Some(Arc(Cell_23))
  Arc(Cell_23) drop → ref_count 减少
```

---

## 5 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `WakeList` 结构体 | `util/wake_list.rs:12-15` |
| `WakeList::wake_all` | `util/wake_list.rs:39-80` |
| `NUM_WAKERS = 32` | `util/wake_list.rs:5` |
| `bit::Pack` 结构体 | `util/bit.rs:4-7` |
| `Pack::least_significant` | `util/bit.rs:11-15` |
| `Pack::then` | `util/bit.rs:18-23` |
| `Pack::pack` | `util/bit.rs:35-39` |
| `Pack::unpack` | `util/bit.rs:40-42` |
| `mask_for` | `util/bit.rs:56-59` |
| `LinkedList` 结构体 | `util/linked_list.rs:26-35` |
| `Link` trait | `util/linked_list.rs:50-80` |
| `LinkedList::push_front` | `util/linked_list.rs:~100` |
| `LinkedList::pop_back` | `util/linked_list.rs:~130` |
| `LinkedList::remove` | `util/linked_list.rs:~160` |
| `Pointers` 结构体 | `util/linked_list.rs:~200` |
