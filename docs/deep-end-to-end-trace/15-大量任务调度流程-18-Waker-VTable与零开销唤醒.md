# 15 大量任务调度流程 — 18 Waker VTable 与零开销唤醒机制

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 Tokio 任务 Waker 的实现：`Header*` 作为 data 指针的设计、静态 `WAKER_VTABLE` 的四个函数指针、`WakerRef` 零开销借用、`wake_by_val` vs `wake_by_ref` 的引用计数差异，以及 `will_wake` 的正确性保证。

---

## 1 标准库 Waker 的结构

```rust
// std::task::Waker 内部结构
pub struct Waker {
    waker: RawWaker,
}

pub struct RawWaker {
    data: *const (),          // 指向任务数据的裸指针
    vtable: &'static RawWakerVTable,  // 函数指针表
}

pub struct RawWakerVTable {
    clone:      unsafe fn(*const ()) -> RawWaker,
    wake:       unsafe fn(*const ()),   // wake_by_val：消费所有权
    wake_by_ref: unsafe fn(*const ()), // wake_by_ref：借用
    drop:       unsafe fn(*const ()),
}
```

Tokio 的实现：`data = Header*`，`vtable = &WAKER_VTABLE`（全局静态）。

---

## 2 Tokio Waker 的内存布局

```mermaid
graph TD
    subgraph WAKER["Waker (16 字节)"]
        DATA["data: *const () = Header 指针\n(直接指向 Cell 的 Header 字段)"]
        VTABLE["vtable: &'static RawWakerVTable\n= &WAKER_VTABLE (全局唯一)"]
        DATA --> VTABLE
    end

    subgraph HEADER["Header (Cell 首字段)"]
        STATE["state: AtomicUsize\n(引用计数 + 状态位)"]
        QN["queue_next: UnsafeCell"]
        VT["vtable: &'static Vtable\n(任务 vtable，与 Waker vtable 不同)"]
        OID["owner_id: UnsafeCell"]
        STATE --> QN --> VT --> OID
    end

    subgraph VTABLE_STATIC["WAKER_VTABLE (静态)"]
        CLONE["clone: clone_waker\n→ ref_inc + raw_waker(header)"]
        WAKE["wake: wake_by_val\n→ transition_to_notified_by_val"]
        WAKE_REF["wake_by_ref: wake_by_ref\n→ ref_inc + transition_to_notified_by_ref"]
        DROP["drop: drop_waker\n→ ref_dec (可能触发 dealloc)"]
        CLONE --> WAKE --> WAKE_REF --> DROP
    end

    DATA -->|"cast"| HEADER
    VTABLE -->|"指向"| VTABLE_STATIC
```

**关键设计**：`data` 直接是 `Header*`，无需额外间接层。`Header` 是 `Cell<T,S>` 的第一个字段（`#[repr(C)]`），所以 `Header*` 等价于 `Cell*`，可以安全地访问整个任务。

---

## 3 四个 VTable 函数详解

源码：`tokio/src/runtime/task/waker.rs`

### 3.1 clone_waker：增加引用计数

```rust
unsafe fn clone_waker(ptr: *const ()) -> RawWaker {
    let header = ptr as *const Header;
    // 增加引用计数（Relaxed 顺序：引用计数只需最终一致）
    unsafe { (*header).state.ref_inc() };
    raw_waker(NonNull::new_unchecked(header as *mut Header))
}
```

```mermaid
graph TD
    Clone["Waker::clone()"] --> RefInc["state.ref_inc()\nAtomic fetch_add(REF_ONE, Relaxed)"]
    RefInc --> NewRaw["raw_waker(header)\n= RawWaker { data: header, vtable: &WAKER_VTABLE }"]
    NewRaw --> NewWaker["Waker::from_raw(raw_waker)\n新 Waker，持有一个引用计数"]
```

**为什么用 Relaxed？**

引用计数的增加只需要保证最终一致性——只要在 drop 时使用 `AcqRel`（确保所有写入对最后一个 drop 可见），中间的 clone 可以用 Relaxed。这与 `Arc` 的实现策略相同。

### 3.2 drop_waker：减少引用计数

```rust
unsafe fn drop_waker(ptr: *const ()) {
    let header = ptr as *const Header;
    // 减少引用计数（Release 顺序：确保之前的写入对最后一个 drop 可见）
    let should_dealloc = unsafe { (*header).state.ref_dec() };
    if should_dealloc {
        // 引用计数归零，释放内存
        let raw = RawTask::from_raw(NonNull::new_unchecked(header as *mut Header));
        raw.dealloc();
    }
}
```

```mermaid
graph TD
    Drop["Waker::drop()"] --> RefDec["state.ref_dec()\nAtomic fetch_sub(REF_ONE, AcqRel)"]
    RefDec --> Check{"ref_count == 0?"}
    Check -->|"否"| Done["无操作"]
    Check -->|"是"| Dealloc["RawTask::dealloc()\nBox::from_raw(cell_ptr)\n释放堆内存"]
```

### 3.3 wake_by_val：消费所有权唤醒

```rust
unsafe fn wake_by_val(ptr: *const ()) {
    let header = ptr as *const Header;
    let raw = RawTask::from_raw(NonNull::new_unchecked(header as *mut Header));
    // 消费 Waker 的引用计数（转移给 Notified 或直接释放）
    raw.wake_by_val();
    // 注意：不调用 drop_waker，因为引用计数已在 wake_by_val 内部处理
}
```

`wake_by_val` 对应 `Waker::wake(self)`——消费 Waker 的所有权。引用计数的处理由 `transition_to_notified_by_val` 决定：

```mermaid
graph TD
    WBV["wake_by_val(ptr)"] --> TNV["state.transition_to_notified_by_val()"]
    TNV --> Check2{"任务状态?"}
    Check2 -->|"IDLE → NOTIFIED\n(正常路径)"| Submit["waker 引用转移给 Notified\n调用 scheduler.schedule(notified)\n无 ref_inc/ref_dec"]
    Check2 -->|"RUNNING\n(poll 期间被唤醒)"| SetNotified["设置 NOTIFIED 位\nref_dec（消费 waker 引用）\n→ DoNothing"]
    Check2 -->|"COMPLETE/NOTIFIED\n(已完成或已通知)"| RefDec["ref_dec（消费 waker 引用）\n可能触发 dealloc"]
```

**零开销的引用计数转移**：在正常路径（IDLE → NOTIFIED）中，waker 的引用计数被"重命名"为 Notified 的引用计数，没有任何原子操作。

### 3.4 wake_by_ref：借用唤醒

```rust
unsafe fn wake_by_ref(ptr: *const ()) {
    let header = ptr as *const Header;
    let raw = RawTask::from_raw(NonNull::new_unchecked(header as *mut Header));
    // 借用唤醒：需要先增加引用计数，再调用 wake
    raw.wake_by_ref();
}
```

`wake_by_ref` 对应 `Waker::wake_by_ref(&self)`——不消费 Waker。需要先 `ref_inc`，再执行与 `wake_by_val` 相同的逻辑：

```mermaid
graph TD
    WBREF["wake_by_ref(ptr)"] --> RefInc2["state.ref_inc()\n增加引用计数（为新 Notified 准备）"]
    RefInc2 --> TNR["state.transition_to_notified_by_ref()"]
    TNR --> Check3{"任务状态?"}
    Check3 -->|"IDLE → NOTIFIED"| Submit2["新引用转移给 Notified\nscheduler.schedule(notified)"]
    Check3 -->|"RUNNING/COMPLETE/NOTIFIED"| RefDec2["ref_dec（消费刚增加的引用）"]
```

**wake_by_val vs wake_by_ref 的开销对比**：

| 操作 | 引用计数变化 | 原子操作次数 |
|------|------------|------------|
| `wake_by_val`（正常路径） | 0（转移） | 1（CAS） |
| `wake_by_ref`（正常路径） | +1 再转移 | 2（ref_inc + CAS） |
| `wake_by_val`（已通知） | -1 | 2（CAS + ref_dec） |
| `wake_by_ref`（已通知） | +1 -1 = 0 | 3（ref_inc + CAS + ref_dec） |

**结论**：`wake_by_val` 在正常路径上只需 1 次原子操作，比 `wake_by_ref` 少 1 次。这就是为什么 Tokio 的 `ScheduledIo::wake` 优先使用 `wake_by_val`（通过 `take()` 取出 waker 所有权）。

---

## 4 WakerRef：零开销借用型 Waker

源码：`waker.rs:23-58`

在 `Harness::poll_inner` 中，每次 poll 都需要构造一个 `Context`，其中包含 `&Waker`。若每次都 clone Waker（增加引用计数），会有不必要的原子操作开销。

`WakerRef` 通过 `ManuallyDrop<Waker>` 解决这个问题：

```rust
pub(super) fn waker_ref<S>(header: &NonNull<Header>) -> WakerRef<'_, S> {
    // 构造 Waker，但用 ManuallyDrop 包裹，防止 drop 时减少引用计数
    let waker = unsafe { ManuallyDrop::new(Waker::from_raw(raw_waker(*header))) };
    WakerRef { waker, _p: PhantomData }
}
```

```mermaid
graph TD
    subgraph NORMAL_WAKER["普通 Waker（有开销）"]
        NW1["Waker::clone()\n→ ref_inc（+1 原子操作）"]
        NW2["Context::from_waker(&waker)"]
        NW3["future.poll(cx)"]
        NW4["drop(waker)\n→ ref_dec（+1 原子操作）"]
        NW1 --> NW2 --> NW3 --> NW4
    end

    subgraph WAKER_REF["WakerRef（零开销）"]
        WR1["waker_ref(&header)\n→ ManuallyDrop::new(Waker)\n无 ref_inc"]
        WR2["Context::from_waker(&waker_ref)"]
        WR3["future.poll(cx)"]
        WR4["drop(waker_ref)\n→ ManuallyDrop，无 ref_dec"]
        WR1 --> WR2 --> WR3 --> WR4
    end
```

**生命周期安全**：`WakerRef<'a>` 的生命周期绑定到 `Header` 引用 `'a`。在 `Harness::poll_inner` 中，`Header` 在整个 poll 期间有效（任务持有自身引用），所以这是安全的。

---

## 5 静态 WAKER_VTABLE 与 will_wake

源码：`waker.rs:154-164`

```rust
static WAKER_VTABLE: RawWakerVTable =
    RawWakerVTable::new(clone_waker, wake_by_val, wake_by_ref, drop_waker);

fn raw_waker(header: NonNull<Header>) -> RawWaker {
    let ptr = header.as_ptr() as *const ();
    RawWaker::new(ptr, &WAKER_VTABLE)
}
```

**为什么必须用全局静态 vtable？**

`Waker::will_wake` 通过比较 vtable 指针来判断两个 Waker 是否等价：

```rust
// std::task::Waker::will_wake 的实现
pub fn will_wake(&self, other: &Waker) -> bool {
    self.waker == other.waker
    // 等价于：self.data == other.data && self.vtable == other.vtable
}
```

若每个任务使用不同的 vtable（如每次 spawn 时动态创建），`will_wake` 永远返回 false，导致不必要的 waker 更新：

```rust
// ScheduledIo::poll_readiness 中的 waker 更新逻辑
if !cx.waker().will_wake(stored_waker) {
    // will_wake 返回 false → 更新 waker（clone + drop，2 次原子操作）
    *stored_waker = cx.waker().clone();
}
// will_wake 返回 true → 跳过更新（0 次原子操作）
```

使用全局静态 vtable 确保所有 Tokio 任务的 Waker 共享同一个 vtable 地址，`will_wake` 只需比较 data 指针（即 Header 地址）即可正确判断。

---

## 6 完整唤醒路径：从 ScheduledIo 到任务入队

以 `ScheduledIo::wake(READABLE)` 为例，追踪完整的唤醒路径：

```mermaid
graph TD
    SIO_WAKE["ScheduledIo::wake(ready)"] --> LockWaiters["waiters.lock()"]
    LockWaiters --> TakeWaker["waker = waiters.reader.take()\n取出 Waker 所有权"]
    TakeWaker --> DropLock["drop(lock)\n释放 waiters 锁"]
    DropLock --> WakeByVal["waker.wake()\n= Waker::wake(self)\n= wake_by_val(ptr)"]
    WakeByVal --> TNV2["state.transition_to_notified_by_val()"]
    TNV2 -->|"IDLE → NOTIFIED"| Schedule["scheduler.schedule(notified)\n= Arc(Handle)::schedule(notified)"]
    Schedule --> ScheduleTask["Handle::schedule_task(notified, is_yield=false)"]
    ScheduleTask --> WithCurrent["with_current(|maybe_cx| ...)"]
    WithCurrent -->|"在 worker 线程上"| ScheduleLocal["schedule_local(core, task, false)\n→ lifo_slot 或 run_queue"]
    WithCurrent -->|"非 worker 线程"| ScheduleRemote["push_remote_task(task)\nnotify_parked_remote()"]
```

**关键路径长度**：从 `ScheduledIo::wake` 到任务入队，整个路径只有约 5-6 个函数调用，无额外分配，无锁（本地调度路径）。

---

## 7 多个 Waker 的并发安全

`ScheduledIo` 的 `waiters` 字段受 `Mutex` 保护，确保同一时刻只有一个 Waker 被存储和取出：

```mermaid
graph TD
    subgraph CONCURRENT["并发场景：两个任务等待同一 fd"]
        T1["Task A: poll_readiness\n→ waiters.lock()\n→ waiters.reader = Some(waker_a)\n→ unlock"]
        T2["Task B: poll_readiness\n→ waiters.lock()\n→ waiters.reader = Some(waker_b)\n  (覆盖 waker_a！)\n→ unlock"]
        T1 --> T2
        T2 --> NOTE["注意：waker_a 被 drop\nTask A 永远不会被唤醒！"]
    end
```

这就是 `Registration::poll_read_ready` 文档中的"互斥要求"：

> 使用 poll 路径要求调用者保证互斥性——同一时刻只能有一个任务调用此方法。如果多个任务同时调用，只有最后一个注册的 Waker 会被通知。

正确的多任务等待应使用 `async_io` 或 `try_io` 配合外部同步原语（如 `Mutex<TcpStream>`）。

---

## 8 1000 任务场景下的 Waker 统计

```
1000 个任务，每个任务等待一次 I/O：

Waker 操作统计：
  spawn 时：无 Waker 操作
  首次 poll（注册 Waker）：
    waker_ref()：0 次原子操作（ManuallyDrop）
    cx.waker().clone()：1000 次 ref_inc（存入 ScheduledIo）
  I/O 事件到来（唤醒）：
    wake_by_val()：1000 次 CAS（transition_to_notified_by_val）
    （正常路径：0 次 ref_inc/ref_dec，引用转移）
  第二次 poll（读取数据）：
    waker_ref()：0 次原子操作
    clear_readiness()：1000 次 fetch_update（清除就绪位）
  任务完成：
    drop(JoinHandle)：1000 次 ref_dec

总原子操作：约 3000 次（clone + wake + drop）
平均每任务：3 次原子操作（不含 state 转换）
```

---

## 9 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `WakerRef` 结构体 | `runtime/task/waker.rs:23-28` |
| `waker_ref` 函数 | `runtime/task/waker.rs:37-49` |
| `clone_waker` | `runtime/task/waker.rs:93-103` |
| `drop_waker` | `runtime/task/waker.rs:108-120` |
| `wake_by_val` | `runtime/task/waker.rs:124-136` |
| `wake_by_ref` | `runtime/task/waker.rs:140-152` |
| `WAKER_VTABLE` | `runtime/task/waker.rs:156-157` |
| `raw_waker` | `runtime/task/waker.rs:162-164` |
| `transition_to_notified_by_val` | `runtime/task/state.rs:245-278` |
| `transition_to_notified_by_ref` | `runtime/task/state.rs:280-310` |
| `ScheduledIo::wake` | `runtime/io/scheduled_io.rs:408-460` |
