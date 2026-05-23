# 15 大量任务调度流程 — 20 任务 Vtable 与类型擦除机制

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 Tokio 任务的类型擦除机制：`RawTask` 如何通过 `Vtable` 函数指针实现对泛型 `Cell<T,S>` 的类型擦除调用、`OffsetHelper` 编译期偏移量计算、`#[repr(C)]` 布局保证，以及与 Rust trait object 的对比。

---

## 1 问题：如何存储不同类型的任务

Tokio 的调度器需要在同一个队列中存储不同类型的任务（不同的 Future 类型 T 和调度器类型 S）。Rust 的类型系统不允许直接存储 `Cell<T1, S>` 和 `Cell<T2, S>` 在同一个 `Vec` 中。

解决方案：**类型擦除**——将所有任务统一表示为 `RawTask`（只含一个 `NonNull<Header>` 指针），通过 `Vtable` 函数指针实现对具体类型的分发。

```mermaid
graph TD
    subgraph TYPED["类型化层（编译期）"]
        C1["Cell(MyFuture, Arc(Handle))\n  Header\n  Core(MyFuture, Arc(Handle))\n  Trailer"]
        C2["Cell(OtherFuture, Arc(Handle))\n  Header\n  Core(OtherFuture, Arc(Handle))\n  Trailer"]
    end

    subgraph ERASED["类型擦除层（运行时）"]
        R1["RawTask { ptr: NonNull(Header) }"]
        R2["RawTask { ptr: NonNull(Header) }"]
        VT1["&'static Vtable\n  poll: poll::(MyFuture, Handle)\n  dealloc: dealloc::(MyFuture, Handle)\n  ..."]
        VT2["&'static Vtable\n  poll: poll::(OtherFuture, Handle)\n  dealloc: dealloc::(OtherFuture, Handle)\n  ..."]
    end

    C1 -->|"Header.vtable"| VT1
    C2 -->|"Header.vtable"| VT2
    C1 -->|"ptr"| R1
    C2 -->|"ptr"| R2
```

---

## 2 RawTask：类型擦除的任务句柄

源码：`tokio/src/runtime/task/raw.rs:20-23`

```rust
#[derive(Clone)]
pub(crate) struct RawTask {
    ptr: NonNull<Header>,  // 指向 Cell<T,S> 的首部（Header）
}
```

`RawTask` 只有 8 字节（一个指针），可以安全地在队列中存储和传递。所有操作通过 `Header.vtable` 中的函数指针分发。

### 关键操作

```rust
impl RawTask {
    // 驱动 Future 执行一步
    pub(super) fn poll(self) {
        let vtable = self.header().vtable;
        unsafe { (vtable.poll)(self.ptr) }
    }

    // 释放内存
    pub(super) fn dealloc(self) {
        let vtable = self.header().vtable;
        unsafe { (vtable.dealloc)(self.ptr) }
    }

    // 读取输出（JoinHandle 调用）
    pub(super) unsafe fn try_read_output(self, dst: *mut (), waker: &Waker) {
        let vtable = self.header().vtable;
        unsafe { (vtable.try_read_output)(self.ptr, dst, waker) }
    }
}
```

---

## 3 Vtable：任务的虚函数表

源码：`raw.rs:29-64`

```mermaid
graph TD
    subgraph VT["Vtable (每种 T+S 组合一个静态实例)"]
        POLL["poll: unsafe fn(NonNull(Header))\n→ Harness::poll()"]
        SCHED["schedule: unsafe fn(NonNull(Header))\n→ 将任务重新入队"]
        DEALLOC["dealloc: unsafe fn(NonNull(Header))\n→ Box::from_raw(cell_ptr)"]
        TRO["try_read_output: unsafe fn(NonNull(Header), *mut (), &Waker)\n→ Harness::try_read_output()"]
        DJHS["drop_join_handle_slow: unsafe fn(NonNull(Header))\n→ Harness::drop_join_handle_slow()"]
        DAH["drop_abort_handle: unsafe fn(NonNull(Header))\n→ ref_dec"]
        SHUT["shutdown: unsafe fn(NonNull(Header))\n→ Harness::shutdown()"]
        TO["trailer_offset: usize\n编译期计算的 Trailer 偏移量"]
        SO["scheduler_offset: usize\n编译期计算的 scheduler 偏移量"]
        IO["id_offset: usize\n编译期计算的 task id 偏移量"]
        POLL --> SCHED --> DEALLOC --> TRO --> DJHS --> DAH --> SHUT --> TO --> SO --> IO
    end
```

### vtable 函数的实现模式

每个 vtable 函数都遵循相同的模式：将 `NonNull<Header>` 转换回 `Harness<T, S>`，然后调用对应的方法：

```rust
// raw.rs 中的 poll 函数
unsafe fn poll<T: Future, S: Schedule>(ptr: NonNull<Header>) {
    let harness = Harness::<T, S>::from_raw(ptr);
    harness.poll();
}

// raw.rs 中的 dealloc 函数
unsafe fn dealloc<T: Future, S: Schedule>(ptr: NonNull<Header>) {
    let harness = Harness::<T, S>::from_raw(ptr);
    harness.dealloc();
}

// raw.rs 中的 try_read_output 函数
unsafe fn try_read_output<T: Future, S: Schedule>(
    ptr: NonNull<Header>,
    dst: *mut (),
    waker: &Waker,
) {
    // dst 是 *mut Poll<Result<T::Output>> 的类型擦除版本
    let dst = dst as *mut Poll<super::Result<T::Output>>;
    let harness = Harness::<T, S>::from_raw(ptr);
    harness.try_read_output(&mut *dst, waker);
}
```

**类型安全保证**：`try_read_output` 的 `dst` 参数是 `*mut ()`（类型擦除），但在函数内部被转换回 `*mut Poll<Result<T::Output>>`。这是安全的，因为调用者（`JoinHandle<T>::poll`）保证了类型匹配——`JoinHandle<T>` 只会调用对应 `T` 类型的 vtable。

---

## 4 OffsetHelper：编译期偏移量计算

源码：`raw.rs:85-130`

`Cell<T, S>` 的内存布局（`#[repr(C)]`）：

```
Cell<T, S>:
  offset 0:                Header
  offset sizeof(Header) + padding: Core<T, S>
  offset sizeof(Header) + sizeof(Core<T,S>) + padding: Trailer
```

由于 `T` 和 `S` 是泛型参数，`Core<T, S>` 的大小和对齐在编译期才能确定。`OffsetHelper` 通过关联常量在编译期计算这些偏移量：

```rust
struct OffsetHelper<T, S>(T, S);

impl<T: Future, S: Schedule> OffsetHelper<T, S> {
    const TRAILER_OFFSET: usize = get_trailer_offset(
        std::mem::size_of::<Header>(),
        std::mem::size_of::<Core<T, S>>(),
        std::mem::align_of::<Core<T, S>>(),
        std::mem::align_of::<Trailer>(),
    );

    const SCHEDULER_OFFSET: usize = get_core_offset(
        std::mem::size_of::<Header>(),
        std::mem::align_of::<Core<T, S>>(),
    );
}
```

**为什么需要偏移量？**

从 `Header*` 访问 `Trailer` 或 `scheduler` 字段时，需要知道它们相对于 `Header` 的偏移量：

```rust
// 从 Header 指针获取 Trailer 引用
pub(super) fn trailer(&self) -> &Trailer {
    let offset = self.header().vtable.trailer_offset;
    unsafe {
        let trailer = (self.ptr.as_ptr() as *const u8)
            .add(offset) as *const Trailer;
        &*trailer
    }
}
```

---

## 5 #[repr(C)] 的关键作用

`Cell<T, S>` 使用 `#[repr(C)]` 确保字段按声明顺序排列，且 `Header` 始终在偏移 0：

```rust
#[repr(C)]
pub(super) struct Cell<T: Future, S> {
    pub(super) header: Header,   // 偏移 0
    pub(super) core: Core<T, S>, // 偏移 sizeof(Header) + padding
    pub(super) trailer: Trailer, // 偏移 sizeof(Header) + sizeof(Core) + padding
}
```

**关键保证**：

```mermaid
graph TD
    subgraph REPR_C["#[repr(C)] 保证"]
        G1["Header 始终在偏移 0\n→ Cell* == Header*\n→ 可以安全地在两者之间转换"]
        G2["字段顺序固定\n→ 偏移量可以在编译期计算"]
        G3["不同 T/S 的 Cell 有相同的 Header 布局\n→ 所有任务共用同一套 Header 操作"]
        G1 --> G2 --> G3
    end
```

若没有 `#[repr(C)]`，Rust 编译器可能重排字段顺序（为了优化内存对齐），导致 `Header*` 不等于 `Cell*`，整个类型擦除机制就会崩溃。

---

## 6 与 Rust trait object 的对比

Tokio 的 vtable 机制与 Rust 的 trait object（`dyn Future`）类似，但有重要区别：

```mermaid
graph LR
    subgraph TRAIT_OBJ["Rust trait object (dyn Future)"]
        TO1["fat pointer: (data_ptr, vtable_ptr)"]
        TO2["vtable: { drop, size, align, poll, ... }"]
        TO3["每个 dyn Future 实例携带 vtable 指针\n（16 字节 fat pointer）"]
        TO1 --> TO2 --> TO3
    end

    subgraph TOKIO_VT["Tokio Vtable"]
        TV1["thin pointer: Header*（8 字节）"]
        TV2["vtable 存储在 Header.vtable 字段\n（不在指针中）"]
        TV3["自定义 vtable，包含更多操作\n（poll, schedule, dealloc, try_read_output, ...）"]
        TV1 --> TV2 --> TV3
    end
```

| 特性 | `dyn Future` | Tokio Vtable |
|------|-------------|-------------|
| 指针大小 | 16 字节（fat pointer） | 8 字节（thin pointer） |
| vtable 位置 | 指针中 | Header 字段 |
| 操作数量 | 仅 Future::poll | poll + schedule + dealloc + ... |
| 自定义操作 | ❌ | ✅ |
| 编译期偏移 | ❌ | ✅ |

**为什么不用 `Box<dyn Future>`？**

1. `Box<dyn Future>` 是 16 字节 fat pointer，而 `RawTask` 只有 8 字节
2. `dyn Future` 的 vtable 只有 `poll`，无法添加 `schedule`、`dealloc` 等自定义操作
3. Tokio 需要在 vtable 中存储偏移量（`trailer_offset` 等），这是 `dyn` 无法做到的

---

## 7 静态 Vtable 的内存效率

每种 `(T, S)` 组合对应一个**静态** `Vtable` 实例（存储在只读数据段）：

```rust
pub(super) fn vtable<T: Future, S: Schedule>() -> &'static Vtable {
    &Vtable {
        poll: poll::<T, S>,
        // ...
    }
}
```

**内存布局**：

```
只读数据段（.rodata）：
  Vtable for (MyFuture, Arc<Handle>):
    poll:    0x... (函数指针)
    dealloc: 0x...
    ...
    trailer_offset: 48
    scheduler_offset: 32

  Vtable for (OtherFuture, Arc<Handle>):
    poll:    0x... (不同的函数指针)
    dealloc: 0x...
    ...
    trailer_offset: 64  (OtherFuture 更大，偏移不同)
    scheduler_offset: 32

堆（每个任务实例）：
  Cell<MyFuture, Arc<Handle>>:
    Header { vtable: &Vtable_MyFuture, state: ..., ... }
    Core<MyFuture, Arc<Handle>> { scheduler: ..., stage: ... }
    Trailer { owned: ..., waker: ... }
```

每个任务实例只需存储一个 `&'static Vtable` 指针（8 字节），所有相同类型的任务共享同一个 vtable 实例。

---

## 8 完整调用链：从 RawTask::poll 到 Future::poll

```mermaid
graph TD
    RT["RawTask::poll(self)"] --> GetVT["let vtable = self.header().vtable"]
    GetVT --> CallPoll["(vtable.poll)(self.ptr)\n= poll::(T, S)(ptr)"]
    CallPoll --> FromRaw["Harness::(T,S)::from_raw(ptr)\n= ptr as *mut Cell(T,S)"]
    FromRaw --> HarnessPoll["Harness::poll(self)\n= self.poll_inner()"]
    HarnessPoll --> TransRun["state.transition_to_running()\nref_dec, NOTIFIED→0, RUNNING=1"]
    TransRun --> WakerRef["waker_ref(&header_ptr)\n零开销借用型 Waker"]
    WakerRef --> FuturePoll["core.stage.poll(cx)\n= T::poll(pin_future, cx)\n用户的 async fn 执行一步"]
    FuturePoll -->|"Pending"| TransIdle["state.transition_to_idle()\nRUNNING→0"]
    FuturePoll -->|"Ready(output)"| StoreOutput["core.store_output(Ok(output))\nstage: Running(T) → Finished(Ok(v))"]
    StoreOutput --> TransComplete["state.transition_to_complete()\nXOR(RUNNING|COMPLETE)"]
    TransComplete --> WakeJoin["trailer.wake_join()\n唤醒 JoinHandle"]
```

---

## 9 1000 任务场景下的 Vtable 分布

```
假设 1000 个任务，类型分布：
  800 个 async fn do_io(i: u32) -> u32
  150 个 async fn do_cpu(data: Vec<u8>) -> Vec<u8>
  50  个 async fn do_mixed(x: u32, y: String) -> String

Vtable 实例数量：3 个（每种类型一个）
  Vtable_do_io:    存储在 .rodata，8 个函数指针 + 3 个偏移量
  Vtable_do_cpu:   存储在 .rodata，8 个函数指针 + 3 个偏移量（偏移量不同）
  Vtable_do_mixed: 存储在 .rodata，8 个函数指针 + 3 个偏移量

每个任务实例：
  Header.vtable = &Vtable_do_io（或其他）
  8 字节指针，指向只读数据段

总 vtable 内存：3 × (8×8 + 3×8) = 3 × 88 = 264 字节（极小）
每任务额外开销：8 字节（vtable 指针）
```

---

## 10 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `RawTask` 结构体 | `runtime/task/raw.rs:20-23` |
| `Vtable` 结构体 | `runtime/task/raw.rs:29-64` |
| `vtable::(T,S)` 函数 | `runtime/task/raw.rs:68-83` |
| `OffsetHelper` | `runtime/task/raw.rs:85-130` |
| `get_trailer_offset` | `runtime/task/raw.rs:132-160` |
| `get_core_offset` | `runtime/task/raw.rs:162-175` |
| `poll::(T,S)` vtable 函数 | `runtime/task/raw.rs:340-345` |
| `dealloc::(T,S)` vtable 函数 | `runtime/task/raw.rs:347-352` |
| `try_read_output::(T,S)` | `runtime/task/raw.rs:376-388` |
| `shutdown::(T,S)` | `runtime/task/raw.rs:400-410` |
| `Cell` 结构体 (`#[repr(C)]`) | `runtime/task/core.rs:78-87` |
| `Harness::from_raw` | `runtime/task/harness.rs:30-40` |
