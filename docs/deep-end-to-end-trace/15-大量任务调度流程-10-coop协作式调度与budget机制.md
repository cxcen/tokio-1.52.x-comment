# 15 大量任务调度流程 — 10 coop 协作式调度与 budget 机制

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 Tokio 的协作式调度实现：`coop::budget` 如何限制单个任务的连续执行时间，`yield_now` 如何触发任务让出，以及 budget 耗尽时的 `Defer` 队列处理。

---

## 1 为什么需要协作式调度

Rust 的 async/await 是协作式的：任务只有在 `await` 点才会让出 CPU。若某个任务的 `poll` 实现中有一个"永远就绪"的循环（如从不阻塞的 channel 持续接收），它会独占 worker 线程，饿死其他任务。

```rust
// 危险：若 rx 永远有数据，此任务永不让出
async fn drain_all(mut rx: mpsc::Receiver<u32>) {
    while let Some(val) = rx.recv().await {
        process(val);
    }
}
```

Tokio 的解决方案：**在标准库组件（channel、I/O、semaphore 等）的 `poll` 实现中插入 yield 点**，通过 `coop::poll_proceed` 消耗 budget，budget 耗尽时强制返回 `Poll::Pending`。

---

## 2 Budget 数据结构

源码：`tokio/src/task/coop/mod.rs` 第 97–127 行

```rust
pub(crate) struct Budget(Option<u8>);

impl Budget {
    const fn initial() -> Budget {
        Budget(Some(128))  // 每次 poll 分配 128 个操作单位
    }

    pub(crate) const fn unconstrained() -> Budget {
        Budget(None)  // None 表示无限制（unconstrained 模式）
    }

    fn has_remaining(self) -> bool {
        self.0.map_or(true, |budget| budget > 0)
    }
}
```

`Budget` 是一个 `Option<u8>`：
- `Some(n)`：还有 `n` 个操作单位可用
- `None`：无限制（`unconstrained` 模式，或 `block_in_place` 期间）

Budget 存储在**线程局部变量**中（`context::budget`），每个线程独立维护，无需同步。

---

## 3 budget 的生命周期

源码：`tokio/src/task/coop/mod.rs` 第 132–168 行

```mermaid
graph TD
    RunTask["run_task(task, core)\n= coop::budget(|| task.run())"] --> SetBudget["with_budget(Budget::initial(), f)\n  prev = cell.get()\n  cell.set(Budget::Some(128))\n  执行 f()"]
    SetBudget --> TaskPoll["task.run()\n  Future::poll(cx)\n  内部调用 poll_proceed 消耗 budget"]
    TaskPoll --> ResetGuard["ResetGuard::drop()\n  cell.set(prev)\n  恢复之前的 budget"]
```

**嵌套 budget**：`with_budget` 使用 RAII 守卫（`ResetGuard`）在函数返回时恢复之前的 budget 值。这允许嵌套调用（如 `block_in_place` 内部的 `coop::stop()`）正确恢复状态。

---

## 4 poll_proceed：消耗 budget 的核心函数

源码：`tokio/src/task/coop/mod.rs` 第 343–364 行

```mermaid
graph TD
    PollProceed["poll_proceed(cx)"] --> GetBudget["context::budget(|cell| ...)"]
    GetBudget --> Decrement["budget.decrement()"]
    Decrement --> DecrResult{"decrement.success?"}
    DecrResult -->|"是 (budget > 0)"| CreateRestore["restore = RestoreOnPending::new(cell.get())\ncell.set(budget)\n返回 Poll::Ready(restore)"]
    DecrResult -->|"否 (budget == 0)"| RegisterWaker["register_waker(cx)\n= context::defer(cx.waker())\n将 Waker 加入 defer 队列\n返回 Poll::Pending"]
```

**`RestoreOnPending` 的作用**：

```rust
pub struct RestoreOnPending(Cell<Budget>, PhantomData<*mut ()>);

impl RestoreOnPending {
    pub fn made_progress(&self) {
        self.0.set(Budget::unconstrained());  // 标记"已取得进展"
    }
}

impl Drop for RestoreOnPending {
    fn drop(&mut self) {
        let budget = self.0.get();
        if !budget.is_unconstrained() {
            // 若未调用 made_progress()，恢复 budget 到消耗前的值
            let _ = context::budget(|cell| cell.set(budget));
        }
    }
}
```

设计意图：若 `poll_proceed` 返回 `Ready` 但调用者最终返回 `Pending`（即没有取得进展），`RestoreOnPending` 会在 drop 时恢复 budget，避免"空消耗"。只有调用 `made_progress()` 后，budget 消耗才被确认。

---

## 5 budget.decrement：减少计数

源码：`tokio/src/task/coop/mod.rs` 第 411–440 行

```rust
fn decrement(&mut self) -> BudgetDecrement {
    if let Some(num) = &mut self.0 {
        if *num > 0 {
            *num -= 1;
            BudgetDecrement { success: true, hit_zero: *num == 0 }
        } else {
            BudgetDecrement { success: false, hit_zero: false }
        }
    } else {
        // unconstrained 模式：永远成功，不减少
        BudgetDecrement { success: true, hit_zero: false }
    }
}
```

`hit_zero` 为 `true` 时，`poll_proceed` 会调用 `inc_budget_forced_yield_count()` 更新指标（记录被强制 yield 的次数）。

---

## 6 register_waker：budget 耗尽时的处理

源码：`tokio/src/task/coop/mod.rs` 第 396–398 行（运行时模式）

```rust
fn register_waker(cx: &mut Context<'_>) {
    context::defer(cx.waker());
}
```

`context::defer` 将 Waker 加入当前线程的 `Defer` 队列（`Context.defer`），而非立即调用 `wake()`。

**为什么不立即 wake？**

若立即调用 `wake()`，任务会被立即重新入队，但 budget 已耗尽，下次 poll 时 `poll_proceed` 仍会返回 `Pending`，造成无效循环。延迟到 park 完成后再唤醒，确保任务在下一个调度周期才重新执行。

---

## 7 Defer 队列

源码：`tokio/src/runtime/scheduler/defer.rs`

```rust
pub(crate) struct Defer {
    deferred: RefCell<Vec<Waker>>,
}
```

`Defer` 是线程局部的（存于 `Context.defer`），使用 `RefCell` 提供内部可变性，无需同步。

### 7.1 defer：加入队列

```rust
pub(crate) fn defer(&self, waker: &Waker) {
    let mut deferred = self.deferred.borrow_mut();
    // 去重：若末尾 Waker 与新 Waker 等价，跳过
    if let Some(last) = deferred.last() {
        if last.will_wake(waker) {
            return;
        }
    }
    deferred.push(waker.clone());
}
```

**去重优化**：若同一任务连续多次调用 `yield_now`（或 `poll_proceed` 多次耗尽 budget），只需在队列中保留一个 Waker。`will_wake` 通过比较 vtable 指针和 data 指针判断两个 Waker 是否等价。

### 7.2 wake：唤醒所有延迟任务

```rust
pub(crate) fn wake(&self) {
    while let Some(waker) = self.deferred.borrow_mut().pop() {
        waker.wake();
    }
}
```

从队列末尾弹出（LIFO 顺序），与 `yield_now` 的语义一致：最后 yield 的任务最先被重新调度。

### 7.3 何时调用 defer.wake()

```mermaid
graph TD
    W1["park_yield(core)\n零超时 park 后"] --> Wake1["cx.defer.wake()"]
    W2["park(core)\n真正 park 后"] --> Wake2["cx.defer.wake()"]
    W3["block_in_place\ncore 被转移前"] --> Wake3["cx.defer.wake()"]
    W4["run() 结束\n(block_in_place 导致 core 丢失)"  ] --> Wake4["cx.defer.wake()"]
```

> 源码：`worker.rs` 第 463、572、623、892 行

---

## 8 yield_now 的完整流程

源码：`tokio/src/task/yield_now.rs`

```rust
pub async fn yield_now() {
    let mut yielded = false;
    poll_fn(|cx| {
        ready!(crate::trace::trace_leaf(cx));
        if yielded {
            return Poll::Ready(());
        }
        // 第一次 poll：注册 Waker 到 defer 队列，返回 Pending
        context::defer(cx.waker());
        yielded = true;
        Poll::Pending
    }).await
}
```

```mermaid
graph TD
    YieldNow["tokio::task::yield_now().await"] --> FirstPoll["第一次 poll:\n  context::defer(cx.waker())\n  Waker 加入 defer 队列\n  返回 Poll::Pending"]
    FirstPoll --> TaskIdle["任务进入 Idle 状态\n等待 Waker 被调用"]
    TaskIdle --> ParkOrYield["worker 执行其他任务\n或进入 park_yield"]
    ParkOrYield --> DeferWake["cx.defer.wake()\n调用 Waker.wake()\n任务重新入队"]
    DeferWake --> SecondPoll["第二次 poll:\n  yielded = true\n  返回 Poll::Ready(())"]
    SecondPoll --> Continue["任务继续执行"]
```

**注意**：`yield_now` 不经过 `poll_proceed`，它直接调用 `context::defer`，不消耗 budget。这是"主动让出"而非"被强制让出"。

---

## 9 consume_budget：主动消耗 budget

源码：`tokio/src/task/coop/consume_budget.rs`

```rust
pub async fn consume_budget() {
    let mut status = Poll::Pending;
    poll_fn(move |cx| {
        ready!(crate::trace::trace_leaf(cx));
        if status.is_ready() {
            return status;
        }
        status = crate::task::coop::poll_proceed(cx).map(|restore| {
            restore.made_progress();
        });
        status
    }).await
}
```

```mermaid
graph TD
    ConsumeBudget["tokio::task::consume_budget().await"] --> PollProceed2["poll_proceed(cx)"]
    PollProceed2 --> BudgetCheck{"budget > 0?"}
    BudgetCheck -->|"是"| Ready["返回 Poll::Ready(restore)\n  restore.made_progress()\n  budget -= 1\n  status = Ready\n  下次 poll 直接返回 Ready"]
    BudgetCheck -->|"否 (budget 耗尽)"| Pending["register_waker(cx)\n  Waker 加入 defer 队列\n  返回 Poll::Pending\n  任务等待下次调度周期"]
```

`consume_budget` 适用于长计算循环中手动插入 yield 点，避免独占 worker。

---

## 10 标准库组件中的 poll_proceed 使用

Tokio 的 channel、semaphore、I/O 等组件在 `poll` 实现中调用 `poll_proceed`：

```mermaid
graph TD
    MpscRecv["mpsc::Receiver::poll_recv(cx)"] --> PollProceed3["coop::poll_proceed(cx)"]
    PollProceed3 -->|"Ready(restore)"| TryRecv["尝试从 channel 取数据"]
    TryRecv -->|"有数据"| MadeProgress["restore.made_progress()\n返回 Poll::Ready(Some(val))"]
    TryRecv -->|"无数据"| NoProg["restore 被 drop\n  budget 恢复\n  返回 Poll::Pending"]
    PollProceed3 -->|"Pending (budget 耗尽)"| ForceYield["返回 Poll::Pending\n  任务被强制让出"]
```

**关键设计**：只有在"取到数据"（取得进展）时才调用 `made_progress()`，确认 budget 消耗。若没有取到数据（返回 Pending），`RestoreOnPending` 会恢复 budget，避免空消耗。

---

## 11 unconstrained：绕过 budget 限制

源码：`tokio/src/task/coop/unconstrained.rs`

```rust
pub async fn unconstrained<F: Future>(f: F) -> F::Output {
    coop::with_unconstrained(|| f).await
}
```

`with_unconstrained` 将 budget 设置为 `Budget::None`（无限制），`poll_proceed` 永远返回 `Ready`，任务不会被强制 yield。

适用场景：已知任务会快速完成，不需要 coop 保护；或在测试中需要确定性行为。

---

## 12 budget 与 LIFO 的交互

在 `run_task` 的 LIFO 循环中，budget 耗尽会中断 LIFO 执行：

```mermaid
graph TD
    LifoLoop["LIFO 循环"] --> TakeLifo["core.lifo_slot.take()"]
    TakeLifo -->|"Some(task)"| BudgetCheck2{"coop::has_budget_remaining()?"}
    BudgetCheck2 -->|"否 (budget 耗尽)"| PushBack["run_queue.push_back_or_overflow(task)\n推回队列，不再 LIFO 执行"]
    BudgetCheck2 -->|"是"| RunLifo["task.run()\n继续 LIFO 循环"]
    PushBack --> ReturnCore["return Ok(core)"]
```

> 源码：`worker.rs` 第 730–740 行

这确保即使 LIFO 槽中有任务，budget 耗尽后也会让其他任务有机会执行。

---

## 13 高负载场景下的 budget 效果

在 1000 个并发任务中，若有大量 channel 消息传递：

```mermaid
graph TD
    Task1000["1000 个任务\n各自从 channel 接收消息"] --> BudgetLimit["每个任务每次 poll 最多消耗 128 个 budget\n= 最多处理 128 条消息"]
    BudgetLimit --> ForcedYield["budget 耗尽后强制 yield\n  Waker 加入 defer 队列\n  其他任务得以执行"]
    ForcedYield --> DeferWake2["park_yield 后 defer.wake()\n  任务重新入队\n  下次 poll 继续处理"]
```

**效果**：即使某个任务的 channel 持续有数据，它最多连续处理 128 条消息后就会让出，其他任务不会被饿死。

---

## 14 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `Budget` 结构体 | `task/coop/mod.rs:97-127` |
| `coop::budget(f)` | `task/coop/mod.rs:132-134` |
| `poll_proceed` | `task/coop/mod.rs:343-364` |
| `RestoreOnPending` | `task/coop/mod.rs:260-289` |
| `register_waker` | `task/coop/mod.rs:396-398` |
| `has_budget_remaining` | `task/coop/mod.rs:223-229` |
| `coop::stop()` | `task/coop/mod.rs:240-246` |
| `Defer` 结构体 | `runtime/scheduler/defer.rs:19-22` |
| `Defer::defer` | `runtime/scheduler/defer.rs:35-46` |
| `Defer::wake` | `runtime/scheduler/defer.rs:57-61` |
| `yield_now` | `task/yield_now.rs:38-55` |
| `consume_budget` | `task/coop/consume_budget.rs:25-39` |
| `run_task` 中的 budget 检查 | `scheduler/multi_thread/worker.rs:730-740` |

---

## 15 下一篇预告

**11 — I/O 驱动器与 epoll 集成**：追踪 Tokio 的 I/O 驱动器如何与 epoll（Linux）集成，`ScheduledIo` 如何管理每个 fd 的 Waker，以及 worker 的 park 机制如何与 I/O 事件处理协同工作。
