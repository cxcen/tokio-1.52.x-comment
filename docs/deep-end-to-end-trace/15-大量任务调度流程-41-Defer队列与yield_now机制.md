# 15 大量任务调度流程 — 41 Defer 队列与 yield_now 机制

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 `tokio::task::yield_now` 的实现：`Defer` 队列如何收集延迟唤醒的 Waker、`yield_now` 的 poll 状态机、与 coop budget 的交互，以及 1000 任务场景下的公平调度效果。

---

## 1 yield_now 的设计目标

`yield_now` 允许任务主动让出 CPU，将自身重新放入调度队列末尾，让其他任务有机会执行：

```mermaid
graph TD
    subgraph WITHOUT_YIELD["不使用 yield_now（可能饥饿）"]
        W1["任务 A: 无限循环处理数据\n  loop { process(data.pop()) }"]
        W2["任务 B: 等待执行\n  永远得不到 CPU"]
        W1 --> W2
    end

    subgraph WITH_YIELD["使用 yield_now（公平调度）"]
        Y1["任务 A: 处理一批数据后让出\n  process(data.pop())\n  yield_now().await"]
        Y2["任务 B: 获得执行机会\n  执行一次后任务 A 继续"]
        Y1 --> Y2 --> Y1
    end
```

---

## 2 yield_now 的实现

源码：`tokio/src/task/yield_now.rs`

```rust
pub async fn yield_now() {
    let mut yielded = false;
    poll_fn(|cx| {
        ready!(crate::trace::trace_leaf(cx));

        if yielded {
            return Poll::Ready(());
        }

        yielded = true;
        // 将 cx.waker() 加入 Defer 队列（而非立即 wake）
        context::defer(cx.waker());
        Poll::Pending
    })
    .await
}
```

### 2.1 两次 poll 的状态机

```mermaid
graph TD
    YN["yield_now().await"] --> Poll1["第 1 次 poll:\n  yielded = false\n  context::defer(cx.waker())\n  → Waker 加入 Defer 队列\n  yielded = true\n  返回 Poll::Pending"]
    Poll1 --> Defer["Defer 队列: [waker_A]"]
    Defer --> ParkOrContinue["调度器继续执行其他任务\n或 park 后 Defer::wake()"]
    ParkOrContinue --> Poll2["第 2 次 poll（被唤醒后）:\n  yielded = true\n  返回 Poll::Ready(())"]
    Poll2 --> Done["yield_now 完成\n任务继续执行"]
```

**关键设计**：`context::defer(cx.waker())` 不立即调用 `wake()`，而是将 waker 放入 `Defer` 队列。这确保当前任务不会立即重新入队，而是等到调度器处理完其他任务后再被唤醒。

---

## 3 Defer 队列

源码：`tokio/src/runtime/scheduler/defer.rs`

```rust
pub(crate) struct Defer {
    deferred: RefCell<Vec<Waker>>,  // 线程局部，非线程安全
}
```

### 3.1 defer：加入队列（去重优化）

```rust
pub(crate) fn defer(&self, waker: &Waker) {
    let mut deferred = self.deferred.borrow_mut();

    // 去重：若末尾 Waker 与新 Waker 等价，不重复添加
    if let Some(last) = deferred.last() {
        if last.will_wake(waker) {
            return;
        }
    }

    deferred.push(waker.clone());
}
```

**去重的意义**：若同一个任务连续调用多次 `yield_now()`（在循环中），只需将其 waker 加入队列一次，避免重复唤醒。

### 3.2 wake：唤醒所有延迟任务（LIFO 顺序）

```rust
pub(crate) fn wake(&self) {
    while let Some(waker) = self.deferred.borrow_mut().pop() {
        waker.wake();  // 从末尾弹出（LIFO）
    }
}
```

**LIFO 顺序**：最后 yield 的任务最先被重新调度。这与 LIFO slot 的设计一致，有利于缓存局部性。

---

## 4 Defer 在调度器中的触发时机

### 4.1 多线程调度器（multi_thread）

源码：`scheduler/multi_thread/worker.rs`

```mermaid
graph TD
    MainLoop["Worker 主循环"] --> NextTask{"next_task()?"}
    NextTask -->|"None（队列空）"| CheckDefer{"defer.is_empty()?"}
    CheckDefer -->|"否（有延迟任务）"| ParkYield["park_yield(core)\n零超时 park\n处理 I/O 事件"]
    ParkYield --> DeferWake["cx.defer.wake()\n唤醒所有延迟任务"]
    DeferWake --> MainLoop
    CheckDefer -->|"是"| Park["park(core)\n真正休眠"]
```

**park_yield 的作用**：零超时的 park（`epoll_wait(0)`）让 I/O 驱动器处理一轮事件，然后立即返回。之后 `defer.wake()` 唤醒所有延迟任务，它们重新入队等待执行。

### 4.2 current_thread 调度器

源码：`scheduler/current_thread/mod.rs`

```mermaid
graph TD
    BlockOn["block_on 主循环"] --> PollFuture["future.poll(cx)"]
    PollFuture -->|"Pending"| WakeDeferred["wake_deferred_tasks()\n= cx.defer.wake()"]
    WakeDeferred --> CheckInject{"inject 非空?"}
    CheckInject -->|"是"| MainLoop["继续执行任务"]
    CheckInject -->|"否"| Park2["park(core)\n等待 I/O 或新任务"]
```

---

## 5 yield_now vs coop budget 的区别

```mermaid
graph TD
    subgraph YIELD_NOW["yield_now()"]
        Y1["任务主动调用\n明确表示让出 CPU"]
        Y2["Waker 加入 Defer 队列\n不立即重新入队"]
        Y3["等到调度器空闲时\n才被重新唤醒"]
        Y1 --> Y2 --> Y3
    end

    subgraph COOP["coop budget 耗尽"]
        C1["标准库组件（channel、I/O）\n自动消耗 budget"]
        C2["budget 耗尽时\npoll_proceed 返回 Pending"]
        C3["Waker 加入 Defer 队列\n（context::defer）"]
        C4["立即被重新唤醒\n（wake_by_ref）"]
        C1 --> C2 --> C3 --> C4
    end
```

| 特性 | `yield_now()` | coop budget 耗尽 |
|------|--------------|----------------|
| 触发方式 | 用户主动调用 | 自动（标准库组件） |
| 重新入队时机 | 调度器空闲时 | 立即（wake_by_ref） |
| 适用场景 | 长时间 CPU 计算 | 防止单任务独占 |
| 对其他任务的影响 | 让出 CPU | 让出 CPU |

---

## 6 context::defer 的实现

源码：`runtime/context.rs`

```rust
pub(crate) fn defer(waker: &Waker) {
    with_scheduler(|maybe_cx| {
        match maybe_cx {
            Some(Context::CurrentThread(cx)) => {
                cx.defer.defer(waker);
            }
            Some(Context::MultiThread(cx)) => {
                cx.defer.defer(waker);
            }
            None => {
                // 不在运行时上下文中，直接 wake
                waker.wake_by_ref();
            }
        }
    });
}
```

**不在运行时上下文时**：若 `yield_now` 在运行时外部被调用（如在 `spawn_blocking` 中），直接调用 `wake_by_ref()`，任务立即重新入队。

---

## 7 数据结构变化：1000 任务使用 yield_now

### 7.1 场景

```rust
for i in 0..1000 {
    tokio::spawn(async move {
        loop {
            process_one_item(i);
            tokio::task::yield_now().await;  // 每处理一个 item 就让出
        }
    });
}
```

### 7.2 执行流程

```
初始状态：
  Defer 队列: []
  Run Queue: [T0, T1, ..., T999]

Worker[0] 执行 T0：
  T0.poll():
    process_one_item(0)
    yield_now().await:
      第 1 次 poll:
        context::defer(cx.waker())
        → Defer.deferred.push(waker_T0)
        返回 Poll::Pending
  T0 挂起

Worker[0] 执行 T1：
  T1.poll():
    process_one_item(1)
    yield_now().await:
      context::defer(cx.waker())
      → Defer.deferred.push(waker_T1)
      返回 Poll::Pending
  T1 挂起

...（执行 T2..T999）...

Worker[0] 本地队列空：
  defer.is_empty()? → false（有 250 个 waker）
  park_yield(core):
    epoll_wait(timeout=0)  ← 处理 I/O 事件
  defer.wake():
    while let Some(waker) = deferred.pop():
      waker.wake()  ← 唤醒 T999, T998, ..., T750
    → 250 个任务重新入队（LIFO 顺序）

Worker[0] 继续执行 T999（LIFO，最后 yield 的最先执行）：
  T999.poll():
    第 2 次 poll: yielded=true → Poll::Ready(())
    yield_now 完成
    process_one_item(999)  ← 继续下一轮
    yield_now().await:
      context::defer(cx.waker())
      ...
```

### 7.3 Defer 队列的去重效果

```
若任务 T0 在一次 poll 中连续调用两次 yield_now：

第 1 次 yield_now:
  context::defer(waker_T0)
  Defer: [waker_T0]

第 2 次 yield_now（同一次 poll 中）：
  context::defer(waker_T0)
  last.will_wake(waker_T0)? → true（同一个任务）
  → 跳过，不重复添加
  Defer: [waker_T0]  ← 仍然只有一个

效果：T0 只会被唤醒一次，不会重复入队
```

---

## 8 yield_now 与 select! 的交互

```rust
tokio::select! {
    _ = some_future() => { /* ... */ }
    _ = tokio::task::yield_now() => { /* ... */ }
}
```

**注意**：`yield_now` 在 `select!` 中可能不会真正让出 CPU。若 `some_future()` 在同一次 poll 中完成，`select!` 会选择 `some_future()` 分支，`yield_now` 的 Future 被 drop，Defer 队列中的 waker 也被 drop（不会唤醒任何任务）。

这是 `yield_now` 文档中提到的"Non-guarantees"：

> This function may not yield all the way up to the executor if there are any special combinators above it in the call stack.

---

## 9 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `yield_now` 函数 | `task/yield_now.rs:38-50` |
| `Defer` 结构体 | `runtime/scheduler/defer.rs:19-22` |
| `Defer::defer` | `runtime/scheduler/defer.rs:35-46` |
| `Defer::wake` | `runtime/scheduler/defer.rs:57-61` |
| `context::defer` | `runtime/context.rs:~200` |
| multi_thread 中的 defer 处理 | `scheduler/multi_thread/worker.rs:~630` |
| current_thread 中的 defer 处理 | `scheduler/current_thread/mod.rs:~900` |
| coop budget 与 defer 的交互 | `task/coop/mod.rs:343-363` |
