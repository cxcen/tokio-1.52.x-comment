# 15 大量任务调度流程 — 25 select! 与 join! 宏深度分析

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 `tokio::select!` 和 `tokio::join!` 宏的展开机制：Future 元组的栈上存储、随机起始索引的公平性保证、`disabled` 位掩码、取消语义，以及与 `tokio::spawn` 的本质区别。

---

## 1 select! vs join! vs spawn 的本质区别

```mermaid
graph TD
    subgraph SELECT["tokio::select!"]
        S1["在同一个任务内并发等待多个 Future"]
        S2["第一个完成的分支返回，其余被 drop（取消）"]
        S3["无额外堆分配，Future 存储在栈上"]
        S4["单线程并发（不是并行）"]
        S1 --> S2 --> S3 --> S4
    end

    subgraph JOIN["tokio::join!"]
        J1["在同一个任务内并发等待多个 Future"]
        J2["所有分支完成后返回"]
        J3["无额外堆分配，Future 存储在栈上"]
        J4["单线程并发（不是并行）"]
        J1 --> J2 --> J3 --> J4
    end

    subgraph SPAWN["tokio::spawn"]
        SP1["创建独立任务，堆分配 Cell(T,S)"]
        SP2["可以在不同 worker 线程上并行执行"]
        SP3["通过 JoinHandle 等待结果"]
        SP4["真正的并行（多线程）"]
        SP1 --> SP2 --> SP3 --> SP4
    end
```

**关键区别**：`select!` 和 `join!` 是**同一个任务内**的并发，所有 Future 共享同一个 Waker，在同一个线程上交替执行。`spawn` 创建**独立任务**，可以在不同线程上真正并行。

---

## 2 select! 宏展开分析

### 2.1 输入示例

```rust
tokio::select! {
    result = tcp_read(&mut stream) => handle_read(result),
    _ = timeout(Duration::from_secs(5)) => handle_timeout(),
}
```

### 2.2 展开后的伪代码

```rust
// 1. 声明输出枚举（每个分支一个变体）
mod __tokio_select_util {
    enum Out<T0, T1> {
        _0(T0),  // tcp_read 的输出类型
        _1(T1),  // timeout 的输出类型
        Disabled,
    }
    type Mask = u32;
}

// 2. 计算分支数量
const BRANCHES: u32 = 2;

// 3. 初始化 disabled 位掩码（检查 if 条件）
let mut disabled: u32 = 0;
// 本例无 if 条件，disabled = 0

// 4. 将 Future 存储在栈上的元组中
let futures_init = (tcp_read(&mut stream), timeout(Duration::from_secs(5)));
let mut futures = (
    IntoFuture::into_future(futures_init.0),
    IntoFuture::into_future(futures_init.1),
);
let mut futures = &mut futures;

// 5. 使用 poll_fn 驱动所有 Future
let output = poll_fn(|cx| {
    // 检查 coop budget
    ready!(poll_budget_available(cx));

    let mut is_pending = false;

    // 随机起始索引（公平性）
    let start = crate::macros::support::thread_rng_n(BRANCHES);

    for i in 0..BRANCHES {
        let branch = (start + i) % BRANCHES;
        match branch {
            0 => {
                if disabled & (1 << 0) != 0 { continue; }
                let (fut, ..) = &mut *futures;
                let mut fut = unsafe { Pin::new_unchecked(fut) };
                match Future::poll(fut, cx) {
                    Poll::Ready(out) => {
                        disabled |= 1 << 0;  // 标记此分支已完成
                        return Poll::Ready(Out::_0(out));
                    }
                    Poll::Pending => { is_pending = true; }
                }
            }
            1 => {
                if disabled & (1 << 1) != 0 { continue; }
                let (_, fut, ..) = &mut *futures;
                let mut fut = unsafe { Pin::new_unchecked(fut) };
                match Future::poll(fut, cx) {
                    Poll::Ready(out) => {
                        disabled |= 1 << 1;
                        return Poll::Ready(Out::_1(out));
                    }
                    Poll::Pending => { is_pending = true; }
                }
            }
            _ => unreachable!()
        }
    }

    if is_pending {
        Poll::Pending
    } else {
        // 所有分支都被 disabled，执行 else 分支
        Poll::Ready(Out::Disabled)
    }
}).await;

// 6. 根据输出执行对应的 handler
match output {
    Out::_0(result) => handle_read(result),
    Out::_1(_) => handle_timeout(),
    Out::Disabled => { /* else 分支 */ }
}
```

---

## 3 随机起始索引：公平性保证

```mermaid
graph TD
    subgraph UNFAIR["不公平（固定从 0 开始）"]
        U1["每次 poll 都先 poll Future_0"]
        U2["若 Future_0 总是 Pending，Future_1 也会被 poll"]
        U3["若 Future_0 和 Future_1 同时就绪\n总是选择 Future_0"]
        U4["Future_1 可能长期得不到处理（饥饿）"]
        U1 --> U2 --> U3 --> U4
    end

    subgraph FAIR["公平（随机起始）"]
        F1["每次 poll 随机选择起始 Future"]
        F2["若多个 Future 同时就绪\n随机选择一个处理"]
        F3["长期来看，每个 Future 被优先处理的概率相等"]
        F1 --> F2 --> F3
    end
```

**随机数生成**：

```rust
// tokio/src/macros/support.rs
pub fn thread_rng_n(n: u32) -> u32 {
    // 使用线程局部的 XorShift RNG，无锁，极快
    THREAD_RNG.with(|rng| rng.next_u32() % n)
}
```

**biased; 模式**：若使用 `biased;`，起始索引固定为 0，按声明顺序优先处理。适用于有明确优先级的场景（如优先处理取消信号）。

---

## 4 disabled 位掩码：if 条件与分支禁用

```rust
tokio::select! {
    result = recv_a(), if !a_done => { a_done = true; process(result); }
    result = recv_b(), if !b_done => { b_done = true; process(result); }
    else => break,
}
```

**disabled 位掩码的作用**：

```
初始：disabled = 0b00（两个分支都启用）

a_done=false, b_done=false：
  disabled = 0b00
  两个分支都会被 poll

a_done=true, b_done=false：
  disabled = 0b01（分支 0 被禁用）
  只有分支 1 会被 poll

a_done=true, b_done=true：
  disabled = 0b11（两个分支都被禁用）
  执行 else 分支 → break
```

**重要**：`if` 条件在每次 `select!` 调用时重新求值（不是一次性的）。这允许在循环中动态启用/禁用分支。

---

## 5 取消语义：未完成的 Future 被 drop

当 `select!` 的某个分支完成时，其他分支的 Future 会被 drop：

```mermaid
graph TD
    subgraph CANCEL["select! 取消示例"]
        C1["select! {\n  data = socket.read() => process(data),\n  _ = shutdown_signal() => return,\n}"]
        C2["shutdown_signal() 先完成"]
        C3["socket.read() 的 Future 被 drop\n→ 其 Drop 实现执行\n→ 从 ScheduledIo 中移除 waker\n→ 不再接收 I/O 事件"]
        C1 --> C2 --> C3
    end
```

**取消安全性（Cancellation Safety）**：

并非所有 Future 都是取消安全的。若一个 Future 在 `select!` 中被取消（drop），它可能处于中间状态：

```rust
// 不安全：若 recv 在 select! 中被取消，消息可能丢失
select! {
    msg = channel.recv() => process(msg),
    _ = timeout => return,
}

// 安全：使用 tokio::pin! 保持 Future 状态
let recv_fut = channel.recv();
tokio::pin!(recv_fut);
loop {
    select! {
        msg = &mut recv_fut => process(msg),
        _ = timeout => return,
    }
}
```

---

## 6 join! 宏展开分析

### 6.1 输入示例

```rust
let (a, b, c) = tokio::join!(
    fetch_data_a(),
    fetch_data_b(),
    fetch_data_c(),
);
```

### 6.2 展开后的伪代码

```rust
// 使用 MaybeDone 包装每个 Future
let mut futures = (
    maybe_done(fetch_data_a()),
    maybe_done(fetch_data_b()),
    maybe_done(fetch_data_c()),
);
let mut futures = &mut futures;

// 使用 poll_fn 驱动所有 Future
poll_fn(|cx| {
    let mut all_done = true;

    // 随机起始索引（公平性）
    let start = thread_rng_n(3);

    for i in 0..3 {
        let branch = (start + i) % 3;
        match branch {
            0 => {
                let (fut, ..) = &mut *futures;
                let fut = unsafe { Pin::new_unchecked(fut) };
                if fut.poll(cx).is_pending() { all_done = false; }
            }
            1 => { /* 类似 */ }
            2 => { /* 类似 */ }
            _ => unreachable!()
        }
    }

    if all_done {
        Poll::Ready(())
    } else {
        Poll::Pending
    }
}).await;

// 取出所有结果
let a = futures.0.take_output().unwrap();
let b = futures.1.take_output().unwrap();
let c = futures.2.take_output().unwrap();
(a, b, c)
```

### 6.3 MaybeDone：跟踪 Future 完成状态

```rust
enum MaybeDone<F: Future> {
    Future(F),           // Future 尚未完成
    Done(F::Output),     // Future 已完成，输出存储在此
    Gone,                // 输出已被取走
}

impl<F: Future> Future for MaybeDone<F> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        match &mut *self {
            MaybeDone::Future(f) => {
                let f = unsafe { Pin::new_unchecked(f) };
                match f.poll(cx) {
                    Poll::Ready(output) => {
                        *self = MaybeDone::Done(output);
                        Poll::Ready(())
                    }
                    Poll::Pending => Poll::Pending,
                }
            }
            MaybeDone::Done(_) => Poll::Ready(()),  // 已完成，立即返回
            MaybeDone::Gone => panic!("MaybeDone polled after output taken"),
        }
    }
}
```

---

## 7 select! 与 join! 的内存布局

```mermaid
graph TD
    subgraph STACK["栈上内存布局（select! 2 个分支）"]
        F0["futures.0: TcpReadFuture\n  (含 &mut TcpStream, buf 引用等)"]
        F1["futures.1: TimeoutFuture\n  (含 TimerEntry, deadline)"]
        DISABLED["disabled: u32 = 0"]
        OUTPUT["output: Out(T0, T1)"]
        F0 --> F1 --> DISABLED --> OUTPUT
    end
```

**零堆分配**：所有 Future 存储在栈上的元组中，通过 `Pin::new_unchecked` 固定（因为元组不会移动）。这是 `select!` 和 `join!` 相比 `spawn` 的主要优势——无堆分配开销。

**代价**：Future 必须在同一个任务内执行，无法跨线程并行。

---

## 8 1000 任务场景：select! 的典型用法

```rust
// 场景：每个任务等待数据或超时
async fn handle_with_timeout(mut rx: Receiver<Data>) {
    loop {
        tokio::select! {
            Some(data) = rx.recv() => {
                process(data);
            }
            _ = tokio::time::sleep(Duration::from_secs(30)) => {
                // 30 秒无数据，退出
                break;
            }
        }
    }
}
```

**每次循环迭代的 select! 执行流程**：

```
第 1 次迭代：
  futures = (rx.recv(), sleep(30s))
  poll_fn 被 poll：
    随机起始 = 1（先 poll sleep）
    sleep.poll() → Pending（30s 未到）
    rx.recv().poll() → Pending（无数据）
    返回 Poll::Pending

  任务挂起，两个 waker 注册：
    rx 的 waker → AtomicWaker（channel 接收端）
    sleep 的 waker → TimerEntry（时间轮）

数据到来：
  channel 发送端 send(data)
  rx_waker.wake() → 任务重新入队

第 2 次 poll：
  随机起始 = 0（先 poll rx.recv）
  rx.recv().poll() → Ready(Some(data))
  disabled |= 1 << 0
  返回 Poll::Ready(Out::_0(Some(data)))

  sleep Future 被 drop：
    TimerEntry::drop() → 从时间轮移除
    不再占用时间轮槽位

handler 执行：process(data)

第 2 次迭代：
  新的 futures = (rx.recv(), sleep(30s))  ← 重新创建！
  ...
```

**注意**：每次循环迭代都会重新创建 `sleep(30s)` Future，重置超时计时器。若需要累积超时，应使用 `tokio::pin!` 保持 Future 状态。

---

## 9 select! 与 join! 的对比

| 特性 | `select!` | `join!` |
|------|-----------|---------|
| 完成条件 | 第一个分支完成 | 所有分支完成 |
| 未完成的 Future | 被 drop（取消） | 继续 poll 直到完成 |
| 返回值 | 第一个完成分支的结果 | 所有分支结果的元组 |
| 公平性 | 随机起始索引 | 随机起始索引 |
| biased 模式 | ✅ | ✅ |
| if 条件 | ✅ | ❌ |
| else 分支 | ✅ | ❌ |
| 取消安全性 | 需要注意 | 不适用（不取消） |

---

## 10 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `select!` 宏定义 | `macros/select.rs:571-` |
| `join!` 宏定义 | `macros/join.rs:115-` |
| `thread_rng_n` | `macros/support.rs` |
| `poll_budget_available` | `macros/support.rs` |
| `MaybeDone` | `macros/support.rs` 或 `future/maybe_done.rs` |
| `poll_fn` | `future/poll_fn.rs` |
| `select_priv_declare_output_enum!` | `macros/select.rs:1216-` |
