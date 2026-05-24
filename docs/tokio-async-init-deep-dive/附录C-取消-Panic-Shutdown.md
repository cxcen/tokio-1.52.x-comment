# 附录 C · 取消、Panic、Shutdown

> 本系列正文聚焦"任务启动、执行、调度"，但任务的**结束**——主动 cancel、panic、runtime shutdown——同样是真实场景常踩坑的话题。
> 这份附录把三件事统一讲清楚，并把关键代码入口链回到正文章节。

---

## C.1 任务的三种"结束"方式

任务从开始到消失，有三条不同的退出路径：

```mermaid
flowchart TD
    BORN["spawn 出生 ref_count=3"]

    BORN --> END1["1 自然完成 Future poll 返回 Ready"]
    BORN --> END2["2 主动取消 JoinHandle.abort 或 AbortHandle.abort"]
    BORN --> END3["3 panic Future 内部 panic"]
    BORN --> END4["4 runtime shutdown 整个 runtime drop"]

    END1 --> R1["Stage 切到 Finished(Ok(out)) JoinHandle waker 被叫醒 ref_count 减少"]
    END2 --> R2["state 设 CANCELLED 位 下次 poll 检测到 直接 drop F"]
    END3 --> R3["Stage 切到 Finished(Err(JoinError::Panic(...))) JoinHandle 拿到 Err"]
    END4 --> R4["OwnedTasks 遍历 对每个任务调 abort 同上路径 2"]
```

这一节把每条路径走一遍。

---

## C.2 主动取消：`abort` 的实现

### C.2.1 用户视角

```rust
let handle = tokio::spawn(async {
    // 一个长时间循环
    loop {
        do_work().await;
    }
});

// 某处决定取消
handle.abort();

// 等待 handle 结束
match handle.await {
    Ok(_)  => println!("正常完成"),
    Err(e) if e.is_cancelled() => println!("被取消了"),
    Err(e) if e.is_panic()     => println!("panic 了: {:?}", e),
    Err(_) => unreachable!(),
}
```

### C.2.2 实现机制

`abort` 不直接停止任务——它**通过状态位**通知，下次任务被 poll 时检测到 CANCELLED 位，主动放弃。

```mermaid
sequenceDiagram
    autonumber
    participant U as "用户"
    participant JH as "JoinHandle"
    participant ST as "Header.state"
    participant W as "Waker"
    participant SCH as "Schedule"
    participant H as "Harness::poll"

    U->>JH: handle.abort()
    JH->>ST: CAS 设 CANCELLED 位
    Note over ST: 同时可能设 NOTIFIED 位 让任务被重新调度

    alt 任务正在 poll
        Note over H: poll 完成后 - transition_to_idle - 看到 CANCELLED 位
        H->>H: 走 cancel 路径
    else 任务在队列中
        SCH->>H: 取出任务调 poll
        H->>ST: transition_to_running 看到 CANCELLED
        H->>H: 不进 Future::poll - 直接 drop F
    end

    H->>JH: 唤醒 JoinHandle.waker
    H->>H: Stage = Finished(Err(JoinError::Cancelled))
    JH-->>U: Err(JoinError::Cancelled)
```

关键点：

| 误解 | 真相 |
|------|------|
| "abort 立刻停止任务" | 不是——abort 只设置标志位，停止发生在下一次 poll |
| "abort 后任务里的析构函数不会跑" | 跑——drop F 会触发 F 里所有字段的 Drop |
| "abort 一定能取消任务" | 几乎一定——除非 future 实现是个永远不返回的纯 CPU 循环（不 await），那永远跑不到下一次 poll |

### C.2.3 取消传播

`abort` 只取消**这一个任务**，不级联传播到它内部 spawn 的子任务：

```rust
let parent = tokio::spawn(async {
    let _child = tokio::spawn(async {
        // 子任务跑得欢
        loop { do_stuff().await; }
    });
    // 父任务跑别的
    sleep(Duration::from_secs(60)).await;
});

parent.abort();   // ← 只取消 parent，_child 还在跑！
```

这是 Tokio 1.x 的设计选择——简单、不强加策略。要"取消所有子任务"需要用 `JoinSet` 或自己实现 `CancellationToken`。

### C.2.4 源码入口

| 入口 | 文件 | 说明 |
|------|------|------|
| `JoinHandle::abort` | `runtime/task/join.rs` | 用户入口 |
| `RawTask::remote_abort` | `runtime/task/raw.rs` | 跨线程 abort |
| `Harness::cancel_task` | `runtime/task/harness.rs` | poll 路径上的处理 |
| `state::transition_to_running` | `runtime/task/state.rs` | CAS 时检查 CANCELLED 位 |

---

## C.3 Panic：默认行为与可选策略

### C.3.1 默认：被任务自己吃掉

```rust
let handle = tokio::spawn(async {
    panic!("boom");
});

let result = handle.await;
// result = Err(JoinError::Panic(...))
```

**默认 panic 不会冒泡杀掉整个进程**——它只把 `JoinHandle` 的输出变成 `Err(JoinError)`。

```mermaid
sequenceDiagram
    autonumber
    participant T as "任务 future"
    participant H as "Harness::poll"
    participant CU as "catch_unwind"
    participant ST as "Header.state"
    participant JH as "JoinHandle"

    T->>T: panic 抛出
    H->>CU: poll 外面包了 catch_unwind
    CU->>CU: 捕获 panic payload
    H->>ST: Stage = Finished(Err(JoinError::Panic(payload)))
    H->>ST: state 切到 COMPLETE 位
    H->>JH: 唤醒 JoinHandle.waker
    JH-->>JH: 用户 .await 拿到 Err(JoinError)
```

### C.3.2 但 main 函数仍然会因 panic 退出

注意上面只针对 **spawn 出去的任务**。如果 panic 发生在 `block_on` 的根 future 里，那是 main 线程在 poll——panic 直接冒泡到 `main` 函数，进程退出。

```rust
#[tokio::main]
async fn main() {
    panic!("boom");   // ← main 进程退出 exit code != 0
}
```

### C.3.3 unhandled_panic = "shutdown_runtime"

可以在 Builder 设置：

```rust
#[tokio::main(unhandled_panic = "shutdown_runtime")]
async fn main() { ... }
```

效果：**任意一个 spawned 任务 panic 都会让整个 runtime shutdown**。适合 fail-fast 风格的服务。

```mermaid
flowchart TD
    Q["unhandled_panic 配置"]
    Q --> A["默认 ignore"]
    Q --> B["shutdown_runtime unstable"]

    A --> AR["panic 被 JoinHandle 吸收 其他任务继续跑"]
    B --> BR["panic 触发 runtime shutdown 所有任务被 cancel main 线程的 block_on 返回"]
```

---

## C.4 Runtime Shutdown：drop 的连锁反应

### C.4.1 触发时机

```rust
{
    let rt = Runtime::new().unwrap();
    rt.block_on(async { ... });
}   // ← rt drop，触发 shutdown
```

### C.4.2 shutdown 流程

```mermaid
sequenceDiagram
    autonumber
    participant U as "用户 drop Runtime"
    participant RT as "Runtime::drop"
    participant SCH as "Scheduler::shutdown"
    participant INJ as "Inject queue"
    participant CV as "所有 worker 的 condvar"
    participant OW as "OwnedTasks"
    participant BP as "Blocking pool"

    U->>RT: rt drop
    RT->>SCH: scheduler.shutdown
    SCH->>INJ: inject.close - 不再接受新任务 拒绝后续 spawn
    SCH->>CV: condvar.notify_all - 广播叫醒所有 sleeper
    Note over CV: worker 醒来 检查 is_shutdown
    SCH->>OW: 遍历 OwnedTasks 对每个任务 abort
    Note over OW: 触发 Harness cancel 路径
    SCH->>SCH: 等所有 worker 退出
    RT->>BP: BlockingPool drop - 等所有阻塞线程退出
    RT-->>U: drop 完成 进程可以继续
```

几个微妙细节：

| 现象 | 原因 |
|------|------|
| `drop` 会阻塞当前线程 | 要等所有 worker 退出，避免任务对象内存还在用就被回收 |
| spawn_blocking 任务无法被 cancel | blocking 线程跑的是同步代码，没有"中断点"。它们会**跑完**才退出 |
| shutdown 期间 spawn 不报错但任务永远不跑 | inject 已 close，task 入队失败默默丢弃（OwnedTasks.bind 返回 `None`）|
| Drop 在异步上下文调用会 panic | `Runtime::drop` 内部要 block 等 worker，但当前线程已在 runtime 里——`enter_runtime` 检测到嵌套 |

### C.4.3 `shutdown_timeout` —— 给一个超时上限

如果你不想被 `spawn_blocking` 阻塞：

```rust
let rt = Runtime::new().unwrap();
// ... 跑各种东西 ...

// 显式 shutdown 给 5 秒超时
rt.shutdown_timeout(Duration::from_secs(5));
// 超过 5 秒还没退出的 blocking 任务会被强行抛弃（线程仍在跑，但 runtime 不等了）
```

```mermaid
flowchart TD
    Q["关闭策略"]
    Q --> A["drop Runtime 默认无限等"]
    Q --> B["shutdown_background 立刻返回 后台关"]
    Q --> C["shutdown_timeout(duration) 给个上限"]

    A --> AR["对所有任务 cancel 等 blocking 跑完"]
    B --> BR["对 async 任务 cancel blocking 不等 也不主动终止"]
    C --> CR["超时后 blocking 不再阻塞 drop 返回"]
```

### C.4.4 关闭的常见陷阱

| 陷阱 | 表现 | 解法 |
|------|------|------|
| 在 spawn_blocking 闭包里阻塞太久 | `Runtime::drop` 卡住 | 用 `shutdown_timeout` 或显式 `select! { _ = future, _ = ctrl_c }` 等优雅退出信号 |
| 任务持有 `Runtime::handle()` | drop 卡住——Runtime 自己持有自己 | 不要让任务持有 runtime 对象，只持有 Handle |
| 在 worker 线程里 drop runtime | panic | 永远在 runtime 外（即 `block_on` 返回后）drop |
| Drop 顺序错误 | `BlockingRegionGuard` panic | RAII guard 必须按 LIFO 顺序 drop |

---

## C.5 三件事的统一视图

```mermaid
flowchart TD
    subgraph LIFE["任务生命周期"]
        L1["spawn ref_count = 3"]
        L2["调度跑 poll Pending poll Pending ..."]
        L3{"哪种结束"}
        L4["自然 Ready - Stage = Finished Ok"]
        L5["abort - state.CANCELLED Stage = Finished Err Cancelled"]
        L6["panic - catch_unwind Stage = Finished Err Panic"]
        L7["shutdown - 视为 abort 同 L5"]
        L8["JoinHandle 唤醒 用户拿到 Result"]
        L9["ref_count 全归零 dealloc Cell"]

        L1 --> L2 --> L3
        L3 --> L4 --> L8
        L3 --> L5 --> L8
        L3 --> L6 --> L8
        L3 --> L7 --> L8
        L8 --> L9
    end
```

**共通点**：三种结束路径都通过**同一个 Stage 状态机** + **JoinHandle waker 通知** + **引用计数归零释放**——架构上是统一的。

---

## C.6 实战建议

### C.6.1 服务关闭的优雅写法

```rust
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let (shutdown_tx, _) = tokio::sync::broadcast::channel(1);

    // 业务任务 - 监听 shutdown 信号优雅退出
    let mut shutdown_rx = shutdown_tx.subscribe();
    let server = tokio::spawn(async move {
        tokio::select! {
            _ = run_server() => {},
            _ = shutdown_rx.recv() => {
                cleanup().await;
            }
        }
    });

    // 等 ctrl_c
    tokio::signal::ctrl_c().await?;
    let _ = shutdown_tx.send(());

    // 给业务任务最多 30 秒优雅退出
    match tokio::time::timeout(Duration::from_secs(30), server).await {
        Ok(_)  => Ok(()),
        Err(_) => {
            tracing::warn!("强制退出");
            Ok(())
        }
    }
}
```

### C.6.2 abort 之后一定要 await

```rust
// ❌ 错：abort 后就跑了，任务可能还在跑（poll 没机会响应 CANCELLED）
handle.abort();

// ✅ 对：abort 后 await 等任务真正退出
handle.abort();
let _ = handle.await;   // 忽略 Cancelled 错误
```

### C.6.3 不要在 Drop 里 spawn

`Drop` 调用时可能在任何上下文（甚至已经退出 runtime）。**Drop 里 spawn 会 panic 或静默失败**——把"清理"任务在 Drop 之前就主动跑完。

---

## C.7 源码索引（取消 / panic / shutdown）

| 关注点 | 文件 | 入口 |
|--------|------|------|
| abort 实现 | `runtime/task/abort.rs` + `state.rs` | `AbortHandle::abort` |
| cancel poll 路径 | `runtime/task/harness.rs` | `Harness::cancel_task` |
| panic catch | `runtime/task/harness.rs` | `Harness::poll_inner` 外层 `panic::catch_unwind` |
| Runtime::drop | `runtime/runtime.rs` | `impl Drop for Runtime` |
| Runtime::shutdown_timeout | `runtime/runtime.rs` | `Runtime::shutdown_timeout` |
| Scheduler::shutdown | `scheduler/multi_thread/handle.rs:153` | `Handle::shutdown` |
| OwnedTasks::close_and_shutdown_all | `runtime/task/list.rs` | OwnedTasks 批量 abort |
| BlockingPool::drop | `runtime/blocking/pool.rs` | 阻塞线程池关闭 |
| unhandled_panic 实现 | `runtime/config.rs` + harness | 配置项 |

---

## C.8 链回正文

| 想搞清的话题 | 主要章节 | 本附录小节 |
|--------------|---------|-----------|
| Stage / Header.state 6 位 | 第 3 章 3.4 优化 7 | C.2 / C.5 |
| OwnedTasks | 第 5 章 5.1 | C.4 |
| RAII guard LIFO 顺序 | 第 4 章 4.4 优化 2 | C.4 |
| spawn_blocking 池 | 第 4 章 4.1 / 附录 A | C.4 |
| `BlockingRegionGuard` 防嵌套 | 第 2 章 2.4 优化 6 | C.4 |
