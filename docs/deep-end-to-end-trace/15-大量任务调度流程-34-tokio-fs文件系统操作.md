# 15 大量任务调度流程 — 34 tokio::fs 文件系统操作

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 `tokio::fs` 的实现：`asyncify` 如何将同步 fs 操作包装为 async、`File` 的 `State` 状态机（Idle/Busy）、读写缓冲区设计，以及 1000 个文件操作任务的阻塞线程池调度。

---

## 1 tokio::fs 的核心设计

```mermaid
graph TD
    subgraph DESIGN["tokio::fs 设计原则"]
        D1["文件 I/O 在 Linux 上不支持 epoll\n（即使是 O_NONBLOCK 也会阻塞）"]
        D2["解决方案：将所有文件操作\n委托给 spawn_blocking 线程池"]
        D3["asyncify(|| std::fs::xxx())\n= spawn_blocking(|| std::fs::xxx()).await"]
        D4["File 使用 State 机器\n避免每次 read/write 都 spawn_blocking"]
        D1 --> D2 --> D3 --> D4
    end
```

**为什么文件 I/O 不能用 epoll？**

Linux 的 epoll 只支持网络 socket、pipe、eventfd 等。普通文件（`O_RDONLY`、`O_WRONLY`）即使设置 `O_NONBLOCK`，`read()`/`write()` 也可能阻塞（等待磁盘 I/O）。因此 Tokio 将文件操作委托给专用的阻塞线程池。

---

## 2 asyncify：最简单的包装

源码：`tokio/src/fs/mod.rs:312-318`

```rust
pub(crate) async fn asyncify<F, T>(f: F) -> io::Result<T>
where
    F: FnOnce() -> io::Result<T> + Send + 'static,
    T: Send + 'static,
{
    match spawn_blocking(f).await {
        Ok(res) => res,
        Err(_) => Err(io::Error::new(
            io::ErrorKind::Other,
            "background task failed",
        )),
    }
}
```

大多数简单的 fs 操作直接使用 `asyncify`：

```rust
// tokio::fs::read_to_string
pub async fn read_to_string(path: impl AsRef<Path>) -> io::Result<String> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::read_to_string(path)).await
}

// tokio::fs::rename
pub async fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    let from = from.as_ref().to_owned();
    let to = to.as_ref().to_owned();
    asyncify(move || std::fs::rename(from, to)).await
}
```

**每次调用 = 1 次 spawn_blocking**：这意味着每次 `tokio::fs::read_to_string` 都会在阻塞线程池中执行一次完整的文件读取。

---

## 3 File：带状态机的异步文件

源码：`tokio/src/fs/file.rs:95-123`

```mermaid
graph TD
    subgraph FILE["File 结构体"]
        STD["std: Arc(StdFile)\n  底层标准库文件句柄"]
        INNER["inner: Mutex(Inner)\n  state: State\n  last_write_err: Option(ErrorKind)\n  pos: u64"]
        MAX["max_buf_size: usize\n  单次 spawn_blocking 的最大缓冲区大小\n  默认 2MB"]
        STD --> INNER --> MAX
    end

    subgraph STATE["State 枚举"]
        IDLE["Idle(Option(Buf))\n  空闲状态，持有缓冲区"]
        BUSY["Busy(JoinHandle(Operation, Buf))\n  正在执行 spawn_blocking"]
        IDLE -->|"发起 I/O"| BUSY
        BUSY -->|"I/O 完成"| IDLE
    end
```

### 3.1 State 机器的设计意图

`File` 的 `State` 机器避免了每次 `poll_read` 都 spawn 新的 blocking 任务：

```
State::Idle(buf):
  有缓冲区可用，可以发起新的 I/O 操作

State::Busy(join_handle):
  正在执行 spawn_blocking，等待完成
  join_handle 是 oneshot::Receiver，完成时返回 (Operation, Buf)
```

### 3.2 poll_read 实现

源码：`file.rs:597-680`

```mermaid
graph TD
    PR["File::poll_read(cx, buf)"] --> LockInner["inner.lock()"]
    LockInner --> CheckState{"inner.state?"}

    CheckState -->|"Idle(Some(io_buf))"| SpawnRead["spawn_blocking(move || {\n  let n = std.read(io_buf);\n  (Operation::Read(n), io_buf)\n})\ninner.state = Busy(join_handle)"]
    SpawnRead --> PollBusy["poll join_handle"]

    CheckState -->|"Busy(join_handle)"| PollBusy

    PollBusy -->|"Pending"| RetPending["返回 Poll::Pending"]
    PollBusy -->|"Ready((Op::Read(n), io_buf))"| CopyData["将 io_buf 中的数据复制到 buf\ninner.state = Idle(Some(io_buf))\n返回 Poll::Ready(Ok(n))"]
```

**关键设计**：`io_buf` 在 `Idle` 和 `Busy` 状态之间传递，避免了重复分配。`spawn_blocking` 闭包持有 `io_buf` 的所有权，完成后归还。

### 3.3 poll_write 实现

```mermaid
graph TD
    PW["File::poll_write(cx, data)"] --> LockInner2["inner.lock()"]
    LockInner2 --> CheckState2{"inner.state?"}

    CheckState2 -->|"Idle(Some(io_buf))"| CopyToIoBuf["将 data 复制到 io_buf\n（最多 max_buf_size 字节）"]
    CopyToIoBuf --> SpawnWrite["spawn_blocking(move || {\n  let n = std.write(&io_buf);\n  (Operation::Write(n), io_buf)\n})\ninner.state = Busy(join_handle)"]
    SpawnWrite --> PollBusy2["poll join_handle"]

    CheckState2 -->|"Busy(join_handle)"| PollBusy2

    PollBusy2 -->|"Pending"| RetPending2["返回 Poll::Pending"]
    PollBusy2 -->|"Ready((Op::Write(Ok(n)), io_buf))"| RetOk["inner.state = Idle(Some(io_buf))\n返回 Poll::Ready(Ok(n))"]
```

---

## 4 简单 fs 操作的 asyncify 流程

以 `tokio::fs::read_to_string` 为例：

```mermaid
graph TD
    User["tokio::fs::read_to_string('data.txt').await"] --> Asyncify["asyncify(|| std::fs::read_to_string('data.txt'))"]
    Asyncify --> SpawnBlocking["spawn_blocking(f)\n= BlockingPool::spawn_blocking(f)"]
    SpawnBlocking --> BlockingThread["阻塞线程执行:\n  std::fs::read_to_string('data.txt')\n  = open() + read() + close()\n  可能阻塞数毫秒（磁盘 I/O）"]
    BlockingThread --> JoinHandle["JoinHandle.await\n= 等待 oneshot::Receiver"]
    JoinHandle -->|"完成"| RetResult["返回 Ok(String) 或 Err(io::Error)"]
```

---

## 5 数据结构变化：1000 个文件读取任务

### 5.1 场景

```rust
for i in 0..1000 {
    tokio::spawn(async move {
        let content = tokio::fs::read_to_string(format!("file_{}.txt", i)).await.unwrap();
        process(content);
    });
}
```

### 5.2 阻塞线程池状态变化

```
初始状态：
  BlockingPool::Inner::Shared {
    queue: VecDeque []
    num_notify: 0
    shutdown: false
    worker_threads: {}
  }
  SpawnerMetrics { num_threads: 0, num_idle_threads: 0, queue_depth: 0 }

spawn 1000 个任务后，各自调用 asyncify：
  前 512 次 spawn_blocking：
    创建 512 个阻塞线程（thread_cap=512）
    num_threads: 0 → 512
    queue_depth: 0 → 0（每个任务有专属线程）

  第 513-1000 次 spawn_blocking：
    num_threads == thread_cap(512)
    任务堆积在 queue
    queue_depth: 0 → 488

512 个线程并行执行文件读取：
  每个线程：std::fs::read_to_string(path)
  完成后：JoinHandle 的 waker 被调用
  → async 任务重新入队
  → 线程进入 IDLE，等待下一个任务

IDLE 线程取出 queue 中的任务：
  queue_depth: 488 → 0（逐渐清空）
  所有 1000 个文件读取完成
```

### 5.3 与 TCP I/O 的对比

```mermaid
graph TD
    subgraph TCP_IO["TCP I/O（epoll 驱动）"]
        T1["1000 个 TcpStream.read().await"]
        T2["1000 个 ScheduledIo 注册到 epoll"]
        T3["epoll_wait 等待数据"]
        T4["数据到来时批量唤醒"]
        T5["worker 线程直接执行 read()"]
        T1 --> T2 --> T3 --> T4 --> T5
    end

    subgraph FILE_IO["文件 I/O（spawn_blocking 驱动）"]
        F1["1000 个 tokio::fs::read_to_string().await"]
        F2["1000 次 spawn_blocking"]
        F3["最多 512 个阻塞线程并行执行"]
        F4["完成后通过 JoinHandle 通知 async 任务"]
        F5["worker 线程处理后续逻辑"]
        F1 --> F2 --> F3 --> F4 --> F5
    end
```

| 特性 | TCP I/O | 文件 I/O |
|------|---------|---------|
| 驱动机制 | epoll | spawn_blocking |
| 线程使用 | worker 线程 | 阻塞线程池 |
| 并发上限 | 无（epoll 支持任意 fd） | thread_cap（默认 512） |
| 延迟 | 极低（μs 级） | 较高（ms 级，含线程调度） |
| 内存开销 | ScheduledIo（128 字节） | JoinHandle + 阻塞线程栈 |

---

## 6 io_uring 的未来：文件 I/O 的真正异步化

如第 13 篇所述，Tokio 正在通过 `tokio-uring` 实现真正的异步文件 I/O：

```mermaid
graph TD
    subgraph CURRENT["当前实现（spawn_blocking）"]
        C1["tokio::fs::read(path)"]
        C2["spawn_blocking(|| std::fs::read(path))"]
        C3["阻塞线程执行 read()"]
        C4["完成后通知 async 任务"]
        C1 --> C2 --> C3 --> C4
    end

    subgraph FUTURE["未来实现（io_uring）"]
        F1["tokio::fs::read(path)"]
        F2["io_uring SQE: IORING_OP_READ"]
        F3["内核异步执行 read()"]
        F4["CQE 完成，直接唤醒 async 任务"]
        F1 --> F2 --> F3 --> F4
    end
```

io_uring 的优势：
- 无需阻塞线程池（节省线程栈内存）
- 支持批量提交（减少系统调用次数）
- 内核直接 DMA 到用户缓冲区（零拷贝）

---

## 7 最佳实践：批量文件操作

```rust
// 低效：每次操作都 spawn_blocking
for i in 0..1000 {
    tokio::fs::write(format!("file_{}.txt", i), data).await?;
    // 1000 次 spawn_blocking
}

// 高效：在单次 spawn_blocking 中批量操作
tokio::task::spawn_blocking(move || {
    for i in 0..1000 {
        std::fs::write(format!("file_{}.txt", i), &data)?;
    }
    Ok::<(), io::Error>(())
}).await??;
// 1 次 spawn_blocking
```

**原则**：将多个文件操作批量放入单次 `spawn_blocking`，减少线程切换和调度开销。

---

## 8 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `asyncify` 函数 | `fs/mod.rs:312-318` |
| `File` 结构体 | `fs/file.rs:95-99` |
| `Inner` 结构体 | `fs/file.rs:101-110` |
| `State` 枚举 | `fs/file.rs:113-116` |
| `File::open` | `fs/file.rs:157-159` |
| `File::poll_read` | `fs/file.rs:597-680` |
| `File::poll_write` | `fs/file.rs:~700` |
| `tokio::fs::read_to_string` | `fs/read_to_string.rs` |
| `tokio::fs::rename` | `fs/rename.rs` |
| `tokio::fs::read_dir` | `fs/read_dir.rs` |
