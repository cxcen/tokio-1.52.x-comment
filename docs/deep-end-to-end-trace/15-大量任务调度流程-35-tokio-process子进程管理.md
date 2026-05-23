# 15 大量任务调度流程 — 35 tokio::process 子进程管理

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 `tokio::process` 的实现：`Command::spawn` 的 pipe 设置、`Child::wait` 的 SIGCHLD 信号驱动机制、孤儿进程队列（GlobalOrphanQueue）、stdin/stdout/stderr 的异步 I/O，以及 1000 个子进程的并发管理。

---

## 1 tokio::process 架构

```mermaid
graph TD
    subgraph PROCESS["tokio::process 架构"]
        CMD["Command\n  std::process::Command 包装\n  kill_on_drop: bool"]
        CHILD["Child\n  child: FusedChild\n  stdin: Option(ChildStdin)\n  stdout: Option(ChildStdout)\n  stderr: Option(ChildStderr)"]
        FUSED["FusedChild\n  inner: Option(ChildDropGuard)\n  已完成后变为 None"]
        STDIN["ChildStdin\n  inner: ChildIo\n  = PollEvented(pipe 写端)"]
        STDOUT["ChildStdout\n  inner: ChildIo\n  = PollEvented(pipe 读端)"]
        STDERR["ChildStderr\n  inner: ChildIo\n  = PollEvented(pipe 读端)"]
        CMD --> CHILD
        CHILD --> FUSED
        CHILD --> STDIN
        CHILD --> STDOUT
        CHILD --> STDERR
    end
```

---

## 2 Command::spawn：创建子进程

源码：`tokio/src/process/mod.rs:863-932`

```mermaid
graph TD
    Spawn["Command::spawn()"] --> SetupPipes["设置 stdin/stdout/stderr\n  Stdio::piped() → 创建 pipe\n  Stdio::null() → /dev/null\n  Stdio::inherit() → 继承父进程"]
    SetupPipes --> StdSpawn["std::process::Command::spawn()\n= fork() + exec()\n  子进程: exec 目标程序\n  父进程: 返回 std::process::Child"]
    StdSpawn --> SetNonblock["将 pipe 的父进程端设置为非阻塞\n  fcntl(fd, F_SETFL, O_NONBLOCK)"]
    SetNonblock --> RegisterPipes["将 pipe 注册到 epoll\n  ChildStdin: PollEvented(pipe_write_fd)\n  ChildStdout: PollEvented(pipe_read_fd)\n  ChildStderr: PollEvented(pipe_read_fd)"]
    RegisterPipes --> SetupSigchld["注册 SIGCHLD 信号处理器\n  signal_enable(SIGCHLD, handle)"]
    SetupSigchld --> RetChild["返回 Child { child, stdin, stdout, stderr }"]
```

**pipe 的工作原理**：

```
父进程                    子进程
  pipe_write_fd ──────→ stdin_fd
  pipe_read_fd  ←────── stdout_fd
  pipe_read_fd  ←────── stderr_fd

父进程通过 pipe_write_fd 写入数据 → 子进程从 stdin_fd 读取
子进程向 stdout_fd 写入数据 → 父进程从 pipe_read_fd 读取
```

---

## 3 Child::wait：SIGCHLD 驱动的等待

源码：`process/mod.rs:1379-1411`

```mermaid
graph TD
    Wait["Child::wait().await"] --> PollWait["FusedChild::poll_wait(cx)"]
    PollWait --> TryWait["child.try_wait()\n= waitpid(pid, WNOHANG)\n非阻塞检查子进程是否退出"]
    TryWait -->|"Some(status)"| RetStatus["返回 Poll::Ready(Ok(status))"]
    TryWait -->|"None（子进程仍在运行）"| RegisterSigchld["注册 SIGCHLD 信号监听\n= signal::unix::signal(SIGCHLD)"]
    RegisterSigchld --> WaitSigchld["sigchld.recv().await\n等待 SIGCHLD 信号"]
    WaitSigchld --> TryWait2["再次 try_wait()\n= waitpid(pid, WNOHANG)"]
    TryWait2 -->|"Some(status)"| RetStatus
    TryWait2 -->|"None（虚假 SIGCHLD）"| WaitSigchld
```

**SIGCHLD 的工作原理**：

```
子进程退出时：
  内核发送 SIGCHLD 给父进程
  → 信号处理器 action(globals, SIGCHLD)
    → globals.record_event(SIGCHLD)
    → sender.write(&[1])  ← 写入 self-pipe
  → epoll_wait 返回（self-pipe 就绪）
  → globals.broadcast()
    → SIGCHLD.tx.send(())
    → 唤醒所有等待 SIGCHLD 的 watch::Receiver
  → Child::wait 的任务被唤醒
  → try_wait() = waitpid(pid, WNOHANG) → Some(status)
```

---

## 4 GlobalOrphanQueue：孤儿进程管理

源码：`process/unix/mod.rs:85-163`

当 `Child` 被 drop 但子进程尚未退出时，子进程成为"孤儿"（orphan）。若不处理，子进程会变成僵尸进程（zombie）。

```mermaid
graph TD
    ChildDrop["Child::drop()\n  kill_on_drop=true: kill(pid, SIGKILL)\n  kill_on_drop=false: 不 kill"] --> PushOrphan["GlobalOrphanQueue::push_orphan(std_child)\n  将 std::process::Child 加入孤儿队列"]
    PushOrphan --> OrphanQueue["GlobalOrphanQueue\n  内部: Mutex(Vec(StdChild))"]
    OrphanQueue --> ReapOrphans["每次 SIGCHLD 信号到来时:\n  GlobalOrphanQueue::reap_orphans()\n  遍历孤儿队列\n  对每个孤儿调用 try_wait()\n  若已退出: 从队列移除（防止僵尸）"]
```

---

## 5 ChildStdin/ChildStdout：异步 pipe I/O

`ChildStdin`、`ChildStdout`、`ChildStderr` 都是 `PollEvented<ChildIo>` 的包装，与 `TcpStream` 使用相同的 epoll 机制：

```mermaid
graph TD
    subgraph PIPE_IO["pipe I/O（与 TCP I/O 相同机制）"]
        WRITE["child.stdin.write_all(data).await\n= PollEvented::poll_write()\n= poll_write_ready(cx)\n= write(pipe_write_fd, data, len)"]
        READ["child.stdout.read(&mut buf).await\n= PollEvented::poll_read()\n= poll_read_ready(cx)\n= read(pipe_read_fd, buf, len)"]
        EPOLL["epoll 监听 pipe fd\n  EPOLLIN: 子进程写入了数据\n  EPOLLOUT: pipe 缓冲区有空间\n  EPOLLHUP: 子进程关闭了 pipe"]
        WRITE --> EPOLL
        READ --> EPOLL
    end
```

---

## 6 数据结构变化：1000 个子进程并发执行

### 6.1 场景

```rust
let mut handles = Vec::new();
for i in 0..1000 {
    let child = tokio::process::Command::new("echo")
        .arg(format!("hello {}", i))
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    handles.push(tokio::spawn(async move {
        child.wait_with_output().await.unwrap()
    }));
}
```

### 6.2 spawn 1000 个子进程

```
每次 Command::spawn()：
  fork() + exec("echo", ["hello", "N"])
  → 创建子进程 PID=N
  → 创建 stdout pipe: (pipe_read_fd, pipe_write_fd)
  → 设置 pipe_read_fd 为非阻塞
  → epoll_ctl(ADD, pipe_read_fd, EPOLLIN|EPOLLET|EPOLLHUP)
  → 分配 ScheduledIo for pipe_read_fd

1000 次 spawn 后：
  1000 个子进程在运行
  1000 个 pipe_read_fd 注册到 epoll
  1000 个 ScheduledIo 分配（128 字节 × 1000 = 128 KB）
```

### 6.3 子进程退出，SIGCHLD 触发

```
echo 命令执行完毕，子进程退出：
  内核发送 SIGCHLD 给父进程
  → 信号处理器写入 self-pipe
  → epoll_wait 返回（self-pipe 就绪）
  → globals.broadcast(SIGCHLD)
  → 所有等待 SIGCHLD 的 watch::Receiver 被唤醒

同时：
  子进程关闭 stdout pipe 写端
  → epoll_wait 返回（pipe_read_fd 就绪，EPOLLHUP）
  → ScheduledIo.set_readiness(READ_CLOSED)
  → 等待 stdout 的任务被唤醒
  → read(pipe_read_fd) 返回 0（EOF）

wait_with_output() 完成：
  1. 读取所有 stdout 数据
  2. child.wait() → waitpid(pid, WNOHANG) → Some(ExitStatus)
  3. 返回 Output { status, stdout, stderr }
```

### 6.4 孤儿进程处理

```
若某个 Child 被 drop（未调用 wait()）：
  kill_on_drop=false（默认）:
    std_child 加入 GlobalOrphanQueue
    子进程继续运行（detached）

  kill_on_drop=true:
    kill(pid, SIGKILL)
    std_child 加入 GlobalOrphanQueue

下次 SIGCHLD 到来时：
  GlobalOrphanQueue::reap_orphans():
    for child in orphan_queue:
      if child.try_wait()? is Some:
        remove from queue  ← 防止僵尸进程
```

---

## 7 wait_with_output：并发读取 stdout/stderr

源码：`process/mod.rs:1446-1480`

```rust
pub async fn wait_with_output(mut self) -> io::Result<Output> {
    // 并发读取 stdout 和 stderr，同时等待进程退出
    let (status, stdout, stderr) = tokio::try_join!(
        self.wait(),
        read_to_end(self.stdout.take()),
        read_to_end(self.stderr.take()),
    )?;

    Ok(Output { status, stdout, stderr })
}
```

`try_join!` 在同一个任务内并发等待三个 Future：
- `self.wait()`：等待 SIGCHLD
- `read_to_end(stdout)`：读取所有 stdout 数据
- `read_to_end(stderr)`：读取所有 stderr 数据

这三个操作在同一个任务内交替执行，无需额外 spawn。

---

## 8 与 std::process::Command 的对比

| 特性 | `tokio::process::Command` | `std::process::Command` |
|------|--------------------------|------------------------|
| wait() | 异步（SIGCHLD 驱动） | 同步（阻塞线程） |
| stdin/stdout/stderr | 异步 pipe（epoll） | 同步 pipe |
| 并发执行 | ✅ 1000 个子进程无阻塞 | ❌ 每个 wait() 阻塞一个线程 |
| 孤儿进程 | GlobalOrphanQueue 自动清理 | 需要手动 wait() |
| kill_on_drop | 可配置 | 不支持 |

---

## 9 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `Command` 结构体 | `process/mod.rs:274` |
| `Child` 结构体 | `process/mod.rs:1176-1213` |
| `Command::spawn` | `process/mod.rs:863-932` |
| `Child::wait` | `process/mod.rs:1379-1411` |
| `Child::wait_with_output` | `process/mod.rs:1446-1480` |
| `Child::kill` | `process/mod.rs:1326-1377` |
| `GlobalOrphanQueue` | `process/unix/mod.rs:85-163` |
| `GlobalOrphanQueue::reap_orphans` | `process/unix/mod.rs:94-99` |
| `ChildStdin`/`ChildStdout`/`ChildStderr` | `process/mod.rs:1482-1510` |
