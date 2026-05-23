# 15 大量任务调度流程 — 38 I/O 驱动器注册集合与 mio 集成

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 `io::Driver`、`io::Handle`、`RegistrationSet` 的完整实现：token 编码（ScheduledIo 指针直接作为 token）、延迟释放机制（pending_release）、`turn()` 事件循环、mio 与 epoll 的映射关系，以及 1000 连接场景下的注册/注销流程。

---

## 1 整体架构

```mermaid
graph TD
    subgraph DRIVER["io::Driver (独占访问)"]
        D1["signal_ready: bool"]
        D2["events: mio::Events (复用缓冲区)"]
        D3["poll: mio::Poll (epoll fd)"]
        D1 --> D2 --> D3
    end

    subgraph HANDLE["io::Handle (共享访问)"]
        H1["registry: mio::Registry\n  (epoll_ctl 的封装)"]
        H2["registrations: RegistrationSet\n  num_pending_release: AtomicUsize"]
        H3["synced: Mutex(Synced)\n  is_shutdown: bool\n  registrations: LinkedList(Arc(ScheduledIo))\n  pending_release: Vec(Arc(ScheduledIo))"]
        H4["waker: mio::Waker\n  (eventfd，用于跨线程唤醒)"]
        H1 --> H2 --> H3 --> H4
    end

    DRIVER -->|"turn() 时访问"| HANDLE
```

**Driver vs Handle 的职责分离**：
- `Driver`：独占 `mio::Poll`，负责 `epoll_wait`（阻塞操作）
- `Handle`：共享 `mio::Registry`，负责 `epoll_ctl`（注册/注销）

---

## 2 token 编码：ScheduledIo 指针直接作为 token

源码：`driver.rs:272-278`

```rust
// 从 epoll 事件中提取 ScheduledIo 指针
let ptr = super::EXPOSE_IO.from_exposed_addr(token.0);
let io: &ScheduledIo = unsafe { &*ptr };
```

**设计**：epoll 的 `token` 字段（64 位整数）直接存储 `ScheduledIo` 的裸指针地址。

```mermaid
graph TD
    subgraph TOKEN["token 编码"]
        T1["epoll_ctl(ADD, fd, {events, token=sio_ptr})\n  token = ScheduledIo 的内存地址"]
        T2["epoll_wait 返回事件\n  event.token() = sio_ptr"]
        T3["io = token as *const ScheduledIo\n  直接访问 ScheduledIo，无哈希查找"]
        T1 --> T2 --> T3
    end
```

**优势**：O(1) 从事件找到对应的 `ScheduledIo`，无需哈希表或数组索引。

**安全保证**：`ScheduledIo` 在 `pending_release` 机制下不会在 epoll 事件处理期间被释放（见第 3 节）。

---

## 3 延迟释放：pending_release 机制

源码：`registration_set.rs:1-60`

**问题**：当 `Registration`（即 `TcpStream`）被 drop 时，不能立即释放 `ScheduledIo`：

```
竞争场景（若立即释放）：
  线程 A: epoll_wait 返回，token = sio_ptr
  线程 B: TcpStream::drop() → ScheduledIo 被释放（内存归还分配器）
  线程 A: io = token as *const ScheduledIo → use-after-free！
```

**解决方案**：延迟释放

```mermaid
graph TD
    RegDrop["Registration::drop()\n= TcpStream::drop()"] --> Deregister["handle.registrations.deregister(\n  &mut synced, &sio\n)"]
    Deregister --> EpollDel["registry.deregister(fd)\n= epoll_ctl(DEL, fd)"]
    EpollDel --> PendingRelease["synced.pending_release.push(sio)\n将 ScheduledIo 放入待释放列表\n（不立即 drop）"]
    PendingRelease --> IncrCounter["num_pending_release.fetch_add(1)\n若 >= NOTIFY_AFTER(16): 唤醒驱动器"]

    DriverTurn["Driver::turn() 开始"] --> ReleasePending["handle.release_pending_registrations()\n  若 num_pending_release > 0:\n    synced.lock()\n    drain pending_release\n    drop 所有 Arc(ScheduledIo)"]
    ReleasePending --> EpollWait["mio::Poll::poll(events, timeout)\n此时 pending_release 已清空\n不会有 use-after-free"]
```

**NOTIFY_AFTER = 16**：积累 16 个待释放注册后，通过 `mio::Waker` 唤醒驱动器，触发批量释放。这避免了每次 drop 都唤醒驱动器的开销。

---

## 4 add_source：注册新 I/O 资源

源码：`driver.rs:328-354`

```mermaid
graph TD
    AS["Handle::add_source(source, interest)"] --> LockSynced["synced.lock()"]
    LockSynced --> CheckShutdown{"is_shutdown?"}
    CheckShutdown -->|"是"| RetErr["返回 Err(io::Error::new(Other, 'I/O driver has terminated'))"]
    CheckShutdown -->|"否"| AllocSIO["registrations.allocate(&mut synced)\n  创建 Arc(ScheduledIo)\n  加入 synced.registrations 链表"]
    AllocSIO --> GetToken["token = sio.as_ptr() as usize\n  ScheduledIo 指针作为 token"]
    GetToken --> EpollAdd["registry.register(source, Token(token), interest.to_mio())\n  = epoll_ctl(ADD, fd, {EPOLLIN|EPOLLOUT|EPOLLET|EPOLLRDHUP, token})"]
    EpollAdd --> RetSIO["返回 Arc(ScheduledIo)"]
```

---

## 5 turn()：I/O 事件循环核心

源码：`driver.rs:241-320`

```mermaid
graph TD
    Turn["Driver::turn(handle, max_wait)"] --> ReleasePending2["handle.release_pending_registrations()\n释放待删除的 ScheduledIo"]
    ReleasePending2 --> EpollWait2["poll.poll(&mut events, max_wait)\n= epoll_wait(epoll_fd, events, max_events, timeout)"]
    EpollWait2 --> ProcessEvents["for event in events:"]
    ProcessEvents --> CheckToken{"event.token()?"}
    CheckToken -->|"TOKEN_WAKEUP\n(mio::Waker 写入的 eventfd)"| NoOp["无操作\n（仅用于解除 epoll_wait 阻塞）"]
    CheckToken -->|"TOKEN_SIGNAL\n(Unix 信号 self-pipe)"| SetSignalReady["signal_ready = true"]
    CheckToken -->|"其他（ScheduledIo 指针）"| ProcessIO["io = token as *const ScheduledIo\nio.set_readiness(Tick::Set, |r| r | ready)\nio.wake(ready)\n  → waker.wake_by_val()\n  → 任务重新入队"]
    ProcessEvents --> UpdateMetrics["handle.metrics.incr_ready_count_by(ready_count)"]
    UpdateMetrics --> ProcessSignal{"signal_ready?"}
    ProcessSignal -->|"是"| BroadcastSignal["signal::Handle::signal()\n广播信号通知"]
```

---

## 6 mio 与 epoll 的映射关系

```mermaid
graph TD
    subgraph MIO["mio 抽象层"]
        MP["mio::Poll\n  = epoll_create1(EPOLL_CLOEXEC)"]
        MR["mio::Registry\n  = epoll_ctl 的封装"]
        ME["mio::Events\n  = epoll_event[] 缓冲区"]
        MW["mio::Waker\n  = eventfd(0, EFD_NONBLOCK|EFD_CLOEXEC)\n  + epoll_ctl(ADD, eventfd, EPOLLIN)"]
        MP --> MR --> ME --> MW
    end

    subgraph EPOLL["Linux epoll 系统调用"]
        E1["epoll_create1(EPOLL_CLOEXEC) → epoll_fd"]
        E2["epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, event)"]
        E3["epoll_wait(epoll_fd, events, maxevents, timeout)"]
        E4["eventfd(0, EFD_NONBLOCK) → waker_fd"]
        E1 --> E2 --> E3 --> E4
    end

    MP -->|"封装"| E1
    MR -->|"封装"| E2
    ME -->|"封装"| E3
    MW -->|"封装"| E4
```

**mio::Waker 的工作原理**：

```
mio::Waker::wake():
  write(waker_fd, &1u64, 8)  ← 写入 eventfd

epoll_wait 返回：
  event.token() == TOKEN_WAKEUP
  → Driver::turn() 检测到 TOKEN_WAKEUP，无操作
  → 但 epoll_wait 已返回，Driver 可以继续处理其他事件
```

---

## 7 数据结构变化：1000 连接的注册/注销

### 7.1 注册 1000 个 TcpStream

```
初始状态：
  Handle::synced:
    is_shutdown: false
    registrations: LinkedList []
    pending_release: Vec []
  RegistrationSet::num_pending_release: 0

注册第 1 个 TcpStream（fd=4）：
  allocate():
    sio_1 = Arc::new(ScheduledIo { readiness: 0, waiters: ... })
    synced.registrations.push_front(sio_1)
  token = sio_1.as_ptr() = 0xABCD1000
  epoll_ctl(ADD, fd=4, {EPOLLIN|EPOLLOUT|EPOLLET|EPOLLRDHUP, token=0xABCD1000})

注册 1000 个 TcpStream 后：
  synced.registrations: LinkedList [sio_1, sio_2, ..., sio_1000]
  epoll 中注册了 1000 个 fd
```

### 7.2 注销 1 个 TcpStream（连接关闭）

```
TcpStream::drop() → Registration::drop():
  deregister(&mut synced, &sio_42):
    registry.deregister(fd=46)
    = epoll_ctl(DEL, fd=46)
    synced.registrations.remove(sio_42)
    synced.pending_release.push(sio_42)
    num_pending_release.fetch_add(1) = 1

（积累 16 个后唤醒驱动器）
num_pending_release = 16:
  handle.waker.wake()
  = write(waker_fd, &1u64, 8)

Driver::turn() 开始：
  release_pending_registrations():
    num_pending_release.load() = 16 > 0
    synced.lock()
    drain pending_release → 16 个 Arc(ScheduledIo) 被 drop
    num_pending_release.store(0)
  epoll_wait(...)
```

### 7.3 关闭时的批量注销

```
Driver::shutdown():
  registrations.shutdown(&mut synced):
    is_shutdown = true
    drain synced.registrations → Vec [sio_1, ..., sio_984]
    返回 Vec

  for sio in ios:
    sio.shutdown()
    = sio.readiness.fetch_or(SHUTDOWN_BIT)
    = sio.wake(Ready::ALL)
    → 所有等待的任务被唤醒，收到 is_shutdown=true 错误
```

---

## 8 EXPOSE_IO：指针暴露机制

源码：`driver.rs:272`

```rust
let ptr = super::EXPOSE_IO.from_exposed_addr(token.0);
```

`EXPOSE_IO` 是 `loom::sync::atomic::AtomicPtr` 的包装，用于在 loom 测试中追踪指针的暴露和使用。在正常编译中，`from_exposed_addr` 就是简单的 `ptr as *const ScheduledIo`。

这个机制确保 loom 能够追踪"通过整数传递指针"的操作，防止 loom 误报 use-after-free。

---

## 9 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `Driver` 结构体 | `runtime/io/driver.rs:41-50` |
| `Handle` 结构体 | `runtime/io/driver.rs:62-80` |
| `Driver::turn` | `runtime/io/driver.rs:241-320` |
| `Driver::park` | `runtime/io/driver.rs:207-210` |
| `Driver::shutdown` | `runtime/io/driver.rs:221-229` |
| `Handle::add_source` | `runtime/io/driver.rs:328-354` |
| `Handle::deregister_source` | `runtime/io/driver.rs:355-380` |
| `RegistrationSet` 结构体 | `runtime/io/registration_set.rs:36-39` |
| `RegistrationSet::allocate` | `runtime/io/registration_set.rs:91-112` |
| `RegistrationSet::deregister` | `runtime/io/registration_set.rs:113-125` |
| `RegistrationSet::shutdown` | `runtime/io/registration_set.rs:126-159` |
| `NOTIFY_AFTER = 16` | `runtime/io/registration_set.rs:33` |
| token 编码 | `runtime/io/driver.rs:272-278` |
