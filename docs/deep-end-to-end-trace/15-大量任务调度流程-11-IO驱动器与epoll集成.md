# 15 大量任务调度流程 — 11 I/O 驱动器与 epoll 集成

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇追踪 Tokio 的 I/O 驱动器如何与 epoll（Linux）集成，`ScheduledIo` 如何管理每个 fd 的 Waker，以及 worker 的 park 机制如何与 I/O 事件处理协同工作。

---

## 1 整体架构

```mermaid
graph TD
    TcpStream["TcpStream\n(用户代码)"] --> Registration["Registration\n  handle: scheduler::Handle\n  shared: Arc(ScheduledIo)"]
    Registration --> ScheduledIo["ScheduledIo\n  readiness: AtomicUsize\n  waiters: Mutex(Waiters)"]
    ScheduledIo --> IoHandle["io::Handle\n  registry: mio::Registry\n  registrations: RegistrationSet\n  synced: Mutex(Synced)\n  waker: mio::Waker"]
    IoHandle --> Driver["io::Driver\n  poll: mio::Poll\n  events: mio::Events"]
    Driver --> Epoll["epoll_wait()\n(Linux 内核)"]
    Epoll -->|"I/O 事件"| Driver
    Driver -->|"set_readiness + wake"| ScheduledIo
    ScheduledIo -->|"Waker::wake()"| TaskQueue["任务重新入队\n(schedule_task)"]
```

**关键关系**：
- `TcpStream` 持有 `Registration`，`Registration` 持有 `Arc<ScheduledIo>`
- `ScheduledIo` 同时被 `Registration`（用户侧）和 `io::Handle`（驱动器侧）持有
- `io::Driver` 独占 `mio::Poll`，同一时刻只有一个 worker 持有 Driver

---

## 2 ScheduledIo：就绪状态管理器

源码：`tokio/src/runtime/io/scheduled_io.rs` 第 124–159 行

### 2.1 readiness 原子整数的位布局

```
 31        16 15      1  0
 ┌──────────┬──────────┬──┐
 │ shutdown │   tick   │  readiness  │
 │  (1 bit) │ (15 bit) │  (16 bits)  │
 └──────────┴──────────┴─────────────┘
```

- **readiness（低 16 位）**：各就绪标志位（READABLE、WRITABLE、READ_CLOSED、WRITE_CLOSED 等）
- **tick（中间 15 位）**：驱动器事件轮次计数器，每次 `set_readiness(Tick::Set)` 时自增
- **shutdown（最高 1 位）**：驱动器关闭标志，置 1 后永不清零

> 源码：`scheduled_io.rs` 第 287–294 行（位域常量定义）

### 2.2 tick 机制：防止虚假就绪

**问题**：任务消费了一个就绪事件后，若不清除就绪位，下次 poll 会立即返回 Ready（即使没有新事件）。

**解决方案**：任务消费事件时记录当前 tick，清除就绪位时传入该 tick。若驱动器在此期间产生了新事件（tick 已增加），清除操作会被忽略，保留新事件的就绪位。

```mermaid
graph TD
    Event1["epoll 事件 1\ntick=5, readiness=READABLE"] --> SetReady["set_readiness(Tick::Set)\n  tick 自增为 5\n  readiness |= READABLE"]
    SetReady --> TaskPoll["任务 poll:\n  读取 readiness=READABLE\n  记录 tick=5\n  执行读操作"]
    TaskPoll --> ClearReady["clear_readiness(tick=5)\n  若当前 tick==5: 清除 READABLE\n  若当前 tick>5: 保留 (有新事件)"]
```

### 2.3 waiters：等待者集合

```rust
struct Waiters {
    list: WaitList,          // 通用等待链表（readiness().await 使用）
    reader: Option<Waker>,   // AsyncRead 专用快速路径
    writer: Option<Waker>,   // AsyncWrite 专用快速路径
}
```

**两级设计**：
- `reader`/`writer`：单个 Waker 槽位，O(1) 操作，适用于最常见的单任务读写场景
- `list`：侵入式链表，支持多任务同时等待或等待自定义 Interest 组合

---

## 3 Registration：用户侧访问接口

源码：`tokio/src/runtime/io/registration.rs`

```mermaid
graph TD
    TcpStream2["TcpStream::poll_read(cx)"] --> PollReadReady["Registration::poll_read_ready(cx)"]
    PollReadReady --> PollReadiness["ScheduledIo::poll_readiness(\n  cx, Direction::Read\n)"]
    PollReadiness --> CheckReady{"readiness 包含\nREADABLE?"}
    CheckReady -->|"是"| ReturnReady["返回 Poll::Ready(ReadyEvent)\n  包含 readiness 和 tick"]
    CheckReady -->|"否"| RegisterWaker["将 cx.waker() 存入\n  waiters.reader\n  返回 Poll::Pending"]
```

`poll_readiness` 的核心逻辑：

```mermaid
graph TD
    PR["poll_readiness(cx, direction)"] --> LoadReady["readiness = self.readiness.load(Acquire)"]
    LoadReady --> ExtractBits["ready = readiness & interest_bits\ntick = (readiness >> TICK_SHIFT) & TICK_MASK"]
    ExtractBits --> ReadyCheck{"ready != 0?"}
    ReadyCheck -->|"是"| ReturnEvent["返回 Poll::Ready(ReadyEvent { ready, tick })"]
    ReadyCheck -->|"否"| LockWaiters["waiters.lock()"]
    LockWaiters --> DoubleCheck{"再次检查 readiness\n(防止 TOCTOU)"}
    DoubleCheck -->|"已就绪"| ReturnEvent2["返回 Poll::Ready(...)"]
    DoubleCheck -->|"仍未就绪"| StoreWaker["waiters.reader = Some(cx.waker().clone())\n返回 Poll::Pending"]
```

**双重检查**：在获取锁后再次检查就绪状态，防止在第一次检查和获取锁之间驱动器已经设置了就绪位。

---

## 4 io::Driver：事件循环核心

源码：`tokio/src/runtime/io/driver.rs` 第 41–50 行

```rust
pub(crate) struct Driver {
    signal_ready: bool,
    events: mio::Events,   // 跨 poll 复用的事件缓冲区
    poll: mio::Poll,       // epoll/kqueue/IOCP 封装
}
```

### 4.1 turn：I/O 事件循环

源码：`driver.rs` 第 241–285 行

```mermaid
graph TD
    Turn["Driver::turn(handle, max_wait)"] --> ReleasePending["handle.release_pending_registrations()\n释放待删除的注册"]
    ReleasePending --> EpollWait["self.poll.poll(events, max_wait)\n= epoll_wait(epfd, events, timeout)\n阻塞等待内核事件"]
    EpollWait --> ProcessEvents["遍历所有收到的事件"]
    ProcessEvents --> TokenCheck{"event.token()?"}
    TokenCheck -->|"TOKEN_WAKEUP (0)"| Skip["跳过\n(仅用于解除阻塞)"]
    TokenCheck -->|"TOKEN_SIGNAL (1)"| SetSignal["signal_ready = true"]
    TokenCheck -->|"其他 (I/O 资源)"| HandleIO["ready = Ready::from_mio(event)\nptr = token.0 as *const ScheduledIo\nio.set_readiness(Tick::Set, |curr| curr | ready)\nio.wake(ready)"]
```

**Token 即指针**：mio Token 由 `ScheduledIo` 的内存地址编码而来（`expose_provenance`），驱动器通过 token 直接找到对应的 `ScheduledIo`，无需哈希表查找。

### 4.2 set_readiness：更新就绪状态

```mermaid
graph TD
    SetReady2["set_readiness(Tick::Set, f)"] --> FetchUpdate["readiness.fetch_update(AcqRel, Acquire, |curr| ...)"]
    FetchUpdate --> ExtractCurr["curr_ready = curr & READINESS_MASK\ncurr_tick = (curr >> TICK_SHIFT) & TICK_MASK"]
    ExtractCurr --> CalcNew["new_ready = f(curr_ready)\nnew_tick = (curr_tick + 1) % MAX_TICK\nnew = pack(shutdown, new_tick, new_ready)"]
    CalcNew --> CAS["CAS: readiness = new"]
```

### 4.3 wake：唤醒等待任务

源码：`scheduled_io.rs` 第 408–460 行

```mermaid
graph TD
    Wake["ScheduledIo::wake(ready)"] --> LockWaiters2["waiters.lock()"]
    LockWaiters2 --> CheckReader{"ready.is_readable()\n且 waiters.reader.is_some()?"}
    CheckReader -->|"是"| TakeReader["wakers.push(waiters.reader.take())"]
    TakeReader --> CheckWriter{"ready.is_writable()\n且 waiters.writer.is_some()?"}
    CheckReader -->|"否"| CheckWriter
    CheckWriter -->|"是"| TakeWriter["wakers.push(waiters.writer.take())"]
    CheckWriter -->|"否"| DrainList["遍历 waiters.list\n找出 interest 被 ready 满足的等待者\n取出其 Waker，标记 is_ready=true"]
    TakeWriter --> DrainList
    DrainList --> DropLock["释放锁"]
    DropLock --> WakeAll["wakers.wake_all()\n在锁外调用 Waker::wake()"]
```

**为什么在锁外调用 wake？**

`Waker::wake()` 会将任务重新入队，可能触发任务调度。若在持锁时调用，被唤醒的任务可能立即尝试获取同一把锁（如 `poll_readiness` 中的 `waiters.lock()`），导致死锁。

**分批唤醒（WakeList）**：若等待者超过 32 个，先填满 WakeList，释放锁后唤醒，再重新获取锁处理剩余等待者。避免持锁时间过长。

---

## 5 Driver 竞争：TryLock 机制

多个 worker 共享同一个 `io::Driver`，但同一时刻只有一个 worker 可以持有 Driver 并调用 `epoll_wait`。

```mermaid
graph TD
    Worker0["Worker[0] 尝试 park"] --> TryLock["driver.try_lock()\n尝试获取 Driver 独占锁"]
    TryLock -->|"成功"| HoldDriver["持有 Driver\n调用 Driver::park()\n= epoll_wait(None)"]
    TryLock -->|"失败 (其他 worker 持有)"| CondvarWait["condvar.wait()\n等待持有 Driver 的 worker 唤醒"]
    HoldDriver --> ProcessIO["处理 I/O 事件\n唤醒等待任务"]
    ProcessIO --> NotifyOthers["condvar.notify_all()\n唤醒等待的 worker"]
    NotifyOthers --> ReleaseLock["释放 Driver 锁"]
    CondvarWait --> WakeUp["被唤醒\n继续执行"]
```

> 源码：`tokio/src/runtime/scheduler/multi_thread/park.rs`

---

## 6 mio::Waker：从外部唤醒 Driver

当有新任务需要调度（如 `push_remote_task` 后的 `notify_parked_remote`），需要唤醒正在 `epoll_wait` 中阻塞的 Driver：

```mermaid
graph TD
    NotifyRemote["notify_parked_remote()"] --> UnparkWorker["unparker.unpark(driver_handle)"]
    UnparkWorker --> MioWaker["mio::Waker::wake()\n向 epoll 写入一个字节\n(通过 eventfd 或 pipe)"]
    MioWaker --> EpollReturn["epoll_wait 返回\nTOKEN_WAKEUP 事件"]
    EpollReturn --> SkipToken["驱动器跳过 TOKEN_WAKEUP\n继续处理其他事件或返回"]
```

`mio::Waker` 内部使用 `eventfd`（Linux）或 `pipe`（其他平台）实现跨线程唤醒。向 eventfd 写入一个字节会使 epoll 立即返回，驱动器检测到 `TOKEN_WAKEUP` 后跳过处理，让 worker 继续执行任务调度。

---

## 7 完整 I/O 等待与唤醒时序

以 `TcpStream::read()` 为例：

```mermaid
graph TD
    T1["任务 A: TcpStream::read().await"] --> T2["Registration::poll_read_ready(cx)\n  readiness = 0 (未就绪)\n  waiters.reader = Some(cx.waker())\n  返回 Poll::Pending"]
    T2 --> T3["任务 A 进入 Idle 状态\nWorker 继续执行其他任务"]
    T3 --> T4["Worker 无任务可执行\n进入 park()\n= Driver::park()\n= epoll_wait(None)"]
    T4 --> T5["内核: TCP 数据到达\nepoll_wait 返回\ntoken = ScheduledIo 地址\nready = READABLE"]
    T5 --> T6["Driver::turn():\n  io.set_readiness(Tick::Set, |r| r | READABLE)\n  io.wake(READABLE)"]
    T6 --> T7["ScheduledIo::wake(READABLE):\n  waker = waiters.reader.take()\n  waker.wake()"]
    T7 --> T8["任务 A 重新入队\n(schedule_task)"]
    T8 --> T9["任务 A 被 poll:\n  Registration::poll_read_ready(cx)\n  readiness = READABLE\n  返回 Poll::Ready(ReadyEvent)"]
    T9 --> T10["TcpStream::read() 执行实际读操作\n返回 Poll::Ready(Ok(n))"]
```

---

## 8 Registration 的注册与注销

### 8.1 注册（TcpStream 创建时）

```mermaid
graph TD
    NewTcp["TcpStream::new(std_stream)"] --> Register["Registration::new_with_interest(\n  handle, source, interest\n)"]
    Register --> AllocSio["handle.registrations.allocate(synced)\n从 slab 分配 ScheduledIo"]
    AllocSio --> MioRegister["handle.registry.register(\n  source,\n  token = sio_ptr as usize,\n  interest\n)\n= epoll_ctl(EPOLL_CTL_ADD, fd, EPOLLIN|EPOLLOUT|EPOLLET)"]
```

**Edge-triggered（EPOLLET）**：Tokio 使用边缘触发模式，只在状态变化时收到通知（而非持续通知）。这要求任务在收到通知后必须读取所有可用数据，直到返回 `WouldBlock`。

### 8.2 注销（TcpStream drop 时）

```mermaid
graph TD
    TcpDrop["TcpStream::drop()"] --> RegDrop["Registration::drop()"]
    RegDrop --> Deregister["handle.registry.deregister(source)\n= epoll_ctl(EPOLL_CTL_DEL, fd)"]
    Deregister --> ScheduleRelease["handle.registrations.schedule_release(sio)\n加入待删除列表"]
    ScheduleRelease --> NextTurn["下次 Driver::turn() 时\nrelease_pending_registrations()\n释放 ScheduledIo"]
```

**延迟释放**：`ScheduledIo` 不立即释放，而是加入待删除列表，在下次 `turn()` 开始时统一释放。这确保在 `epoll_wait` 返回后处理事件时，对应的 `ScheduledIo` 仍然有效。

---

## 9 高负载下的 I/O 驱动器行为

在 1000 个并发任务中，若有大量 TCP 连接同时就绪：

```mermaid
graph TD
    ManyEvents["1000 个 TCP 连接同时就绪\nepoll_wait 返回 1000 个事件"] --> ProcessAll["Driver::turn() 处理所有事件:\n  for event in events:\n    io.set_readiness()\n    io.wake()"]
    ProcessAll --> WakeAll2["1000 次 Waker::wake() 调用\n(在锁外批量执行)"]
    WakeAll2 --> ScheduleAll["1000 个任务重新入队\n(schedule_task × 1000)"]
    ScheduleAll --> LocalOrRemote2{"在 worker 线程上?"}
    LocalOrRemote2 -->|"是"| LocalSchedule2["schedule_local × 1000\n放入 lifo_slot 或 run_queue\n(无锁)"]
    LocalOrRemote2 -->|"否"| RemoteSchedule2["push_remote_task × 1000\n(需要 synced 锁)"]
```

**关键优化**：I/O 驱动器通常在某个 worker 线程上运行，因此大多数 `wake()` 调用走本地调度路径（无锁），只有少数走远程路径。

---

## 10 event_interval：控制 I/O 驱动器检查频率

源码：`worker.rs` 第 794 行

```rust
if core.tick % self.worker.handle.shared.config.event_interval == 0 {
    core = self.park_yield(core);  // 零超时 park，让 I/O 驱动器运行
    core.maintenance(&self.worker);
}
```

`event_interval`（默认 61）控制每隔多少个 tick 执行一次零超时 park（`park_yield`）。零超时 park 调用 `Driver::park_timeout(duration=0)`，即 `epoll_wait(timeout=0)`，立即返回所有已就绪的事件，不阻塞。

这确保即使 worker 一直有任务可执行，I/O 事件也能被及时处理（最多延迟 61 个 tick ≈ 200μs）。

---

## 11 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `ScheduledIo` 结构体 | `runtime/io/scheduled_io.rs:124-159` |
| readiness 位域常量 | `scheduled_io.rs:287-294` |
| `ScheduledIo::wake` | `scheduled_io.rs:408-460` |
| `ScheduledIo::set_readiness` | `scheduled_io.rs:310-380` |
| `Registration` 结构体 | `runtime/io/registration.rs:13-100` |
| `Registration::poll_read_ready` | `registration.rs:100-150` |
| `io::Driver` 结构体 | `runtime/io/driver.rs:41-50` |
| `io::Handle` 结构体 | `driver.rs:62-80` |
| `Driver::turn` | `driver.rs:241-285` |
| `Driver::park` | `driver.rs:207-210` |
| `Driver::new` | `driver.rs:164-203` |
| `event_interval` 检查 | `scheduler/multi_thread/worker.rs:794` |

---

## 12 下一篇预告

**12 — 完整 TCP 读写路径追踪**：从 `TcpStream::read().await` 到数据返回，追踪完整的调用链：`AsyncRead::poll_read` → `Registration::poll_read_ready` → `ScheduledIo::poll_readiness` → epoll 事件 → `wake()` → 任务重新调度 → 实际 `read()` 系统调用。
