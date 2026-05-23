# Tokio 端到端流程深入分析 — Runtime 初始化

## 从 `#[tokio::main]` 到内核

### 宏展开

`#[tokio::main]` 宏（定义在 `tokio-macros/src/entry.rs`）将用户的 async main 展开为：

```rust
fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        // 用户代码
    });
}
```

### 初始化时序

```mermaid
sequenceDiagram
    participant User as 用户代码
    participant Macro as tokio::main
    participant Builder as Builder
    participant Driver as Driver Stack
    participant Mio as mio::Poll
    participant Kernel as Linux Kernel

    User->>Macro: #[tokio::main]
    Macro->>Builder: Builder::new_multi_thread().enable_all().build()
    Builder->>Driver: 创建 I/O Driver
    Driver->>Mio: mio::Poll::new()
    Mio->>Kernel: epoll_create1(EPOLL_CLOEXEC)
    Kernel-->>Mio: epoll_fd
    Driver->>Mio: mio::Waker::new(registry, TOKEN_WAKEUP)
    Mio->>Kernel: eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK)
    Kernel-->>Mio: waker_fd
    Mio->>Kernel: epoll_ctl(epoll_fd, EPOLL_CTL_ADD, waker_fd, EPOLLIN|EPOLLET)
    Builder->>Driver: 创建 Time Driver（层级时间轮）
    Builder->>Builder: 创建 Scheduler + Worker Threads
    Builder->>Kernel: pthread_create() × N（worker threads）
```

### I/O Driver 创建

源码 `tokio/src/runtime/io/driver.rs:114-157`：

```rust
impl Driver {
    pub(crate) fn new(nevents: usize) -> io::Result<(Driver, Handle)> {
        let poll = mio::Poll::new()?;                          // → epoll_create1()
        let waker = mio::Waker::new(poll.registry(), TOKEN_WAKEUP)?; // → eventfd + epoll_ctl
        let registry = poll.registry().try_clone()?;

        let driver = Driver {
            signal_ready: false,
            events: mio::Events::with_capacity(nevents),       // 事件缓冲区
            poll,
        };

        let (registrations, synced) = RegistrationSet::new();

        let handle = Handle {
            registry,
            registrations,
            synced: Mutex::new(synced),
            waker,
            metrics: IoDriverMetrics::default(),
        };

        Ok((driver, handle))
    }
}
```

关键常量：
```rust
const TOKEN_WAKEUP: mio::Token = mio::Token(0);  // eventfd 的 token
const TOKEN_SIGNAL: mio::Token = mio::Token(1);  // 信号处理的 token
```

## Linux 内核：epoll_create1

当 `mio::Poll::new()` 调用 `epoll_create1(EPOLL_CLOEXEC)` 时，内核执行：

```c
// Linux 内核 fs/eventpoll.c
struct eventpoll {
    spinlock_t lock;                 // 保护 rdllist
    struct mutex mtx;                // 保护 rbr 红黑树
    wait_queue_head_t wq;            // 阻塞在 epoll_wait 的线程
    wait_queue_head_t poll_wait;     // file->poll() 使用
    struct rb_root_cached rbr;       // 红黑树：所有被监控的 fd
    struct list_head rdllist;        // 就绪链表：有事件的 fd
    struct epitem *ovflist;          // 溢出链表（回调期间新到的事件）
    struct user_struct *user;        // 创建者的用户信息
};
```

内核操作步骤：
1. 分配 `struct eventpoll`
2. 初始化红黑树 `rbr`（存储所有被监控的 fd）
3. 初始化就绪链表 `rdllist`（存储有事件的 fd）
4. 初始化等待队列 `wq`（用于阻塞 `epoll_wait` 的线程）
5. 分配文件描述符，关联到 eventpoll
6. 返回 fd 给用户空间

## Linux 内核：eventfd

`mio::Waker` 使用 eventfd 实现跨线程唤醒：

```c
// Linux 内核 fs/eventfd.c
struct eventfd_ctx {
    struct kref kref;
    wait_queue_head_t wqh;    // 等待队列
    __u64 count;              // 计数器
    unsigned int flags;       // EFD_NONBLOCK | EFD_CLOEXEC
};
```

- `write(eventfd, &val, 8)` → count += val，唤醒等待者
- `read(eventfd, &buf, 8)` → 返回 count，重置为 0
- eventfd 被注册到 epoll，当 count > 0 时触发 EPOLLIN

## Worker 线程创建

源码 `tokio/src/runtime/scheduler/multi_thread/worker.rs:267-356`：

```rust
pub(super) fn create(
    size: usize,
    park: Parker,
    driver_handle: driver::Handle,
    // ...
) -> (Arc<Handle>, Launch) {
    let mut cores = Vec::with_capacity(size);
    let mut remotes = Vec::with_capacity(size);

    for _ in 0..size {
        let (steal, run_queue) = queue::local();  // 创建 work-stealing 队列
        let park = park.clone();
        let unpark = park.unpark();

        cores.push(Box::new(Core {
            tick: 0,
            lifo_slot: None,                      // LIFO 优化槽
            lifo_enabled: !config.disable_lifo_slot,
            run_queue,                            // 本地运行队列（256 容量环形 buffer）
            is_searching: false,
            is_shutdown: false,
            park: Some(park),                     // Parker（共享 Driver）
            global_queue_interval: stats.tuned_global_queue_interval(&config),
            rand: FastRand::from_seed(config.seed_generator.next_seed()),
            // ...
        }));

        remotes.push(Remote { steal, unpark });   // 其他 worker 可访问的接口
    }

    // 全局共享状态
    let handle = Arc::new(Handle {
        shared: Shared {
            remotes: remotes.into_boxed_slice(),
            inject,                               // 全局注入队列
            idle,                                 // 空闲 worker 协调
            owned: OwnedTasks::new(size),         // 所有活跃任务集合
            // ...
        },
        driver: driver_handle,
        blocking_spawner,
        // ...
    });

    // 创建 Worker 对象
    let mut launch = Launch(vec![]);
    for (index, core) in cores.drain(..).enumerate() {
        launch.0.push(Arc::new(Worker {
            handle: handle.clone(),
            index,
            core: AtomicCell::new(Some(core)),    // 原子地持有 Core
        }));
    }

    (handle, launch)
}
```

### 启动 Worker 线程

```rust
// tokio/src/runtime/scheduler/multi_thread/worker.rs:500-506
impl Launch {
    pub(crate) fn launch(mut self) {
        for worker in self.0.drain(..) {
            runtime::spawn_blocking(move || run(worker));  // 每个 worker 一个 OS 线程
        }
    }
}
```

`runtime::spawn_blocking` 最终调用 `std::thread::spawn`，对应 Linux 的 `clone()` 系统调用。

## 初始化完成后的状态

```mermaid
graph TD
    subgraph SG_Runtime初["Runtime 初始化完成"]
        subgraph SG_内核资源["内核资源"]
            EPOLL_FD[epoll fd]
            EVENT_FD[eventfd - waker]
            THREADS["N 个 worker 线程<br/>(TASK_RUNNING)"]
        end
        
        subgraph SG_用户空间资源["用户空间资源"]
            DRIVER["Driver: mio::Poll + Events buffer"]
            HANDLE["Handle: Registry + Waker + Metrics"]
            WORKERS["Worker 0..N-1<br/>各持有 Core（local queue, parker）"]
            INJECT[Global Inject Queue]
            IDLE["Idle: 跟踪空闲/搜索中的 worker"]
        end
        
        EPOLL_FD -.->|"被 Driver 持有"| DRIVER
        EVENT_FD -.->|"被 Handle.waker 持有"| HANDLE
        THREADS -.->|"运行 run(worker)"| WORKERS
    end
```

## Parker 的共享 Driver 设计

所有 Worker 共享同一个 `Driver`（通过 `TryLock`），但同一时刻只有一个 Worker 能持有它：

```rust
// tokio/src/runtime/scheduler/multi_thread/park.rs
struct Shared {
    driver: TryLock<Driver>,  // 只有一个 worker 能获取
}
```

Parker clone 时共享 `Shared`，但各自有独立的 state 和 condvar：

```rust
impl Clone for Parker {
    fn clone(&self) -> Parker {
        Parker {
            inner: Arc::new(Inner {
                state: AtomicUsize::new(EMPTY),   // 独立状态
                mutex: Mutex::new(()),            // 独立 mutex
                condvar: Condvar::new(),          // 独立 condvar
                shared: self.inner.shared.clone(), // 共享 Driver
            }),
        }
    }
}
```

这意味着：
- 获取到 Driver 的 worker → 通过 `epoll_wait` 阻塞（能处理 I/O 事件）
- 未获取到 Driver 的 worker → 通过 `condvar.wait`（futex）阻塞
