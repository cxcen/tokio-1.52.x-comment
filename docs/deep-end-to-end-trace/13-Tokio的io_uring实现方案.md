# Tokio 的 io_uring 实现方案

## 设计哲学：渐进式集成

Tokio 没有像 tokio-uring 那样构建独立的 completion-based 运行时，而是将 io_uring 作为现有 epoll 驱动的**加速后端**，逐步替换特定操作。

```mermaid
graph TD
    subgraph TOKIO_APPROACH["Tokio 的策略: 混合模型"]
        NET["网络 I/O: 继续使用 epoll + readiness"]
        FS["文件 I/O: 使用 io_uring 替代 spawn_blocking"]
        FALLBACK["不支持时: 自动回退到 spawn_blocking"]
    end

    subgraph TOKIO_URING_APPROACH["tokio-uring 的策略: 纯 completion"]
        ALL["所有 I/O 都走 io_uring"]
        NEW_API["全新 API, 不兼容标准 trait"]
        SINGLE["单线程模型"]
    end
```

### 为什么选择混合模型

| 考量 | Tokio 的选择 | 原因 |
|------|-------------|------|
| 生态兼容 | 保持 AsyncRead/AsyncWrite | 不破坏现有用户代码 |
| 网络 I/O | 继续用 epoll | epoll 对网络已足够高效，io_uring 网络支持仍在演进 |
| 文件 I/O | 用 io_uring 替代 spawn_blocking | 文件 I/O 是 spawn_blocking 的主要用户，收益最大 |
| 可用性 | 自动检测 + 回退 | 不要求最低内核版本 |

## 核心架构

### 组件关系

```mermaid
graph TD
    subgraph USER_API["用户 API (不变)"]
        FS_READ["tokio::fs::read()"]
        FS_WRITE["tokio::fs::write()"]
        FILE_READ["File::read()"]
        FILE_OPEN["File::open()"]
    end

    subgraph DISPATCH["分发层"]
        CHECK["check_and_init(opcode)"]
        CHECK -->|"io_uring 可用"| URING_PATH["io_uring 路径"]
        CHECK -->|"不可用"| BLOCKING_PATH["spawn_blocking 路径"]
    end

    subgraph URING_IMPL["io_uring 实现"]
        OP["Op&lt;T&gt; Future"]
        CTX["UringContext"]
        SLAB["Slab&lt;Lifecycle&gt;"]
        RING["IoUring ring"]
    end

    subgraph BLOCKING_IMPL["spawn_blocking 实现"]
        POOL["Blocking Thread Pool"]
        STD_IO["std::fs 同步操作"]
    end

    FS_READ --> CHECK
    FS_WRITE --> CHECK
    FILE_READ --> CHECK
    FILE_OPEN --> CHECK

    URING_PATH --> OP
    OP --> CTX
    CTX --> SLAB
    CTX --> RING

    BLOCKING_PATH --> POOL
    POOL --> STD_IO
```

### 源码结构

```
tokio/src/
├── runtime/
│   ├── io/driver/uring.rs      # UringContext: ring 管理 + 完成分发
│   └── driver/op.rs            # Op<T>: 操作 Future + 生命周期管理
├── io/uring/
│   ├── mod.rs                  # 模块入口
│   ├── read.rs                 # Read 操作 + ReadBuffer trait
│   ├── write.rs                # Write 操作
│   ├── open.rs                 # Open 操作
│   └── utils.rs                # ArcFd, UringFd trait, cstr 工具
└── fs/
    ├── read.rs                 # fs::read() 分发逻辑
    ├── read_uring.rs           # io_uring 版 read_to_end
    ├── write.rs                # fs::write() 分发逻辑
    └── open_options.rs         # open() 分发逻辑
```

## 解决所有权问题的方案

### 方案：所有权转移 + Op 持有

Tokio 通过 `Op<T>` 结构体持有操作数据（包括 buffer 和 fd），确保在操作完成前数据不会被释放：

```mermaid
sequenceDiagram
    participant User as 用户代码
    participant Op as Op Future
    participant Ctx as UringContext
    participant Kernel as 内核

    User->>Op: Op::read_at(fd, buf, len, offset)
    Note over Op: fd 和 buf 的所有权转移到 Op 内部的 Read struct

    Op->>Ctx: register_op(sqe, waker)
    Ctx->>Ctx: slab.insert(Lifecycle::Waiting)
    Ctx->>Kernel: 提交 SQE (buf 指针)

    Note over Op: Op 持有 Read{fd, buf}<br/>Rust 所有权保证 buf 不会被释放

    Kernel-->>Ctx: CQE 完成
    Ctx->>Ctx: dispatch_completions: wake task

    User->>Op: poll Op Future
    Op->>Op: 取出 data, 调用 complete(cqe)
    Op-->>User: 返回 (result, fd, buf)
    Note over User: fd 和 buf 的所有权归还给用户
```

### 关键代码

源码 `tokio/src/runtime/driver/op.rs:55-76`：

```rust
pub(crate) struct Op<T: Cancellable> {
    handle: Handle,
    state: State,
    data: Option<T>,  // ← 持有操作数据（包含 buffer 和 fd）
}

impl<T: Cancellable> Op<T> {
    /// # Safety
    /// Callers must ensure that parameters of the entry (such as buffer)
    /// are valid for the entire duration of the operation.
    pub(crate) unsafe fn new(entry: Entry, data: T) -> Self {
        let handle = Handle::current();
        Self {
            handle,
            data: Some(data),  // ← 所有权转移到 Op
            state: State::Initialize(Some(entry)),
        }
    }
}
```

源码 `tokio/src/io/uring/read.rs:92-113`：

```rust
impl<B, F> Op<Read<B, F>>
where
    B: ReadBuffer + fmt::Debug,
    F: UringFd,
    Read<B, F>: Cancellable,
{
    pub(crate) fn read_at(fd: F, mut buf: B, max_len: usize, offset: u64) -> Self {
        let (ptr, len) = buf.uring_read_prepare(max_len);

        let sqe = opcode::Read::new(types::Fd(UringFd::as_raw_fd(&fd)), ptr, len)
            .offset(offset)
            .build();

        // SAFETY: `fd` and `buf` are moved into `Read`,
        // which is held by the `Op` for the entire duration.
        // Vec heap data doesn't move, so the pointer remains valid.
        unsafe { Op::new(sqe, Read { fd, buf }) }
    }
}
```

### 完成后归还所有权

```rust
impl<B: ReadBuffer, F: UringFd> Completable for Read<B, F> {
    type Output = (io::Result<u32>, F, B);  // ← 归还 fd 和 buf

    fn complete(self, cqe: CqeResult) -> Self::Output {
        let mut buf = self.buf;
        if let Ok(len) = cqe.result {
            unsafe { buf.uring_read_complete(len) };
        }
        (cqe.result, self.fd, buf)  // ← 所有权归还
    }
}
```

## 解决取消问题的方案

### 方案：Lifecycle 状态机 + 延迟释放

当 `Op` 被 drop 时（如 `select!` 取消），不立即释放 buffer，而是将状态转为 `Cancelled`，等内核完成后再释放：

```mermaid
stateDiagram-v2
    [*] --> Submitted: Op 创建, SQE 提交
    Submitted --> Waiting: 第一次 poll, 注册 waker
    Waiting --> Completed: 内核完成, CQE 到达
    Waiting --> Cancelled: Op 被 drop
    Submitted --> Cancelled: Op 被 drop 未 poll

    Cancelled --> [*]: 内核完成后释放资源
    Completed --> [*]: 用户 poll 取走结果

    note right of Cancelled: buffer 和 fd 保存在 CancelData 中\n直到内核完成才释放\n防止 UAF
```

### 取消实现

源码 `tokio/src/runtime/driver/op.rs:82-98`：

```rust
impl<T: Cancellable> Drop for Op<T> {
    fn drop(&mut self) {
        match self.state {
            State::Complete => (),  // 已完成，无需处理
            State::Polled(index) => {
                // 操作仍在进行中，转为 Cancelled 状态
                let data = self.take_data();
                let handle = &mut self.handle;
                handle.inner.driver().io().cancel_op(index, data);
                // data (包含 buffer) 被移入 Lifecycle::Cancelled
                // 直到内核 CQE 到达才释放
            }
            State::Initialize(_) => (),  // 未提交，直接 drop
        }
    }
}
```

源码 `tokio/src/runtime/io/driver/uring.rs:298-328` (cancel_op)：

```rust
pub(crate) fn cancel_op<T: Cancellable>(&self, index: usize, data: Option<T>) {
    let mut guard = self.get_uring().lock();
    let ctx = &mut *guard;
    let ops = &mut ctx.ops;
    let Some(lifecycle) = ops.get_mut(index) else {
        return;  // 已完成
    };

    // 将 buffer/fd 数据保存到 Cancelled 状态
    let cancel_data = data.expect("Data should be present").cancel();
    match mem::replace(lifecycle, Lifecycle::Cancelled(cancel_data)) {
        Lifecycle::Submitted | Lifecycle::Waiting(_) => (),
        Lifecycle::Completed(cqe) => {
            // 操作已完成但未被 poll，处理特殊情况（如 Open 返回的 fd）
            if let Lifecycle::Cancelled(CancelData::Open(_)) = lifecycle {
                if let Ok(fd) = CqeResult::from(cqe).result {
                    unsafe { OwnedFd::from_raw_fd(fd as i32) };  // 关闭泄漏的 fd
                }
            }
            ops.remove(index);
        }
        prev => panic!("Unexpected state: {prev:?}"),
    };
}
```

### CancelData 保持资源存活

```rust
#[derive(Debug)]
pub(crate) enum CancelData {
    Open(Open),                    // 持有 CString path
    Write(Write),                  // 持有 OwnedBuf + OwnedFd
    ReadVec(Read<Vec<u8>, OwnedFd>), // 持有 Vec buffer + fd
    ReadBuf(Read<Buf, ArcFd>),     // 持有 Buf + Arc fd
}
```

当内核完成后，`dispatch_completions` 处理 Cancelled 状态：

```rust
Some(Lifecycle::Cancelled(cancel_data)) => {
    if let CancelData::Open(_) = cancel_data {
        if let Ok(fd) = CqeResult::from(cqe).result {
            // Open 成功但被取消 → 关闭返回的 fd，防止泄漏
            unsafe { OwnedFd::from_raw_fd(fd as i32) };
        }
    }
    ops.remove(idx);  // 释放 CancelData（包含 buffer）
}
```

## 解决 fd 共享问题的方案

### ArcFd：引用计数的文件描述符

```rust
// tokio/src/io/uring/utils.rs
pub(crate) type ArcFd = Arc<dyn AsRawFd + Send + Sync + 'static>;

pub(crate) trait UringFd: Send + Sync + 'static {
    fn as_raw_fd(&self) -> RawFd;
}

impl UringFd for OwnedFd { ... }   // 独占所有权
impl UringFd for ArcFd { ... }     // 共享所有权
```

- `OwnedFd`：用于一次性操作（如 `fs::read` 读完整个文件）
- `ArcFd`：用于 `File` 对象的多次读写（多个操作共享同一个 fd）

## 解决 API 兼容问题的方案

### 透明分发：用户无感知

```rust
// tokio/src/fs/read.rs - 用户调用的 API 不变
pub async fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    // 内部自动选择实现
    #[cfg(all(tokio_unstable, feature = "io-uring", ...))]
    {
        let handle = Handle::current();
        let io = handle.inner.driver().io();
        if io.is_uring_ready(io_uring::opcode::Read::CODE) {
            return read_uring::read_uring(path.as_ref()).await;
        }
    }
    // 回退到 spawn_blocking
    spawn_blocking_read(path).await
}
```

### 三级检测机制

```mermaid
flowchart TD
    CALL["fs::read(path)"] --> FAST{"is_uring_ready(opcode)?"}
    FAST -->|"Yes (已初始化且支持)"| URING["io_uring 路径"]
    FAST -->|"No"| PROBED{"is_uring_probed()?"}
    PROBED -->|"Yes (已探测, 不支持)"| BLOCKING["spawn_blocking 路径"]
    PROBED -->|"No (首次调用)"| INIT["check_and_init(opcode)"]
    INIT -->|"Ok(true)"| URING
    INIT -->|"Ok(false) 或 ENOSYS/EPERM"| BLOCKING
    INIT -->|"其他错误"| ERROR["返回错误"]
```

## 与 epoll Driver 的共存

### io_uring ring fd 注册到 epoll

```rust
// tokio/src/runtime/io/driver/uring.rs:176-180
fn add_uring_source(&self, uringfd: RawFd) -> io::Result<()> {
    let mut source = SourceFd(&uringfd);
    self.registry
        .register(&mut source, TOKEN_WAKEUP, Interest::READABLE.to_mio())
}
```

io_uring 的 ring fd 被注册到 mio/epoll 中，当有 CQE 就绪时：
1. ring fd 变为可读
2. epoll_wait 返回 TOKEN_WAKEUP 事件
3. Driver::turn() 调用 `dispatch_completions()`
4. 唤醒等待的 task

```mermaid
sequenceDiagram
    participant Worker as Worker Thread
    participant Epoll as epoll (mio)
    participant Uring as io_uring ring
    participant Kernel as 内核

    Worker->>Epoll: epoll_wait (阻塞)
    Kernel->>Uring: I/O 完成, CQE 写入 CQ
    Kernel->>Epoll: ring fd 可读, 唤醒 epoll_wait
    Epoll-->>Worker: 返回 TOKEN_WAKEUP
    Worker->>Uring: dispatch_completions()
    Uring->>Uring: 遍历 CQE, wake 对应 task
    Worker->>Worker: 继续执行被唤醒的 task
```

## Shutdown 处理

```rust
// tokio/src/runtime/io/driver/uring.rs:134-172
impl Drop for UringContext {
    fn drop(&mut self) {
        // 1. 刷新提交队列
        while !self.ring_mut().submission().is_empty() {
            self.submit().expect("Internal error when dropping driver");
        }

        // 2. 移除已完成的操作
        let mut ops = std::mem::take(&mut self.ops);
        ops.retain(|_, lifecycle| !matches!(lifecycle, Lifecycle::Completed(_)));

        // 3. 等待所有进行中的操作完成
        while !ops.is_empty() {
            self.ring_mut()
                .submit_and_wait(1)
                .expect("Internal error when dropping driver");

            for cqe in self.ring_mut().completion() {
                let idx = cqe.user_data() as usize;
                // 处理 Open 操作返回的 fd
                if let Some(Lifecycle::Cancelled(CancelData::Open(_))) = ops.get_mut(idx) {
                    if let Ok(fd) = CqeResult::from(cqe).result {
                        unsafe { OwnedFd::from_raw_fd(fd as i32) };
                    }
                };
                ops.remove(idx);
            }
        }
    }
}
```

关键点：shutdown 时必须等待所有 in-flight 操作完成，否则内核可能写入已释放的内存。
