# io_uring 与 Rust 的实现难题

## 核心矛盾：所有权模型 vs 完成式 I/O

Rust 的所有权系统与 io_uring 的 completion-based 模型存在根本性冲突。这是所有 Rust io_uring 运行时面临的最大挑战。

### 问题本质

```mermaid
sequenceDiagram
    participant Rust as Rust 所有权系统
    participant App as 用户代码
    participant Kernel as Linux 内核

    Note over Rust: Rust 规则: 同一时刻只有一个 owner 可以访问数据

    App->>Kernel: 提交 SQE, buf 指针传给内核
    Note over App,Kernel: 此时 buf 被内核"借用"<br/>但 Rust 类型系统无法表达这种借用

    alt 用户 drop 了 buf
        App->>App: drop(buf) 或 buf 离开作用域
        Note over Kernel: 内核仍在写入 buf 指向的内存!
        Kernel->>Kernel: 写入已释放的内存 → UAF!
    else 用户修改了 buf
        App->>App: buf.push(data)
        Note over App: Vec 可能 realloc, 旧指针失效
        Kernel->>Kernel: 写入旧地址 → UAF!
    end
```

### 与 epoll 模型的对比

```mermaid
graph TD
    subgraph EPOLL_SAFE["epoll: 天然安全"]
        E1["poll_read_ready: 检查就绪"]
        E2["read(&mut buf): 同步读取"]
        E3["buf 始终在用户控制下"]
        E1 --> E2 --> E3
        NOTE_E["Rust 借用检查器可以正常工作:<br/>buf 的 &mut 借用在 read 返回后结束"]
    end

    subgraph URING_UNSAFE["io_uring: 所有权悬空"]
        U1["提交 SQE: buf 指针传给内核"]
        U2["等待完成: buf 不可访问"]
        U3["CQE 返回: buf 可以再次使用"]
        U1 --> U2 --> U3
        NOTE_U["Rust 无法表达:<br/>buf 在 U1-U3 之间被内核独占借用"]
    end
```

## 五大核心难题

### 难题 1：Buffer 生命周期

**问题：** 提交 SQE 后，内核持有 buffer 指针。如果 Future 被 drop（如 `tokio::select!` 中另一个分支先完成），buffer 可能被释放，但内核仍在写入。

```rust
// 危险场景
let buf = vec![0u8; 4096];
let read_future = io_uring_read(fd, &mut buf); // buf 指针传给内核

tokio::select! {
    _ = read_future => { /* 正常完成 */ }
    _ = timeout => {
        // read_future 被 drop!
        // 但内核可能仍在写入 buf!
        // 如果 buf 也被 drop → Use-After-Free
    }
}
```

**Rust 类型系统无法阻止这种情况**，因为：
- `&mut buf` 的借用在 `select!` 宏展开后就结束了
- Future 的 drop 不会通知内核取消操作
- 即使发送 `IORING_OP_ASYNC_CANCEL`，取消也是异步的

### 难题 2：取消的不可撤销性

**问题：** io_uring 操作一旦提交，无法同步取消。`IORING_OP_ASYNC_CANCEL` 本身也是异步的。

```mermaid
sequenceDiagram
    participant Task as async Task
    participant Ring as io_uring
    participant Kernel as 内核

    Task->>Ring: 提交 read SQE
    Note over Task: Task 被 drop (select!/abort)
    Task->>Ring: 提交 ASYNC_CANCEL SQE
    Note over Ring: 取消请求也是异步的!

    alt 取消成功
        Kernel-->>Ring: CQE: 原操作返回 -ECANCELED
        Kernel-->>Ring: CQE: cancel 操作返回 0
        Note over Ring: 此时才能安全释放 buffer
    else 取消失败 (操作已完成)
        Kernel-->>Ring: CQE: 原操作返回正常结果
        Kernel-->>Ring: CQE: cancel 返回 -ENOENT
        Note over Ring: buffer 中已有数据
    else 取消竞争
        Kernel-->>Ring: 原操作和 cancel 同时完成
        Note over Ring: 需要处理两个 CQE
    end
```

### 难题 3：Vec 的 realloc 问题

**问题：** `Vec<u8>` 在 `push`/`reserve` 时可能重新分配内存，导致之前传给内核的指针失效。

```rust
let mut buf = Vec::with_capacity(4096);
let ptr = buf.as_mut_ptr(); // 传给内核的指针

// 如果在操作进行中：
buf.reserve(8192); // 可能 realloc!
// ptr 现在指向已释放的内存
// 内核写入 ptr → UAF
```

### 难题 4：AsyncRead/AsyncWrite trait 不兼容

**问题：** 标准的 `AsyncRead`/`AsyncWrite` trait 使用借用语义，与 completion-based I/O 不兼容。

```rust
// 标准 AsyncRead trait
trait AsyncRead {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,  // ← 借用! 调用者拥有 buffer
    ) -> Poll<io::Result<()>>;
}

// io_uring 需要的语义
trait CompletionRead {
    fn read(
        self,
        buf: Vec<u8>,  // ← 转移所有权! buffer 交给运行时
    ) -> impl Future<Output = (io::Result<usize>, Vec<u8>)>;
    //                                            ^^^^^^^^ 完成后归还
}
```

这意味着：
- 无法为 io_uring 资源实现标准 `AsyncRead`/`AsyncWrite`
- 需要全新的 trait 体系
- 现有生态（tokio::io, hyper, tonic 等）无法直接使用

### 难题 5：多操作共享 fd 的生命周期

**问题：** 多个并发操作可能共享同一个 fd。如果 fd 被关闭而操作仍在进行中，内核行为未定义。

```rust
let file = File::open("data.txt").await?;
let fd = file.as_raw_fd();

// 两个并发读操作共享 fd
let read1 = io_uring_read(fd, buf1, offset=0);
let read2 = io_uring_read(fd, buf2, offset=4096);

drop(file); // fd 被关闭!
// read1 和 read2 可能操作已关闭的 fd
// 或者更糟：fd 被复用给了新文件
```

## 现有 Rust io_uring 库的解决方案

### 方案对比

| 库 | Buffer 策略 | 取消策略 | API 风格 |
|---|-----------|---------|---------|
| tokio-uring | 所有权转移 + 归还 | 泄漏 buffer 直到完成 | 独立 API |
| monoio | 所有权转移 | thread-per-core, 不取消 | GAT-based trait |
| glommio | 所有权转移 + DMA buffer | thread-per-core | 独立 API |
| compio | 所有权转移 | 等待取消完成 | 独立 API |
| io-uring (底层) | unsafe, 用户负责 | 用户负责 | 底层 |

### 所有权转移模式（业界共识）

```rust
// 所有权转移: buffer 交出去，完成后拿回来
let buf = vec![0u8; 4096];
let (result, buf) = file.read(buf).await;
//                       ^^^ 转移    ^^^ 归还
// 在 await 期间，用户无法访问 buf
// 编译器强制保证安全
```

这是目前唯一被证明安全的方案，但代价是：
- API 不符合 Rust 标准 trait
- 用户需要手动管理 buffer 池
- 无法与现有 `tokio::io` 生态兼容
