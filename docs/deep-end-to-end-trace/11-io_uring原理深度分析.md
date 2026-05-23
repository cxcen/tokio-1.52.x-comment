# io_uring 原理深度分析

## 概述

io_uring 是 Linux 5.1（2019）引入的异步 I/O 框架，通过共享内存环形缓冲区实现用户空间与内核之间的零拷贝通信，避免了传统 I/O 模型中每次操作都需要系统调用的开销。

## 核心架构

```mermaid
graph TD
    subgraph USERSPACE["用户空间"]
        APP["应用程序"]
        SQ_MMAP["SQ Ring (mmap 共享内存)"]
        CQ_MMAP["CQ Ring (mmap 共享内存)"]
        SQES["SQE 数组 (mmap)"]
    end

    subgraph KERNEL["Linux 内核"]
        IO_URING["struct io_ring_ctx"]
        SQ_THREAD["SQ Poll 线程 (可选)"]
        WORKER["io-wq worker 线程池"]
        VFS["VFS / 块设备 / 网络栈"]
    end

    APP -->|"1. 填充 SQE"| SQES
    APP -->|"2. 更新 SQ tail"| SQ_MMAP
    APP -->|"3. io_uring_enter (可选)"| IO_URING
    IO_URING -->|"分发操作"| WORKER
    IO_URING -->|"或 SQ Poll"| SQ_THREAD
    WORKER --> VFS
    SQ_THREAD --> VFS
    VFS -->|"完成"| CQ_MMAP
    APP -->|"4. 读取 CQ head"| CQ_MMAP
```

## 关键数据结构

### 环形缓冲区布局

```mermaid
graph LR
    subgraph SQ_RING["Submission Queue Ring"]
        SQ_HEAD["head (内核消费指针)"]
        SQ_TAIL["tail (用户生产指针)"]
        SQ_ARRAY["indices 数组: 指向 SQE"]
    end

    subgraph CQ_RING["Completion Queue Ring"]
        CQ_HEAD["head (用户消费指针)"]
        CQ_TAIL["tail (内核生产指针)"]
        CQ_ENTRIES["CQE 数组: 结果"]
    end

    subgraph SQE_POOL["SQE 数组 (独立 mmap)"]
        SQE0["SQE 0: opcode + fd + addr + len + offset + user_data"]
        SQE1["SQE 1: ..."]
        SQE2["SQE 2: ..."]
    end

    SQ_ARRAY -->|"index"| SQE_POOL
```

### SQE（Submission Queue Entry）结构

```c
// Linux 内核 include/uapi/linux/io_uring.h
struct io_uring_sqe {
    __u8    opcode;      // 操作类型: IORING_OP_READ, IORING_OP_WRITE, ...
    __u8    flags;       // IOSQE_FIXED_FILE, IOSQE_IO_DRAIN, IOSQE_IO_LINK, ...
    __u16   ioprio;      // I/O 优先级
    __s32   fd;          // 文件描述符
    union {
        __u64 off;       // 文件偏移
        __u64 addr2;
    };
    union {
        __u64 addr;      // 缓冲区地址
        __u64 splice_off_in;
    };
    __u32   len;         // 缓冲区长度
    union {
        __kernel_rwf_t rw_flags;
        __u32 fsync_flags;
        __u32 open_flags;
        // ... 更多 union 成员
    };
    __u64   user_data;   // 用户自定义数据（通常是操作 ID）
    // ... padding
};
```

### CQE（Completion Queue Entry）结构

```c
struct io_uring_cqe {
    __u64   user_data;   // 对应 SQE 的 user_data（用于关联请求和响应）
    __s32   res;         // 操作结果（成功时为字节数，失败时为负 errno）
    __u32   flags;       // IORING_CQE_F_BUFFER, IORING_CQE_F_MORE, ...
};
```

## 内核执行流程

### io_uring_setup 系统调用

```mermaid
sequenceDiagram
    participant App as 应用程序
    participant Kernel as Linux 内核

    App->>Kernel: io_uring_setup(entries, params)
    Kernel->>Kernel: 分配 io_ring_ctx
    Kernel->>Kernel: 分配 SQ ring + CQ ring + SQE 数组
    Kernel->>Kernel: 设置共享内存映射
    Kernel-->>App: 返回 ring_fd
    App->>Kernel: mmap(ring_fd, IORING_OFF_SQ_RING)
    Kernel-->>App: SQ ring 地址
    App->>Kernel: mmap(ring_fd, IORING_OFF_CQ_RING)
    Kernel-->>App: CQ ring 地址
    App->>Kernel: mmap(ring_fd, IORING_OFF_SQES)
    Kernel-->>App: SQE 数组地址
```

### 提交与完成流程

```mermaid
sequenceDiagram
    participant App as 用户空间
    participant SQ as SQ Ring (共享内存)
    participant Kernel as 内核
    participant CQ as CQ Ring (共享内存)
    participant Disk as 块设备/网络

    Note over App: 1. 准备 SQE
    App->>SQ: 写入 SQE (opcode=READ, fd, buf, len, offset)
    App->>SQ: 设置 user_data = op_id
    App->>SQ: tail++ (memory_order_release)

    Note over App: 2. 通知内核 (可选)
    App->>Kernel: io_uring_enter(ring_fd, to_submit=1, min_complete=0, flags=0)

    Note over Kernel: 3. 内核处理
    Kernel->>SQ: 读取 SQE (head++ acquire)
    Kernel->>Disk: 发起 I/O 操作
    Disk-->>Kernel: I/O 完成

    Note over Kernel: 4. 写入完成
    Kernel->>CQ: 写入 CQE (user_data, res=bytes_read)
    Kernel->>CQ: tail++ (memory_order_release)

    Note over App: 5. 收割完成
    App->>CQ: 读取 CQE (head++ acquire)
    App->>App: 根据 user_data 找到对应操作, 处理结果
```

## 三种运行模式

### 模式对比

| 模式 | 提交方式 | 完成通知 | 系统调用 | 适用场景 |
|------|---------|---------|---------|---------|
| 默认模式 | io_uring_enter | 轮询 CQ | 每批一次 | 通用 |
| SQ Poll | 内核线程轮询 SQ | 轮询 CQ | 零（理想情况） | 超低延迟 |
| IO Poll | io_uring_enter | io_uring_enter | 每次一次 | NVMe 等高速设备 |

### 默认模式（Tokio 使用）

```mermaid
graph TD
    subgraph DEFAULT["默认模式"]
        A["用户填充 SQE"] --> B["io_uring_enter 提交"]
        B --> C["内核处理 I/O"]
        C --> D["CQE 写入 CQ ring"]
        D --> E["用户轮询 CQ 或 epoll 等待"]
    end
```

### SQ Poll 模式（零系统调用）

```mermaid
graph TD
    subgraph SQPOLL["SQ Poll 模式"]
        A["用户填充 SQE, 更新 tail"] --> B["内核 SQ 线程检测到新 SQE"]
        B --> C["内核处理 I/O"]
        C --> D["CQE 写入 CQ ring"]
        D --> E["用户轮询 CQ"]
        Note1["无需 io_uring_enter"]
    end
```

## 与 epoll 的本质区别

```mermaid
graph TD
    subgraph EPOLL_MODEL["epoll: Readiness 模型"]
        E1["1. epoll_wait: 等待 fd 就绪"]
        E2["2. read/write: 执行 I/O (系统调用)"]
        E3["两次内核切换, 数据拷贝在 step 2"]
        E1 --> E2 --> E3
    end

    subgraph URING_MODEL["io_uring: Completion 模型"]
        U1["1. 提交 SQE: 告诉内核做什么"]
        U2["2. 内核异步执行 I/O"]
        U3["3. 读取 CQE: 获取结果"]
        U4["一次提交, 内核全权处理"]
        U1 --> U2 --> U3 --> U4
    end
```

| 维度 | epoll (readiness) | io_uring (completion) |
|------|-------------------|----------------------|
| 语义 | "fd 就绪了，你来读" | "帮我读，完了告诉我" |
| 系统调用 | epoll_wait + read/write | io_uring_enter（可批量） |
| 缓冲区所有权 | 用户持有，随时可用 | 提交后内核持有，完成前不可访问 |
| 批量操作 | 不支持 | 天然支持（多个 SQE 一次提交） |
| 零拷贝 | 需要 splice/sendfile | 内核直接操作用户缓冲区 |
| 链式操作 | 不支持 | IOSQE_IO_LINK 链接多个操作 |

## 内核内部实现

### io_ring_ctx 核心结构

```c
// fs/io_uring.c
struct io_ring_ctx {
    struct {
        unsigned int sq_entries;       // SQ 大小
        unsigned int cq_entries;       // CQ 大小
        struct io_rings *rings;        // 共享 ring 头部
        struct io_uring_sqe *sq_sqes;  // SQE 数组
    };

    struct {
        struct io_wq *io_wq;           // 工作线程池
        struct task_struct *sqo_task;   // SQ poll 线程
    };

    // 完成事件的锁和等待队列
    struct io_cq_ring {
        wait_queue_head_t cq_wait;     // 等待 CQE 的线程
    };
};
```

### I/O 操作分发

```mermaid
flowchart TD
    SQE["内核读取 SQE"] --> CHECK{"操作类型?"}
    CHECK -->|"IORING_OP_READ"| INLINE{"可以 inline 执行?"}
    CHECK -->|"IORING_OP_OPENAT"| OFFLOAD["必须 offload 到 io-wq"]
    CHECK -->|"IORING_OP_SEND"| INLINE
    
    INLINE -->|"Yes: 数据已就绪"| FAST["快速路径: 直接完成"]
    INLINE -->|"No: 需要等待"| OFFLOAD
    
    OFFLOAD --> IOWQ["io-wq worker 线程"]
    IOWQ --> BLOCK["阻塞等待 I/O 完成"]
    BLOCK --> COMPLETE["写入 CQE"]
    FAST --> COMPLETE
```

### 内核 io-wq 线程池

io_uring 内部维护一个工作线程池（io-wq），用于处理不能立即完成的操作：

- **bounded workers**: 处理文件 I/O（受 RLIMIT_NPROC 限制）
- **unbounded workers**: 处理网络 I/O（不受限制）
- 线程按需创建，空闲后自动回收

## 高级特性

### 1. Fixed Files（注册文件描述符）

```c
// 预注册 fd，避免每次操作的 fget/fput 开销
io_uring_register(ring_fd, IORING_REGISTER_FILES, fds, nr_fds);
// 使用时设置 IOSQE_FIXED_FILE flag
sqe->flags |= IOSQE_FIXED_FILE;
sqe->fd = registered_index;  // 不是真实 fd，是注册索引
```

### 2. Fixed Buffers（注册缓冲区）

```c
// 预注册缓冲区，避免每次操作的 get_user_pages 开销
struct iovec iovs[N] = { ... };
io_uring_register(ring_fd, IORING_REGISTER_BUFFERS, iovs, N);
// 使用 IORING_OP_READ_FIXED / IORING_OP_WRITE_FIXED
```

### 3. IO Linking（链式操作）

```c
// 操作 A 完成后才执行操作 B
sqe_a->flags |= IOSQE_IO_LINK;
// sqe_b 紧随其后
```

### 4. Provided Buffers（内核选择缓冲区）

```c
// 提供一组缓冲区，内核自动选择
io_uring_register(ring_fd, IORING_REGISTER_PBUF_RING, ...);
// 读操作不需要指定具体缓冲区，内核从池中选取
```

## 性能优势量化

| 场景 | epoll + read/write | io_uring | 提升 |
|------|-------------------|----------|------|
| 随机读 4K (NVMe) | ~800K IOPS | ~1.5M IOPS | ~2x |
| 顺序读大文件 | ~3.5 GB/s | ~5.5 GB/s | ~1.6x |
| 网络 echo (小包) | ~1.2M req/s | ~1.8M req/s | ~1.5x |
| 批量小文件 open+read | ~200K ops/s | ~500K ops/s | ~2.5x |

性能提升来源：
1. 减少系统调用次数（批量提交）
2. 减少用户/内核切换
3. 减少内存拷贝（fixed buffers）
4. 减少锁竞争（无锁 ring buffer）
5. 内核可以优化 I/O 调度（看到多个待处理请求）
