# Tokio 端到端流程深入分析 — 文档索引

本系列文档结合 Linux 操作系统内部流程，深入分析 Tokio 异步运行时的端到端工作机制。

## 文档列表

| # | 文档 | 内容概要 |
|---|------|---------|
| 01 | [架构概览](01-架构概览.md) | 整体架构图、核心组件一览、Driver 嵌套结构、系统调用边界 |
| 02 | [Runtime 初始化](02-Runtime初始化.md) | `#[tokio::main]` 宏展开、epoll_create1、eventfd、Worker 线程创建、Parker 共享设计 |
| 03 | [I/O 资源注册](03-IO资源注册.md) | TcpListener 注册流程、epoll_ctl 内核实现、ScheduledIo 结构、Token 编码、Cache Line 对齐 |
| 04 | [Worker 调度器](04-Worker调度器.md) | 主循环、LIFO Slot、Work Stealing、Idle 协调、Park 双模式、Cooperative Scheduling |
| 05 | [Task 生命周期](05-Task生命周期.md) | Cell 内存布局、状态机、Waker/VTable 实现、Harness::poll、spawn 流程 |
| 06 | [I/O 事件处理](06-IO事件处理.md) | 网卡→协议栈→epoll→Tokio 全路径、Driver::turn、ScheduledIo::wake、ET+Tick 机制、eventfd 跨线程唤醒 |
| 07 | [Timer 驱动](07-Timer驱动.md) | 6 级时间轮、与 epoll timeout 协作、sleep 流程、内核 hrtimer |
| 08 | [完整端到端示例](08-完整端到端示例.md) | TCP Echo Server 5 个阶段全生命周期时序图 |
| 09 | [内存模型与性能优化](09-内存模型与性能优化.md) | 原子操作内存序、Cache 友好设计、CFS 交互、热路径/冷路径分析 |
| 10 | [设计决策总结](10-设计决策总结.md) | 关键设计选择对比、与 Go/io_uring 对比、可调参数、故障排查 |
| 11 | [io_uring 原理深度分析](11-io_uring原理深度分析.md) | SQ/CQ 环形缓冲区、SQE/CQE 结构、内核执行流程、三种运行模式、与 epoll 对比、高级特性 |
| 12 | [io_uring 与 Rust 实现难题](12-io_uring与Rust实现难题.md) | 所有权 vs completion 模型、Buffer 生命周期、取消不可撤销、AsyncRead 不兼容、业界方案对比 |
| 13 | [Tokio 的 io_uring 实现方案](13-Tokio的io_uring实现方案.md) | 混合模型设计、Op 所有权转移、Lifecycle 状态机、取消处理、ArcFd、与 epoll 共存 |
| 14 | [当前实现问题与未来方向](14-当前实现问题与未来方向.md) | 无批量提交、全局锁、覆盖范围有限、未用高级特性、性能预期、演进路线 |

## 系列 15：大量任务下的调度流程深度追踪

以 **4 worker、1000 并发任务** 为基准场景，逐层拆解多线程调度器的完整运作机制。

| # | 文档 | 内容概要 |
|---|------|---------|
| 15-01 | [数据结构总览](15-大量任务调度流程-01-数据结构总览.md) | Core/Shared/Idle/Local Queue/Inject Queue 全貌、环形缓冲区 head 双重编码、Idle 状态位布局 |
| 15-02 | [任务 spawn 流程](15-大量任务调度流程-02-任务spawn流程.md) | spawn_inner → bind_new_task → OwnedTasks::bind → schedule_task 完整调用链、本地/远程调度路径对比 |
| 15-03 | [Worker 主循环与任务取出](15-大量任务调度流程-03-Worker主循环与任务取出.md) | next_task 优先级策略、global_queue_interval 动态调整、steal_work、park/unpark 机制 |
| 15-04 | [工作窃取无锁实现](15-大量任务调度流程-04-工作窃取无锁实现.md) | steal_into2 三阶段 CAS、head 双重编码并发语义、ABA 问题缓解、owner pop 与 stealer 并发安全证明 |
| 15-05 | [任务状态机与 Waker 唤醒](15-大量任务调度流程-05-任务状态机与Waker唤醒.md) | state 原子位域、transition_to_running/idle/complete、wake_by_val/ref 三种情况、引用计数追踪 |
| 15-06 | [高负载调度压力分析](15-大量任务调度流程-06-高负载调度压力分析.md) | 1000 任务 spawn 压力、thundering herd 防护、注入队列锁竞争估算、LIFO ping-pong 饥饿防护 |
| 15-07 | [调度器关闭流程](15-大量任务调度流程-07-调度器关闭流程.md) | inject.close → notify_all → pre_shutdown → close_and_shutdown_all 并行取消、两个关闭位的必要性 |
| 15-08 | [完整端到端追踪](15-大量任务调度流程-08-完整端到端追踪.md) | 1000 任务从初始化到关闭的 7 个阶段全时序、完整源码位置索引 |
| 15-09 | [block_in_place 与 Core 转移](15-大量任务调度流程-09-block_in_place与Core转移.md) | Core 转移机制、AtomicCell 中转站、lifo_slot 预移出、defer 队列处理、与 spawn_blocking 对比 |
| 15-10 | [coop 协作式调度与 budget 机制](15-大量任务调度流程-10-coop协作式调度与budget机制.md) | Budget 线程局部存储、poll_proceed/RestoreOnPending、Defer 队列去重、yield_now vs consume_budget |
| 15-11 | [I/O 驱动器与 epoll 集成](15-大量任务调度流程-11-IO驱动器与epoll集成.md) | ScheduledIo readiness 位布局、tick 防虚假就绪、Driver::turn 事件循环、Driver TryLock 竞争、mio::Waker 跨线程唤醒 |
| 15-12 | [完整 TCP 读写路径追踪](15-大量任务调度流程-12-完整TCP读写路径追踪.md) | AsyncRead/AsyncWrite 四层抽象、poll_io WouldBlock 循环、tick 防虚假就绪、数据结构逐步变化、网卡→用户 buf 完整时序 |
| 15-13 | [spawn_blocking 与阻塞线程池](15-大量任务调度流程-13-spawn_blocking与阻塞线程池.md) | BlockingPool/Inner/Shared 结构、spawn_task 线程决策、BUSY/IDLE 状态机、num_notify 虚假唤醒防护、keep_alive 超时退出、Mandatory 关闭语义 |
| 15-14 | [OwnedTasks 分片链表与任务所有权](15-大量任务调度流程-14-OwnedTasks分片链表与任务所有权.md) | ShardedList 分片设计、bind_inner 持锁检查 closed 防竞争、owner_id 跨调度器防护、并行取消策略、侵入式链表零分配 |
| 15-15 | [Parker 双模式休眠机制](15-大量任务调度流程-15-Parker双模式休眠机制.md) | PARKED_DRIVER/PARKED_CONDVAR 状态机、TryLock 驱动器竞争、SeqCst 必要性、HadDriver eager handoff、park_yield 零超时 |
| 15-16 | [Stats 自适应调度统计](15-大量任务调度流程-16-Stats自适应调度统计.md) | EWMA 动态调整 global_queue_interval、TARGET_GLOBAL_QUEUE_INTERVAL=200μs、alpha=0.1 收敛分析、MetricsBatch 批量上报 |
| 15-17 | [本地队列溢出与批量迁移](15-大量任务调度流程-17-本地队列溢出与批量迁移.md) | push_overflow 一次 CAS 批量迁移后半部分、为何移出后半部分、并发窃取时直接推注入队列、next_remote_task_batch 批量取回策略 |
| 15-18 | [Waker VTable 与零开销唤醒](15-大量任务调度流程-18-Waker-VTable与零开销唤醒.md) | Header* 作为 data 指针、静态 WAKER_VTABLE 四函数、WakerRef ManuallyDrop 零开销借用、wake_by_val 引用转移 vs wake_by_ref、will_wake 正确性 |
| 15-19 | [current_thread 调度器深度分析](15-大量任务调度流程-19-current_thread调度器深度分析.md) | VecDeque vs ring buffer、block_on 驱动调度、CoreGuard RAII、本地/远程 schedule 路径、Core AtomicCell 转移、non-Send 任务支持 |
| 15-20 | [任务 Vtable 与类型擦除](15-大量任务调度流程-20-任务Vtable与类型擦除.md) | RawTask thin pointer、Vtable 8 个函数指针 + 3 个偏移量、OffsetHelper 编译期计算、#[repr(C)] 保证、与 dyn Future 对比、静态 vtable 内存效率 |
| 15-21 | [任务取消与 AbortHandle](15-大量任务调度流程-21-任务取消与AbortHandle.md) | CANCELLED 位语义、remote_abort 异步取消路径、shutdown 同步取消路径、cancel_task drop Future + JoinError、catch_unwind 防 panic 扩散、批量取消效率 |
| 15-22 | [Timer 驱动与时间轮](15-大量任务调度流程-22-Timer驱动与时间轮.md) | 6 级时间轮数学原理、occupied 位图 O(1) 查找、TimerEntry poll_elapsed、park_internal 计算 epoll 超时、process_at_time 批量触发、级联迁移、与 epoll 协作 |
| 15-23 | [同步原语深度分析](15-大量任务调度流程-23-同步原语深度分析.md) | mpsc 分块无锁队列 BLOCK_CAP=32、ready_slots 位图、有界 channel Semaphore 背压、公平等待链表、AtomicWaker CachePadded、Notify 轻量通知 |
| 15-24 | [JoinSet 与 LocalSet](15-大量任务调度流程-24-JoinSet与LocalSet.md) | IdleNotifiedSet 双链表（idle/notified）、任务完成通知流程、LocalSet non-Send 任务、local_queue vs remote queue、tick MAX_TASKS_PER_TICK |
| 15-25 | [select! 与 join! 宏深度分析](15-大量任务调度流程-25-select与join宏深度分析.md) | 宏展开伪代码、Future 元组栈上存储、随机起始索引公平性、disabled 位掩码、取消语义、MaybeDone、与 spawn 的本质区别 |
| 15-26 | [内存布局与 Cache 友好性](15-大量任务调度流程-26-内存布局与Cache友好性.md) | Cell(T,S) 128 字节对齐、ScheduledIo false sharing 防护、WorkerMetrics 对齐、Header ≤ 64 字节约束、CachePadded、热路径/冷路径字段分离 |
| 15-27 | [loom 并发模型检测](15-大量任务调度流程-27-loom并发模型检测.md) | loom 工作原理、Tokio loom 抽象层、队列容量缩小策略、racy_shutdown/pool_multi_spawn 测试分析、内存序检测、LOOM_MAX_PREEMPTIONS |
| 15-28 | [运行时可观测性与 RuntimeMetrics](15-大量任务调度流程-28-运行时可观测性与RuntimeMetrics.md) | MetricsBatch 批量提交、WorkerMetrics 128 字节对齐、稳定/不稳定 API 分层、tokio_unstable 门控、task_hooks、tokio-console 集成 |
| 15-29 | [Unix 信号处理机制](15-大量任务调度流程-29-Unix信号处理机制.md) | self-pipe 技巧、async-signal-safe 约束、signal_hook_registry、watch::channel 广播、epoll 集成、优雅关闭 1000 任务 |
| 15-30 | [时间工具：Interval 与 Timeout](15-大量任务调度流程-30-时间工具Interval与Timeout.md) | Interval 内部 Sleep 复用、MissedTickBehavior 三策略、Timeout coop budget 交互、sleep_until 绝对时间、1000 定时任务时间轮分布 |
| 15-31 | [oneshot 与 broadcast 深度分析](15-大量任务调度流程-31-oneshot与broadcast深度分析.md) | oneshot 状态位域无锁 send/recv、双 waker 设计、broadcast 环形缓冲区 Slot.rem 引用计数、Lagged 错误、四种 channel 对比 |
| 15-32 | [RwLock、Mutex 与 Barrier](15-大量任务调度流程-32-RwLock与Mutex与Barrier.md) | Mutex=Semaphore(1)、RwLock=Semaphore(MAX_READS)、写者不饿死的公平性、Barrier generation 机制、1000 任务阶段同步 |
| 15-33 | [TCP 服务器与 1000 并发连接](15-大量任务调度流程-33-TCP服务器与1000并发连接.md) | TcpListener::bind 系统调用链、accept async_io 循环、ScheduledIo 分配、1000 连接调度路径、epoll 批处理性能、SO_REUSEPORT |
| 15-34 | [tokio::fs 文件系统操作](15-大量任务调度流程-34-tokio-fs文件系统操作.md) | asyncify=spawn_blocking 包装、File State 机器（Idle/Busy）、io_buf 所有权转移、1000 文件操作阻塞线程池调度、批量操作最佳实践 |
| 15-35 | [tokio::process 子进程管理](15-大量任务调度流程-35-tokio-process子进程管理.md) | Command::spawn fork+exec+pipe、Child::wait SIGCHLD 驱动、GlobalOrphanQueue 僵尸防护、ChildStdout epoll pipe、wait_with_output try_join! |
| 15-36 | [tokio::io 工具集](15-大量任务调度流程-36-tokio-io工具集.md) | BufReader poll_fill_buf 减少系统调用、CopyBuffer poll_copy 双向转发、io::split 借用 vs 所有权、Lines 按行读取、read_exact 循环填充 |
| 15-37 | [UDP Socket 与 Unix Domain Socket](15-大量任务调度流程-37-UDP与UnixSocket.md) | UdpSocket send_to/recv_from epoll 行为、connected UDP、多播、UnixStream pair() socketpair、fd 传递 SCM_RIGHTS、各 socket 类型对比 |
| 15-38 | [I/O 驱动器注册集合与 mio 集成](15-大量任务调度流程-38-IO驱动器注册集合与mio集成.md) | token=ScheduledIo 指针 O(1) 查找、pending_release 延迟释放防 use-after-free、turn() 事件循环、mio/epoll 映射、NOTIFY_AFTER=16 批量释放 |
| 15-39 | [AtomicWaker 与并发 Waker 注册](15-大量任务调度流程-39-AtomicWaker并发Waker注册.md) | WAITING/REGISTERING/WAKING 三状态机、register+wake 并发协议、TOCTOU 双重检查、AcqRel 内存序、mpsc rx_waker 应用 |
| 15-40 | [工具库：WakeList、bit::Pack 与侵入式链表](15-大量任务调度流程-40-工具库WakeList与位域与侵入式链表.md) | WakeList 32 个批量唤醒防死锁、DropGuard panic 安全、bit::Pack 编译期位域、ScheduledIo readiness 位布局、LinkedList Link trait 零分配 |
| 15-41 | [Defer 队列与 yield_now 机制](15-大量任务调度流程-41-Defer队列与yield_now机制.md) | yield_now 两次 poll 状态机、context::defer 加入队列、Defer::wake LIFO 唤醒、去重优化 will_wake、park_yield 零超时触发、与 coop budget 对比 |
| 15-42 | [AtomicCell 与 FastRand 随机化](15-大量任务调度流程-42-AtomicCell与FastRand随机化.md) | AtomicCell AcqRel 无锁 Box 转移、Core 中转站、xorshift64+ 算法、fastrand_n 乘法代替取模、工作窃取随机起始、select! 公平性 |
| 15-43 | [运行时上下文与线程局部存储](15-大量任务调度流程-43-运行时上下文与线程局部存储.md) | CONTEXT 线程局部变量七字段、with_current/with_scheduler 访问模式、EnterRuntime 嵌套支持、current_task_id 追踪、tokio_thread_local! vs thread_local! |
| 15-44 | [maintenance、event_interval 与 taskdump](15-大量任务调度流程-44-maintenance与event_interval与taskdump.md) | event_interval=61 触发维护、park_yield 零超时 I/O 呼吸、is_shutdown 关闭信号检测、is_traced taskdump 追踪、trace_core 调用栈收集 |

## 阅读建议

- **快速了解全貌**：先读 01 和 08
- **理解调度机制**：04 → 05 → 09
- **理解 I/O 路径**：03 → 06（重点）
- **理解 io_uring**：11 → 12 → 13 → 14
- **性能调优**：09 → 10
- **大量任务调度深度追踪**：15-01 → 15-02 → 15-03 → 15-04（按序阅读，每篇有前后篇预告）

## 源码版本

基于 Tokio v1.52.x 分支（commit `d8756916`）。

## 关键源码路径

```
tokio/src/
├── runtime/
│   ├── runtime.rs          # Runtime 容器
│   ├── builder.rs          # Builder 配置
│   ├── driver.rs           # Driver 组合层
│   ├── driver/
│   │   └── op.rs           # io_uring Op<T> Future + Lifecycle
│   ├── io/
│   │   ├── driver.rs       # I/O Driver（mio::Poll 封装）
│   │   ├── driver/uring.rs # UringContext: ring 管理 + 完成分发
│   │   ├── scheduled_io.rs # 每资源状态（readiness + waiters）
│   │   ├── registration.rs # I/O 资源注册桥接
│   │   └── registration_set.rs
│   ├── scheduler/
│   │   ├── multi_thread/
│   │   │   ├── worker.rs   # Worker 主循环
│   │   │   ├── queue.rs    # Work-stealing 队列
│   │   │   ├── idle.rs     # 空闲 worker 协调
│   │   │   └── park.rs     # Parker（Driver/Condvar 双模式）
│   │   └── current_thread/ # 单线程调度器
│   ├── task/
│   │   ├── core.rs         # Task Cell 内存布局
│   │   ├── state.rs        # 原子状态机
│   │   ├── waker.rs        # Waker VTable
│   │   └── harness.rs      # Task poll 执行
│   └── time/
│       ├── mod.rs           # Time Driver
│       ├── wheel/mod.rs     # 层级时间轮
│       └── entry.rs         # Timer Entry
├── io/
│   ├── poll_evented.rs      # 通用 I/O 包装器
│   ├── interest.rs          # Interest flags
│   ├── ready.rs             # Ready flags
│   └── uring/              # io_uring 操作定义
│       ├── read.rs          # Read 操作 + ReadBuffer trait
│       ├── write.rs         # Write 操作
│       ├── open.rs          # Open 操作
│       └── utils.rs         # ArcFd, UringFd, cstr
├── fs/
│   ├── read.rs              # fs::read() 分发逻辑
│   ├── read_uring.rs        # io_uring 版 read_to_end
│   ├── write.rs             # fs::write() 分发逻辑
│   └── open_options.rs      # open() 分发逻辑
├── net/
│   └── tcp/
│       ├── listener.rs      # TcpListener
│       └── stream.rs        # TcpStream
└── task/
    └── spawn.rs             # 公共 spawn API
```
