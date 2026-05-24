# 附录 B · 源码索引

> 按文件分组的源码入口表。从代码反查到对应章节用。

---

## B.1 `tokio-macros/`

| 文件 | 入口 | 章节 | 说明 |
|------|------|------|------|
| `src/entry.rs` | `parse_knobs` | 第 1 章 1.4 | 主展开函数：删 async / 拼 Builder / 加 block_on |
| `src/entry.rs` | `build_config` | 第 1 章 1.3 | 解析 attribute KV 为 FinalConfig |
| `src/entry.rs` | `main` / `test` | 第 1 章 1.2 | 两个 proc-macro 入口 |
| `src/entry.rs` | `token_stream_with_error` | 第 1 章 1.4 优化 4 | 错误兜底，保留 IDE 体验 |
| `src/entry.rs` | `ItemFn::into_tokens` | 第 1 章 1.4 | 把 outer_attrs / sig / body / last_block 拼回去 |

---

## B.2 `tokio/src/runtime/runtime.rs`

| 入口 | 行号 | 章节 | 说明 |
|------|------|------|------|
| `Runtime::block_on` | 494 | 第 2 章 2.4 | 用户入口，按 size 决定是否 Box::pin |
| `Runtime::block_on_inner` | 529 | 第 2 章 2.4 | 实际驱动逻辑，调 enter + scheduler.block_on |
| `Runtime::enter` | (impl) | 第 2 章 2.4 | 仅压栈 current，不写 runtime 标志 |

---

## B.3 `tokio/src/runtime/builder.rs`

| 入口 | 行号 | 章节 | 说明 |
|------|------|------|------|
| `Builder::new_multi_thread` | 362 | 第 1 章 1.5 | 多线程 flavor 入口 |
| `Builder::new_current_thread` | 345 | 第 1 章 1.5 | 单线程 flavor 入口 |
| `Builder::enable_all` | 463 | 第 1 章 1.5 | 启用 IO + time |
| `Builder::build` | 1194 | 第 1 章 1.5 | 完成构造 |
| `Builder::build_threaded_runtime` | 2053 | README 阶段 A | 多线程实际装配：driver / blocking_pool / scheduler / launch |

---

## B.4 `tokio/src/runtime/park.rs`

| 入口 | 行号 | 章节 | 说明 |
|------|------|------|------|
| `ParkThread` / `Inner` | 39-66 | 第 2 章 2.4 | 三态机定义 |
| `Inner::park` | 99 | 第 2 章 2.4 优化 2 | park 实现 |
| `Inner::unpark` | 240 | 第 2 章 2.4 优化 3 | unpark + 堵丢唤醒窗口 |
| `CachedParkThread` | 292 | 第 2 章 2.4 优化 4 | thread_local 缓存包装 |
| `CachedParkThread::block_on` | 341 | 第 2 章 2.4 优化 1 | block_on 真事件循环 |
| `unparker_to_raw_waker` | 390 | 第 3 章 3.4 优化 5 | block_on 路径的 Waker 实现 |
| `CURRENT_PARKER` | 68 | 第 2 章 2.4 优化 4 | thread_local 静态 |

---

## B.5 `tokio/src/runtime/context.rs`

| 入口 | 行号 | 章节 | 说明 |
|------|------|------|------|
| `Context` (struct) | 60 | 第 4 章 4.4 优化 1 | 七个字段 |
| `CONTEXT` (thread_local) | 115 | 第 4 章 4.4 优化 1 | 全局 thread_local |
| `with_scheduler` | 232 | 第 4 章 4.4 优化 6 | 拿当前 worker Context |
| `set_scheduler` | 224 | 第 4 章 4.4 优化 4 | 设置 scheduler，worker 入口用 |
| `defer` | 212 | 第 7 章 7.4 优化 8 | yield_now 暂存 waker |

---

## B.6 `tokio/src/runtime/context/`

| 文件 | 入口 | 章节 | 说明 |
|------|------|------|------|
| `current.rs` | `HandleCell` | 第 4 章 4.4 优化 2 | current 字段类型，含嵌套深度 |
| `current.rs` | `with_current` (72) | 第 4 章 4.4 优化 5 | 拿当前 Handle，spawn 入口 |
| `current.rs` | `try_set_current` | 第 4 章 4.4 优化 2 | 压栈 current，返回 SetCurrentGuard |
| `current.rs` | `SetCurrentGuard::drop` | 第 4 章 4.4 优化 2 | 弹栈，验证 LIFO 顺序 |
| `runtime.rs` | `enter_runtime` (72) | 第 4 章 4.4 优化 3 | 写 runtime + current + rng 三件套 |
| `runtime.rs` | `EnterRuntime` (enum) | 第 4 章 4.4 优化 3 | NotEntered / Entered { allow_block_in_place } |
| `runtime.rs` | `EnterRuntimeGuard::drop` | 第 4 章 4.4 优化 3 | RAII 还原 |
| `blocking.rs` | `try_enter_blocking_region` (54) | 第 2 章 2.4 优化 6 | 防 runtime 内套娃 block_on |
| `blocking.rs` | `BlockingRegionGuard::block_on` (103) | 第 2 章 2.4 优化 6 | block_on 实际入口 |
| `blocking.rs` | `disallow_block_in_place` | 第 4 章 4.4 优化 7 | 临时禁用 block_in_place |

---

## B.7 `tokio/src/runtime/handle.rs`

| 入口 | 行号 | 章节 | 说明 |
|------|------|------|------|
| `Handle::current` | 164 | 第 4 章 4.4 优化 5 | runtime 外调用 panic |
| `Handle::try_current` | 175 | 第 4 章 4.4 优化 5 | 返回 Result 不 panic |
| `Handle::spawn` | 217 | 第 4 章 4.4 优化 5 | spawn 入口，带 BOX_FUTURE_THRESHOLD 检查 |
| `Handle::spawn_named` | 394 | 第 4 章 | 内部命名 spawn |

---

## B.8 `tokio/src/runtime/task/`

| 文件 | 入口 | 章节 | 说明 |
|------|------|------|------|
| `waker.rs` | `WakerRef` (23) | 第 3 章 3.4 优化 6 | ManuallyDrop 包装的借用型 Waker |
| `waker.rs` | `waker_ref` (37) | 第 3 章 3.4 优化 6 | 创建 WakerRef，零原子操作 |
| `waker.rs` | `WAKER_VTABLE` (156) | 第 3 章 3.4 优化 4 | 全局静态 vtable |
| `waker.rs` | `raw_waker` (162) | 第 3 章 3.4 优化 5 | 任务 Waker 创建 |
| `waker.rs` | `clone_waker` (93) | 第 3 章 3.4 优化 3 | clone = state.ref_inc |
| `waker.rs` | `wake_by_val` (124) | 第 3 章 3.4 优化 7 | wake 消耗 self |
| `waker.rs` | `wake_by_ref` (140) | 第 3 章 3.4 优化 2 | wake_by_ref 借用 self |
| `core.rs` | `Cell<T,S>` | 第 5 章 5.1 | 任务对象内存布局 |
| `core.rs` | `Header` | 第 5 章 5.1 | 任务对象前 64 字节 |
| `state.rs` | `State` | 第 3 章 3.4 优化 7 | 6 状态位 + ref_count |

---

## B.9 `tokio/src/runtime/scheduler/multi_thread/`

| 文件 | 入口 | 行号 | 章节 | 说明 |
|------|------|------|------|------|
| `mod.rs` | `MultiThread::block_on` | 156 | 第 2 章 2.4 | 多线程 block_on 入口 |
| `mod.rs` | `MultiThread::new` | (impl) | README 阶段 A | 调度器初始化 |
| `worker.rs` | `Context::run` | 655 | 第 6 章 6.4 | worker run loop |
| `worker.rs` | `Context::run_task` | 745 | 第 6 章 6.6 | 跑任务 + LIFO 接力 |
| `worker.rs` | `Context::park` | 896 | 第 7 章 7.4 优化 4 | 真正阻塞 |
| `worker.rs` | `Context::park_yield` | 930 | 第 7 章 7.4 优化 8 | 零超时 park |
| `worker.rs` | `Context::park_internal` | 942 | 第 7 章 7.4 优化 4 | 实际调 Parker::park |
| `worker.rs` | `Core::next_task` | 1160 | 第 6 章 6.4 优化 1 | 周期性查 inject |
| `worker.rs` | `Core::next_local_task` | 1213 | 第 5 章 5.4 优化 3 | lifo_slot or run_queue.pop |
| `worker.rs` | `Core::steal_work` | 1222 | 第 6 章 6.4 优化 4 | 跨 worker 偷一半 |
| `worker.rs` | `Core::transition_to_searching` | 1253 | 第 6 章 6.4 优化 5 | num_searching ≤ N/2 |
| `worker.rs` | `Core::transition_from_searching` | 1264 | 第 6 章 6.4 优化 6 | retire searcher 唤醒新 searcher |
| `worker.rs` | `Core::transition_to_parked` | 1292 | 第 6 章 6.4 优化 7 | 派对清场前再扫一遍 |
| `worker.rs` | `Handle::schedule_task` | 1417 | 第 4 章 4.4 优化 6 | 三层路由判断 |
| `worker.rs` | `Handle::schedule_local` | 1455 | 第 5 章 5.4 优化 3 | LIFO 优化入队 |
| `worker.rs` | `Handle::push_remote_task` | 1513 | 第 4 章 4.4 优化 6 | 远程路径 inject 入队 |
| `worker.rs` | `MAX_LIFO_POLLS_PER_TICK` | 284 | 第 5 章 5.4 优化 4 | LIFO ping-pong 防饥饿常量 |
| `queue.rs` | `LOCAL_QUEUE_CAPACITY` | 114 | 第 5 章 5.4 优化 1 | 本地队列容量 256 |
| `queue.rs` | `Local::push_back_or_overflow` | (impl) | 第 5 章 5.4 优化 5 | 本地满了搬一半到 inject |
| `queue.rs` | `Local::pop` | (impl) | 第 5 章 5.4 优化 1 | 本 worker 取任务 |
| `queue.rs` | `Steal::steal_into` | (impl) | 第 5 章 5.4 优化 6 | 双段 head 乐观锁偷一半 |
| `queue.rs` | `NUM_TASKS_TAKEN` | 316 | 第 5 章 5.4 优化 6 | 偷一半 = 128 |
| `idle.rs` | `Idle` | 32 | 第 6 章 6.4 优化 5 | num_searching + num_unparked 协调 |
| `idle.rs` | `Idle::transition_worker_to_searching` | (impl) | 第 6 章 6.4 优化 5 | CAS 限制 num_searching ≤ N/2 |
| `park.rs` | `Parker` (struct) | 26 | 第 7 章 7.4 优化 1 | 持有 inner + shared.driver |
| `park.rs` | 状态常量 | 75-80 | 第 7 章 7.4 优化 2 | EMPTY/PARKED_CONDVAR/PARKED_DRIVER/NOTIFIED |
| `park.rs` | `Parker::park` | 125 | 第 7 章 7.4 优化 3 | 入口 try_lock 二分 |
| `park.rs` | `Inner::park_driver` | 297 | 第 7 章 7.4 优化 4 | 抢到 driver 后 epoll_wait |
| `park.rs` | `Inner::park_condvar` | 237 | 第 7 章 7.4 优化 5 | 没抢到的退化路径 |
| `park.rs` | `Inner::unpark` | 346 | 第 7 章 7.4 优化 6 | 根据当前态分发 |
| `stats.rs` | `Stats::tuned_global_queue_interval` | (impl) | 第 6 章 6.4 优化 2 | 自适应调整 interval |
| `inject/shared.rs` | `Shared::is_empty` | 74 | 第 5 章 5.4 优化 2 | 无锁判空 |
| `inject/shared.rs` | `Shared::push` | 114 | 第 5 章 5.4 优化 2 | mutex + 链表尾插 |
| `inject/shared.rs` | `Shared::pop_n` | 159 | 第 6 章 6.4 优化 3 | 批量拉 |

---

## B.10 `tokio/src/runtime/scheduler/current_thread/`

| 入口 | 行号 | 章节 | 说明 |
|------|------|------|------|
| `mod.rs::CurrentThread::block_on` | 222 | 第 2 章 2.4 | 单线程 block_on |
| `mod.rs::Core::block_on` | 867 | 第 2 章 | 抢到 core 后驱动 |

---

## B.11 `tokio/src/runtime/driver.rs`

| 入口 | 行号 | 章节 | 说明 |
|------|------|------|------|
| `Driver::new` | 86 | 第 7 章 7.4 优化 7 | 构造完整驱动器链 |
| `IoStack` | 177 | 第 7 章 7.4 优化 7 | IO 栈，包装 mio + signal |
| `TimeDriver` | 329 | 第 7 章 7.4 优化 7 | 时间轮，包装 IoStack |
| `Handle` (struct) | 60 | 第 7 章 7.4 优化 7 | 暴露给任务的 driver 入口 |

---

## B.12 `tokio/src/runtime/mod.rs`

| 入口 | 行号 | 章节 | 说明 |
|------|------|------|------|
| `BOX_FUTURE_THRESHOLD` | 673 | 第 2 章 2.4 优化 7 | 自动装箱阈值 |

---

## B.13 反向索引：常见疑问 → 直接跳转

| 疑问 | 文件 | 入口 |
|------|------|------|
| `#[tokio::main]` 究竟展开成什么？| `tokio-macros/src/entry.rs` | `parse_knobs` |
| `block_on` 内部 loop 在哪？| `runtime/park.rs:341` | `CachedParkThread::block_on` |
| `tokio::spawn` 怎么找到 runtime？| `runtime/context/current.rs:72` | `with_current` |
| 不在 runtime 里 spawn 为什么 panic？| 同上 + `runtime/handle.rs:164` | `Handle::current` |
| `block_in_place` 在 current_thread 上为什么 panic？| `runtime/context/runtime.rs:72` | `enter_runtime` 的 `allow_block_in_place=false` |
| 任务怎么进 LIFO slot？| `multi_thread/worker.rs:1455` | `schedule_local` |
| LIFO ping-pong 怎么防止？| `multi_thread/worker.rs:284 + 745` | `MAX_LIFO_POLLS_PER_TICK` |
| Steal 一次偷多少？| `multi_thread/queue.rs:316` | `NUM_TASKS_TAKEN = 128` |
| Worker 周期查全局是怎么算 tick 的？| `multi_thread/worker.rs:1160` | `Core::next_task` 的 `tick % global_queue_interval` |
| 最后一个 searcher 怎么兜底？| `multi_thread/worker.rs:1292` | `transition_to_parked` 的 `notify_if_work_pending` |
| Worker 怎么决定 park 在 driver 还是 condvar？| `multi_thread/park.rs:201` | `Parker::park` 的 try_lock 二分 |
| epoll_wait 中怎么被外部唤醒？| `multi_thread/park.rs:346` | `Inner::unpark` 的 PARKED_DRIVER 分支 → `driver.unpark` |
| condvar 丢唤醒怎么堵？| `runtime/park.rs:240` | `Inner::unpark` 的 `drop(self.mutex.lock())` |
| Waker 怎么实现 will_wake？| `runtime/task/waker.rs:156` | `WAKER_VTABLE` 静态共享 |
| 任务对象内存布局？| `runtime/task/core.rs` | `Cell<T,S>` |

---

## B.14 推荐阅读顺序（从源码反查时）

如果你想从代码深入理解某条路径，按以下推荐顺序读：

```mermaid
flowchart TD
    A["想理解 block_on - 入口"]
    A1["runtime/runtime.rs Runtime::block_on"]
    A2["runtime/scheduler/multi_thread/mod.rs MultiThread::block_on"]
    A3["runtime/context/runtime.rs enter_runtime"]
    A4["runtime/context/blocking.rs BlockingRegionGuard"]
    A5["runtime/park.rs CachedParkThread"]
    A --> A1 --> A2 --> A3 --> A4 --> A5

    B["想理解 spawn - 入口"]
    B1["runtime/handle.rs Handle::current + Handle::spawn"]
    B2["runtime/context/current.rs with_current"]
    B3["runtime/scheduler/multi_thread/handle.rs bind_new_task"]
    B4["runtime/scheduler/multi_thread/worker.rs schedule_task + schedule_local + push_remote_task"]
    B --> B1 --> B2 --> B3 --> B4

    C["想理解 worker run loop"]
    C1["runtime/scheduler/multi_thread/worker.rs Context::run"]
    C2["...Core::next_task"]
    C3["...Core::steal_work"]
    C4["...Context::park / park_yield / park_internal"]
    C5["runtime/scheduler/multi_thread/park.rs Parker"]
    C --> C1 --> C2 --> C3 --> C4 --> C5

    D["想理解 IO 唤醒任务"]
    D1["runtime/driver.rs Driver / IoStack / TimeDriver"]
    D2["runtime/io/driver.rs Token + Waker registry"]
    D3["mio::Poll::poll"]
    D --> D1 --> D2 --> D3
```
