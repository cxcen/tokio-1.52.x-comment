# 附录 D · 实战调试与性能调优

> 本系列正文讲清了 Tokio 的设计原理。这份附录补"**真正出问题时，怎么用工具诊断**"——把概念落到具体命令、具体 dashboard、具体修复手段。

---

## D.1 问题分类与工具地图

Tokio 应用最常见的四类问题：

```mermaid
flowchart TD
    P["问题症状"]

    P --> P1["1 QPS / 延迟不达预期 任务跑得慢"]
    P --> P2["2 CPU 跑满但吞吐低 调度抖动 锁竞争"]
    P --> P3["3 任务消失 卡住 死锁"]
    P --> P4["4 内存涨 任务泄漏 缓冲膨胀"]

    P1 --> T1["tokio-console 看任务/资源指标"]
    P2 --> T2["perf flamegraph 看 CPU 火焰图"]
    P3 --> T3["RUST_LOG=trace 加 tracing console 看 task dump"]
    P4 --> T4["heaptrack / valgrind / jemalloc profiling"]
```

下面逐项展开。

---

## D.2 tokio-console：异步任务的"top"

`tokio-console` 是官方提供的实时可视化工具，能看到每个任务的状态、运行时长、wake 次数等。

### D.2.1 启用步骤

```toml
# Cargo.toml
[dependencies]
tokio = { version = "1", features = ["full", "tracing"] }
console-subscriber = "0.4"
```

```rust
fn main() {
    console_subscriber::init();   // ← 在 #[tokio::main] 之前调用
    real_main();
}
```

编译时打开 `tokio_unstable`：

```bash
RUSTFLAGS="--cfg tokio_unstable" cargo run
```

另一个终端跑：

```bash
cargo install tokio-console
tokio-console
```

### D.2.2 能看到什么

```mermaid
flowchart LR
    subgraph TC["tokio-console 主视图"]
        T1["任务列表 - 每行 id name busy idle wakes"]
        T2["按列排序 - 找最忙 最长 最频繁 wake 的"]
        T3["资源视图 - mutex channel sem 等待时间"]
        T4["任务详情 - 调用栈 waker 历史"]
    end

    NOTE["类似 top 但视角是 异步任务 而非 OS 线程"]
    TC -.-> NOTE
```

### D.2.3 典型诊断套路

| 症状 | 在 console 看什么 | 可能原因 |
|------|------------------|----------|
| 某任务 idle 很长 busy 很短 | 该任务在 await IO/channel/mutex 慢 | 看 resource 视图找瓶颈点 |
| 某任务 wakes 极高 | 反复 wake 但实际工作少 | 可能 wake 抖动（select! 多分支误唤醒）|
| 某任务 busy 占总时间 90% | 长时间阻塞 worker | 应该 spawn_blocking 或主动 yield_now |
| 任务数量持续增长 | spawn 速度 > 完成速度 | 上游限流或 JoinHandle 没 await |

---

## D.3 perf + flamegraph：CPU 视角

异步运行时的代码栈很深（poll → poll → poll ...），普通 profiler 容易被淹没。火焰图能直观看到时间花在哪。

### D.3.1 采集

```bash
# Linux 上
cargo install flamegraph
sudo cargo flamegraph --bin myapp

# 或 perf 原生
perf record -g --call-graph=dwarf ./target/release/myapp
perf script | inferno-flamegraph > flame.svg
```

### D.3.2 怎么读

```mermaid
flowchart TB
    subgraph FRAME["火焰图典型 Tokio 应用栈"]
        F1["worker_thread fn run 最底"]
        F2["Context::run"]
        F3["Context::run_task"]
        F4["Harness::poll"]
        F5["Future::poll - 用户 future"]
        F6["业务函数 - 真正干活的地方"]
    end

    NOTE["关注顶部宽度大的横条 = 时间花最多 - 如果 Harness::poll 上方都是用户业务函数 说明调度开销低 - 如果 Mutex::lock notify_one 等很宽 说明锁竞争或唤醒抖动"]
    FRAME -.-> NOTE
```

### D.3.3 常见模式诊断

| 模式 | 含义 | 处理 |
|------|------|------|
| `pthread_mutex_lock` 顶部很宽 | 锁竞争（可能是 inject 或共享 Mutex）| 减少跨线程通信；用 RwLock / channel 替代 |
| `epoll_wait` 顶部很窄 | IO 阻塞少（CPU 紧）| 关注上层调用 |
| `epoll_wait` 顶部很宽 | IO 等待多（正常）| 看是不是 wake 后又立刻 park（可能有错误） |
| `memcpy / clone` 很宽 | 数据拷贝过多 | 用引用 / `Bytes` 等零拷贝结构 |
| `__rust_alloc / dealloc` 很宽 | 频繁堆分配 | 池化对象，或检查 `Box::pin` 触发频率 |

---

## D.4 tracing：埋点 + 结构化日志

`tracing` 是 Tokio 生态的标准日志框架。和 console 配合，能看到 future 调用的完整传播路径。

### D.4.1 基础设置

```toml
[dependencies]
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter", "fmt"] }
```

```rust
fn main() {
    tracing_subscriber::fmt()
        .with_env_filter("info,my_app=debug,tokio=warn")
        .init();
    real_main();
}
```

跑应用时：

```bash
RUST_LOG=trace cargo run        # 全量 trace
RUST_LOG=my_app=debug cargo run # 仅本 app 模块
```

### D.4.2 span 加在 spawn 上

```rust
use tracing::Instrument;

let span = tracing::info_span!("handle_conn", peer = %addr);
tokio::spawn(handle(sock).instrument(span));
```

效果：handle 内部所有 trace 都自动带上 `peer = ...` 字段。多个并发连接的日志能区分开。

### D.4.3 关键 Tokio 内部 trace

加上 `tokio = { features = ["tracing"] }` 后，可以打开 Tokio 自己的 trace：

```bash
RUST_LOG="my_app=debug,tokio::runtime=trace,tokio::task=trace"
```

能看到：

- 任务创建（spawn 位置 / 大小）
- poll 开始 / 结束 / 耗时
- 任务进 LIFO slot / run_queue / inject 的具体调度路径
- park / unpark 事件

---

## D.5 taskdump（tokio_unstable）：找出"卡住的任务"

`tokio::runtime::dump()`（unstable）能在运行时打印所有任务的状态、调用栈。适合诊断"我的某个任务怎么不动了"。

### D.5.1 启用

```bash
RUSTFLAGS="--cfg tokio_unstable" cargo build
```

```toml
tokio = { version = "1", features = ["full", "tracing"] }
```

```rust
async fn dump_tasks() {
    let handle = tokio::runtime::Handle::current();
    let dump = handle.dump().await;
    for task in dump.tasks().iter() {
        println!("Task {} backtrace:", task.id());
        println!("{}", task.trace());
    }
}
```

可以挂在 SIGUSR1 等信号上，运行中按需 dump。

### D.5.2 典型诊断

```mermaid
flowchart TD
    DUMP["taskdump 输出"]
    DUMP --> T1["Task 17 在 channel.recv await"]
    DUMP --> T2["Task 23 在 mutex.lock await 已等 60s"]
    DUMP --> T3["Task 31 在 select! await 三分支"]

    T1 --> A1["上游 sender 全 drop 了 task 永远等不到"]
    T2 --> A2["mutex 持有者死锁 或 持有时间过长"]
    T3 --> A3["看其他分支是否触发"]
```

---

## D.6 metrics（unstable）：定量指标

`tokio::runtime::RuntimeMetrics` 暴露各种调度计数器：

```rust
let m = handle.metrics();
println!("worker count = {}", m.num_workers());
for i in 0..m.num_workers() {
    println!("  W{} local_q_depth = {}", i, m.worker_local_queue_depth(i));
    println!("  W{} park_count    = {}", i, m.worker_park_count(i));
    println!("  W{} steal_count   = {}", i, m.worker_steal_count(i));
}
println!("global_q_depth = {}", m.global_queue_depth());
```

### D.6.1 关键指标含义

| 指标 | 含义 | 异常值表现 |
|------|------|-----------|
| `local_queue_depth` | 本 worker run_queue 当前长度 | 持续接近 256 → 该 worker 过载，频繁 overflow |
| `global_queue_depth` | inject 队列长度 | 持续 > 0 → 跨线程 spawn 太多或 worker 取慢 |
| `worker_park_count` | worker park 次数 | 短时间内陡增 → wake 抖动 |
| `worker_steal_count` | 偷次数 | 高 = 负载不均；零 = 可能未启用工作窃取 |
| `worker_poll_count` | 该 worker 累计 poll 次数 | 不同 worker 差距大 → 负载不均 |
| `worker_busy_duration_total` | worker 累计跑任务时间 | 跟实际 CPU 时间比，看利用率 |

### D.6.2 Prometheus 集成

把这些指标导出到 Prometheus，配合 Grafana 看历史曲线：

```rust
use prometheus::{IntGauge, Registry};

let global_depth = IntGauge::new("tokio_global_queue_depth", "...").unwrap();
let metrics = handle.metrics();

// 定期更新
tokio::spawn(async move {
    loop {
        global_depth.set(metrics.global_queue_depth() as i64);
        sleep(Duration::from_secs(1)).await;
    }
});
```

---

## D.7 性能调优 checklist

按"易→难"排序，建议从上到下排查：

### D.7.1 第一档：写法层

```mermaid
flowchart TD
    L1["1 main 是否在 block_on 里写热循环 第 8 章"]
    L1 --> L1A["改成 spawn(run_main_loop)"]

    L2["2 是否大量 spawn 持续不 await JoinHandle"]
    L2 --> L2A["JoinSet 或保留 JoinHandle 做生命周期管理"]

    L3["3 是否在 async 任务里 std::fs::read std::thread::sleep 等阻塞调用"]
    L3 --> L3A["改成 tokio::fs::read tokio::time::sleep"]

    L4["4 select! 是否有 5 个以上分支"]
    L4 --> L4A["拆成多个 task + channel"]

    L1A --> NEXT["看下一档"]
    L2A --> NEXT
    L3A --> NEXT
    L4A --> NEXT
```

### D.7.2 第二档：配置层

| 参数 | 默认 | 调优场景 |
|------|------|---------|
| `worker_threads` | `num_cpus` | IO 密集可以 `2*num_cpus`；CPU 密集就是 `num_cpus` |
| `max_blocking_threads` | 512 | 大量 spawn_blocking 时调大；纯异步 spawn 调小 |
| `thread_stack_size` | 2MB | 任务用大栈（递归 / 大局部变量）时调大 |
| `global_queue_interval` | 自适应 | 远程 spawn 极多时显式调小 |
| `event_interval` | 61 | 每 N 次 poll 强制查一次 driver（处理 IO 紧迫的场景）|

### D.7.3 第三档：算法层

```mermaid
flowchart LR
    A["热路径上的锁"]
    A --> A1["DashMap 分片代替 Mutex&lt;HashMap&gt;"]
    A --> A2["Arc&lt;RwLock&gt; 改 ArcSwap 不阻塞读"]

    B["大量短消息"]
    B --> B1["tokio mpsc 改 flume / kanal 等无锁库"]
    B --> B2["批处理 - 一次拉多条消息"]

    C["IO 抖动"]
    C --> C1["TCP_NODELAY / SO_REUSEADDR"]
    C --> C2["改 io_uring tokio-uring 或保持 mio epoll"]
```

---

## D.8 实战案例：诊断"QPS 低于预期"的标准套路

```mermaid
flowchart TD
    S0["症状 业务 QPS 卡在某个值上不去"]

    S1["1 先看 CPU 占用率 top / htop"]
    S1 --> R1A["CPU 满 - 算法瓶颈 跳到 D.7.3"]
    S1 --> R1B["CPU 不满 - 调度或 IO 瓶颈 继续"]

    R1B --> S2["2 tokio-console 看任务状态"]
    S2 --> R2A["某任务 idle 很多 - 上游慢 - 看 D.5 dump 那个任务的 await 点"]
    S2 --> R2B["所有任务 busy 但低 - 跨线程通信开销 - 看 D.3 火焰图"]

    R2B --> S3["3 flamegraph 看顶部"]
    S3 --> R3A["mutex notify epoll 占顶 - 跨线程 wake 过多"]
    S3 --> R3B["业务函数占顶 - 算法层优化"]

    R3A --> S4["4 应用第 8 章建议 把热循环 spawn 出去"]

    S0 --> S1
```

---

## D.9 跟正文章节的对应关系

| 工具 / 调优点 | 主要章节 |
|--------------|---------|
| `tokio-console` 任务视图 | 第 3 章 Waker / 第 5 章任务对象 |
| 锁竞争（mutex 顶部宽）| 第 5 章 5.4 inject 锁 / 第 6 章 6.4 优化 5 |
| 跨线程 wake 多 | 第 8 章 8.5–8.7 跨线程通信成本 |
| 任务卡 await | 第 3 章 Waker / 附录 C 取消 |
| LIFO ping-pong | 第 5 章 5.4 优化 4 |
| 全局队列堆积 | 第 6 章 6.4 优化 1 / 2 |
| worker_park_count 高 | 第 7 章 Parker 四态机 |

---

## D.10 一份最小诊断模板

把这份 snippet 放进你的项目，遇到性能问题直接用：

```rust
use std::time::Duration;

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> anyhow::Result<()> {
    // 1. tracing 输出
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("info".parse()?)
                .add_directive("tokio::runtime=trace".parse()?)
        )
        .init();

    // 2. console_subscriber - 如果开启 tokio_unstable
    #[cfg(tokio_unstable)]
    console_subscriber::init();

    // 3. 定期 dump runtime metrics
    let handle = tokio::runtime::Handle::current();
    let metrics = handle.metrics();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        loop {
            tick.tick().await;
            tracing::info!(
                global = metrics.global_queue_depth(),
                workers = metrics.num_workers(),
                "runtime metrics"
            );
        }
    });

    // 4. SIGUSR1 触发 taskdump（Unix）
    #[cfg(all(unix, tokio_unstable))]
    {
        let mut sigusr1 = tokio::signal::unix::signal(
            tokio::signal::unix::SignalKind::user_defined1()
        )?;
        let dump_handle = handle.clone();
        tokio::spawn(async move {
            while sigusr1.recv().await.is_some() {
                let dump = dump_handle.dump().await;
                for task in dump.tasks().iter() {
                    eprintln!("Task {} =\n{}", task.id(), task.trace());
                }
            }
        });
    }

    // 5. 业务主逻辑（spawn 出去！别写在这里）
    let server = tokio::spawn(run_server());

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        r = server => { r??; }
    }
    Ok(())
}

async fn run_server() -> anyhow::Result<()> {
    // 真正的业务
    Ok(())
}
```

---

## D.11 链回正文

| 调优主题 | 主要章节 |
|----------|---------|
| 跨线程通信开销 | 第 8 章 |
| LIFO ping-pong | 第 5 章 5.4 优化 4 |
| 全局队列饥饿 vs 锁竞争 | 第 6 章 6.4 |
| Park / Driver 抢锁 | 第 7 章 |
| spawn 不绑定 self | 第 4 章 |
| 任务对象内存布局 | 第 5 章 5.1 |
| abort 和 shutdown | 附录 C |
| 术语速查 | 附录 A |
| 源码索引 | 附录 B |
