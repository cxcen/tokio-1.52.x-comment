# 附录 E · FAQ：高频问题速查

> 用户在实际写 Tokio 程序时反复出现的问题，按场景分组。
> 每个 Q&A 都链回正文章节或附录，方便深入。

---

## E.1 启动与生命周期

### Q1: `#[tokio::main]` 和手动 `Runtime::new()` 有什么区别？

没有本质区别。宏只是帮你拼了 `Builder + block_on`：

```rust
// 宏写法
#[tokio::main]
async fn main() { body }

// 等价的手动写法
fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async { body });
}
```

只有当你要**自定义配置**（命名、特殊线程数、unhandled_panic 等）时才考虑哪种更顺手。**详见第 1 章。**

---

### Q2: 为什么 `Runtime::new()` 在已经有 runtime 的线程里会 panic？

`Runtime::new()` 不会 panic。但**对返回的 runtime 调 `block_on`** 会 panic，因为 `enter_runtime` 检测到当前线程已经 `EnterRuntime::Entered`。

```rust
#[tokio::main]
async fn main() {
    let inner = Runtime::new().unwrap();   // OK
    inner.block_on(async { });             // ← panic: Cannot start a runtime from within a runtime
}
```

正确做法：用 `spawn_blocking` 包裹，或者就别嵌套。**详见第 4 章 4.6。**

---

### Q3: `Runtime::drop` 卡住怎么办？

通常是有 spawn_blocking 任务还在跑。三种解法：

```rust
// 方案 A: 显式超时
rt.shutdown_timeout(Duration::from_secs(5));

// 方案 B: 后台关闭（不等阻塞任务）
rt.shutdown_background();

// 方案 C: 设计上让所有 blocking 任务能响应 cancel
```

**详见附录 C C.4。**

---

### Q4: 怎么在 main 函数之外（库代码）启动 Tokio？

库代码不该启动 runtime——应该让调用方传 `Handle`。如果一定要：

```rust
// 用 OnceCell 缓存
use std::sync::OnceLock;
static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

fn rt() -> &'static tokio::runtime::Runtime {
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
    })
}
```

但这种"全局 runtime"模式有副作用（参考第 4 章为什么 Tokio 不用全局变量）。**优先**让用户传 `Handle`。

---

## E.2 spawn 与任务

### Q5: 普通线程能调 `tokio::spawn` 吗？

不能，会 panic。解法：

```rust
// 拿到 Handle 后跨线程使用
let handle = tokio::runtime::Handle::current();

std::thread::spawn(move || {
    // 方案 A: 用 Handle 直接 spawn
    handle.spawn(async { ... });

    // 方案 B: 给当前线程"借用" runtime 上下文
    let _g = handle.enter();
    tokio::spawn(async { ... });    // 现在可以
});
```

**详见第 4 章。**

---

### Q6: spawn 返回的 `JoinHandle` 不 await，任务还跑吗？

**跑**。spawn 一发出去，任务就被加入 OwnedTasks 并入队，不依赖 JoinHandle。但：

- 不 await 你拿不到任务的返回值
- 任务 panic 时你不会收到 `JoinError`
- 任务不会因为你 drop 了 JoinHandle 就被自动取消

drop JoinHandle 仅仅是"放弃了拿结果的权利"——任务继续跑直到完成。

如果你想"超出范围就 cancel"，用 `JoinHandle::abort_handle()` + drop 时调 abort，或用 `JoinSet`。**详见附录 C C.2。**

---

### Q7: `spawn` 和 `spawn_blocking` 怎么选？

| 场景 | 选什么 |
|------|--------|
| 全是 `.await` 的异步代码 | `spawn` |
| 同步 IO（`std::fs`、`reqwest::blocking`）| `spawn_blocking` |
| CPU 密集（编码 / 加密 / 哈希大文件）| `spawn_blocking` |
| `std::thread::sleep` 之类的真阻塞 | `spawn_blocking` |
| 长时间 CPU 占用但中间有 await | `spawn` + 适当 `yield_now` |

**误用 `spawn` 跑同步阻塞** = worker 被卡住，整个 runtime 抖。

---

### Q8: `block_in_place` 跟 `spawn_blocking` 有什么区别？

```mermaid
flowchart LR
    A["block_in_place"]
    A --> A1["在当前 worker 线程跑同步代码"]
    A --> A2["让渡 core 给新线程接管 worker 角色"]
    A --> A3["仅 multi_thread 可用 current_thread panic"]
    A --> A4["跑完后线程退出 worker 身份"]

    B["spawn_blocking"]
    B --> B1["投到独立 blocking pool 默认 512 线程"]
    B --> B2["返回 JoinHandle 可 await"]
    B --> B3["any flavor 都可用"]
    B --> B4["池里线程跑完任务后继续等下一批"]
```

经验法则：

- **想立即在当前 task 里调一个同步函数**（且只跑一次）→ `block_in_place`
- **要长期跑同步任务 / 多并发** → `spawn_blocking`

**详见第 4 章 4.4 优化 7。**

---

## E.3 性能与延迟

### Q9: 为什么我的 QPS 比预期低 10 倍？

按附录 D D.8 的标准套路诊断：

1. CPU 满不满？
2. tokio-console 看任务 idle / busy 比例
3. flamegraph 看顶部宽度

最常见的根因：**热循环写在 `block_on` 里**，每次 wake 跨线程。**详见第 8 章。**

---

### Q10: 怎么减少 future 大小（栈膨胀）？

future 大小 = 自动生成的 enum 状态机大小。常见膨胀来源：

- `select!` 多分支（每分支贡献状态）
- 局部变量在 await 之前定义但 await 之后还用（活到状态机里）
- 嵌套 async fn

技巧：

```rust
// 缩窗口
async fn foo() {
    let big = compute_big();
    use_it(&big);
    drop(big);              // ← 显式 drop，让它不进 await 之后的状态
    other_thing().await;
}

// 或者把热点逻辑装箱
async fn outer() {
    let body = Box::pin(do_heavy_thing());
    body.await;
}
```

Tokio 自带 `BOX_FUTURE_THRESHOLD = 16KB` 自动装箱，但用户写的 future 不会自动装箱。**详见第 2 章 2.4 优化 7。**

---

### Q11: 用了多 worker 但 CPU 用不满怎么办？

按可能性从高到低：

1. **任务都在 IO 等待**——这是健康状态，IO bound 应用 CPU 用不满正常
2. **跨线程通信瓶颈**——热路径需要锁同步（mutex / channel），看附录 D D.3
3. **任务全是单线程逻辑**——根 future 在 main 跑，没有 spawn 分摊
4. **work_threads 配置太大**——超过物理核数反而增加上下文切换

诊断步骤：先看 tokio-console 的任务列表，看是不是大量任务 idle 时间长。**详见附录 D。**

---

### Q12: `select!` 写多了会变慢吗？

会。每次 poll select! 都要：

- poll 每个分支
- 把 cx.waker().clone() 注册到每个分支的事件源
- 决议时取消其他分支的注册

5 个分支就是 5 倍开销。性能敏感的场景：

```rust
// ❌ 一个 select 等 5 件事
loop {
    tokio::select! {
        a = recv_a() => handle_a(a),
        b = recv_b() => handle_b(b),
        c = recv_c() => handle_c(c),
        d = recv_d() => handle_d(d),
        e = recv_e() => handle_e(e),
    }
}

// ✅ 拆成 5 个独立任务
for recv in [recv_a, recv_b, recv_c, recv_d, recv_e] {
    tokio::spawn(async move {
        loop { handle(recv().await).await; }
    });
}
```

**详见第 3 章（waker clone 成本）+ 附录 A waker 说明。**

---

## E.4 死锁与卡住

### Q13: `Mutex::lock().await` 卡住了怎么办？

`tokio::sync::Mutex` 不同于 `std::sync::Mutex`——它是真正的异步锁。卡住可能原因：

1. **真死锁**：两个任务交叉持有两把 mutex
2. **持有时间过长**：某个任务拿了 mutex 但 await 了一个慢操作
3. **持有 guard 跨 `.await`** 把 mutex 长时间占住

诊断：

- 用 taskdump 看每个任务卡在哪里（附录 D D.5）
- 用 `tokio::sync::Mutex::try_lock()` 探测是否长期持有

**修复**：尽量用 `std::sync::Mutex`（持有时间极短的临界区）+ 别跨 `.await`。

---

### Q14: 任务 spawn 了但永远不跑？

可能原因：

```mermaid
flowchart TD
    Q["spawn 但不跑"]
    Q --> R1["runtime 已经 shutdown - OwnedTasks.bind 返回 None"]
    Q --> R2["runtime drop 了 但 Handle 还在用"]
    Q --> R3["worker 全部死锁 - 看附录 D D.5"]
    Q --> R4["spawn 后任务自己 await 了一个永远不会 wake 的 future"]

    R1 --> A1["看 Runtime 生命周期 不要在 drop 之后 spawn"]
    R2 --> A2["让 Handle 不跨 Runtime drop 边界"]
    R3 --> A3["taskdump 找死锁"]
    R4 --> A4["检查任务里的 channel 是否上游 drop"]
```

---

### Q15: `channel` 卡住——sender 都 drop 了但 receiver 不返回？

正常情况 receiver 应该返回 `None` 表示通道关闭。如果卡住，检查：

- receiver 是否在等什么别的东西（比如 select! 多分支某个永远不就绪）
- 是否 sender 没真的 drop（被某处持有了，比如 spawn 出去的任务里）

```rust
// 排查 - 看 sender 引用计数
let (tx, mut rx) = tokio::sync::mpsc::channel(16);
// drop 后 sender refcount 必须为 0 rx 才会拿到 None
```

---

## E.5 测试

### Q16: `#[tokio::test]` 默认是什么 flavor？

**`current_thread`**。每个 test 跑完 runtime 销毁。

如果某 test 要测 multi_thread 行为：

```rust
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent() { ... }
```

**详见第 1 章 1.3。**

---

### Q17: 怎么测一个用了 `tokio::time::sleep` 的逻辑而不实际等待？

```rust
#[tokio::test(start_paused = true)]   // ← 关键
async fn test_timeout() {
    let start = Instant::now();
    tokio::time::sleep(Duration::from_secs(60)).await;
    // 实际不等 60 秒 因为 time 被暂停 自动推进
    assert_eq!(start.elapsed(), Duration::from_secs(60));
}
```

`start_paused = true` 让时间不真实流逝——`sleep` 立刻"被满足"。`tokio::time::pause()` / `advance(d)` 可手动控制。

---

### Q18: 在测试里测 panic 处理怎么写？

```rust
#[tokio::test]
async fn test_panic() {
    let handle = tokio::spawn(async {
        panic!("boom");
    });

    let result = handle.await;
    assert!(result.is_err());
    assert!(result.unwrap_err().is_panic());
}
```

**详见附录 C C.3。**

---

## E.6 进阶/概念辨析

### Q19: `Arc<Mutex<T>>` 还是 `Mutex<T>`？

只要这个 mutex **要跨 await 持有**或**跨 spawn 共享**，就需要 `Arc`。

如果只是同一个任务内部短暂用，普通 `Mutex` 配合 borrow 就行。

```rust
// 跨 task 共享 → Arc
let state = Arc::new(Mutex::new(0));
tokio::spawn({
    let state = state.clone();
    async move { *state.lock().await += 1; }
});

// 仅本任务用 → 普通即可（通常根本不需要 Mutex）
async fn task() {
    let mut local = 0;
    // 自己改自己 不需要锁
}
```

---

### Q20: `tokio::sync::Mutex` vs `std::sync::Mutex` 怎么选？

| 维度 | `std::sync::Mutex` | `tokio::sync::Mutex` |
|------|--------------------|----------------------|
| API | 同步 `.lock()` | 异步 `.lock().await` |
| 持有期间能 `.await` 别的吗？| **不能**（编译错或卡死）| 可以 |
| 慢路径行为 | OS park 线程 | future 挂起，让出 worker |
| 适用场景 | 临界区极短（几条赋值）| 临界区跨 `.await`，且任务多并发 |

**默认选 `std::sync::Mutex`** 性能更好。只有临界区里**必须** `.await` 时才用 `tokio::sync::Mutex`。

---

### Q21: `tokio::spawn` 和 `tokio::task::spawn_local` 区别？

| 函数 | 限制 | flavor 要求 |
|------|------|------------|
| `tokio::spawn` | future 必须 `Send + 'static` | 任何 flavor |
| `tokio::task::spawn_local` | future 可以 `!Send` | 只能在 `LocalSet` 内或 `LocalRuntime` 上 |

`spawn_local` 适合"future 内部持有 `Rc` / `RefCell`"等 `!Send` 类型。代价是这些任务只能在当前线程跑。

---

### Q22: 为什么 `tokio::time::sleep` 的精度是毫秒级，不能微秒？

Tokio 的 timer 用**时间轮**实现（不是 OS 的 hrtimer）。时间轮的分辨率是 ms 级（具体看 `runtime/time/wheel`），所以 `sleep(Duration::from_nanos(100))` 实际是几 ms。

需要 μs 级精度的场景：直接用 `std::thread::sleep` + `spawn_blocking`，或者考虑用 `tokio-uring` 等更底层的方案。

---

## E.7 链接索引

| 问题主题 | 主要章节 |
|----------|---------|
| spawn / Handle / panic 行为 | 第 4 章 / 附录 C |
| block_on / block_in_place | 第 2 章 / 第 4 章 4.4 |
| Waker / select! / clone 成本 | 第 3 章 |
| 队列 / steal / 局部性 | 第 5 章 / 第 6 章 |
| Park / IO 唤醒 | 第 7 章 |
| 跨线程通信成本 | 第 8 章 |
| 调试工具 / metrics | 附录 D |
| 术语速查 | 附录 A |
| 源码索引 | 附录 B |
