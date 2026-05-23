# 15 大量任务调度流程 — 42 AtomicCell 与 FastRand 随机化

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 `AtomicCell`（无锁 Box 转移）和 `FastRand`（xorshift64+ 随机数生成器）的实现，追踪它们在调度器中的具体应用：Core 的线程间转移、工作窃取的随机起始 worker、OwnedTasks 的随机分片选择。

---

## 1 AtomicCell：无锁 Box 转移

### 1.1 数据结构

源码：`tokio/src/util/atomic_cell.rs`

```rust
pub(crate) struct AtomicCell<T> {
    data: AtomicPtr<T>,  // 存储 Box<T> 的裸指针（null 表示 None）
}
```

**设计**：`AtomicCell<T>` 是一个原子的 `Option<Box<T>>`，支持无锁的 `take`（取出）和 `set`（放入）操作。

### 1.2 核心操作

```rust
impl<T> AtomicCell<T> {
    // 原子地交换内容，返回旧值
    pub(crate) fn swap(&self, val: Option<Box<T>>) -> Option<Box<T>> {
        let old = self.data.swap(to_raw(val), AcqRel);
        from_raw(old)
    }

    // 放入新值（丢弃旧值）
    pub(crate) fn set(&self, val: Box<T>) {
        let _ = self.swap(Some(val));
    }

    // 取出值（留下 None）
    pub(crate) fn take(&self) -> Option<Box<T>> {
        self.swap(None)
    }
}
```

**内存序**：使用 `AcqRel`，确保：
- `take()` 后看到 `set()` 之前的所有写入（Acquire）
- `set()` 之前的写入对 `take()` 之后的读取可见（Release）

### 1.3 在 multi_thread 调度器中的应用

源码：`scheduler/multi_thread/worker.rs`

```mermaid
graph TD
    subgraph WORKER["Worker 结构体"]
        W1["handle: Arc(Handle)"]
        W2["index: usize"]
        W3["core: AtomicCell(Box(Core))\n  ← Core 的中转站"]
        W1 --> W2 --> W3
    end

    subgraph NORMAL["正常执行"]
        N1["Worker 线程启动:\n  core = worker.core.take()\n  获取 Core 所有权"]
        N2["执行调度循环\n  持有 Core"]
        N3["调度循环结束:\n  worker.core.set(core)\n  归还 Core"]
        N1 --> N2 --> N3
    end

    subgraph BIP["block_in_place"]
        B1["block_in_place 调用:\n  worker.core.set(core)\n  将 Core 放回 AtomicCell"]
        B2["spawn_blocking(run(worker))\n  新线程: core = worker.core.take()\n  获取 Core 继续调度"]
        B3["block_in_place 返回:\n  core = worker.core.take()\n  若新线程已放回: 成功\n  若新线程仍在运行: None"]
        B1 --> B2 --> B3
    end
```

**AtomicCell 作为"中转站"**：Core 在线程间转移时，通过 `AtomicCell` 作为原子交换点，确保同一时刻只有一个线程持有 Core。

### 1.4 在 current_thread 调度器中的应用

```rust
pub(crate) struct CurrentThread {
    core: AtomicCell<Core>,  // Core 的中转站
    notify: Notify,          // 通知其他线程 Core 可用
}
```

多个线程竞争 `block_on` 时：
- 线程 A：`core.take()` 获取 Core，执行调度
- 线程 B：`core.take()` 返回 None，等待 `notify`
- 线程 A 完成：`core.set(core)`，`notify.notify_one()`
- 线程 B 被唤醒：`core.take()` 获取 Core

---

## 2 FastRand：xorshift64+ 随机数生成器

### 2.1 数据结构

源码：`tokio/src/util/rand.rs`

```rust
pub(crate) struct FastRand {
    one: u32,  // xorshift 状态 1
    two: u32,  // xorshift 状态 2
}
```

### 2.2 xorshift64+ 算法

```rust
fn fastrand(&mut self) -> u32 {
    let mut s1 = self.one;
    let s0 = self.two;

    // xorshift 操作（移位三元组 [17, 7, 16]）
    s1 ^= s1 << 17;
    s1 = s1 ^ s0 ^ s1 >> 7 ^ s0 >> 16;

    self.one = s0;
    self.two = s1;

    s0.wrapping_add(s1)  // 两个序列相加
}
```

**性能特点**：
- 无锁（线程局部存储）
- 极快（几个位操作）
- 通过 SmallCrush 测试套件（统计质量良好）
- 周期约 2^64（足够长）

### 2.3 fastrand_n：无模运算的范围随机数

```rust
pub(crate) fn fastrand_n(&mut self, n: u32) -> u32 {
    // 使用乘法代替取模，避免除法开销
    // 参考：https://lemire.me/blog/2016/06/27/a-fast-alternative-to-the-modulo-reduction/
    let mul = (self.fastrand() as u64).wrapping_mul(n as u64);
    (mul >> 32) as u32
}
```

**为什么不用 `% n`？**

整数除法（取模）在 x86 上需要 `div` 指令，约 20-40 个时钟周期。乘法 + 右移只需 3-5 个时钟周期，快约 10 倍。

---

## 3 RngSeedGenerator：可重现的随机性

源码：`tokio/src/util/rand/rt.rs`

```rust
pub(crate) struct RngSeedGenerator {
    rng: Mutex<FastRand>,  // 受 Mutex 保护（跨线程共享）
}

impl RngSeedGenerator {
    // 生成下一个种子（用于创建新的 FastRand）
    pub(crate) fn next_seed(&self) -> RngSeed {
        let mut rng = self.rng.lock();
        let s = rng.fastrand();
        let r = rng.fastrand();
        RngSeed::from_pair(s, r)
    }

    // 生成子生成器（用于嵌套运行时）
    pub(crate) fn next_generator(&self) -> Self {
        RngSeedGenerator::new(self.next_seed())
    }
}
```

**可重现性**：通过 `Builder::rng_seed(seed)` 设置固定种子，使调度行为可重现（用于测试和调试）：

```rust
let rt = tokio::runtime::Builder::new_multi_thread()
    .rng_seed(tokio::runtime::RngSeed::from_u64(42))
    .build()
    .unwrap();
```

---

## 4 FastRand 在调度器中的应用

### 4.1 工作窃取的随机起始 worker

源码：`worker.rs:1149`

```rust
fn steal_work(&mut self, worker: &Worker) -> Option<Notified> {
    // 随机选择起始 worker（避免所有 worker 都从同一个 worker 窃取）
    let start = self.rand.fastrand_n(num as u32) as usize;

    for i in 0..num {
        let i = (start + i) % num;
        // 尝试从 worker[i] 窃取任务
        if let Some(task) = steal_from(worker, i) {
            return Some(task);
        }
    }
    None
}
```

**为什么需要随机起始？**

```
若所有 worker 都从 worker[0] 开始窃取：
  worker[1], worker[2], worker[3] 同时尝试从 worker[0] 窃取
  → 大量 CAS 竞争，只有一个成功
  → 其他 worker 浪费时间

随机起始：
  worker[1] 从 worker[2] 开始
  worker[2] 从 worker[3] 开始
  worker[3] 从 worker[0] 开始
  → 分散竞争，减少 CAS 失败
```

### 4.2 OwnedTasks 关闭时的随机分片起始

源码：`worker.rs:1289-1290`

```rust
fn pre_shutdown(&self, core: &mut Core) {
    // 随机选择起始分片（4 个 worker 并行取消任务，分散竞争）
    let start = core.rand
        .fastrand_n(worker.handle.shared.owned.get_shard_size() as u32)
        as usize;

    worker.handle.shared.owned.close_and_shutdown_all(start);
}
```

**随机起始分片的效果**：

```
16 个分片，4 个 worker 并行关闭：
  Worker[0]: start=3  → 分片 3,4,5,...,15,0,1,2
  Worker[1]: start=7  → 分片 7,8,9,...,15,0,...,6
  Worker[2]: start=11 → 分片 11,12,...,15,0,...,10
  Worker[3]: start=1  → 分片 1,2,3,...,15,0

每个 worker 从不同分片开始，减少锁竞争
```

### 4.3 select! 宏的随机起始分支

源码：`macros/support.rs`

```rust
// 线程局部 FastRand，用于 select! 的公平性
tokio_thread_local! {
    static THREAD_RNG: FastRand = FastRand::new();
}

pub fn thread_rng_n(n: u32) -> u32 {
    THREAD_RNG.with(|rng| rng.fastrand_n(n))
}
```

`select!` 宏使用 `thread_rng_n(BRANCHES)` 随机选择起始分支，确保多个分支同时就绪时的公平性（见第 25 篇）。

---

## 5 数据结构变化：1000 任务场景下的随机化

### 5.1 工作窃取的随机分布

```
4 个 worker，每个 worker 的 FastRand 独立：
  Worker[0].rand: FastRand { one: 0x12345678, two: 0xABCDEF01 }
  Worker[1].rand: FastRand { one: 0x87654321, two: 0x10FEDCBA }
  Worker[2].rand: FastRand { one: 0xDEADBEEF, two: 0xCAFEBABE }
  Worker[3].rand: FastRand { one: 0x01234567, two: 0x89ABCDEF }

Worker[0] 本地队列空，尝试窃取：
  start = rand.fastrand_n(4) = 2（随机）
  尝试顺序：worker[2], worker[3], worker[0], worker[1]

Worker[1] 本地队列空，尝试窃取：
  start = rand.fastrand_n(4) = 0（随机）
  尝试顺序：worker[0], worker[1], worker[2], worker[3]

→ 两个 worker 从不同 worker 开始窃取，减少竞争
```

### 5.2 AtomicCell 在 block_in_place 中的状态变化

```
初始状态：
  Worker[0].core: AtomicCell { data: 0xABCD (Core 指针) }

Worker[0] 执行 block_in_place：
  worker.core.set(core)
  → AtomicCell { data: 0xABCD }  ← Core 放回

spawn_blocking(run(Worker[0])):
  新线程 T1 启动
  core = worker.core.take()
  → AtomicCell { data: null }  ← Core 被取走
  T1 持有 Core，继续调度

Worker[0] 执行阻塞操作（f()）...

f() 返回，Worker[0] 尝试取回 Core：
  core = worker.core.take()
  → 若 T1 已放回: AtomicCell { data: 0xABCD } → Some(core)
  → 若 T1 仍在运行: AtomicCell { data: null } → None
```

---

## 6 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `AtomicCell` 结构体 | `util/atomic_cell.rs:6-8` |
| `AtomicCell::swap` | `util/atomic_cell.rs:20-23` |
| `AtomicCell::take` | `util/atomic_cell.rs:29-31` |
| `FastRand` 结构体 | `util/rand.rs:29-32` |
| `FastRand::fastrand` | `util/rand.rs:83-94` |
| `FastRand::fastrand_n` | `util/rand.rs:76-81` |
| `RngSeedGenerator` | `util/rand/rt.rs:14-50` |
| 工作窃取随机起始 | `scheduler/multi_thread/worker.rs:1149` |
| OwnedTasks 关闭随机分片 | `scheduler/multi_thread/worker.rs:1289-1290` |
| select! 随机起始 | `macros/support.rs` |
| `thread_rng_n` | `macros/support.rs` |
