# 15 大量任务调度流程 — 22 Timer 驱动与时间轮

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 Tokio 的 Timer 驱动：6 级时间轮的数据结构与插入/触发算法、`TimerEntry` 的 Future 实现、`park_internal` 如何计算 epoll 超时、`process_at_time` 的批量唤醒，以及 1000 个 sleep 任务的完整追踪。

---

## 1 时间轮架构总览

```mermaid
graph TD
    Sleep["tokio::time::sleep(Duration)"] --> TimerEntry["TimerEntry\n  driver: Handle\n  inner: Option(TimerShared)\n  deadline: Instant\n  registered: bool"]
    TimerEntry --> TimerShared["TimerShared\n  state: AtomicU64\n  waker: UnsafeCell(Option(Waker))\n  current_list: UnsafeCell(...)"]
    TimerShared --> Wheel["Wheel\n  elapsed: u64 (ms)\n  levels: [Level; 6]\n  pending: EntryList"]
    Wheel --> L0["Level 0: 64 slots × 1ms = 64ms"]
    Wheel --> L1["Level 1: 64 slots × 64ms ≈ 4s"]
    Wheel --> L2["Level 2: 64 slots × 4s ≈ 4min"]
    Wheel --> L3["Level 3: 64 slots × 4min ≈ 4hr"]
    Wheel --> L4["Level 4: 64 slots × 4hr ≈ 12day"]
    Wheel --> L5["Level 5: 64 slots × 12day ≈ 2yr"]
```

**设计来源**：Hashed Timing Wheel 算法（[论文](http://www.cs.columbia.edu/~nahum/w6998/papers/ton97-timing-wheels.pdf)），O(1) 插入和触发，精度 1ms，最大 2 年。

---

## 2 6 级时间轮的数学原理

源码：`tokio/src/runtime/time/wheel/mod.rs:45-48`

```
NUM_LEVELS = 6
每级 LEVEL_MULT = 64 个槽
每级覆盖范围 = 64^level ms

Level 0: 1ms/slot,  64ms 总范围
Level 1: 64ms/slot, 4096ms ≈ 4s 总范围
Level 2: 4096ms/slot, 262144ms ≈ 4.4min 总范围
Level 3: 262144ms/slot, 16777216ms ≈ 4.7hr 总范围
Level 4: 16777216ms/slot, 1073741824ms ≈ 12.4day 总范围
Level 5: 1073741824ms/slot, 68719476736ms ≈ 2.2yr 总范围

MAX_DURATION = 64^6 - 1 = 68719476735 ms ≈ 2.2 年
```

### 槽位计算

给定截止时间 `deadline`（相对于 wheel 启动的毫秒数），确定插入哪个 level 和 slot：

```rust
// wheel/mod.rs:285-293
fn level_for(elapsed: u64, when: u64) -> usize {
    let masked = elapsed ^ when;
    // 找到最高有效位的位置，除以 6（每级 6 位）
    let significant = 64 - masked.leading_zeros() as usize;
    significant / NUM_LEVELS  // NUM_LEVELS = 6
}
```

```
示例：elapsed=0, when=100ms
  masked = 0 ^ 100 = 100 = 0b1100100
  leading_zeros = 57
  significant = 64 - 57 = 7
  level = 7 / 6 = 1  → Level 1（64ms/slot）
  slot = (when >> (level * 6)) & 0x3F = (100 >> 6) & 63 = 1

示例：elapsed=0, when=5000ms
  masked = 5000 = 0b1001110001000
  leading_zeros = 51
  significant = 13
  level = 13 / 6 = 2  → Level 2（4096ms/slot）
  slot = (5000 >> 12) & 63 = 1
```

---

## 3 Level 结构：occupied 位图优化

源码：`tokio/src/runtime/time/wheel/level.rs:6-20`

```mermaid
graph TD
    subgraph LEVEL["Level (单级时间轮)"]
        OCC["occupied: u64\n位图：bit i=1 表示 slot[i] 非空\n用于快速找到下一个非空槽"]
        SLOTS["slot: [EntryList; 64]\n每个槽是一个侵入式链表\n存储该槽内的所有 TimerShared"]
        OCC --> SLOTS
    end
```

**occupied 位图的作用**：

```rust
fn next_occupied_slot(&self, now: u64) -> Option<usize> {
    // 计算当前时间对应的槽位
    let now_slot = (now >> (self.level * 6)) as usize;
    let start = now_slot & (LEVEL_MULT - 1);

    // 从 start 开始，找到下一个非空槽
    // 使用位操作：将 occupied 右移 start 位，找最低有效位
    let masked = self.occupied >> start;
    if masked == 0 {
        // 当前位置之后没有非空槽，检查前面的槽（环形）
        let slot = self.occupied.trailing_zeros() as usize;
        if slot >= LEVEL_MULT { None } else { Some(slot) }
    } else {
        Some(start + masked.trailing_zeros() as usize)
    }
}
```

`trailing_zeros()` 是 CPU 指令级操作（`BSF`/`TZCNT`），O(1) 找到下一个非空槽，无需遍历 64 个槽。

---

## 4 TimerEntry：sleep 的 Future 实现

源码：`tokio/src/runtime/time/entry.rs:287-309`

```rust
pub(crate) struct TimerEntry {
    driver: scheduler::Handle,    // 运行时句柄
    inner: Option<TimerShared>,   // 共享状态（首次 poll 时初始化）
    deadline: Instant,            // 截止时间
    registered: bool,             // 是否已注册到时间轮
}
```

### poll_elapsed：sleep 的 poll 实现

源码：`entry.rs:598-640`

```mermaid
graph TD
    PE["TimerEntry::poll_elapsed(cx)"] --> CheckElapsed{"is_elapsed()?"}
    CheckElapsed -->|"是（已超时）"| RetReady["返回 Poll::Ready(Ok(()))"]
    CheckElapsed -->|"否"| CheckReg{"registered?"}
    CheckReg -->|"否（首次 poll）"| Register["driver.time().add_entry(self)\n将 TimerShared 插入时间轮\nregistered = true"]
    Register --> CheckElapsed2{"插入后立即检查\n是否已超时?"}
    CheckElapsed2 -->|"是"| RetReady2["返回 Poll::Ready(Ok(()))"]
    CheckElapsed2 -->|"否"| StoreWaker["inner.waker = Some(cx.waker().clone())\n返回 Poll::Pending"]
    CheckReg -->|"是（已注册）"| UpdateWaker["更新 waker（若不同）\n返回 Poll::Pending"]
```

---

## 5 时间轮插入：add_entry

```mermaid
graph TD
    AE["Handle::add_entry(entry)"] --> Lock["inner.lock()"]
    Lock --> CalcWhen["when = time_source.instant_to_tick(deadline)\n将 Instant 转换为 tick（ms）"]
    CalcWhen --> LevelFor["level = level_for(elapsed, when)\n确定插入哪个 level"]
    LevelFor --> SlotFor["slot = (when >> (level * 6)) & 0x3F\n确定插入哪个 slot"]
    SlotFor --> PushEntry["levels[level].slot[slot].push(entry)\nlevels[level].occupied |= (1 << slot)"]
    PushEntry --> Unlock["unlock"]
```

**插入示例（1000 个 sleep 任务）**：

```
sleep(10ms):  level=0, slot=10
sleep(100ms): level=1, slot=1
sleep(1s):    level=1, slot=15
sleep(10s):   level=2, slot=2
sleep(1min):  level=2, slot=14
sleep(1hr):   level=3, slot=13
sleep(1day):  level=4, slot=1
sleep(1yr):   level=5, slot=30
```

---

## 6 park_internal：计算 epoll 超时

源码：`time/mod.rs:213-256`

```mermaid
graph TD
    PI["Driver::park_internal(rt_handle, limit)"] --> GetNext["next_wake = wheel.next_expiration_time()\n找到最近的超时时间（ms）"]
    GetNext --> Check{"next_wake 存在?"}
    Check -->|"否（无定时器）"| ParkForever["park.park(rt_handle)\n= epoll_wait(无限等待)"]
    Check -->|"是"| CalcDur["duration = tick_to_duration(when - now)\n计算距离超时的时长"]
    CalcDur --> DurCheck{"duration > 0?"}
    DurCheck -->|"是"| ApplyLimit["duration = min(duration, limit)\n应用用户设置的超时上限"]
    ApplyLimit --> ParkTimeout["park.park_timeout(rt_handle, duration)\n= epoll_wait(duration)"]
    DurCheck -->|"否（已超时）"| ParkZero["park.park_timeout(rt_handle, 0)\n零超时，立即处理"]
    ParkTimeout --> Process["handle.process(clock)\n= process_at_time(now)\n处理所有已到期的定时器"]
    ParkZero --> Process
    ParkForever --> Process
```

**关键设计**：epoll 的超时时间由时间轮的下一个到期时间决定。这样 epoll_wait 会在最近的定时器到期时自动返回，无需额外的 timerfd 或 SIGALRM。

---

## 7 process_at_time：批量触发到期定时器

源码：`time/mod.rs:296-337`

```mermaid
graph TD
    PAT["process_at_time(now)"] --> Lock2["inner.lock()"]
    Lock2 --> Poll["wheel.poll(now)\n取出所有到期的 TimerShared"]
    Poll --> Fire["entry.fire(Ok(()))\n取出 waker"]
    Fire --> WakerList["waker_list.push(waker)"]
    WakerList --> BatchCheck{"waker_list 满了?"}
    BatchCheck -->|"是"| DropLock["drop(lock)\nwaker_list.wake_all()\n重新 lock"]
    BatchCheck -->|"否"| Poll
    Poll -->|"无更多到期"| FinalWake["drop(lock)\nwaker_list.wake_all()"]
```

**批量唤醒的设计**：

`WakeList` 是一个固定大小的 waker 批次（通常 32 个）。当批次满时，先释放锁，批量调用 `wake()`，再重新加锁继续处理。这避免了在持锁状态下调用 `wake()`（可能触发 `schedule_task`，进而尝试加锁，导致死锁）。

---

## 8 时间轮的级联：高级别到低级别的迁移

当时间推进到某个 Level N 的槽时，该槽内的所有定时器会被重新分配到 Level N-1 的对应槽：

```mermaid
graph TD
    subgraph CASCADE["级联示例：elapsed 从 63ms 推进到 64ms"]
        C1["Level 0 的 64 个槽全部处理完\n(elapsed: 0→63ms)"]
        C2["Level 1 的 slot[1] 到期\n(elapsed: 64ms)"]
        C3["slot[1] 内的所有定时器\n重新插入 Level 0 的对应槽"]
        C4["Level 0 继续处理\n(elapsed: 64→127ms)"]
        C1 --> C2 --> C3 --> C4
    end
```

**级联的实现**：

```rust
// wheel/mod.rs:poll 函数
pub(crate) fn poll(&mut self, now: u64) -> Option<TimerHandle> {
    loop {
        if let Some(handle) = self.pending.pop_back() {
            return Some(handle);  // 先处理 pending 队列
        }

        let expiration = self.next_expiration()?;

        if expiration.deadline > now {
            return None;  // 最近的到期时间还未到
        }

        // 处理该槽：将其中的定时器移到 pending 或下级 wheel
        self.process_expiration(&expiration);
        self.set_elapsed(expiration.deadline);
    }
}
```

---

## 9 数据结构变化追踪：1000 个 sleep 任务

### 9.1 spawn 1000 个 sleep 任务

```rust
for i in 0..1000 {
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(i as u64 * 10)).await;
        // sleep(0ms), sleep(10ms), sleep(20ms), ..., sleep(9990ms)
    });
}
```

```
时间轮插入后的状态（elapsed=0）：

Level 0 (1ms/slot, 64ms 范围):
  slot[0]:  sleep(0ms)   ← 立即到期
  slot[10]: sleep(10ms)
  slot[20]: sleep(20ms)
  ...
  slot[63]: sleep(63ms)
  occupied: 0b...1111111111111111111111111111111111111111111111111111111111111111

Level 1 (64ms/slot, 4096ms 范围):
  slot[1]:  sleep(64ms)..sleep(127ms)  ← 64 个定时器
  slot[2]:  sleep(128ms)..sleep(191ms) ← 64 个定时器
  ...
  slot[63]: sleep(4032ms)..sleep(4095ms)
  occupied: 0b...1111111111111111111111111111111111111111111111111111111111111110

Level 2 (4096ms/slot, 262144ms 范围):
  slot[1]:  sleep(4096ms)..sleep(8191ms)  ← 约 410 个定时器
  slot[2]:  sleep(8192ms)..sleep(9990ms)  ← 约 180 个定时器
  occupied: 0b...0000000000000000000000000000000000000000000000000000000000000110
```

### 9.2 park_internal 计算超时

```
next_expiration_time():
  Level 0 的 slot[0] 有定时器（sleep(0ms)）
  → next_wake = 0ms（立即到期）

duration = tick_to_duration(0 - now) = 0
→ park.park_timeout(rt_handle, Duration::ZERO)
→ epoll_wait(timeout=0)  ← 立即返回
→ process_at_time(now=0)
```

### 9.3 process_at_time 触发 sleep(0ms)

```
process_at_time(now=0):
  wheel.poll(0):
    Level 0, slot[0] 到期
    entry.fire(Ok(())) → waker
  waker_list.push(waker)
  waker_list.wake_all()
  → 1 个任务被唤醒，重新入队
```

### 9.4 时间推进，批量触发

```
经过 10ms 后（epoll_wait 超时）：
  process_at_time(now=10):
    Level 0, slot[10] 到期
    → 1 个任务被唤醒

经过 64ms 后：
  Level 0 全部处理完
  Level 1, slot[1] 到期
  → 64 个定时器从 Level 1 迁移到 Level 0
  → 继续处理 Level 0

经过 4096ms 后：
  Level 1 全部处理完
  Level 2, slot[1] 到期
  → 约 410 个定时器从 Level 2 迁移到 Level 1
  → 继续级联处理
```

---

## 10 sleep 的完整生命周期

```mermaid
graph TD
    S1["tokio::time::sleep(10ms)"] --> S2["创建 Sleep Future\n内部是 TimerEntry\ndeadline = now + 10ms\nregistered = false"]
    S2 --> S3["sleep.await\n= TimerEntry::poll_elapsed(cx)"]
    S3 --> S4["首次 poll:\n  add_entry(self)\n  插入时间轮 Level 0 slot[10]\n  waker = cx.waker().clone()\n  返回 Poll::Pending"]
    S4 --> S5["任务挂起\n等待 10ms"]
    S5 --> S6["park_internal:\n  next_wake = 10ms\n  epoll_wait(10ms)"]
    S6 --> S7["10ms 后 epoll_wait 超时返回\nprocess_at_time(now=10):\n  Level 0 slot[10] 到期\n  entry.fire(Ok(()))\n  waker.wake_by_val()"]
    S7 --> S8["任务重新入队\nWorker poll 任务"]
    S8 --> S9["TimerEntry::poll_elapsed(cx)\n  is_elapsed()? → Yes\n  返回 Poll::Ready(Ok(()))"]
    S9 --> S10["sleep 完成\n继续执行后续代码"]
```

---

## 11 与 epoll 的协作

```mermaid
graph TD
    subgraph PARK["park_internal 的两种情况"]
        P1["有定时器到期:\n  duration = min(next_timer, user_limit)\n  epoll_wait(duration)\n  → 超时后处理定时器"]
        P2["无定时器:\n  epoll_wait(无限)\n  → 等待 I/O 事件"]
        P3["有 I/O 事件:\n  epoll_wait 提前返回\n  处理 I/O 事件\n  再处理定时器（若有到期）"]
    end
```

**关键优化**：Tokio 不使用 `timerfd` 或 `SIGALRM` 来实现定时器，而是直接将 `epoll_wait` 的超时时间设置为下一个定时器的到期时间。这样：
- 减少了一个 fd（无需 timerfd）
- 减少了一次系统调用（无需 `timerfd_settime`）
- I/O 事件和定时器事件在同一个 `epoll_wait` 中处理

---

## 12 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `Wheel` 结构体 | `runtime/time/wheel/mod.rs:22-40` |
| `NUM_LEVELS = 6` | `runtime/time/wheel/mod.rs:45` |
| `MAX_DURATION` | `runtime/time/wheel/mod.rs:48` |
| `level_for` | `runtime/time/wheel/mod.rs:285-293` |
| `Level` 结构体 | `runtime/time/wheel/level.rs:6-20` |
| `Level::next_occupied_slot` | `runtime/time/wheel/level.rs:49-80` |
| `TimerEntry` 结构体 | `runtime/time/entry.rs:287-309` |
| `TimerEntry::poll_elapsed` | `runtime/time/entry.rs:598-640` |
| `Driver::park_internal` | `runtime/time/mod.rs:213-256` |
| `Driver::process_at_time` | `runtime/time/mod.rs:296-337` |
| `Wheel::poll` | `runtime/time/wheel/mod.rs:100-170` |
| `Wheel::next_expiration_time` | `runtime/time/wheel/mod.rs:197-225` |
