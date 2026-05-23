# 15 大量任务调度流程 — 30 时间工具：Interval 与 Timeout

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 `tokio::time::Interval`、`Timeout`、`sleep_until` 的实现：它们如何复用 `Sleep`（`TimerEntry`）、`MissedTickBehavior` 的三种策略、`Timeout` 的 coop budget 交互，以及 1000 个定时任务的时间轮分布。

---

## 1 时间工具的层次结构

```mermaid
graph TD
    subgraph USER["用户 API"]
        SLEEP["tokio::time::sleep(d)\n= Sleep { TimerEntry }"]
        SLEEP_UNTIL["tokio::time::sleep_until(t)\n= Sleep { TimerEntry }"]
        INTERVAL["tokio::time::interval(d)\n= Interval { delay: Pin(Box(Sleep)) }"]
        TIMEOUT["tokio::time::timeout(d, f)\n= Timeout { value: F, delay: Sleep }"]
    end

    subgraph CORE["核心层"]
        TIMER_ENTRY["TimerEntry\n  driver: Handle\n  inner: Option(TimerShared)\n  deadline: Instant\n  registered: bool"]
    end

    subgraph WHEEL["时间轮"]
        WHEEL_STRUCT["Wheel\n  6 级时间轮\n  elapsed: u64 (ms)"]
    end

    SLEEP --> TIMER_ENTRY
    SLEEP_UNTIL --> TIMER_ENTRY
    INTERVAL -->|"内部持有"| SLEEP
    TIMEOUT -->|"内部持有"| SLEEP
    TIMER_ENTRY --> WHEEL_STRUCT
```

**关键设计**：所有时间工具最终都通过 `TimerEntry`（即 `Sleep` Future）与时间轮交互。`Interval` 和 `Timeout` 只是在 `Sleep` 之上的薄封装。

---

## 2 Interval：周期性定时器

源码：`tokio/src/time/interval.rs:392-404`

```rust
pub struct Interval {
    delay: Pin<Box<Sleep>>,      // 下一次 tick 的 Sleep Future
    period: Duration,            // 周期
    missed_tick_behavior: MissedTickBehavior,
}
```

### 2.1 poll_tick：核心逻辑

源码：`interval.rs:462-520`

```mermaid
graph TD
    PT["Interval::poll_tick(cx)"] --> PollDelay["delay.poll(cx)\n等待下一次 tick"]
    PollDelay -->|"Pending"| RetPending["返回 Poll::Pending"]
    PollDelay -->|"Ready (tick 到期)"| CalcNext["计算下一次 deadline\n根据 MissedTickBehavior"]
    CalcNext --> ResetDelay["delay.reset(next_deadline)\n重置 Sleep 到下一次 deadline"]
    ResetDelay --> RetReady["返回 Poll::Ready(now)"]
```

### 2.2 MissedTickBehavior：三种策略

```mermaid
graph TD
    subgraph BURST["Burst（默认）\n补偿所有错过的 tick"]
        B1["period=100ms\n上次 tick: t=0\n当前时间: t=350ms（错过 3 次）"]
        B2["立即触发 t=100ms 的 tick"]
        B3["立即触发 t=200ms 的 tick"]
        B4["立即触发 t=300ms 的 tick"]
        B5["正常触发 t=400ms 的 tick"]
        B1 --> B2 --> B3 --> B4 --> B5
    end

    subgraph DELAY["Delay\n从当前时间重新开始"]
        D1["period=100ms\n上次 tick: t=0\n当前时间: t=350ms（错过 3 次）"]
        D2["下一次 tick: t=350+100=450ms\n（从当前时间 + period）"]
        D1 --> D2
    end

    subgraph SKIP["Skip\n跳过错过的 tick，对齐到下一个周期"]
        S1["period=100ms\n上次 tick: t=0\n当前时间: t=350ms（错过 3 次）"]
        S2["下一次 tick: t=400ms\n（下一个对齐的周期点）"]
        S1 --> S2
    end
```

**源码实现**（`interval.rs:339-365`）：

```rust
impl MissedTickBehavior {
    fn next_timeout(&self, timeout: Instant, now: Instant, period: Duration) -> Instant {
        match self {
            Self::Burst => timeout + period,  // 从上次 deadline 推进一个 period
            Self::Delay => now + period,       // 从当前时间推进一个 period
            Self::Skip => {
                // 找到下一个对齐的周期点
                let missed = (now - timeout).as_nanos() / period.as_nanos();
                timeout + period * (missed as u32 + 1)
            }
        }
    }
}
```

### 2.3 Interval 的时间轮交互

```
interval(100ms) 的生命周期：

创建时：
  delay = sleep_until(now + 100ms)
  → TimerEntry 插入时间轮 Level 0 slot[100]

第 1 次 tick()：
  delay.poll() → Pending（100ms 未到）
  100ms 后 epoll_wait 超时
  process_at_time(100): Level 0 slot[100] 到期
  delay.poll() → Ready
  next = 100ms + 100ms = 200ms
  delay.reset(200ms)
  → TimerEntry 从 slot[100] 移除，插入 slot[200]

第 2 次 tick()：
  delay.poll() → Pending（200ms 未到）
  ...
```

---

## 3 Timeout：为 Future 添加超时

源码：`tokio/src/time/timeout.rs:176-222`

```rust
pub struct Timeout<T> {
    value: T,      // 被包装的 Future
    delay: Sleep,  // 超时计时器
}

impl<T: Future> Future for Timeout<T> {
    type Output = Result<T::Output, Elapsed>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let me = self.project();
        let had_budget_before = coop::has_budget_remaining();

        // 先 poll 被包装的 Future
        if let Poll::Ready(v) = me.value.poll(cx) {
            return Poll::Ready(Ok(v));
        }

        // 再 poll 超时计时器
        poll_delay(had_budget_before, me.delay, cx).map(Err)
    }
}
```

### 3.1 coop budget 交互

`poll_delay` 中有一个特殊的 coop 处理：

```rust
fn poll_delay(had_budget_before: bool, delay: Pin<&mut Sleep>, cx: &mut Context<'_>)
    -> Poll<Elapsed>
{
    let delay_poll = || match delay.poll(cx) {
        Poll::Ready(()) => Poll::Ready(Elapsed::new()),
        Poll::Pending => Poll::Pending,
    };

    let has_budget_now = coop::has_budget_remaining();

    if let (true, false) = (had_budget_before, has_budget_now) {
        // 被包装的 Future 耗尽了 budget（返回 Pending 是因为 budget 耗尽，不是真正挂起）
        // 此时不应该 poll 超时计时器，因为 Future 还没有真正挂起
        // 直接返回 Pending，让任务重新调度
        cx.waker().wake_by_ref();
        return Poll::Pending;
    }

    delay_poll()
}
```

**为什么需要这个处理？**

```
场景：被包装的 Future 在 coop budget 耗尽时返回 Pending
  had_budget_before = true（poll 前有 budget）
  has_budget_now = false（poll 后 budget 耗尽）
  → Future 是因为 budget 耗尽而返回 Pending，不是真正挂起
  → 不应该 poll 超时计时器（超时还没到）
  → 直接 wake_by_ref()，让任务重新调度继续执行 Future
```

### 3.2 Timeout 的时间轮交互

```mermaid
graph TD
    TO["timeout(5s, async_op())"] --> CreateSleep["delay = sleep(5s)\n→ TimerEntry 插入时间轮 Level 1"]
    CreateSleep --> PollValue["async_op().poll(cx)"]
    PollValue -->|"Ready(v)"| RetOk["返回 Ok(v)\nTimerEntry::drop() 从时间轮移除"]
    PollValue -->|"Pending"| PollDelay2["delay.poll(cx)"]
    PollDelay2 -->|"Pending (5s 未到)"| RetPending2["返回 Poll::Pending"]
    PollDelay2 -->|"Ready (5s 到期)"| RetErr["返回 Err(Elapsed)\nTimerEntry::drop() 从时间轮移除"]
```

---

## 4 sleep_until：绝对时间 sleep

```rust
pub fn sleep_until(deadline: Instant) -> Sleep {
    return Sleep::new_timeout(deadline, location!());
}

pub fn sleep(duration: Duration) -> Sleep {
    let deadline = Instant::now() + duration;
    sleep_until(deadline)
}
```

`sleep` 和 `sleep_until` 的区别只在于 deadline 的计算方式：
- `sleep(d)`：`deadline = now + d`（相对时间）
- `sleep_until(t)`：`deadline = t`（绝对时间）

两者都创建相同的 `Sleep` Future，内部是 `TimerEntry`。

---

## 5 数据结构变化：1000 个定时任务

### 5.1 场景：1000 个任务各自 sleep 不同时长

```rust
for i in 0..1000 {
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(i as u64)).await;
        // sleep(0ms), sleep(1ms), ..., sleep(999ms)
    });
}
```

### 5.2 时间轮分布

```
elapsed = 0ms 时的时间轮状态：

Level 0 (1ms/slot, 64ms 范围):
  slot[0]:  sleep(0ms)   ← 立即到期
  slot[1]:  sleep(1ms)
  slot[2]:  sleep(2ms)
  ...
  slot[63]: sleep(63ms)
  occupied: 0xFFFFFFFFFFFFFFFF (64 个槽全满)

Level 1 (64ms/slot, 4096ms 范围):
  slot[1]:  sleep(64ms)..sleep(127ms)   ← 64 个定时器
  slot[2]:  sleep(128ms)..sleep(191ms)  ← 64 个定时器
  ...
  slot[15]: sleep(960ms)..sleep(999ms)  ← 40 个定时器
  occupied: 0x000000000000FFFE (slot 1-15 有任务)

Level 2..5: 空（所有 sleep ≤ 999ms，在 Level 0-1 范围内）
```

### 5.3 时间推进过程

```
t=0ms:
  process_at_time(0): Level 0 slot[0] 到期
  → sleep(0ms) 的任务被唤醒
  park_internal: next_wake = 1ms
  epoll_wait(1ms)

t=1ms:
  process_at_time(1): Level 0 slot[1] 到期
  → sleep(1ms) 的任务被唤醒
  park_internal: next_wake = 2ms
  epoll_wait(1ms)

...（每 1ms 唤醒一个任务）...

t=63ms:
  process_at_time(63): Level 0 slot[63] 到期
  → sleep(63ms) 的任务被唤醒

t=64ms:
  process_at_time(64): Level 1 slot[1] 到期
  → 64 个定时器从 Level 1 迁移到 Level 0
  → Level 0 slot[0..63] 各有 1 个定时器
  → 继续处理 Level 0

...（每 1ms 唤醒一个任务）...

t=999ms:
  最后一个任务被唤醒
  时间轮清空
```

### 5.4 epoll_wait 超时的精确性

```
理想情况：每 1ms 一次 epoll_wait
实际情况：
  - OS 调度精度约 1-10ms（取决于 HZ 配置）
  - 若 epoll_wait(1ms) 实际等待了 2ms，则 t=1ms 和 t=2ms 的任务同时被唤醒
  - process_at_time(2) 会处理 slot[1] 和 slot[2] 的所有定时器
  - 两个任务都被唤醒，无丢失
```

---

## 6 Interval 的 1000 任务场景

```rust
// 1000 个任务，各自以不同频率 tick
for i in 1..=1000 {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(i as u64));
        loop {
            interval.tick().await;
            do_work(i);
        }
    });
}
```

**时间轮中的 Interval 分布**：

```
t=0ms 时（所有 Interval 的第一次 tick 立即完成）：
  所有 1000 个任务立即被唤醒（第一次 tick 不等待）

t=1ms 时：
  interval(1ms) 的任务被唤醒（第 2 次 tick）
  → 重置 delay 到 t=2ms

t=2ms 时：
  interval(1ms) 的任务被唤醒（第 3 次 tick）
  interval(2ms) 的任务被唤醒（第 2 次 tick）

...

稳定状态下的时间轮：
  Level 0: 约 64 个 Interval 的 delay（周期 ≤ 64ms）
  Level 1: 约 936 个 Interval 的 delay（周期 65ms-999ms）
  每次 epoll_wait 超时后，处理到期的 Interval，重置 delay 到下一个周期
```

---

## 7 Timeout 的 1000 任务场景

```rust
// 1000 个任务，各自有 5 秒超时
for i in 0..1000 {
    tokio::spawn(async move {
        match tokio::time::timeout(Duration::from_secs(5), do_io(i)).await {
            Ok(result) => handle_result(result),
            Err(_) => handle_timeout(i),
        }
    });
}
```

**时间轮中的 Timeout 分布**：

```
t=0ms 时：
  1000 个 Sleep(5s) 全部插入时间轮
  Level 2 (4096ms/slot): slot[1] 有 1000 个定时器
  （5000ms >> 12 = 1，所以都在 slot[1]）

t=5000ms 时：
  Level 2 slot[1] 到期
  → 1000 个定时器从 Level 2 迁移到 Level 1
  → Level 1 slot[~78]: 1000 个定时器（5000ms >> 6 = 78）
  → 继续迁移到 Level 0
  → 1000 个任务同时被唤醒（若 do_io 未完成）
```

**注意**：若 1000 个任务在 5 秒内完成，它们的 `Timeout` Future 被 drop，`TimerEntry::drop()` 会从时间轮中移除对应的定时器，时间轮不会在 5 秒时触发任何事件。

---

## 8 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `Interval` 结构体 | `time/interval.rs:392-404` |
| `Interval::poll_tick` | `time/interval.rs:462-520` |
| `MissedTickBehavior::next_timeout` | `time/interval.rs:339-365` |
| `MissedTickBehavior` 枚举 | `time/interval.rs:182-338` |
| `Timeout` 结构体 | `time/timeout.rs:176-182` |
| `Timeout::poll` | `time/timeout.rs:211-222` |
| `poll_delay` (coop 交互) | `time/timeout.rs:227-255` |
| `sleep` | `time/sleep.rs` |
| `sleep_until` | `time/sleep.rs` |
| `TimerEntry::poll_elapsed` | `runtime/time/entry.rs:598-640` |
