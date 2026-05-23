# Tokio 端到端流程深入分析 — Timer 驱动

## 层级时间轮

### 结构设计

源码 `tokio/src/runtime/time/wheel/mod.rs`：

```rust
pub(crate) struct Wheel {
    elapsed: u64,                    // 自启动以来经过的毫秒数
    levels: Box<[Level; NUM_LEVELS]>, // 6 级时间轮
    pending: EntryList,              // 待触发的 entries
}

const NUM_LEVELS: usize = 6;
const MAX_DURATION: u64 = (1 << (6 * NUM_LEVELS)) - 1;  // ≈ 2 年
```

### 6 级时间轮

每级 64 个 slot，总共覆盖约 2 年的时间范围：

```mermaid
graph TD
    subgraph SG_Tokio6级时["Tokio 6 级时间轮"]
        L0["Level 0: 64 slots × 1ms = 64ms 范围<br/>精度：1ms"]
        L1["Level 1: 64 slots × 64ms ≈ 4s 范围<br/>精度：64ms"]
        L2["Level 2: 64 slots × 4s ≈ 4min 范围<br/>精度：~4s"]
        L3["Level 3: 64 slots × 4min ≈ 4hr 范围<br/>精度：~4min"]
        L4["Level 4: 64 slots × 4hr ≈ 12day 范围<br/>精度：~4hr"]
        L5["Level 5: 64 slots × 12day ≈ 2yr 范围<br/>精度：~12day"]
    end
    
    L0 --> L1 --> L2 --> L3 --> L4 --> L5
```

### 插入与降级

```mermaid
flowchart TD
    INSERT["插入 timer: deadline = now + 500ms"] --> CALC["计算 level:<br/>500ms / 1ms = 500<br/>500 > 64 → 不在 Level 0"]
    CALC --> L1_CHECK["500ms / 64ms ≈ 7<br/>7 < 64 → 插入 Level 1, slot 7"]
    
    subgraph SG_时间推进时的降级["时间推进时的降级"]
        ADVANCE["elapsed 推进到 Level 1 slot 7 的范围"]
        ADVANCE --> CASCADE["将 slot 7 中的 entries 降级到 Level 0"]
        CASCADE --> PRECISE["在 Level 0 中精确定位到 1ms slot"]
        PRECISE --> FIRE["elapsed 到达 → 触发 timer"]
    end
```

## Timer 与 epoll_wait 的协作

### 核心设计：无额外系统调用

Tokio 的 Timer 不使用 Linux 的 `timerfd_create` 或 `timer_create`。它利用 `epoll_wait` 的 timeout 参数实现定时：

```mermaid
sequenceDiagram
    participant TimeDriver as Time Driver
    participant Wheel as 时间轮
    participant IODriver as I/O Driver
    participant Kernel as Linux Kernel

    TimeDriver->>Wheel: next_expiration() → 计算最近到期时间
    Wheel-->>TimeDriver: next_wake = 100ms 后
    TimeDriver->>TimeDriver: timeout = min(next_wake - now, max_wait)
    TimeDriver->>IODriver: park_timeout(timeout=100ms)
    IODriver->>Kernel: epoll_wait(epoll_fd, events, 1024, 100)
    
    alt I/O 事件先到达（50ms 后）
        Kernel-->>IODriver: 返回 I/O 事件
        IODriver-->>TimeDriver: 返回
        TimeDriver->>Wheel: process_at_time(now)
        Note over Wheel: 50ms 未超过 100ms, timer 未到期
    else timeout 到期（100ms 后）
        Kernel-->>IODriver: 返回 0 个事件（超时）
        IODriver-->>TimeDriver: 返回
        TimeDriver->>Wheel: process_at_time(now)
        Wheel->>Wheel: poll() → expired entries
        Wheel-->>TimeDriver: 到期的 TimerEntry 列表
        TimeDriver->>TimeDriver: 对每个 entry 调用 waker.wake()
    end
```

### Linux 内核 epoll_wait 的超时实现

```c
// fs/eventpoll.c - ep_poll()
static int ep_poll(struct eventpoll *ep, struct epoll_event *events,
                   int maxevents, struct timespec64 *timeout) {
    
    if (list_empty(&ep->rdllist)) {
        // 就绪链表为空，需要等待
        init_wait(&wait);
        __add_wait_queue_exclusive(&ep->wq, &wait);
        
        for (;;) {
            set_current_state(TASK_INTERRUPTIBLE);
            
            // 检查是否有事件到达
            if (!list_empty(&ep->rdllist) || timed_out)
                break;
            
            // 使用高精度定时器睡眠
            // 这里是 Tokio timer 精度的来源
            timed_out = !schedule_hrtimeout_range(timeout, 0, HRTIMER_MODE_ABS);
        }
        
        __remove_wait_queue(&ep->wq, &wait);
        set_current_state(TASK_RUNNING);
    }
    
    // 将就绪事件拷贝到用户空间
    return ep_send_events(ep, events, maxevents);
}
```

`schedule_hrtimeout_range` 使用内核的高精度定时器（hrtimer），精度可达纳秒级（取决于硬件）。

## tokio::time::sleep 流程

### 完整流程

```mermaid
sequenceDiagram
    participant User as 用户代码
    participant Sleep as Sleep future
    participant Entry as TimerEntry
    participant Handle as time::Handle
    participant Wheel as Wheel
    participant Driver as Time Driver
    participant IO as I/O Driver

    User->>Sleep: tokio::time::sleep(Duration::from_millis(100))
    Sleep->>Entry: 创建 TimerEntry(deadline)
    
    Note over User: 第一次 poll
    User->>Sleep: sleep.await (poll)
    Sleep->>Handle: register timer entry
    Handle->>Wheel: wheel.insert(entry)
    Wheel->>Wheel: 计算 level 和 slot, 插入链表
    Sleep-->>User: Poll::Pending
    
    Note over Driver: Worker park 时
    Driver->>Wheel: next_expiration()
    Wheel-->>Driver: Some(100ms)
    Driver->>IO: park_timeout(100ms)
    IO->>IO: epoll_wait(timeout=100ms)
    
    Note over IO: 100ms 后超时返回
    IO-->>Driver: 返回
    Driver->>Wheel: process_at_time(now)
    Wheel->>Wheel: poll() 收集到期 entries
    Wheel-->>Driver: expired entries
    Driver->>Entry: fire(Ok(())) 设置结果
    Driver->>Entry: waker.wake()
    
    Note over User: Task 被重新调度
    User->>Sleep: sleep.await (poll again)
    Sleep->>Entry: check result
    Entry-->>Sleep: Ok(())
    Sleep-->>User: Poll::Ready(())
```

### Timer 精度分析

| 因素 | 影响 |
|------|------|
| 时间轮精度 | Level 0 = 1ms（最小粒度） |
| epoll_wait 精度 | 取决于内核 hrtimer，通常 < 1ms |
| Worker 繁忙 | 如果 worker 在执行任务，timer 处理会延迟到下次 maintenance |
| event_interval | 默认 61 ticks 检查一次 driver |

实际精度：通常在 1-2ms 内，极端情况下（worker 繁忙）可能延迟到 `event_interval` 个 task poll 周期。

## Timer 取消

当 `Sleep` future 被 drop 时（例如 `tokio::select!` 中另一个分支先完成）：

```rust
impl Drop for Sleep {
    fn drop(&mut self) {
        // 从时间轮中移除 entry
        self.entry.cancel();
    }
}
```

取消是 O(1) 操作——直接从链表中移除。
