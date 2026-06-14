use crate::loom::sync::Mutex;
use crate::sync::watch;
#[cfg(all(tokio_unstable, feature = "tracing"))]
use crate::util::trace;

/// barrier 允许多个 task 同步某项计算的开始。
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// use tokio::sync::Barrier;
/// use std::sync::Arc;
///
/// let mut handles = Vec::with_capacity(10);
/// let barrier = Arc::new(Barrier::new(10));
/// for _ in 0..10 {
///     let c = barrier.clone();
///     // 相同消息会一起打印。
///     // 不会看到任何交错输出。
///     handles.push(tokio::spawn(async move {
///         println!("before wait");
///         let wait_result = c.wait().await;
///         println!("after wait");
///         wait_result
///     }));
/// }
///
/// // 直到所有 "after wait" 消息都打印后才会 resolve。
/// let mut num_leaders = 0;
/// for handle in handles {
///     let wait_result = handle.await.unwrap();
///     if wait_result.is_leader() {
///         num_leaders += 1;
///     }
/// }
///
/// // 恰好有一个 barrier 会作为 "leader" resolve。
/// assert_eq!(num_leaders, 1);
/// # }
/// ```
#[derive(Debug)]
pub struct Barrier {
    /// 保护当前 barrier generation 的同步状态。
    ///
    /// 临界区不 `.await`，因此使用 loom/std 同步互斥锁即可。
    state: Mutex<BarrierState>,

    /// 每个等待者 clone 一份 receiver，通过 generation 变化观察本轮 barrier 已完成。
    wait: watch::Receiver<usize>,

    /// 每一代需要到达的任务数量；`0` 会在构造时规范化为 `1`。
    n: usize,
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    resource_span: tracing::Span,
}

#[derive(Debug)]
struct BarrierState {
    /// 通过 `watch` 广播 generation 完成事件。
    waker: watch::Sender<usize>,
    /// 当前 generation 已到达的任务数。
    arrived: usize,
    /// 单调递增的代数，用于区分可复用 barrier 的不同轮次。
    generation: usize,
}

impl Barrier {
    /// 创建一个可以阻塞给定数量 task 的新 barrier。
    ///
    /// barrier 会阻塞调用 [`Barrier::wait`] 的 `n - 1` 个 task；当第 `n` 个 task
    /// 调用 `wait` 时，会一次性唤醒所有 task。
    #[track_caller]
    pub fn new(mut n: usize) -> Barrier {
        let (waker, wait) = crate::sync::watch::channel(0);

        if n == 0 {
            // # `n == 0` 的兼容语义
            //
            // `std::sync::Barrier` 会把 0 当作 1 处理；这里沿用该行为，让每次
            // `wait()` 都立即完成。
            n = 1;
        }

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let resource_span = {
            let location = std::panic::Location::caller();
            let resource_span = tracing::trace_span!(
                parent: None,
                "runtime.resource",
                concrete_type = "Barrier",
                kind = "Sync",
                loc.file = location.file(),
                loc.line = location.line(),
                loc.col = location.column(),
            );

            resource_span.in_scope(|| {
                tracing::trace!(
                    target: "runtime::resource::state_update",
                    size = n,
                );

                tracing::trace!(
                    target: "runtime::resource::state_update",
                    arrived = 0,
                )
            });
            resource_span
        };

        Barrier {
            state: Mutex::new(BarrierState {
                waker,
                arrived: 0,
                generation: 1,
            }),
            n,
            wait,
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span,
        }
    }

    /// 直到所有 task 都在这里 rendezvous 后才会 resolve。
    ///
    /// 所有 task rendezvous 一次后，barrier 可以重复使用，并可持续使用。
    ///
    /// 某一个任意 future 从该函数返回时，会收到一个从 [`BarrierWaitResult::is_leader`]
    /// 返回 `true` 的 [`BarrierWaitResult`]；其他所有 task 会收到一个从 `is_leader`
    /// 返回 `false` 的结果。
    ///
    /// # 取消安全性
    ///
    /// 此方法不是 cancel safe。
    pub async fn wait(&self) -> BarrierWaitResult {
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        return trace::async_op(
            || self.wait_internal(),
            self.resource_span.clone(),
            "Barrier::wait",
            "poll",
            false,
        )
        .await;

        #[cfg(any(not(tokio_unstable), not(feature = "tracing")))]
        return self.wait_internal().await;
    }
    async fn wait_internal(&self) -> BarrierWaitResult {
        crate::trace::async_trace_leaf().await;

        // # 锁范围
        //
        // 这里使用同步锁是安全的：临界区只更新计数和 generation，不包含 `.await`。
        // 额外作用域用于让编译器确认锁守卫不会跨越后续的等待点。
        let generation = {
            let mut state = self.state.lock();
            let generation = state.generation;
            state.arrived += 1;
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            tracing::trace!(
                target: "runtime::resource::state_update",
                arrived = 1,
                arrived.op = "add",
            );
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            tracing::trace!(
                target: "runtime::resource::async_op::state_update",
                arrived = true,
            );
            if state.arrived == self.n {
                #[cfg(all(tokio_unstable, feature = "tracing"))]
                tracing::trace!(
                    target: "runtime::resource::async_op::state_update",
                    is_leader = true,
                );
                // 本任务是这一代的最后到达者，也是 leader：
                //
                // - 先发送当前 generation，唤醒其他等待者。
                // - 再重置计数并推进 generation，让 barrier 可进入下一轮。
                state
                    .waker
                    .send(state.generation)
                    .expect("there is at least one receiver");
                state.arrived = 0;
                state.generation += 1;
                return BarrierWaitResult(true);
            }

            generation
        };

        // 非 leader 等待本轮 generation 被 leader 发布。
        let mut wait = self.wait.clone();

        loop {
            let _ = wait.changed().await;

            // 新 clone 的 receiver 第一次可能立刻看到历史值，因此必须比较 generation，
            // 只在观察到本轮或更新一轮完成时退出。
            if *wait.borrow() >= generation {
                break;
            }
        }

        BarrierWaitResult(false)
    }
}

/// 当 `Barrier` 中的所有 task 已经 rendezvous 时，`wait` 会返回 `BarrierWaitResult`。
#[derive(Debug, Clone)]
pub struct BarrierWaitResult(bool);

impl BarrierWaitResult {
    /// 如果此 task 是本次 wait 的 "leader task"，则返回 `true`。
    ///
    /// 只有一个 task 会从其结果中得到 `true`，其他所有 task 都会得到 `false`。
    pub fn is_leader(&self) -> bool {
        self.0
    }
}
