//! 时间追踪相关的补充工具。
//!
//! 本模块在 Tokio 自带的定时原语之外，提供用于「在一段时间之后执行某些逻辑」
//! 的额外工具。目前仅有一个：
//!
//! * `DelayQueue`：一个延迟队列。元素携带各自的到期时刻被插入，只有当对应的
//!   延迟到期之后，元素才会被取回。
//!
//! 该类型依赖 Tokio 的定时器驱动，因此必须在 `Runtime` 上下文中使用（即定时器
//! 驱动已经启动），否则底层的 `Sleep` 无法被注册到时间轮上。

use std::time::Duration;

mod wheel;

pub mod delay_queue;

// 重新导出 `FutureExt`，以避免对外造成破坏性变更（保持历史路径可用）。
#[doc(inline)]
pub use crate::future::FutureExt;

#[doc(inline)]
pub use delay_queue::DelayQueue;

// ===== 内部工具 =====

/// 毫秒换算时的舍入方向。
///
/// 在把 `Duration` 折算成时间轮使用的毫秒刻度时，向上还是向下取整会影响到期
/// 行为：插入截止时刻通常向上取整（`Up`），保证不会比用户期望的时间更早触发；
/// 而读取已流逝时间通常向下取整（`Down`）。
enum Round {
    Up,
    Down,
}

/// 将 `Duration` 换算为毫秒，按 `round` 指定的方向取整，并在溢出时饱和到
/// `u64::MAX`。
///
/// 饱和是安全的：`u64::MAX` 毫秒相当于若干百万年，远超任何现实中的延迟需求，
/// 因此截断不会造成可观察到的错误。
#[inline]
fn ms(duration: Duration, round: Round) -> u64 {
    const NANOS_PER_MILLI: u32 = 1_000_000;
    const MILLIS_PER_SEC: u64 = 1_000;

    // 计算亚秒部分对应的毫秒数：
    // - `Up`：把不足 1 毫秒的纳秒余数也进位为 1 毫秒，确保到期不会提前。
    // - `Down`：直接丢弃不足 1 毫秒的部分。
    let millis = match round {
        Round::Up => (duration.subsec_nanos() + NANOS_PER_MILLI - 1) / NANOS_PER_MILLI,
        Round::Down => duration.subsec_millis(),
    };

    duration
        .as_secs()
        .saturating_mul(MILLIS_PER_SEC)
        .saturating_add(u64::from(millis))
}
