use crate::runtime::scheduler::driver;
use crate::runtime::time_alt::cancellation_queue::{Receiver, Sender};
use crate::runtime::time_alt::{EntryHandle, RegistrationQueue, WakeQueue, Wheel};
use std::time::Duration;

/// ## 合并两个可选 park 时长
///
/// 返回两者中更短的那个；`None` 表示对应来源没有时间约束。
pub(crate) fn min_duration(a: Option<Duration>, b: Option<Duration>) -> Option<Duration> {
    match (a, b) {
        (Some(dur_a), Some(dur_b)) => Some(std::cmp::min(dur_a, dur_b)),
        (Some(dur_a), None) => Some(dur_a),
        (None, Some(dur_b)) => Some(dur_b),
        (None, None) => None,
    }
}

/// ## 处理本地注册队列
///
/// 本地 timer 首次 poll 时只进入 [`RegistrationQueue`]。在 driver park 前，
/// 调度器调用这里把条目转移到真实目的地：
///
/// - deadline 已经过期：直接进入 [`WakeQueue`]。
/// - deadline 仍在未来：插入 [`Wheel`]，并登记取消队列发送端。
pub(crate) fn process_registration_queue(
    registration_queue: &mut RegistrationQueue,
    wheel: &mut Wheel,
    tx: &Sender,
    wake_queue: &mut WakeQueue,
) {
    while let Some(hdl) = registration_queue.pop_front() {
        if hdl.deadline() <= wheel.elapsed() {
            // 条目已经从注册队列弹出，`extra_pointers` 空闲，可交给唤醒队列。
            unsafe {
                wake_queue.push_front(hdl);
            }
        } else {
            // Safety: 条目尚未注册到任何时间轮，`extra_pointers` 空闲。
            unsafe {
                wheel.insert(hdl, tx.clone());
            }
        }
    }
}

/// ## 插入远程注入的 timer
///
/// 跨 runtime 上下文或非 worker 线程注册 timer 时，会先进入调度器的远程注入队列。
/// 本函数在本地 driver turn 中接手这些条目，并按当前 `elapsed` 分流到唤醒队列或时间轮。
pub(crate) fn insert_inject_timers(
    wheel: &mut Wheel,
    tx: &Sender,
    inject: Vec<EntryHandle>,
    wake_queue: &mut WakeQueue,
) {
    for hdl in inject {
        if hdl.deadline() <= wheel.elapsed() {
            // 远程条目尚未入轮；若已经过期，直接进入本 turn 的唤醒批次。
            unsafe {
                wake_queue.push_front(hdl);
            }
        } else {
            // Safety: 远程注入条目尚未注册到任何时间轮。
            unsafe {
                wheel.insert(hdl, tx.clone());
            }
        }
    }
}

/// ## 从时间轮移除已取消 timer
///
/// `Timer::drop` 不直接碰时间轮，而是把条目发送到取消队列。driver 拥有时间轮的独占
/// 访问权，因此在这里批量接收取消请求并安全摘除尚未过期的条目。
pub(crate) fn remove_cancelled_timers(wheel: &mut Wheel, rx: &mut Receiver) {
    for hdl in rx.recv_all() {
        debug_assert!(hdl.is_cancelled());

        if hdl.deadline() > wheel.elapsed() {
            // Safety: cancel_tx 只在插入本地 wheel 时登记，因此条目属于这个 wheel。
            unsafe {
                wheel.remove(hdl);
            }
        }
    }
}

/// ## 计算下一次需要唤醒 driver 的时长
///
/// 时间轮内部保存 tick；这里把最早过期 tick 转回 `Duration`，供 scheduler 决定
/// 本次最多可以 park 多久。
pub(crate) fn next_expiration_time(wheel: &Wheel, drv_hdl: &driver::Handle) -> Option<Duration> {
    drv_hdl.with_time(|maybe_time_hdl| {
        let Some(time_hdl) = maybe_time_hdl else {
            // 没启用 time driver 时没有 timer 需要驱动。
            return None;
        };

        let clock = drv_hdl.clock();
        let time_source = time_hdl.time_source();

        wheel.next_expiration_time().map(|tick| {
            let now = time_source.now(clock);
            time_source.tick_to_duration(tick.saturating_sub(now))
        })
    })
}

#[cfg(feature = "test-util")]
/// ## 测试时 park 前自动推进预检查
///
/// 当 mock clock 可以自动推进且本次 park 有明确时长时，返回 `true` 提醒外层不要真的阻塞。
pub(crate) fn pre_auto_advance(drv_hdl: &driver::Handle, duration: Option<Duration>) -> bool {
    drv_hdl.with_time(|maybe_time_hdl| {
        if maybe_time_hdl.is_none() {
            // 没启用 time driver 时没有自动推进工作。
            return false;
        }

        if duration.is_some() {
            let clock = drv_hdl.clock();
            if clock.can_auto_advance() {
                return true;
            }

            false
        } else {
            false
        }
    })
}

/// ## 处理已经过期的 timer
///
/// 读取当前 clock 对应的 tick，把时间轮推进到该时间点，并把所有到期条目转移到
/// `wake_queue`。真正调用 waker 由调用方在完成本 turn 状态更新后进行。
pub(crate) fn process_expired_timers(
    wheel: &mut Wheel,
    drv_hdl: &driver::Handle,
    wake_queue: &mut WakeQueue,
) {
    drv_hdl.with_time(|maybe_time_hdl| {
        let Some(time_hdl) = maybe_time_hdl else {
            // 没启用 time driver 时没有 timer 需要驱动。
            return;
        };

        let clock = drv_hdl.clock();
        let time_source = time_hdl.time_source();

        let now = time_source.now(clock);
        time_hdl.process_at_time_alt(wheel, now, wake_queue);
    });
}

/// ## 关闭本地 timer 状态
///
/// shutdown 时需要同时处理三类条目：
///
/// 1. 已取消且仍在时间轮中的条目，先从 wheel 摘除。
/// 2. 仍在 wheel 中的条目，交给 time driver 的 shutdown 路径统一唤醒/清理。
/// 3. 尚未注册进 wheel 的远程注入条目，过滤掉已取消项后直接唤醒。
pub(crate) fn shutdown_local_timers(
    wheel: &mut Wheel,
    rx: &mut Receiver,
    inject: Vec<EntryHandle>,
    drv_hdl: &driver::Handle,
) {
    drv_hdl.with_time(|maybe_time_hdl| {
        let Some(time_hdl) = maybe_time_hdl else {
            // 没启用 time driver 时没有 timer 需要关闭。
            return;
        };

        remove_cancelled_timers(wheel, rx);
        time_hdl.shutdown_alt(wheel);

        let mut wake_queue = WakeQueue::new();
        // 远程注入但尚未进 wheel 的 timer 没有其他 owner 会唤醒它们，这里直接收口。
        for hdl in inject.into_iter().filter(|hdl| !hdl.is_cancelled()) {
            unsafe {
                wake_queue.push_front(hdl);
            }
        }

        wake_queue.wake_all();
    });
}

#[cfg(feature = "test-util")]
/// ## 测试时 park 后自动推进 clock
///
/// 如果本轮 park 没有被 timer 唤醒打断，就把 mock clock 推进实际 park 的时长。
pub(crate) fn post_auto_advance(drv_hdl: &driver::Handle, duration: Option<Duration>) {
    drv_hdl.with_time(|maybe_time_hdl| {
        let Some(time_hdl) = maybe_time_hdl else {
            // 没启用 time driver 时没有自动推进工作。
            return;
        };

        if let Some(park_duration) = duration {
            let clock = drv_hdl.clock();
            if clock.can_auto_advance() && !time_hdl.did_wake() {
                if let Err(msg) = clock.advance(park_duration) {
                    panic!("{msg}");
                }
            }
        }
    })
}

#[cfg(not(feature = "test-util"))]
/// ## 非测试构建的自动推进预检查
///
/// 生产构建不启用 mock clock 自动推进，因此恒为 `false`。
pub(crate) fn pre_auto_advance(_drv_hdl: &driver::Handle, _duration: Option<Duration>) -> bool {
    false
}

#[cfg(not(feature = "test-util"))]
/// ## 非测试构建的 park 后自动推进
///
/// 生产构建没有需要执行的自动推进逻辑。
pub(crate) fn post_auto_advance(_drv_hdl: &driver::Handle, _duration: Option<Duration>) {
    // 非 test-util 构建中无操作。
}
