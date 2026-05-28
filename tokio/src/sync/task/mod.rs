//! Thread-safe task notification primitives.
//!
//! # 实现说明
//!
//! 当前模块提供 `AtomicWaker`，用于把“状态已经变化”和“任务 waker 已注册”
//! 这两个跨线程事件连接起来。调用者应先注册 waker，再检查共享状态；生产者更新共享状态后再调用
//! `wake`。

mod atomic_waker;
pub(crate) use self::atomic_waker::AtomicWaker;
