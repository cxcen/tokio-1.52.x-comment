#![cfg_attr(not(feature = "rt"), allow(dead_code))]

//! Unix process driver（进程驱动器）。
//!
//! # 职责
//!
//! 该层把 signal driver 和 Unix orphan process 清理逻辑串起来。每次 runtime
//! park 返回后，都会顺带尝试回收全局 orphan queue 中已退出的子进程。

use crate::process::unix::GlobalOrphanQueue;
use crate::runtime::driver;
use crate::runtime::signal::{Driver as SignalDriver, Handle as SignalHandle};

use std::time::Duration;

/// 负责在 Unix 平台清理 orphaned child process。
#[derive(Debug)]
pub(crate) struct Driver {
    /// 底层 signal driver。
    ///
    /// process driver 依赖 signal driver 的 self-pipe 唤醒机制；收到信号后先让
    /// signal driver 广播，再回收 orphan queue。
    park: SignalDriver,

    /// 注册/检查 signal driver 存活状态的 handle。
    ///
    /// `GlobalOrphanQueue::reap_orphans` 需要它来确认 signal driver 仍可用于
    /// 后续 `SIGCHLD` 相关注册。
    signal_handle: SignalHandle,
}

// ===== impl Driver =====

impl Driver {
    /// 创建 process driver，并缓存对应的 signal handle。
    pub(crate) fn new(park: SignalDriver) -> Self {
        let signal_handle = park.handle();

        Self {
            park,
            signal_handle,
        }
    }

    /// park 直到外部事件到达，然后回收已经退出的 orphan child process。
    pub(crate) fn park(&mut self, handle: &driver::Handle) {
        self.park.park(handle);
        GlobalOrphanQueue::reap_orphans(&self.signal_handle);
    }

    /// 带超时 park，并在返回后执行与 `park` 相同的 orphan 回收。
    pub(crate) fn park_timeout(&mut self, handle: &driver::Handle, duration: Duration) {
        self.park.park_timeout(handle, duration);
        GlobalOrphanQueue::reap_orphans(&self.signal_handle);
    }

    /// 关闭底层 signal driver。
    ///
    /// orphan queue 的全局状态不在这里释放；这里的职责只跟随 runtime driver
    /// shutdown 路径关闭当前 driver stack。
    pub(crate) fn shutdown(&mut self, handle: &driver::Handle) {
        self.park.shutdown(handle);
    }
}
