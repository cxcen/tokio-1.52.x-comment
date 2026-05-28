#![cfg_attr(not(feature = "rt"), allow(dead_code))]

//! Unix signal driver.
//!
//! # 驱动模型
//!
//! 信号处理器把事件写入全局 self-pipe，本 driver 把 pipe 的读取端注册到
//! I/O driver。runtime park 返回后，driver 会 drain pipe 并通过 signal
//! registry 广播给具体的 signal listener。

use crate::runtime::{driver, io};
use crate::signal::registry::globals;

use mio::net::UnixStream;
use std::io::{self as std_io, Read};
use std::sync::{Arc, Weak};
use std::time::Duration;

/// 负责接收 OS signal 唤醒并向 signal listener 分发通知。
///
/// # 依赖
///
/// 该 driver 依赖已启用的 I/O driver，因为 self-pipe 的可读事件需要通过
/// reactor 监听。
#[derive(Debug)]
pub(crate) struct Driver {
    /// 底层 I/O driver。
    ///
    /// `Driver::park` / `park_timeout` 先委托给它，再处理 signal pipe。
    io: io::Driver,

    /// 从 signal handler 接收唤醒事件的 pipe 读取端。
    receiver: UnixStream,

    /// driver 存活标记。
    ///
    /// driver 持有强引用，`Handle` 持有弱引用。注册 signal handler 前通过弱引用
    /// 判断 driver 是否仍然存在，避免对已经关闭的 runtime 继续注册。
    inner: Arc<()>,
}

#[derive(Debug, Default)]
pub(crate) struct Handle {
    /// 与 `Driver::inner` 配对的弱引用。
    ///
    /// `check_inner` 会用它确认 signal driver 还活着。
    inner: Weak<()>,
}

// ===== impl Driver =====

impl Driver {
    /// 创建 signal driver，并把当前 runtime 专属的 pipe fd 注册到 I/O driver。
    pub(crate) fn new(io: io::Driver, io_handle: &io::Handle) -> std_io::Result<Self> {
        use std::mem::ManuallyDrop;
        use std::os::unix::io::{AsRawFd, FromRawFd};

        // # 独立 fd
        //
        // 每个 driver 都拿到一个“新”的 receiver file descriptor，避免
        // alexcrichton/tokio-process#42 中描述的重复注册问题。
        //
        // 过去曾复用真实 receiver fd，并忽略第二次注册同一 fd 的错误。这可能导致
        // 后续 runtime 收不到 wakeup，也可能和 readiness 消费产生竞态；给每个
        // runtime 一个独立 dup 能隔离这些问题。
        //
        // 也不能简单使用一个全局 `UnixStream`，因为不同 runtime 可能挂在不同
        // reactor 上。
        //
        // Mio 0.7 因同一 reactor 注册 dup fd 行为不直观而移除了 `try_clone()`。
        // 这里的 dup 是安全的：每个 dup 会注册到独立 reactor，且只要求至少一个
        // dup 收到通知即可。

        // `original` 只是借用全局 receiver fd 的临时包装，不能在 drop 时关闭它。
        let receiver_fd = globals().receiver.as_raw_fd();

        // Safety: `receiver_fd` 来自全局 self-pipe 的 receiver。这里立即包进
        // `ManuallyDrop`，不会取得 fd 所有权，也不会在作用域结束时关闭全局 fd。
        let original =
            ManuallyDrop::new(unsafe { std::os::unix::net::UnixStream::from_raw_fd(receiver_fd) });
        let mut receiver = UnixStream::from_std(original.try_clone()?);

        io_handle.register_signal_receiver(&mut receiver)?;

        Ok(Self {
            io,
            receiver,
            inner: Arc::new(()),
        })
    }

    /// 返回可跨线程持有的 signal driver handle。
    ///
    /// handle 只用于存活性检查，不拥有 driver 本体。
    pub(crate) fn handle(&self) -> Handle {
        Handle {
            inner: Arc::downgrade(&self.inner),
        }
    }

    /// park 直到 I/O driver 返回，然后处理本轮 signal pipe 事件。
    pub(crate) fn park(&mut self, handle: &driver::Handle) {
        self.io.park(handle);
        self.process();
    }

    /// 带超时 park，并在返回后处理 signal pipe 事件。
    pub(crate) fn park_timeout(&mut self, handle: &driver::Handle, duration: Duration) {
        self.io.park_timeout(handle, duration);
        self.process();
    }

    /// 关闭底层 I/O driver。
    pub(crate) fn shutdown(&mut self, handle: &driver::Handle) {
        self.io.shutdown(handle);
    }

    fn process(&mut self) {
        // 如果 signal pipe 没有 ready 事件，本轮无需广播。
        if !self.io.consume_signal_ready() {
            return;
        }

        // 必须把 pipe drain 干净；否则 reactor 可能不会为后续信号重新报告
        // readiness。
        let mut buf = [0; 128];
        #[allow(clippy::unused_io_amount)]
        loop {
            match self.receiver.read(&mut buf) {
                Ok(0) => panic!("EOF on self-pipe"),
                Ok(_) => continue,
                Err(e) if e.kind() == std_io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("Bad read on self-pipe: {e}"),
            }
        }

        // 将 registry 中记录到的 signal 事件广播给所有 listener。
        globals().broadcast();
    }
}

// ===== impl Handle =====

impl Handle {
    /// 确认 signal driver 仍然存活。
    ///
    /// 注册新的 signal listener 前调用；driver 已关闭时返回错误，让上层避免继续
    /// 依赖已经失效的 self-pipe。
    pub(crate) fn check_inner(&self) -> std_io::Result<()> {
        if self.inner.strong_count() > 0 {
            Ok(())
        } else {
            Err(std_io::Error::new(
                std_io::ErrorKind::Other,
                "signal driver gone",
            ))
        }
    }
}
