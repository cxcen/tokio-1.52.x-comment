// Linux io-uring 后端。
//
// 这个后端服务于 Tokio fs 操作的可选快速路径：普通网络 I/O 仍由 mio driver 负责，
// io-uring 只在启用 `tokio_unstable` + `io-uring` + `fs` 时按需初始化。
//
// 生命周期模型：
// - `UringContext` 持有真正的 `IoUring` 和 operation slab。
// - 每个提交到内核的 SQE 使用 slab index 作为 `user_data`。
// - CQE 返回时通过 index 找回 `Lifecycle`，唤醒等待的 future 或清理已取消操作。
// - 如果系统不支持或禁止 io_uring，probe 结果会缓存为 `None`，调用方回退到 blocking 路径。

use io_uring::{squeue::Entry, IoUring, Probe};
use mio::unix::SourceFd;
use slab::Slab;

use crate::runtime::driver::op::CancelData;
use crate::runtime::driver::op::CqeResult;
use crate::runtime::driver::op::{Cancellable, Lifecycle};
use crate::{io::Interest, loom::sync::Mutex};

use super::{Handle, TOKEN_WAKEUP};

use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::{io, mem, task::Waker};

const DEFAULT_RING_SIZE: u32 = 256;

/// io-uring 共享上下文。
///
/// `uring` 延迟初始化，避免在没有 fs uring 操作时执行系统调用。
/// `ops` 使用 slab 保存进行中的操作，slot index 会写入 SQE 的 `user_data`。
pub(crate) struct UringContext {
    pub(crate) uring: Option<io_uring::IoUring>,
    pub(crate) ops: slab::Slab<Lifecycle>,
}

impl UringContext {
    pub(crate) fn new() -> Self {
        Self {
            ops: Slab::new(),
            uring: None,
        }
    }

    pub(crate) fn ring(&self) -> &io_uring::IoUring {
        self.uring.as_ref().expect("io_uring not initialized")
    }

    pub(crate) fn ring_mut(&mut self) -> &mut io_uring::IoUring {
        self.uring.as_mut().expect("io_uring not initialized")
    }

    /// 执行 `io_uring_setup` 并探测内核支持情况。
    ///
    /// 返回 `true` 表示本次调用实际完成了初始化；如果之前已初始化，返回 `false`。
    /// 系统不支持 io_uring 或 probe 注册时，会返回 `ENOSYS`，由上层缓存为不可用。
    pub(crate) fn try_init(&mut self, probe: &mut Probe) -> io::Result<bool> {
        if self.uring.is_some() {
            // 已初始化，避免重复注册 ring fd。
            return Ok(false);
        }

        let uring = IoUring::new(DEFAULT_RING_SIZE)?;

        match uring.submitter().register_probe(probe) {
            Ok(_) => {}
            Err(e) if e.raw_os_error() == Some(libc::EINVAL) => {
                // 内核不支持 IORING_REGISTER_PROBE，把它规范化为 ENOSYS 供上层回退。
                return Err(io::Error::from_raw_os_error(libc::ENOSYS));
            }
            Err(e) => return Err(e),
        }

        self.uring.replace(uring);

        Ok(true)
    }

    /// 分发 completion queue 中已经完成的操作。
    ///
    /// 该函数会临时取出 `IoUring`，避免在遍历 CQE 时同时借用 `self.ops` 和 ring。
    pub(crate) fn dispatch_completions(&mut self) {
        let ops = &mut self.ops;
        let Some(mut uring) = self.uring.take() else {
            // 还没有初始化或当前平台不可用。
            return;
        };

        let cq = uring.completion();

        for cqe in cq {
            let idx = cqe.user_data() as usize;

            match ops.get_mut(idx) {
                Some(Lifecycle::Waiting(waker)) => {
                    waker.wake_by_ref();
                    *ops.get_mut(idx).unwrap() = Lifecycle::Completed(cqe);
                }
                Some(Lifecycle::Cancelled(cancel_data)) => {
                    if let CancelData::Open(_) = cancel_data {
                        if let Ok(fd) = CqeResult::from(cqe).result {
                            // SAFETY: 成功的 open CQE 返回非负 fd，且该 completion
                            // 对应 open 操作；立即构造 OwnedFd 让它在本语句结束时关闭。
                            unsafe { OwnedFd::from_raw_fd(fd as i32) };
                        }
                    }
                    // future 已取消，丢弃 CQE 结果并释放 slab slot。
                    ops.remove(idx);
                }
                Some(other) => {
                    panic!("unexpected lifecycle for slot {idx}: {other:?}");
                }
                None => {
                    panic!("no op at index {idx}");
                }
            }
        }

        self.uring.replace(uring);

        // `cq` 在这里 drop，向内核推进 completion queue head。
    }

    pub(crate) fn submit(&mut self) -> io::Result<()> {
        loop {
            // io_uring_enter 的错误语义见：
            // https://man7.org/linux/man-pages/man2/io_uring_enter.2.html#ERRORS
            match self.ring().submit() {
                Ok(_) => {
                    return Ok(());
                }

                // 提交队列忙时，先处理已完成 CQE，释放可能阻塞提交的资源后重试。
                Err(ref e) if e.raw_os_error() == Some(libc::EBUSY) => {
                    self.dispatch_completions();
                }
                // 其他错误直接上交给调用方。
                Err(e) => {
                    return Err(e);
                }
            }
        }
    }

    pub(crate) fn remove_op(&mut self, index: usize) -> Lifecycle {
        self.ops.remove(index)
    }
}

/// Drop driver 时等待所有已提交操作结束。
///
/// io-uring SQE 一旦提交给内核，就不能通过释放 Rust future 直接让内核停止访问相关资源。
/// 因此 drop 需要冲刷提交队列，并等待所有仍在进行中的操作返回 CQE 后再释放上下文。
impl Drop for UringContext {
    fn drop(&mut self) {
        if self.uring.is_none() {
            // 未初始化或当前系统不支持。
            return;
        }

        // 先把本地 submission queue 全部提交给内核，否则后面无法等待 completion。
        while !self.ring_mut().submission().is_empty() {
            self.submit().expect("Internal error when dropping driver");
        }

        let mut ops = std::mem::take(&mut self.ops);

        // 已完成但尚未被 future 取走的操作不需要再等待。
        ops.retain(|_, lifecycle| !matches!(lifecycle, Lifecycle::Completed(_)));

        while !ops.is_empty() {
            // 至少等待一个 completion，逐步清空剩余 in-flight 操作。
            self.ring_mut()
                .submit_and_wait(1)
                .expect("Internal error when dropping driver");

            for cqe in self.ring_mut().completion() {
                let idx = cqe.user_data() as usize;

                if let Some(Lifecycle::Cancelled(CancelData::Open(_))) = ops.get_mut(idx) {
                    if let Ok(fd) = CqeResult::from(cqe).result {
                        // SAFETY: 成功的 open CQE 返回非负 fd，且此 completion
                        // 对应已取消 open 操作；立即关闭 fd，避免泄漏。
                        unsafe { OwnedFd::from_raw_fd(fd as i32) };
                    }
                };

                ops.remove(idx);
            }
        }
    }
}

impl Handle {
    /// 将 io-uring ring fd 注册到 mio。
    ///
    /// ring fd 可读表示 completion queue 有新 CQE；这里复用 TOKEN_WAKEUP，因为后续
    /// `turn` 会统一调用 `dispatch_completions`。
    fn add_uring_source(&self, uringfd: RawFd) -> io::Result<()> {
        let mut source = SourceFd(&uringfd);
        self.registry
            .register(&mut source, TOKEN_WAKEUP, Interest::READABLE.to_mio())
    }

    pub(crate) fn get_uring(&self) -> &Mutex<UringContext> {
        &self.uring_context
    }

    /// 若 io_uring 已初始化且支持给定 opcode，返回 `true`。
    ///
    /// 与 `check_and_init` 不同，此函数不会尝试初始化；未探测、不可用或不支持 opcode
    /// 都返回 `false`。
    #[cfg_attr(test, allow(dead_code))]
    pub(crate) fn is_uring_ready(&self, opcode: u8) -> bool {
        self.uring_probe
            .get()
            .and_then(|opt| opt.as_ref())
            .is_some_and(|probe| probe.is_supported(opcode))
    }

    /// 返回是否已经尝试过 io_uring probe。
    ///
    /// `true` 不代表可用，只代表 `uring_probe` 已缓存 `Some(probe)` 或 `None`。
    #[cfg_attr(test, allow(dead_code))]
    pub(crate) fn is_uring_probed(&self) -> bool {
        self.uring_probe.get().is_some()
    }

    /// 检查 io_uring 上下文是否可用，并确认给定 opcode 是否受支持。
    ///
    /// 如果尚未初始化，会先尝试初始化并缓存 probe 结果：
    /// - 初始化成功且 opcode 支持：`Ok(true)`
    /// - io_uring 不可用或 opcode 不支持：`Ok(false)`
    /// - io_uring 系统调用返回非预期错误：`Err`
    ///
    /// TODO: 这里理想上是同步函数，但当前需要 `OnceLock::get_or_try_init`：
    /// <https://github.com/rust-lang/rust/issues/109737>
    pub(crate) async fn check_and_init(&self, opcode: u8) -> io::Result<bool> {
        let probe = self
            .uring_probe
            .get_or_try_init(|| async {
                let mut probe = Probe::new();
                match self.try_init(&mut probe) {
                    Ok(()) => Ok(Some(probe)),
                    // 系统不支持 io_uring，缓存为 None，后续直接走回退路径。
                    Err(e) if e.raw_os_error() == Some(libc::ENOSYS) => Ok(None),
                    // EPERM 通常表示 io-uring syscall 被 seccomp 等策略拦截。
                    // 这类环境下也缓存为 None，让当前和后续操作回退到 spawn_blocking。
                    // See also: https://github.com/tokio-rs/tokio/issues/7691
                    Err(e) if e.raw_os_error() == Some(libc::EPERM) => Ok(None),
                    // 其他系统错误保留给调用方处理。
                    Err(e) => Err(e),
                }
            })
            .await?;

        Ok(probe
            .as_ref()
            .is_some_and(|probe| probe.is_supported(opcode)))
    }

    /// 在持锁状态下初始化 io_uring，并把 ring fd 注册进 mio。
    fn try_init(&self, probe: &mut Probe) -> io::Result<()> {
        let mut guard = self.get_uring().lock();
        if guard.try_init(probe)? {
            self.add_uring_source(guard.ring().as_raw_fd())?;
        }

        Ok(())
    }

    /// 将一个操作注册到 io_uring。
    ///
    /// 调用前应已通过 `check_and_init` 完成 probe。函数会把 waker 存入 slab，
    /// 使用 slab index 作为 SQE user_data，并立即提交给内核。
    ///
    /// # Safety
    ///
    /// 调用者必须保证 `entry` 中引用的缓冲区、fd 或其他内核可访问资源在操作完成前保持有效。
    /// 若 future 被取消，也必须通过 `cancel_op` 保留必要数据直到 CQE 返回。
    pub(crate) unsafe fn register_op(&self, entry: Entry, waker: Waker) -> io::Result<usize> {
        assert!(self.uring_probe.initialized());

        // 这里要求 probe 已完成；如果系统不可用，调用方不应走到 register_op。

        let mut guard = self.get_uring().lock();
        let ctx = &mut *guard;
        let index = ctx.ops.insert(Lifecycle::Waiting(waker));
        let entry = entry.user_data(index as u64);

        let submit_or_remove = |ctx: &mut UringContext| -> io::Result<()> {
            if let Err(e) = ctx.submit() {
                // 提交失败时回滚 slab slot，避免留下永远不会完成的生命周期记录。
                ctx.remove_op(index);
                return Err(e);
            }
            Ok(())
        };

        // SAFETY: 调用者保证 entry 引用的资源在操作完成前保持有效。
        while unsafe { ctx.ring_mut().submission().push(&entry).is_err() } {
            // submission queue 已满时先提交已有 SQE，再尝试插入当前 entry。
            submit_or_remove(ctx)?;
        }

        // 确保 completion queue 有空间，否则先分发已有 completion。
        while ctx.ring_mut().completion().is_full() {
            ctx.dispatch_completions();
        }

        // 目前不做批量提交，插入 SQE 后立即 submit。
        submit_or_remove(ctx)?;

        Ok(index)
    }

    pub(crate) fn cancel_op<T: Cancellable>(&self, index: usize, data: Option<T>) {
        let mut guard = self.get_uring().lock();
        let ctx = &mut *guard;
        let ops = &mut ctx.ops;
        let Some(lifecycle) = ops.get_mut(index) else {
            // slot 已不存在，说明对应操作已经完成并被消费。
            return;
        };

        // 取消不会立即移除 slab slot：内核仍可能持有 buffer/fd 等资源引用，
        // 必须等 CQE 返回后才能释放 cancel_data。

        let cancel_data = data.expect("Data should be present").cancel();
        match mem::replace(lifecycle, Lifecycle::Cancelled(cancel_data)) {
            Lifecycle::Submitted | Lifecycle::Waiting(_) => (),
            // driver 已看到 completion，但 future 尚未 poll 取走结果。
            Lifecycle::Completed(cqe) => {
                if let Lifecycle::Cancelled(CancelData::Open(_)) = lifecycle {
                    if let Ok(fd) = CqeResult::from(cqe).result {
                        // SAFETY: 成功的 open CQE 返回非负 fd，且该结果不会再交给用户；
                        // 立即关闭 fd，避免取消路径泄漏文件描述符。
                        unsafe { OwnedFd::from_raw_fd(fd as i32) };
                    }
                }
                // 已经有 CQE，因此可以立即移除 slab slot。
                ops.remove(index);
            }
            prev => panic!("Unexpected state: {prev:?}"),
        };
    }
}
