use crate::io::blocking::Buf;
use crate::io::uring::utils::{ArcFd, UringFd};
use crate::runtime::driver::op::{CancelData, Cancellable, Completable, CqeResult, Op};

use io_uring::{opcode, types};
use std::fmt;
use std::io::{self, Error};
use std::os::fd::OwnedFd;

/// 可作为 io-uring 读操作目标的缓冲区抽象。
///
/// 该特征把“提交给内核的裸指针和长度”与“完成后如何标记初始化字节”分开。
/// `Op` 会在整个 io-uring 操作期间持有实现者，保证提交给内核的内存不会提前释放。
pub(crate) trait ReadBuffer: Send + 'static {
    /// 为一次读操作准备缓冲区，并返回写入目标指针与可写长度。
    ///
    /// 返回值会直接写入 io-uring SQE，因此实现必须保证该指针在操作完成前保持有效，
    /// 且长度不超过当前缓冲区可安全接收的未初始化容量。
    fn uring_read_prepare(&mut self, max_len: usize) -> (*mut u8, u32);

    /// 完成一次读操作，并把内核写入的 `n` 字节纳入缓冲区已初始化范围。
    ///
    /// # 安全性
    ///
    /// 调用方必须确保内核确实向 [`uring_read_prepare`](Self::uring_read_prepare)
    /// 返回的指针处写入了正好 `n` 字节。若 `n` 大于实际写入量，会把未初始化内存
    /// 标记为已初始化；若 `n` 超过准备长度，则会破坏缓冲区边界。
    unsafe fn uring_read_complete(&mut self, n: u32);
}

impl ReadBuffer for Vec<u8> {
    fn uring_read_prepare(&mut self, max_len: usize) -> (*mut u8, u32) {
        assert!(self.spare_capacity_mut().len() >= max_len);
        let ptr = self.spare_capacity_mut().as_mut_ptr().cast();
        (ptr, max_len as u32)
    }

    unsafe fn uring_read_complete(&mut self, n: u32) {
        // 安全性：内核从旧的 `self.len()` 开始向备用容量写入了 `n` 字节，
        // 因而 `self.len() + n` 之前的字节现在都已经初始化。
        unsafe { self.set_len(self.len() + n as usize) };
    }
}

impl ReadBuffer for Buf {
    fn uring_read_prepare(&mut self, max_len: usize) -> (*mut u8, u32) {
        self.prepare_uring_read(max_len)
    }

    unsafe fn uring_read_complete(&mut self, n: u32) {
        // 安全性：调用方保证内核正好写入了 `n` 字节。
        unsafe { self.complete_uring_read(n as usize) };
    }
}

pub(crate) struct Read<B, F = ArcFd> {
    fd: F,
    buf: B,
}

impl<B: fmt::Debug, F> fmt::Debug for Read<B, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Read")
            .field("buf", &self.buf)
            .finish_non_exhaustive()
    }
}

impl<B: ReadBuffer, F: UringFd> Completable for Read<B, F> {
    type Output = (io::Result<u32>, F, B);

    fn complete(self, cqe: CqeResult) -> Self::Output {
        let mut buf = self.buf;
        if let Ok(len) = cqe.result {
            // 安全性：完成队列返回成功长度，表示内核正好向已准备的缓冲区写入了 `len` 字节。
            unsafe { buf.uring_read_complete(len) };
        }
        (cqe.result, self.fd, buf)
    }

    fn complete_with_error(self, err: Error) -> Self::Output {
        (Err(err), self.fd, self.buf)
    }
}

impl Cancellable for Read<Vec<u8>, OwnedFd> {
    fn cancel(self) -> CancelData {
        CancelData::ReadVec(self)
    }
}

impl Cancellable for Read<Buf, ArcFd> {
    fn cancel(self) -> CancelData {
        CancelData::ReadBuf(self)
    }
}

impl<B, F> Op<Read<B, F>>
where
    B: ReadBuffer + fmt::Debug,
    F: UringFd,
    Read<B, F>: Cancellable,
{
    /// 通过 io-uring 提交一次读操作。
    ///
    /// `max_len` 是本次最多读取的字节数。`offset` 是文件偏移量；传入
    /// `u64::MAX` 表示使用文件当前游标。函数会先让缓冲区借出稳定指针，再把 fd、
    /// 缓冲区和提交项一起移动进 `Op`，从而把内存有效期绑定到操作完成。
    pub(crate) fn read_at(fd: F, mut buf: B, max_len: usize, offset: u64) -> Self {
        let (ptr, len) = buf.uring_read_prepare(max_len);

        let sqe = opcode::Read::new(types::Fd(UringFd::as_raw_fd(&fd)), ptr, len)
            .offset(offset)
            .build();

        // 安全性：`fd` 和拥有堆缓冲区的 `buf` 会一起移动进 `Read`，而 `Read`
        // 会在整个 io-uring 操作期间由 `Op` 持有。堆分配本身不会随 `Vec` 值移动而移动，
        // 因此提交给内核的指针在操作完成前保持有效。
        unsafe { Op::new(sqe, Read { fd, buf }) }
    }
}
