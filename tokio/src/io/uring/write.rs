use crate::runtime::driver::op::{CancelData, Cancellable, Completable, CqeResult, Op};
use crate::util::as_ref::OwnedBuf;

use io_uring::{opcode, types};
use std::io::{self, Error};
use std::os::fd::{AsRawFd, OwnedFd};

#[derive(Debug)]
pub(crate) struct Write {
    buf: OwnedBuf,
    fd: OwnedFd,
}

impl Completable for Write {
    type Output = (io::Result<u32>, OwnedBuf, OwnedFd);
    fn complete(self, cqe: CqeResult) -> Self::Output {
        (cqe.result, self.buf, self.fd)
    }

    fn complete_with_error(self, err: Error) -> Self::Output {
        (Err(err), self.buf, self.fd)
    }
}

impl Cancellable for Write {
    fn cancel(self) -> CancelData {
        CancelData::Write(self)
    }
}

impl Op<Write> {
    /// 提交一次从 `buf` 的 `buf_offset` 位置开始、写入到文件 `file_offset` 偏移处的
    /// io-uring 写操作。
    ///
    /// `OwnedBuf` 和 `OwnedFd` 会被移动进操作对象，直到完成队列项返回后才交还给
    /// 调用方。这保证内核读源缓冲区和文件描述符在异步写入期间都保持有效。
    pub(crate) fn write_at(
        fd: OwnedFd,
        buf: OwnedBuf,
        buf_offset: usize,
        file_offset: u64,
    ) -> io::Result<Self> {
        // 单个 io-uring 写操作存在可提交字节数上限；超过 `u32::MAX` 的部分
        // 需要由上层后续再次提交。
        // 参考：https://github.com/axboe/liburing/discussions/497
        let len = u32::try_from(buf.as_ref().len() - buf_offset).unwrap_or(u32::MAX);

        let ptr = buf.as_ref()[buf_offset..buf_offset + len as usize].as_ptr();

        let sqe = opcode::Write::new(types::Fd(fd.as_raw_fd()), ptr, len)
            .offset(file_offset)
            .build();

        // 安全性：提交项引用的 `fd` 和 `buf` 都被移动进 `Write`，并由 `Op`
        // 持有到操作完成，因此内核读取参数时这些对象仍然有效。
        let op = unsafe { Op::new(sqe, Write { buf, fd }) };
        Ok(op)
    }
}
