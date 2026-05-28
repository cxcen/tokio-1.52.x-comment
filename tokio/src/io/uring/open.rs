use super::utils::cstr;

use crate::fs::UringOpenOptions;
use crate::runtime::driver::op::{CancelData, Cancellable, Completable, CqeResult, Op};

use io_uring::{opcode, types};
use std::ffi::CString;
use std::io::{self, Error};
use std::os::fd::FromRawFd;
use std::path::Path;

#[derive(Debug)]
pub(crate) struct Open {
    /// 内核会在操作执行期间读取该路径指针，因此 `CString` 必须由 `Open` 持有到
    /// 完成队列项返回，不能只在提交前临时构造。
    #[allow(dead_code)]
    path: CString,
}

impl Completable for Open {
    type Output = io::Result<crate::fs::File>;
    fn complete(self, cqe: CqeResult) -> Self::Output {
        cqe.result
            .map(|fd| unsafe { crate::fs::File::from_raw_fd(fd as i32) })
    }

    fn complete_with_error(self, err: Error) -> Self::Output {
        Err(err)
    }
}

impl Cancellable for Open {
    fn cancel(self) -> CancelData {
        CancelData::Open(self)
    }
}

impl Op<Open> {
    /// 通过 io-uring 提交打开文件请求。
    ///
    /// 路径会先转换成不含内部 NUL 字节的 `CString`，再连同打开标志一起移动进
    /// `Open`。这样即使内核稍后才处理提交项，路径内存仍然有效。
    pub(crate) fn open(path: &Path, options: &UringOpenOptions) -> io::Result<Op<Open>> {
        let inner_opt = options;
        let path = cstr(path)?;

        let custom_flags = inner_opt.custom_flags;
        let flags = libc::O_CLOEXEC
            | options.access_mode()?
            | options.creation_mode()?
            | (custom_flags & !libc::O_ACCMODE);

        let open_op = opcode::OpenAt::new(types::Fd(libc::AT_FDCWD), path.as_ptr())
            .flags(flags)
            .mode(inner_opt.mode)
            .build();

        // 安全性：`Open` 持有路径内存，打开标志和 mode 是值语义参数；
        // 因此提交项中的参数在整个异步打开操作期间都保持有效。
        let op = unsafe { Op::new(open_op, Open { path }) };
        Ok(op)
    }
}
