use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::sync::Arc;
use std::{ffi::CString, io, path::Path};

pub(crate) type ArcFd = Arc<dyn AsRawFd + Send + Sync + 'static>;

/// io-uring 操作使用的文件描述符抽象。
///
/// `Arc<dyn AsRawFd>` 不能直接满足 [`AsRawFd`]，因为标准库为 `Arc<T>` 提供的
/// 泛型实现要求 `T: Sized`。该特征把这个差异封装起来，使 `OwnedFd` 和
/// `ArcFd` 都能作为 `Op::read_at` 的泛型文件描述符参数，同时保持读操作期间的所有权或
/// 引用计数有效。
pub(crate) trait UringFd: Send + Sync + 'static {
    fn as_raw_fd(&self) -> RawFd;
}

impl UringFd for OwnedFd {
    fn as_raw_fd(&self) -> RawFd {
        AsRawFd::as_raw_fd(self)
    }
}

impl UringFd for ArcFd {
    fn as_raw_fd(&self) -> RawFd {
        (**self).as_raw_fd()
    }
}

pub(crate) fn cstr(p: &Path) -> io::Result<CString> {
    Ok(CString::new(p.as_os_str().as_bytes())?)
}
