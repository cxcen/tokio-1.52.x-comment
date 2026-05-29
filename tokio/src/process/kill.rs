use std::io;

/// 用于终止正在运行进程的内部接口。
pub(crate) trait Kill {
    /// 强制终止进程。
    fn kill(&mut self) -> io::Result<()>;
}

impl<T: Kill> Kill for &mut T {
    fn kill(&mut self) -> io::Result<()> {
        (**self).kill()
    }
}
