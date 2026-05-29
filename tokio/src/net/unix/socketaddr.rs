use std::fmt;
use std::path::Path;

/// 与 Tokio Unix socket 关联的地址。
///
/// 该类型是 [`std::os::unix::net::SocketAddr`] 的轻量封装，用于让 Tokio 的 Unix
/// socket API 在公开类型上保持一致。可以通过 [`From`] trait 与标准库
/// `SocketAddr` 互相转换。
#[derive(Clone)]
pub struct SocketAddr(pub(super) std::os::unix::net::SocketAddr);

impl SocketAddr {
    /// 如果地址是 unnamed 地址，返回 `true`。
    ///
    /// 该方法直接反映标准库 [`SocketAddr`] 的语义：unnamed 地址通常出现在未绑定或由
    /// `socketpair` 创建的 Unix socket 上。
    ///
    /// [`SocketAddr`]: std::os::unix::net::SocketAddr
    pub fn is_unnamed(&self) -> bool {
        self.0.is_unnamed()
    }

    /// 如果该地址是路径名地址，返回其中的路径。
    ///
    /// 该方法直接反映标准库 [`SocketAddr`] 的语义。返回的路径借用于地址对象本身，不会复制
    /// 或规范化文件系统路径。
    ///
    /// [`SocketAddr`]: std::os::unix::net::SocketAddr
    pub fn as_pathname(&self) -> Option<&Path> {
        self.0.as_pathname()
    }

    /// 如果该地址位于 abstract namespace，返回其中的名称字节。
    ///
    /// 该方法直接反映 [`SocketAddrExt`] 的语义。abstract namespace 是 Linux/Android
    /// 专属能力，名称不是文件系统路径，也不会在文件系统中留下 socket 节点。
    ///
    ///
    /// [`SocketAddrExt`]: std::os::linux::net::SocketAddrExt
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[cfg_attr(docsrs, doc(cfg(any(target_os = "linux", target_os = "android"))))]
    pub fn as_abstract_name(&self) -> Option<&[u8]> {
        #[cfg(target_os = "android")]
        use std::os::android::net::SocketAddrExt;
        #[cfg(target_os = "linux")]
        use std::os::linux::net::SocketAddrExt;

        self.0.as_abstract_name()
    }
}

impl fmt::Debug for SocketAddr {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(fmt)
    }
}

impl From<std::os::unix::net::SocketAddr> for SocketAddr {
    fn from(value: std::os::unix::net::SocketAddr) -> Self {
        SocketAddr(value)
    }
}

impl From<SocketAddr> for std::os::unix::net::SocketAddr {
    fn from(value: SocketAddr) -> Self {
        value.0
    }
}
