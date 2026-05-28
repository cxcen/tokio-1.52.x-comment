use super::Inject;

impl<T: 'static> Inject<T> {
    /// 返回注入队列当前长度，用于 runtime metrics。
    ///
    /// 这是对 [`Shared::len`](super::Shared::len) 的薄封装；读取不需要获取队列锁。
    pub(crate) fn len(&self) -> usize {
        self.shared.len()
    }
}
