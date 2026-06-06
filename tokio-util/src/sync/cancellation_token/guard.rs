use crate::sync::CancellationToken;

/// 对取消令牌的包装：在被丢弃（drop）时自动取消该令牌。
/// 通过 [`CancellationToken`] 上的 [`drop_guard`] 方法创建。
///
/// [`drop_guard`]: CancellationToken::drop_guard
#[derive(Debug)]
pub struct DropGuard {
    pub(super) inner: Option<CancellationToken>,
}

impl DropGuard {
    /// 取回内部存放的取消令牌，并解除（disarm）本守卫实例
    /// （即它在丢弃时不再触发取消）。指向同一令牌的其他守卫不受影响。
    pub fn disarm(mut self) -> CancellationToken {
        self.inner
            .take()
            .expect("`inner` can be only None in a destructor")
    }
}

impl Drop for DropGuard {
    fn drop(&mut self) {
        if let Some(inner) = &self.inner {
            inner.cancel();
        }
    }
}
