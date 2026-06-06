use crate::sync::CancellationToken;

/// 对取消令牌的包装：在被丢弃（drop）时自动取消该令牌。
/// 通过 [`CancellationToken`] 上的 [`drop_guard_ref`] 方法创建。
///
/// 这是 [`DropGuard`] 的“借用版本”：它只持有令牌的引用，而不取得其所有权。
///
/// [`drop_guard_ref`]: CancellationToken::drop_guard_ref
/// [`DropGuard`]: super::DropGuard
#[derive(Debug)]
pub struct DropGuardRef<'a> {
    pub(super) inner: Option<&'a CancellationToken>,
}

impl<'a> DropGuardRef<'a> {
    /// 取回内部存放的取消令牌，并解除（disarm）本守卫实例
    /// （即它在丢弃时不再触发取消）。指向同一令牌的其他守卫不受影响。
    pub fn disarm(mut self) -> &'a CancellationToken {
        self.inner
            .take()
            .expect("`inner` can be only None in a destructor")
    }
}

impl Drop for DropGuardRef<'_> {
    fn drop(&mut self) {
        if let Some(inner) = self.inner {
            inner.cancel();
        }
    }
}
