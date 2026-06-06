//! 在句柄被 drop 时自动中止任务的包装器。
//!
//! [`AbortOnDropHandle`] 与 [`JoinHandle`] 几乎一致，唯一的区别在于：一旦句柄被
//! drop，它就会立即中止（abort）所关联的任务。这适合“任务生命周期应当严格绑定到某个
//! 持有者”的场景——只要持有者（结构体字段、局部变量等）消失，后台任务就不会继续泄漏运行。
//!
//! 与之对应，[`AbortOnDrop`] 类比 [`AbortHandle`]：同样在 drop 时立即中止任务，但它不携带
//! 输出类型参数，因此不能 `.await` 拿到任务结果，仅用于持有 + 在丢弃时中止。

use tokio::task::{AbortHandle, JoinError, JoinHandle};

use std::{
    future::Future,
    mem::ManuallyDrop,
    pin::Pin,
    task::{Context, Poll},
};

/// 对 [`tokio::task::JoinHandle`] 的包装，在被 drop 时会 [中止][aborts] 所关联的任务。
///
/// 行为要点：
///
/// - drop 即中止：[`Drop`] 实现会调用 [`JoinHandle::abort`]，因此一旦该句柄离开作用域，
///   后台任务会被请求取消。这与原始 `JoinHandle`（drop 后任务仍在后台运行，只是无法再被
///   join）相反。
/// - `#[must_use]`：丢弃该句柄会立刻中止任务，所以编译器会对“创建后随手丢弃”发出警告，
///   以免无意间取消了刚派生的任务。
/// - 仍可正常 `.await`：它实现了 [`Future`]，输出与 `JoinHandle` 相同，为
///   `Result<T, JoinError>`。
///
/// 若希望取消“drop 自动中止”这一行为、把任务交还给调用方继续运行，使用
/// [`detach`](Self::detach) 取回原始的 `JoinHandle`。
///
/// [aborts]: tokio::task::JoinHandle::abort
#[must_use = "Dropping the handle aborts the task immediately"]
pub struct AbortOnDropHandle<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDropHandle<T> {
    fn drop(&mut self) {
        self.abort()
    }
}

impl<T> AbortOnDropHandle<T> {
    /// 由一个已有的 [`JoinHandle`] 构造 [`AbortOnDropHandle`]，从此刻起该任务的
    /// “drop 即中止”语义生效。
    pub fn new(handle: JoinHandle<T>) -> Self {
        Self(handle)
    }

    /// 立即中止该句柄所关联的任务，等价于 [`JoinHandle::abort`]。
    ///
    /// 中止是异步的：调用后任务会在下一个 `.await` 让出点被取消，已经进入执行的同步代码段
    /// 不会被强行打断。
    #[inline]
    pub fn abort(&self) {
        self.0.abort()
    }

    /// 检查关联任务是否已结束，等价于 [`JoinHandle::is_finished`]。
    ///
    /// 注意“已结束”包含正常完成、panic 以及被中止三种情况。
    #[inline]
    pub fn is_finished(&self) -> bool {
        self.0.is_finished()
    }

    /// 返回一个新的 [`AbortHandle`]，可用于从别处远程中止该任务，等价于
    /// [`JoinHandle::abort_handle`]。
    ///
    /// 返回的 `AbortHandle` 不受本包装器“drop 即中止”语义影响，它只是中止能力的额外句柄。
    pub fn abort_handle(&self) -> AbortHandle {
        self.0.abort_handle()
    }

    /// 取消“drop 时自动中止”的行为，并交还原始的 [`JoinHandle`]。
    ///
    /// 调用后任务将脱离本包装器的管理，继续在后台运行（直到自然完成或被其他句柄中止）。
    pub fn detach(self) -> JoinHandle<T> {
        // 用 `ManuallyDrop` 包裹 `self`，以阻止 `AbortOnDropHandle` 的 `Drop` 实现运行，
        // 否则取出 `JoinHandle` 后任务会被立即中止，违背 `detach` 的语义。
        let this = ManuallyDrop::new(self);
        // 安全性：`&this.0` 是一个有效引用，所指向的 `JoinHandle` 必然已初始化；同时由于
        // `this` 处于 `ManuallyDrop` 中，其析构不会运行，因此这里 `read` 出来的值不会被
        // 二次 drop（move 出后原位置不再被析构）。
        unsafe { std::ptr::read(&this.0) }
    }
}

impl<T> std::fmt::Debug for AbortOnDropHandle<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AbortOnDropHandle")
            .field("id", &self.0.id())
            .finish()
    }
}

impl<T> Future for AbortOnDropHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx)
    }
}

impl<T> AsRef<JoinHandle<T>> for AbortOnDropHandle<T> {
    fn as_ref(&self) -> &JoinHandle<T> {
        &self.0
    }
}

/// 对 [`tokio::task::AbortHandle`] 的包装，在被 drop 时会 [中止][aborts] 所关联的任务。
///
/// 与 [`AbortOnDropHandle`] 的区别：[`AbortOnDrop`] 不能被 `.await` 以获取任务结果。
///
/// 它没有泛型输出参数，因此当你只需要把任务句柄保存在结构体里、并不关心任务输出（只关心
/// “持有者还活着时任务就继续跑、持有者消失时任务被取消”）时，它更轻量也更合适。
///
/// [aborts]: tokio::task::AbortHandle::abort
#[must_use = "Dropping the handle aborts the task immediately"]
pub struct AbortOnDrop(AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.abort()
    }
}

impl AbortOnDrop {
    /// 由一个已有的 [`AbortHandle`] 构造 [`AbortOnDrop`]，从此刻起“drop 即中止”语义生效。
    pub fn new(handle: AbortHandle) -> Self {
        Self(handle)
    }

    /// 立即中止该句柄所关联的任务，等价于 [`AbortHandle::abort`]。
    #[inline]
    pub fn abort(&self) {
        self.0.abort()
    }

    /// 检查关联任务是否已结束，等价于 [`AbortHandle::is_finished`]。
    #[inline]
    pub fn is_finished(&self) -> bool {
        self.0.is_finished()
    }

    /// 取消“drop 时自动中止”的行为，并交还原始的 [`AbortHandle`]。
    ///
    /// 调用后任务将脱离本包装器的管理，继续在后台运行。
    pub fn detach(self) -> AbortHandle {
        // 用 `ManuallyDrop` 阻止 `AbortOnDrop` 的 `Drop` 运行，否则取出 `AbortHandle`
        // 后任务会被立即中止，违背 `detach` 的语义。
        let this = ManuallyDrop::new(self);
        // 安全性：`&this.0` 是有效引用，所指向的 `AbortHandle` 必然已初始化；由于 `this`
        // 处于 `ManuallyDrop` 中其析构不会运行，因此 `read` 出来的值不会被二次 drop。
        unsafe { std::ptr::read(&this.0) }
    }
}

impl std::fmt::Debug for AbortOnDrop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AbortOnDrop")
            .field("id", &self.0.id())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 一个故意不实现 [`std::fmt::Debug`] 的类型，用于验证包装器的 `Debug` 实现
    /// 不依赖其输出类型 `T: Debug`。
    struct NotDebug;

    fn is_debug<T: std::fmt::Debug>() {}

    #[test]
    fn assert_debug() {
        is_debug::<AbortOnDrop>();
        is_debug::<AbortOnDropHandle<NotDebug>>();
    }
}
