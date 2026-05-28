use pin_project_lite::pin_project;
use std::cell::RefCell;
use std::error::Error;
use std::future::Future;
use std::marker::PhantomPinned;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::{fmt, mem, thread};

/// 声明一个类型为 [`tokio::task::LocalKey`] 的新 task-local key。
///
/// # 语法
///
/// 该宏可包装任意数量的 static 声明，并使它们成为当前任务局部值。
/// 每个 static 的可见性和属性都会被保留。例如：
///
/// # 示例
///
/// ```
/// # use tokio::task_local;
/// task_local! {
///     pub static ONE: u32;
///
///     #[allow(unused)]
///     static TWO: f32;
/// }
/// # fn main() {}
/// ```
///
/// 更多信息见 [`LocalKey` 文档][`tokio::task::LocalKey`]。
///
/// [`tokio::task::LocalKey`]: struct@crate::task::LocalKey
#[macro_export]
#[cfg_attr(docsrs, doc(cfg(feature = "rt")))]
macro_rules! task_local {
    // 空输入是递归的基础情形。
    () => {};

    ($(#[$attr:meta])* $vis:vis static $name:ident: $t:ty; $($rest:tt)*) => {
        $crate::__task_local_inner!($(#[$attr])* $vis $name, $t);
        $crate::task_local!($($rest)*);
    };

    ($(#[$attr:meta])* $vis:vis static $name:ident: $t:ty) => {
        $crate::__task_local_inner!($(#[$attr])* $vis $name, $t);
    }
}

#[doc(hidden)]
#[macro_export]
macro_rules! __task_local_inner {
    ($(#[$attr:meta])* $vis:vis $name:ident, $t:ty) => {
        $(#[$attr])*
        $vis static $name: $crate::task::LocalKey<$t> = {
            std::thread_local! {
                static __KEY: std::cell::RefCell<Option<$t>> = const { std::cell::RefCell::new(None) };
            }

            $crate::task::LocalKey { inner: __KEY }
        };
    };
}

/// task-local 数据的 key。
///
/// 该类型由 [`task_local!`] 宏生成。
///
/// 与 [`std::thread::LocalKey`] 不同，`tokio::task::LocalKey`
/// _不会_ 在第一次访问时惰性初始化值。
/// 相反，包含该 task-local 的 future 第一次被 Tokio 这类 futures 执行器 poll 时，值才会初始化。
///
/// # 示例
///
/// ```
/// # async fn dox() {
/// tokio::task_local! {
///     static NUMBER: u32;
/// }
///
/// NUMBER.scope(1, async move {
///     assert_eq!(NUMBER.get(), 1);
/// }).await;
///
/// NUMBER.scope(2, async move {
///     assert_eq!(NUMBER.get(), 2);
///
///     NUMBER.scope(3, async move {
///         assert_eq!(NUMBER.get(), 3);
///     }).await;
/// }).await;
/// # }
/// ```
///
/// [`std::thread::LocalKey`]: struct@std::thread::LocalKey
/// [`task_local!`]: ../macro.task_local.html
#[cfg_attr(docsrs, doc(cfg(feature = "rt")))]
pub struct LocalKey<T: 'static> {
    #[doc(hidden)]
    pub inner: thread::LocalKey<RefCell<Option<T>>>,
}

impl<T: 'static> LocalKey<T> {
    /// 为 future `F` 设置类型为 `T` 的 task-local 值。
    ///
    /// `scope` 完成时，该 task-local 值会被丢弃。
    ///
    /// ### 何时 panic
    ///
    /// 如果在同一个 `LocalKey` 的 [`with`] 或 [`try_with`] 调用内部 poll 返回的 future，
    /// 则该 `poll` 调用会 panic。
    ///
    /// ### 示例
    ///
    /// ```
    /// # async fn dox() {
    /// tokio::task_local! {
    ///     static NUMBER: u32;
    /// }
    ///
    /// NUMBER.scope(1, async move {
    ///     println!("task local value: {}", NUMBER.get());
    /// }).await;
    /// # }
    /// ```
    ///
    /// [`with`]: fn@Self::with
    /// [`try_with`]: fn@Self::try_with
    pub fn scope<F>(&'static self, value: T, f: F) -> TaskLocalFuture<T, F>
    where
        F: Future,
    {
        TaskLocalFuture {
            local: self,
            slot: Some(value),
            future: Some(f),
            _pinned: PhantomPinned,
        }
    }

    /// 为闭包 `F` 设置类型为 `T` 的 task-local 值。
    ///
    /// `sync_scope` 完成时，该 task-local 值会被丢弃。
    ///
    /// ### 何时 panic
    ///
    /// 如果在同一个 `LocalKey` 的 [`with`] 或 [`try_with`] 调用内部调用此方法，则 panic。
    ///
    /// ### 示例
    ///
    /// ```
    /// # async fn dox() {
    /// tokio::task_local! {
    ///     static NUMBER: u32;
    /// }
    ///
    /// NUMBER.sync_scope(1, || {
    ///     println!("task local value: {}", NUMBER.get());
    /// });
    /// # }
    /// ```
    ///
    /// [`with`]: fn@Self::with
    /// [`try_with`]: fn@Self::try_with
    #[track_caller]
    pub fn sync_scope<F, R>(&'static self, value: T, f: F) -> R
    where
        F: FnOnce() -> R,
    {
        let mut value = Some(value);
        match self.scope_inner(&mut value, f) {
            Ok(res) => res,
            Err(err) => err.panic(),
        }
    }

    fn scope_inner<F, R>(&'static self, slot: &mut Option<T>, f: F) -> Result<R, ScopeInnerErr>
    where
        F: FnOnce() -> R,
    {
        struct Guard<'a, T: 'static> {
            local: &'static LocalKey<T>,
            slot: &'a mut Option<T>,
        }

        impl<'a, T: 'static> Drop for Guard<'a, T> {
            fn drop(&mut self) {
                // 这里不应 panic。
                //
                // 调用 `scope_inner` 前，`RefCell` 没有被借用；
                // 因此唯一可能 panic 的情况是闭包创建了 `RefCell` 保护对象却没有销毁它。
                // 但用户代码永远拿不到这些保护对象，所以用户代码不可能忘记销毁它们。
                //
                // 这里调用 `with` 也不应 panic，因为首次调用 `scope_inner` 时 thread-local 尚未销毁，
                // 并且在此之后也不应被销毁。
                self.local.inner.with(|inner| {
                    let mut ref_mut = inner.borrow_mut();
                    mem::swap(self.slot, &mut *ref_mut);
                });
            }
        }

        self.inner.try_with(|inner| {
            inner
                .try_borrow_mut()
                .map(|mut ref_mut| mem::swap(slot, &mut *ref_mut))
        })??;

        let guard = Guard { local: self, slot };

        let res = f();

        drop(guard);

        Ok(res)
    }

    /// 访问当前 task-local 值，并运行给定闭包。
    ///
    /// # 何时 panic
    ///
    /// 如果 task-local 尚未设置值，则此函数会 panic。
    #[track_caller]
    pub fn with<F, R>(&'static self, f: F) -> R
    where
        F: FnOnce(&T) -> R,
    {
        match self.try_with(f) {
            Ok(res) => res,
            Err(_) => panic!("cannot access a task-local storage value without setting it first"),
        }
    }

    /// 访问当前 task-local 值，并运行给定闭包。
    ///
    /// 如果关联 key 对应的 task-local 值不存在，此方法会返回 `AccessError`。
    /// 需要 panic 版本时请使用 `with`。
    pub fn try_with<F, R>(&'static self, f: F) -> Result<R, AccessError>
    where
        F: FnOnce(&T) -> R,
    {
        // 如果保存 task-local 的 thread-local 已销毁后仍调用这里，
        // 说明当前已经不在设置了 task-local 的闭包内部。
        //
        // 因此，当 `try_with` 返回错误时，返回 `AccessError` 是正确的。
        let try_with_res = self.inner.try_with(|v| {
            // 这里调用 `borrow` 不会 panic，因为 `borrow_mut` 活跃期间不会运行用户定义代码。
            v.borrow().as_ref().map(f)
        });

        match try_with_res {
            Ok(Some(res)) => Ok(res),
            Ok(None) | Err(_) => Err(AccessError { _private: () }),
        }
    }
}

impl<T: Clone + 'static> LocalKey<T> {
    /// 如果 task-local 值实现了 `Clone`，则返回该值的副本。
    ///
    /// # 何时 panic
    ///
    /// 如果 task-local 尚未设置值，则此函数会 panic。
    #[track_caller]
    pub fn get(&'static self) -> T {
        self.with(|v| v.clone())
    }

    /// 如果 task-local 值实现了 `Clone`，则返回该值的副本。
    ///
    /// 如果关联 key 对应的 task-local 值不存在，此方法会返回 `AccessError`。
    /// 需要 panic 版本时请使用 `get`。
    pub fn try_get(&'static self) -> Result<T, AccessError> {
        self.try_with(|v| v.clone())
    }
}

impl<T: 'static> fmt::Debug for LocalKey<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad("LocalKey { .. }")
    }
}

pin_project! {
    /// 在 future `F` 执行期间，为 task-local 设置类型为 `T` 的值的 future。
    ///
    /// task-local 的值必须是 `'static`，并会在 future 完成时被丢弃。
    ///
    /// 由 [`LocalKey::scope`](self::LocalKey::scope) 函数创建。
    ///
    /// ### 示例
    ///
    /// ```
    /// # async fn dox() {
    /// tokio::task_local! {
    ///     static NUMBER: u32;
    /// }
    ///
    /// NUMBER.scope(1, async move {
    ///     println!("task local value: {}", NUMBER.get());
    /// }).await;
    /// # }
    /// ```
    pub struct TaskLocalFuture<T, F>
    where
        T: 'static,
    {
        local: &'static LocalKey<T>,
        slot: Option<T>,
        #[pin]
        future: Option<F>,
        #[pin]
        _pinned: PhantomPinned,
    }

    impl<T: 'static, F> PinnedDrop for TaskLocalFuture<T, F> {
        fn drop(this: Pin<&mut Self>) {
            let this = this.project();
            if mem::needs_drop::<F>() && this.future.is_some() {
                // 如果可能，在 task-local 仍设置时丢弃 future。
                // 否则 future 会在 `Option<F>` 字段被丢弃时按普通路径释放。
                let mut future = this.future;
                let _ = this.local.scope_inner(this.slot, || {
                    future.set(None);
                });
            }
        }
    }
}

impl<T, F> TaskLocalFuture<T, F>
where
    T: 'static,
{
    /// 返回此 `TaskLocalFuture` 存储在 task-local 中的值。
    ///
    /// 函数返回：
    ///
    /// * 如果 task-local 值仍存在，则返回 `Some(T)`。
    /// * 如果 task-local 值已经被取走，则返回 `None`。
    ///
    /// 注意，即使 future 尚未完成，此函数也会尝试取走 task-local 值。
    /// 在这种情况下，调用 `take_value` 后将无法再通过 task-local 访问该值。
    ///
    /// # 示例
    ///
    /// ```
    /// # async fn dox() {
    /// tokio::task_local! {
    ///     static KEY: u32;
    /// }
    ///
    /// let fut = KEY.scope(42, async {
    ///     // 执行一些异步工作。
    /// });
    ///
    /// let mut pinned = Box::pin(fut);
    ///
    /// // 完成 TaskLocalFuture。
    /// let _ = pinned.as_mut().await;
    ///
    /// // 此时可以取出 task-local 值。
    /// let value = pinned.as_mut().take_value();
    ///
    /// assert_eq!(value, Some(42));
    /// # }
    /// ```
    pub fn take_value(self: Pin<&mut Self>) -> Option<T> {
        let this = self.project();
        this.slot.take()
    }
}

impl<T: 'static, F: Future> Future for TaskLocalFuture<T, F> {
    type Output = F::Output;

    #[track_caller]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let mut future_opt = this.future;

        let res = this
            .local
            .scope_inner(this.slot, || match future_opt.as_mut().as_pin_mut() {
                Some(fut) => {
                    let res = fut.poll(cx);
                    if res.is_ready() {
                        future_opt.set(None);
                    }
                    Some(res)
                }
                None => None,
            });

        match res {
            Ok(Some(res)) => res,
            Ok(None) => panic!("`TaskLocalFuture` polled after completion"),
            Err(err) => err.panic(),
        }
    }
}

impl<T: 'static, F> fmt::Debug for TaskLocalFuture<T, F>
where
    T: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        /// 格式化 Option，但不显示 Some。
        struct TransparentOption<'a, T> {
            value: &'a Option<T>,
        }
        impl<'a, T: fmt::Debug> fmt::Debug for TransparentOption<'a, T> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self.value.as_ref() {
                    Some(value) => value.fmt(f),
                    // 正常情况下不应进入 None 分支。
                    None => f.pad("<missing>"),
                }
            }
        }

        f.debug_struct("TaskLocalFuture")
            .field("value", &TransparentOption { value: &self.slot })
            .finish()
    }
}

/// [`LocalKey::try_with`](method@LocalKey::try_with) 返回的错误。
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct AccessError {
    _private: (),
}

impl fmt::Debug for AccessError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AccessError").finish()
    }
}

impl fmt::Display for AccessError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt("task-local value not set", f)
    }
}

impl Error for AccessError {}

enum ScopeInnerErr {
    BorrowError,
    AccessError,
}

impl ScopeInnerErr {
    #[track_caller]
    fn panic(&self) -> ! {
        match self {
            Self::BorrowError => panic!("cannot enter a task-local scope while the task-local storage is borrowed"),
            Self::AccessError => panic!("cannot enter a task-local scope during or after destruction of the underlying thread-local"),
        }
    }
}

impl From<std::cell::BorrowMutError> for ScopeInnerErr {
    fn from(_: std::cell::BorrowMutError) -> Self {
        Self::BorrowError
    }
}

impl From<std::thread::AccessError> for ScopeInnerErr {
    fn from(_: std::thread::AccessError) -> Self {
        Self::AccessError
    }
}
