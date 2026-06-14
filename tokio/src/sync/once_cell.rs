use super::{Semaphore, SemaphorePermit, TryAcquireError};
use crate::loom::cell::UnsafeCell;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::mem::MaybeUninit;
use std::ops::Drop;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};

// 本文件包含 `OnceCell` 的实现。该 cell 的安全性原则是：任何持有 `&OnceCell`
// 的线程都可以按以下规则访问 `value` 字段：
//
//  1. 当 `value_set` 为 false 时，`value` 字段可以由持有 semaphore permit 的线程修改。
//  2. 当 `value_set` 为 true 时，任何线程都可以不可变访问 `value` 字段。
//
// 一个不变量是：如果 semaphore 已关闭，则 `value_set` 为 true。反过来不一定成立；
// 但若反向不成立，semaphore 可能没有任何可用 permit。
//
// 持有 `&mut OnceCell` 的线程只要维持这些不变量，就可以用任意方式修改值。

/// 只能写入一次的线程安全 cell。
///
/// `OnceCell` 通常用于全局变量：这些变量需要在首次使用时初始化一次，之后不再改变。
/// Tokio 中的 `OnceCell` 允许初始化过程是异步的。
///
/// # 示例
///
/// ```
/// use tokio::sync::OnceCell;
///
/// async fn some_computation() -> u32 {
///     1 + 1
/// }
///
/// static ONCE: OnceCell<u32> = OnceCell::const_new();
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let result = ONCE.get_or_init(some_computation).await;
/// assert_eq!(*result, 2);
/// # }
/// ```
///
/// 为访问该值编写一个包装方法通常很有用。
///
/// ```
/// use tokio::sync::OnceCell;
///
/// static ONCE: OnceCell<u32> = OnceCell::const_new();
///
/// async fn get_global_integer() -> &'static u32 {
///     ONCE.get_or_init(|| async {
///         1 + 1
///     }).await
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let result = get_global_integer().await;
/// assert_eq!(*result, 2);
/// # }
/// ```
pub struct OnceCell<T> {
    value_set: AtomicBool,
    value: UnsafeCell<MaybeUninit<T>>,
    semaphore: Semaphore,
}

impl<T> Default for OnceCell<T> {
    fn default() -> OnceCell<T> {
        OnceCell::new()
    }
}

impl<T: fmt::Debug> fmt::Debug for OnceCell<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("OnceCell")
            .field("value", &self.get())
            .finish()
    }
}

impl<T: Clone> Clone for OnceCell<T> {
    fn clone(&self) -> OnceCell<T> {
        OnceCell::new_with(self.get().cloned())
    }
}

impl<T: PartialEq> PartialEq for OnceCell<T> {
    fn eq(&self, other: &OnceCell<T>) -> bool {
        self.get() == other.get()
    }
}

impl<T: Eq> Eq for OnceCell<T> {}

impl<T> Drop for OnceCell<T> {
    fn drop(&mut self) {
        if self.initialized_mut() {
            unsafe {
                self.value
                    .with_mut(|ptr| ptr::drop_in_place((*ptr).as_mut_ptr()));
            };
        }
    }
}

impl<T> From<T> for OnceCell<T> {
    fn from(value: T) -> Self {
        OnceCell {
            value_set: AtomicBool::new(true),
            value: UnsafeCell::new(MaybeUninit::new(value)),
            semaphore: Semaphore::new_closed(),
        }
    }
}

impl<T> OnceCell<T> {
    /// 创建一个新的空 `OnceCell` 实例。
    pub fn new() -> Self {
        OnceCell {
            value_set: AtomicBool::new(false),
            value: UnsafeCell::new(MaybeUninit::uninit()),
            semaphore: Semaphore::new(1),
        }
    }

    /// 创建一个新的空 `OnceCell` 实例。
    ///
    /// 与 `OnceCell::new` 等价，但可以用于静态变量。
    ///
    /// 使用 `tracing` [unstable feature] 时，通过 `const_new` 创建的 `OnceCell`
    /// 不会被 instrument，因此不会显示在 [`tokio-console`] 中。如果需要创建被
    /// instrument 的对象，应改用 [`OnceCell::new`]。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::OnceCell;
    ///
    /// static ONCE: OnceCell<u32> = OnceCell::const_new();
    ///
    /// async fn get_global_integer() -> &'static u32 {
    ///     ONCE.get_or_init(|| async {
    ///         1 + 1
    ///     }).await
    /// }
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let result = get_global_integer().await;
    /// assert_eq!(*result, 2);
    /// # }
    /// ```
    ///
    /// [`tokio-console`]: https://github.com/tokio-rs/console
    /// [unstable feature]: crate#unstable-features
    #[cfg(not(all(loom, test)))]
    pub const fn const_new() -> Self {
        OnceCell {
            value_set: AtomicBool::new(false),
            value: UnsafeCell::new(MaybeUninit::uninit()),
            semaphore: Semaphore::const_new(1),
        }
    }

    /// 创建一个新的 `OnceCell`，并在存在提供值时包含该值。
    ///
    /// 如果 `Option` 为 `None`，则等价于 `OnceCell::new`。
    ///
    /// [`OnceCell::new`]: crate::sync::OnceCell::new
    // 等 https://github.com/rust-lang/rust/issues/73255 落地，并且 tokio MSRV
    // 提升到包含其稳定化的 rustc 版本后，可以通过创建 `Semaphore::const_new_closed`
    // 让该函数可在 const 上下文中使用。
    pub fn new_with(value: Option<T>) -> Self {
        if let Some(v) = value {
            OnceCell::from(v)
        } else {
            OnceCell::new()
        }
    }

    /// 创建一个新的 `OnceCell`，其中包含提供的值。
    ///
    /// # 示例
    ///
    /// 使用 `tracing` [unstable feature] 时，通过 `const_new_with` 创建的 `OnceCell`
    /// 不会被 instrument，因此不会显示在 [`tokio-console`] 中。如果需要创建被
    /// instrument 的对象，应改用 [`OnceCell::new_with`]。
    ///
    /// ```
    /// use tokio::sync::OnceCell;
    ///
    /// static ONCE: OnceCell<u32> = OnceCell::const_new_with(1);
    ///
    /// async fn get_global_integer() -> &'static u32 {
    ///     ONCE.get_or_init(|| async {
    ///         1 + 1
    ///     }).await
    /// }
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let result = get_global_integer().await;
    /// assert_eq!(*result, 1);
    /// # }
    /// ```
    ///
    /// [`tokio-console`]: https://github.com/tokio-rs/console
    /// [unstable feature]: crate#unstable-features
    #[cfg(not(all(loom, test)))]
    pub const fn const_new_with(value: T) -> Self {
        OnceCell {
            value_set: AtomicBool::new(true),
            value: UnsafeCell::new(MaybeUninit::new(value)),
            semaphore: Semaphore::const_new_closed(),
        }
    }

    /// 如果 `OnceCell` 当前包含值，则返回 `true`；否则返回 `false`。
    pub fn initialized(&self) -> bool {
        // 使用 acquire ordering，使任何从该原子读取到 true 的线程都能读取该值。
        self.value_set.load(Ordering::Acquire)
    }

    /// 如果 `OnceCell` 当前包含值，则返回 `true`；否则返回 `false`。
    fn initialized_mut(&mut self) -> bool {
        *self.value_set.get_mut()
    }

    // SAFETY: OnceCell 不能为空。
    unsafe fn get_unchecked(&self) -> &T {
        unsafe { &*self.value.with(|ptr| (*ptr).as_ptr()) }
    }

    // SAFETY: OnceCell 不能为空。
    unsafe fn get_unchecked_mut(&mut self) -> &mut T {
        // SAFETY:
        //
        // 1. 调用方保证 OnceCell 已初始化。
        // 2. `&mut self` 保证不存在指向该值的其他引用。
        unsafe { &mut *self.value.with_mut(|ptr| (*ptr).as_mut_ptr()) }
    }

    fn set_value(&self, value: T, permit: SemaphorePermit<'_>) -> &T {
        // SAFETY: 我们持有 semaphore 上唯一的 permit。
        unsafe {
            self.value.with_mut(|ptr| (*ptr).as_mut_ptr().write(value));
        }

        // 使用 release ordering，使任何从该原子读取到 true 的线程都能读取刚刚存储的值。
        self.value_set.store(true, Ordering::Release);
        self.semaphore.close();
        permit.forget();

        // SAFETY: 刚刚已初始化该 cell。
        unsafe { self.get_unchecked() }
    }

    /// 返回当前存储在 `OnceCell` 中的值引用；如果 `OnceCell` 为空，则返回 `None`。
    pub fn get(&self) -> Option<&T> {
        if self.initialized() {
            Some(unsafe { self.get_unchecked() })
        } else {
            None
        }
    }

    /// 返回当前存储在 `OnceCell` 中的值的可变引用；如果 `OnceCell` 为空，则返回 `None`。
    ///
    /// 由于该调用会可变借用 `OnceCell`，因此可以安全地修改 `OnceCell` 内部的值：
    /// 可变借用已经在静态层面保证不存在其他引用。
    pub fn get_mut(&mut self) -> Option<&mut T> {
        if self.initialized_mut() {
            Some(unsafe { self.get_unchecked_mut() })
        } else {
            None
        }
    }

    /// 如果 `OnceCell` 为空，则把它的值设置为给定值。
    ///
    /// 如果 `OnceCell` 已经有值，该调用会返回 [`SetError::AlreadyInitializedError`] 失败。
    ///
    /// 如果 `OnceCell` 为空，但其他任务当前正在尝试设置该值，该调用会返回
    /// [`SetError::InitializingError`] 失败。
    ///
    /// [`SetError::AlreadyInitializedError`]: crate::sync::SetError::AlreadyInitializedError
    /// [`SetError::InitializingError`]: crate::sync::SetError::InitializingError
    pub fn set(&self, value: T) -> Result<(), SetError<T>> {
        if self.initialized() {
            return Err(SetError::AlreadyInitializedError(value));
        }

        // 另一个任务可能正在初始化该 cell；这种情况下 `try_acquire` 会返回错误。
        // 如果成功获取 permit，则可以设置该值。
        match self.semaphore.try_acquire() {
            Ok(permit) => {
                debug_assert!(!self.initialized());
                self.set_value(value, permit);
                Ok(())
            }
            Err(TryAcquireError::NoPermits) => {
                // 其他任务正持有 permit，并且当前正在尝试初始化该值。
                Err(SetError::InitializingError(value))
            }
            Err(TryAcquireError::Closed) => {
                // semaphore 已关闭。其他任务已经初始化了该值。
                Err(SetError::AlreadyInitializedError(value))
            }
        }
    }

    /// 获取 `OnceCell` 中当前的值；若尚未初始化，则使用给定异步操作初始化它。
    ///
    /// 如果其他任务当前正在初始化 `OnceCell`，该调用会等待该任务完成，然后返回它产生的值。
    ///
    /// 如果提供的操作被取消或 panic，本次初始化尝试会被取消。如果还有其他任务正在等待该值初始化，
    /// 其中一个会启动下一次初始化尝试。
    ///
    /// 如果 `f` 尝试递归初始化该 cell，则会死锁。
    pub async fn get_or_init<F, Fut>(&self, f: F) -> &T
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = T>,
    {
        crate::trace::async_trace_leaf().await;

        if self.initialized() {
            // SAFETY: OnceCell 已完全初始化。
            unsafe { self.get_unchecked() }
        } else {
            // 这里尝试获取 semaphore permit。持有 permit 后可以设置 OnceCell 的值，
            // 并防止其他任务在我们持有 permit 时初始化 OnceCell。
            match self.semaphore.acquire().await {
                Ok(permit) => {
                    debug_assert!(!self.initialized());

                    // 如果 `f()` panic 或调用了 `select!`，这次 `get_or_init` 调用会中止，
                    // semaphore permit 会被 drop。
                    let value = f().await;

                    self.set_value(value, permit)
                }
                Err(_) => {
                    debug_assert!(self.initialized());

                    // SAFETY: semaphore 已关闭。这只会在 OnceCell 完全初始化时发生。
                    unsafe { self.get_unchecked() }
                }
            }
        }
    }

    /// 获取 `OnceCell` 中当前的值；若尚未初始化，则使用给定异步操作初始化它。
    ///
    /// 如果其他任务当前正在初始化 `OnceCell`，该调用会等待该任务完成，然后返回它产生的值。
    ///
    /// 如果提供的操作返回错误、被取消或 panic，本次初始化尝试会被取消。
    /// 如果还有其他任务正在等待该值初始化，其中一个会启动下一次初始化尝试。
    ///
    /// 如果 `f` 尝试递归初始化该 cell，则会死锁。
    pub async fn get_or_try_init<E, F, Fut>(&self, f: F) -> Result<&T, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        crate::trace::async_trace_leaf().await;

        if self.initialized() {
            // SAFETY: OnceCell 已完全初始化。
            unsafe { Ok(self.get_unchecked()) }
        } else {
            // 这里尝试获取 semaphore permit。持有 permit 后可以设置 OnceCell 的值，
            // 并防止其他任务在我们持有 permit 时初始化 OnceCell。
            match self.semaphore.acquire().await {
                Ok(permit) => {
                    debug_assert!(!self.initialized());

                    // 如果 `f()` panic 或调用了 `select!`，这次 `get_or_try_init` 调用会中止，
                    // semaphore permit 会被 drop。
                    let value = f().await;

                    match value {
                        Ok(value) => Ok(self.set_value(value, permit)),
                        Err(e) => Err(e),
                    }
                }
                Err(_) => {
                    debug_assert!(self.initialized());

                    // SAFETY: semaphore 已关闭。这只会在 OnceCell 完全初始化时发生。
                    unsafe { Ok(self.get_unchecked()) }
                }
            }
        }
    }

    /// 从 cell 中取出值，并在此过程中销毁 cell。
    /// 如果 cell 为空，则返回 `None`。
    pub fn into_inner(mut self) -> Option<T> {
        if self.initialized_mut() {
            // 设为未初始化，使 `OnceCell` 的析构函数能正常工作。
            *self.value_set.get_mut() = false;
            Some(unsafe { self.value.with(|ptr| ptr::read(ptr).assume_init()) })
        } else {
            None
        }
    }

    /// 取得当前值的所有权，并让 cell 变为空。
    /// 如果 cell 为空，则返回 `None`。
    pub fn take(&mut self) -> Option<T> {
        std::mem::take(self).into_inner()
    }
}

// 由于 `get` 会提供 OnceCell 内部值的不可变引用，所以只有 T 为 Sync 时 OnceCell 才能是 Sync；
// 否则 OnceCell 会允许跨线程共享 !Sync 值的引用。OnceCell 为 Sync 还需要 T 为 Send，
// 因为可以在 `&OnceCell<T>` 上使用 `set` 跨线程发送 T 类型的值。
unsafe impl<T: Sync + Send> Sync for OnceCell<T> {}

// 对 OnceCell 值的访问由 semaphore permit 和 `value_set` 上的原子操作保护，
// 因此只要 T 本身是 Send，就可以安全地把它发送到另一个线程。
unsafe impl<T: Send> Send for OnceCell<T> {}

/// [`OnceCell::set`] 可能返回的错误。
///
/// [`OnceCell::set`]: crate::sync::OnceCell::set
#[derive(Debug, PartialEq, Eq)]
pub enum SetError<T> {
    /// 调用 [`OnceCell::set`] 时，该 cell 已经完成初始化。
    ///
    /// [`OnceCell::set`]: crate::sync::OnceCell::set
    AlreadyInitializedError(T),

    /// 该 cell 当前正在初始化。
    InitializingError(T),
}

impl<T> fmt::Display for SetError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SetError::AlreadyInitializedError(_) => write!(f, "AlreadyInitializedError"),
            SetError::InitializingError(_) => write!(f, "InitializingError"),
        }
    }
}

impl<T: fmt::Debug> Error for SetError<T> {}

impl<T> SetError<T> {
    /// `SetError` 是否为 `SetError::AlreadyInitializedError`。
    pub fn is_already_init_err(&self) -> bool {
        match self {
            SetError::AlreadyInitializedError(_) => true,
            SetError::InitializingError(_) => false,
        }
    }

    /// `SetError` 是否为 `SetError::InitializingError`。
    pub fn is_initializing_err(&self) -> bool {
        match self {
            SetError::AlreadyInitializedError(_) => false,
            SetError::InitializingError(_) => true,
        }
    }
}
