use super::Notify;

use crate::loom::cell::UnsafeCell;
use crate::loom::sync::atomic::AtomicBool;

use std::error::Error;
use std::fmt;
use std::future::{poll_fn, Future};
use std::mem::MaybeUninit;
use std::ops::Drop;
use std::ptr;
use std::sync::atomic::Ordering;
use std::task::Poll;

// # `SetOnce` 实现说明
//
// `SetOnce` 的值只能在初始化阶段写入一次。
//
// - `value_set == false`：`value` 尚未初始化，`wait()` future 会继续等待。
// - `value_set == true`：`value` 已初始化，`wait()` 完成，`get()` 返回 `Some(&T)`。
// - `set()` 成功后值不可再变更；后续 `set()` 返回 `SetOnceError` 并交还调用者的值。
//
// 写入端复用 `Notify` 的 waiter-list 锁，既保证同一时刻只有一个 setter 写入
// `UnsafeCell<MaybeUninit<T>>`，也负责在写入完成后唤醒所有等待者。

/// 只能写入一次的线程安全 cell。
///
/// `SetOnce` 的灵感来自 Python 的 [`asyncio.Event`] 类型。它可用于等待 `SetOnce`
/// 的值被设置，行为类似一种“event”机制。
///
/// # 示例
///
/// ```
/// use tokio::sync::{SetOnce, SetOnceError};
///
/// static ONCE: SetOnce<u32> = SetOnce::const_new();
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), SetOnceError<u32>> {
///
/// // 在某个任务中设置值。
/// tokio::spawn(async move { ONCE.set(20) });
///
/// // 使用 .get 检查不会阻塞主线程。
/// println!("{:?}", ONCE.get());
///
/// // 等待直到值被设置。
/// println!("{:?}", ONCE.wait().await);
///
/// Ok(())
/// # }
/// ```
///
/// `SetOnce` 通常用于全局变量：这些变量需要在首次使用时初始化一次，之后不再改变。
/// Tokio 中的 `SetOnce` 允许初始化过程是异步的。
///
/// # 示例
///
/// ```
/// use tokio::sync::{SetOnce, SetOnceError};
/// use std::sync::Arc;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), SetOnceError<u32>> {
/// let once = SetOnce::new();
///
/// let arc = Arc::new(once);
/// let first_cl = Arc::clone(&arc);
/// let second_cl = Arc::clone(&arc);
///
/// // 在任务中设置值。
/// tokio::spawn(async move { first_cl.set(20) }).await.unwrap()?;
///
/// // 在任务内部等待，避免阻塞主线程。
/// tokio::spawn(async move {
///     // 在异步上下文中等待值被设置。
///     assert_eq!(*second_cl.wait().await, 20);
/// }).await.unwrap();
///
/// // 后续 set 调用会失败。
/// assert!(arc.set(30).is_err());
///
/// println!("{:?}", arc.get());
///
/// Ok(())
/// # }
/// ```
///
/// [`asyncio.Event`]: https://docs.python.org/3/library/asyncio-sync.html#asyncio.Event
pub struct SetOnce<T> {
    /// 初始化标志。
    ///
    /// `set()` 写入值后用 Release store 置为 true；`get()`/`initialized()`
    /// 用 Acquire load 读取，确保看到 true 时也能看到已写入的 `value`。
    value_set: AtomicBool,

    /// 只写入一次的存储槽。
    ///
    /// 在 `value_set == false` 时未初始化；只有持有 `notify` 的 waiter-list 锁的 setter
    /// 可以写入。
    value: UnsafeCell<MaybeUninit<T>>,

    /// 等待初始化完成的通知器，同时在 `set()` 中作为 setter 之间的互斥门闩。
    notify: Notify,
}

impl<T> Default for SetOnce<T> {
    fn default() -> SetOnce<T> {
        SetOnce::new()
    }
}

impl<T: fmt::Debug> fmt::Debug for SetOnce<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("SetOnce")
            .field("value", &self.get())
            .finish()
    }
}

impl<T: Clone> Clone for SetOnce<T> {
    fn clone(&self) -> SetOnce<T> {
        SetOnce::new_with(self.get().cloned())
    }
}

impl<T: PartialEq> PartialEq for SetOnce<T> {
    fn eq(&self, other: &SetOnce<T>) -> bool {
        self.get() == other.get()
    }
}

impl<T: Eq> Eq for SetOnce<T> {}

impl<T> Drop for SetOnce<T> {
    fn drop(&mut self) {
        // TODO：使用 get_mut()。
        if self.value_set.load(Ordering::Relaxed) {
            // Safety: `value_set == true` 表示 `value` 已经初始化，且 `drop(&mut self)`
            // 拥有独占访问权，因此可以原地 drop `T`。
            unsafe { self.value.with_mut(|ptr| ptr::drop_in_place(ptr as *mut T)) }
        }
    }
}

impl<T> From<T> for SetOnce<T> {
    fn from(value: T) -> Self {
        SetOnce {
            value_set: AtomicBool::new(true),
            value: UnsafeCell::new(MaybeUninit::new(value)),
            notify: Notify::new(),
        }
    }
}

impl<T> SetOnce<T> {
    /// 创建一个新的空 `SetOnce` 实例。
    pub fn new() -> Self {
        Self {
            value_set: AtomicBool::new(false),
            value: UnsafeCell::new(MaybeUninit::uninit()),
            notify: Notify::new(),
        }
    }

    /// 创建一个新的空 `SetOnce` 实例。
    ///
    /// 与 `SetOnce::new` 等价，但可以用于静态变量。
    ///
    /// 使用 `tracing` [unstable feature] 时，通过 `const_new` 创建的 `SetOnce`
    /// 不会被 instrument，因此不会显示在 [`tokio-console`] 中。如果需要创建被
    /// instrument 的对象，应改用 [`SetOnce::new`]。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::{SetOnce, SetOnceError};
    ///
    /// static ONCE: SetOnce<u32> = SetOnce::const_new();
    ///
    /// fn get_global_integer() -> Result<Option<&'static u32>, SetOnceError<u32>> {
    ///     ONCE.set(2)?;
    ///     Ok(ONCE.get())
    /// }
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), SetOnceError<u32>> {
    /// let result = get_global_integer()?;
    ///
    /// assert_eq!(result, Some(&2));
    /// Ok(())
    /// # }
    /// ```
    ///
    /// [`tokio-console`]: https://github.com/tokio-rs/console
    /// [unstable feature]: crate#unstable-features
    #[cfg(not(all(loom, test)))]
    pub const fn const_new() -> Self {
        Self {
            value_set: AtomicBool::new(false),
            value: UnsafeCell::new(MaybeUninit::uninit()),
            notify: Notify::const_new(),
        }
    }

    /// 创建一个新的 `SetOnce`，并在存在提供值时包含该值。
    ///
    /// 如果 `Option` 为 `None`，则等价于 `SetOnce::new`。
    ///
    /// [`SetOnce::new`]: crate::sync::SetOnce::new
    pub fn new_with(value: Option<T>) -> Self {
        if let Some(v) = value {
            SetOnce::from(v)
        } else {
            SetOnce::new()
        }
    }

    /// 创建一个新的 `SetOnce`，其中包含提供的值。
    ///
    /// # 示例
    ///
    /// 使用 `tracing` [unstable feature] 时，通过 `const_new_with` 创建的 `SetOnce`
    /// 不会被 instrument，因此不会显示在 [`tokio-console`] 中。如果需要创建被
    /// instrument 的对象，应改用 [`SetOnce::new_with`]。
    ///
    /// ```
    /// use tokio::sync::SetOnce;
    ///
    /// static ONCE: SetOnce<u32> = SetOnce::const_new_with(1);
    ///
    /// fn get_global_integer() -> Option<&'static u32> {
    ///     ONCE.get()
    /// }
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let result = get_global_integer();
    ///
    /// assert_eq!(result, Some(&1));
    /// # }
    /// ```
    ///
    /// [`tokio-console`]: https://github.com/tokio-rs/console
    /// [unstable feature]: crate#unstable-features
    #[cfg(not(all(loom, test)))]
    pub const fn const_new_with(value: T) -> Self {
        Self {
            value_set: AtomicBool::new(true),
            value: UnsafeCell::new(MaybeUninit::new(value)),
            notify: Notify::const_new(),
        }
    }

    /// 如果 `SetOnce` 当前包含值，则返回 `true`；否则返回 `false`。
    pub fn initialized(&self) -> bool {
        // 使用 acquire ordering，以便能读取/捕获通过 `Ordering::Release`
        // 完成的任何写入。
        self.value_set.load(Ordering::Acquire)
    }

    // Safety: 调用者必须保证 `SetOnce` 非空；这通常由 Acquire 读取到
    // `value_set == true` 证明。
    unsafe fn get_unchecked(&self) -> &T {
        unsafe { &*self.value.with(|ptr| (*ptr).as_ptr()) }
    }

    /// 返回当前存储在 `SetOnce` 中的值引用；如果 `SetOnce` 为空，则返回 `None`。
    pub fn get(&self) -> Option<&T> {
        if self.initialized() {
            // Safety: `initialized()` 的 Acquire load 已确认值完成初始化。
            Some(unsafe { self.get_unchecked() })
        } else {
            None
        }
    }

    /// 如果 `SetOnce` 为空，则把它的值设置为给定值。
    ///
    /// 如果 `SetOnce` 已经有值，该调用会返回 [`SetOnceError`] 失败。
    ///
    /// [`SetOnceError`]: crate::sync::SetOnceError
    pub fn set(&self, value: T) -> Result<(), SetOnceError<T>> {
        if self.initialized() {
            return Err(SetOnceError(value));
        }

        // `NotifyGuard` 持有内部 waiter-list 锁。这里复用它作为 setter 互斥锁，
        // 避免两个 `set()` 同时写入同一个 `UnsafeCell`。
        let guard = self.notify.lock_waiter_list();

        if self.initialized() {
            return Err(SetOnceError(value));
        }

        // Safety: 当前持有 setter 互斥锁，并且二次检查确认 `value_set == false`，
        // 因此这是对未初始化槽位的唯一写入。
        unsafe {
            self.value.with_mut(|ptr| (*ptr).as_mut_ptr().write(value));
        }

        // Release 与 `initialized()`/`get()` 中的 Acquire 配对，保证读到 true 的线程
        // 能看到刚写入的 `value`。
        self.value_set.store(true, Ordering::Release);

        // 在仍持有 waiter-list 锁的 guard 上广播，避免等待者在注册和检查之间丢失通知。
        guard.notify_waiters();

        Ok(())
    }

    /// 从 cell 中取出值，并在此过程中销毁 cell。
    /// 如果 cell 为空，则返回 `None`。
    pub fn into_inner(self) -> Option<T> {
        // TODO：使用 get_mut()。
        let value_set = self.value_set.load(Ordering::Relaxed);

        if value_set {
            // 由于已经取得 self 的所有权，它的 drop 实现会在本函数结束时调用。
            // 为避免 double free，这里先把 value_set 设为 false，使 drop 实现不会再次
            // 尝试 drop 该值。
            self.value_set.store(false, Ordering::Relaxed);

            // Safety: `self` 已被按值取得且 `value_set` 原本为 true。先把标志清空，
            // 避免 `Drop` 再次释放，然后把已初始化的值移动出来。
            Some(unsafe { self.value.with_mut(|ptr| ptr::read(ptr).assume_init()) })
        } else {
            None
        }
    }

    /// 等待直到值被设置。
    ///
    /// 如果 `SetOnce` 已经初始化，则会立即返回该值。
    ///
    /// # 取消安全性
    ///
    /// 该方法是取消安全的。
    pub async fn wait(&self) -> &T {
        loop {
            if let Some(val) = self.get() {
                return val;
            }

            let notify_fut = self.notify.notified();
            pin!(notify_fut);

            poll_fn(|cx| {
                // 先向 `Notify` 注册，再检查 `value_set`，覆盖“检查为空之后、注册之前”
                // setter 完成的竞态。
                let ret = notify_fut.as_mut().poll(cx);
                if self.value_set.load(Ordering::Relaxed) {
                    return Poll::Ready(());
                }
                ret
            })
            .await;
        }
    }
}

// Safety: `get` 会暴露 `&T`，因此 `T` 必须是 `Sync`；`set(&self, T)` 可跨线程把
// `T` 放入 cell，因此还需要 `T: Send`。
unsafe impl<T: Sync + Send> Sync for SetOnce<T> {}

// Safety: 初始化状态由 `value_set` 原子标志和 Release/Acquire 配对保护；
// 只要 `T: Send`，把 `SetOnce<T>` 移动到其他线程是安全的。
unsafe impl<T: Send> Send for SetOnce<T> {}

/// [`SetOnce::set`] 可能返回的错误。
///
/// 该错误表示调用 set 时，`SetOnce` 已经完成初始化。
///
/// [`SetOnce::set`]: crate::sync::SetOnce::set
#[derive(Debug, PartialEq, Eq)]
pub struct SetOnceError<T>(pub T);

impl<T> fmt::Display for SetOnceError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SetOnceError")
    }
}

impl<T: fmt::Debug> Error for SetOnceError<T> {}
