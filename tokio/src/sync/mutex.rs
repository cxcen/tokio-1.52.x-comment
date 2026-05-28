#![cfg_attr(not(feature = "sync"), allow(unreachable_pub, dead_code))]

use crate::sync::batch_semaphore as semaphore;
#[cfg(all(tokio_unstable, feature = "tracing"))]
use crate::util::trace;

use std::cell::UnsafeCell;
use std::error::Error;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::{fmt, mem, ptr};

/// 类似 `Mutex` 的异步互斥锁。
///
/// 该类型的行为接近 [`std::sync::Mutex`]，但有两个主要差异：
/// [`lock`] 是异步方法，不会阻塞线程；同时返回的锁保护对象被设计为可以跨 `.await` 点持有。
///
/// Tokio 的 `Mutex` 保证 FIFO 顺序。任务调用 [`lock`] 的顺序，就是它们最终获取锁的顺序。
///
/// # 应该使用哪一种互斥锁？
///
/// 在异步代码中使用标准库的普通 [`Mutex`][std] 是可行且经常更合适的选择。
///
/// 异步互斥锁相对阻塞互斥锁的核心能力，是允许锁保护对象跨 `.await` 点继续持有。
/// 这也让异步互斥锁比阻塞互斥锁成本更高；只要场景允许，应优先使用阻塞互斥锁。
/// 异步互斥锁的主要用途，是为数据库连接等 IO 资源提供共享可变访问。
/// 如果互斥锁背后只是普通数据，通常更适合使用标准库或 [`parking_lot`] 提供的阻塞互斥锁。
///
/// 需要注意的是，在任务不会在线程间移动的场景下，编译器未必会阻止你把标准库 `Mutex`
/// 的保护对象跨 `.await` 点持有；但这种写法在实践中几乎不会得到正确的并发代码，并且很容易导致死锁。
///
/// 常见做法是把 `Arc<Mutex<...>>` 包装在一个结构体中，由该结构体提供非异步方法来操作内部数据，
/// 并且只在这些方法内部加锁。[mini-redis] 示例展示了这种模式。
///
/// 此外，如果确实需要共享访问某个 IO 资源，通常更好的方式是派生一个任务负责管理该资源，
/// 然后通过消息传递与该任务通信。
///
/// [std]: std::sync::Mutex
/// [`parking_lot`]: https://docs.rs/parking_lot
/// [mini-redis]: https://github.com/tokio-rs/mini-redis/blob/master/src/db.rs
///
/// # 示例
///
/// ```rust,no_run
/// use tokio::sync::Mutex;
/// use std::sync::Arc;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let data1 = Arc::new(Mutex::new(0));
/// let data2 = Arc::clone(&data1);
///
/// tokio::spawn(async move {
///     let mut lock = data2.lock().await;
///     *lock += 1;
/// });
///
/// let mut lock = data1.lock().await;
/// *lock += 1;
/// # }
/// ```
///
///
/// ```rust,no_run
/// use tokio::sync::Mutex;
/// use std::sync::Arc;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let count = Arc::new(Mutex::new(0));
///
/// for i in 0..5 {
///     let my_count = Arc::clone(&count);
///     tokio::spawn(async move {
///         for j in 0..10 {
///             let mut lock = my_count.lock().await;
///             *lock += 1;
///             println!("{} {} {}", i, j, lock);
///         }
///     });
/// }
///
/// loop {
///     if *count.lock().await >= 50 {
///         break;
///     }
/// }
/// println!("Count hit 50.");
/// # }
/// ```
/// 这个示例有几点需要注意：
///
/// 1. 互斥锁被包在 [`Arc`] 中，这样才能在线程之间共享。
/// 2. 每个派生任务都会在每次循环中获取一次锁，并在本轮循环结束后释放。
/// 3. 修改 `Mutex` 保护的数据时，需要对获取到的锁保护对象解引用，如示例中的赋值位置所示。
///
/// Tokio 的 `Mutex` 使用简单的 FIFO（先进先出）策略，所有 [`lock`] 调用会按发起顺序完成。
/// 因此，它在把锁分配给内部数据访问者时是公平且可预测的。
/// 每轮循环之后锁都会被释放并重新获取，所以每个任务递增一次值之后都会回到队列末尾。
/// 任务启动时机仍然存在一定不确定性，但它们开始竞争后会按 FIFO 顺序交替前进。
/// 最后，由于任意时刻只有一个有效锁保护对象，修改内部值时不会产生数据竞争。
///
/// 与 [`std::sync::Mutex`] 不同，此实现不会在持有 [`MutexGuard`] 的线程 panic 时把互斥锁标记为中毒。
/// 这种情况下互斥锁会被解锁；如果 panic 被捕获，被互斥锁保护的数据可能处于不一致状态。
///
/// [`Mutex`]: struct@Mutex
/// [`MutexGuard`]: struct@MutexGuard
/// [`Arc`]: struct@std::sync::Arc
/// [`std::sync::Mutex`]: struct@std::sync::Mutex
/// [`Send`]: trait@std::marker::Send
/// [`lock`]: method@Mutex::lock
pub struct Mutex<T: ?Sized> {
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    resource_span: tracing::Span,
    s: semaphore::Semaphore,
    c: UnsafeCell<T>,
}

/// 已持有 `Mutex` 的句柄。由于该保护对象是 [`Send`]，它可以跨任意 `.await` 点持有。
///
/// 只要持有此保护对象，就拥有底层 `T` 的独占访问权。
/// 该保护对象内部借用了 `Mutex`，因此只要保护对象存在，互斥锁本身就不会被释放。
///
/// 保护对象被释放时会自动释放锁，之后新的 `lock` 调用才能再次成功。
#[clippy::has_significant_drop]
#[must_use = "if unused the Mutex will immediately unlock"]
pub struct MutexGuard<'a, T: ?Sized> {
    // 修改此结构体字段时，必须同步更新 `skip_drop` 方法。
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    resource_span: tracing::Span,
    lock: &'a Mutex<T>,
}

/// 已持有 `Mutex` 的拥有型句柄。
///
/// 该保护对象只能从包在 [`Arc`] 中的 `Mutex` 获取。
/// 它的语义与 `MutexGuard` 相同，但不是借用 `Mutex`，而是克隆 `Arc` 并增加引用计数。
/// 因此它不同于 `MutexGuard`，可以拥有 `'static` 生命周期。
///
/// 只要持有此保护对象，就拥有底层 `T` 的独占访问权。
/// 该保护对象内部保留指向原始 `Mutex` 的引用计数指针，所以即使外部锁句柄消失，它仍然有效。
///
/// 保护对象被释放时会自动释放锁，之后新的 `lock` 调用才能再次成功。
///
/// [`Arc`]: std::sync::Arc
#[clippy::has_significant_drop]
pub struct OwnedMutexGuard<T: ?Sized> {
    // 修改此结构体字段时，必须同步更新 `skip_drop` 方法。
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    resource_span: tracing::Span,
    lock: Arc<Mutex<T>>,
}

/// 通过 [`MutexGuard::map`] 把已持有的 `Mutex` 投影到子字段后的句柄。
///
/// 该类型用于只持有受保护数据中的某个子字段。
///
/// [`MutexGuard::map`]: method@MutexGuard::map
#[clippy::has_significant_drop]
#[must_use = "if unused the Mutex will immediately unlock"]
pub struct MappedMutexGuard<'a, T: ?Sized> {
    // 修改此结构体字段时，必须同步更新 `skip_drop` 方法。
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    resource_span: tracing::Span,
    s: &'a semaphore::Semaphore,
    data: *mut T,
    // 告诉借用检查器：该保护对象逻辑上持有一个 `&mut T`。
    marker: PhantomData<&'a mut T>,
}

/// 通过 [`OwnedMutexGuard::map`] 把已持有的 `Mutex` 投影到子字段后的拥有型句柄。
///
/// 该类型用于只持有受保护数据中的某个子字段，同时继续通过 `Arc` 保持原始 `Mutex` 存活。
///
/// [`OwnedMutexGuard::map`]: method@OwnedMutexGuard::map
#[clippy::has_significant_drop]
#[must_use = "if unused the Mutex will immediately unlock"]
pub struct OwnedMappedMutexGuard<T: ?Sized, U: ?Sized = T> {
    // 修改此结构体字段时，必须同步更新 `skip_drop` 方法。
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    resource_span: tracing::Span,
    data: *mut U,
    lock: Arc<Mutex<T>>,
}

/// 在不运行 `MutexGuard` 的 `Drop` 实现时，用于拆分其字段的辅助类型。
#[allow(dead_code)] // 未直接读取的字段仍会参与 Drop 语义。
struct MutexGuardInner<'a, T: ?Sized> {
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    resource_span: tracing::Span,
    lock: &'a Mutex<T>,
}

/// 在不运行 `OwnedMutexGuard` 的 `Drop` 实现时，用于拆分其字段的辅助类型。
struct OwnedMutexGuardInner<T: ?Sized> {
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    resource_span: tracing::Span,
    lock: Arc<Mutex<T>>,
}

/// 在不运行 `MappedMutexGuard` 的 `Drop` 实现时，用于拆分其字段的辅助类型。
#[allow(dead_code)] // 未直接读取的字段仍会参与 Drop 语义。
struct MappedMutexGuardInner<'a, T: ?Sized> {
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    resource_span: tracing::Span,
    s: &'a semaphore::Semaphore,
    data: *mut T,
}

/// 在不运行 `OwnedMappedMutexGuard` 的 `Drop` 实现时，用于拆分其字段的辅助类型。
#[allow(dead_code)] // 未直接读取的字段仍会参与 Drop 语义。
struct OwnedMappedMutexGuardInner<T: ?Sized, U: ?Sized> {
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    resource_span: tracing::Span,
    data: *mut U,
    lock: Arc<Mutex<T>>,
}

// 只要 `T: Send`，在线程之间发送和共享 `Mutex<T>` 就是安全的。
// 如果 `T` 不是 `Send`，仍可以通过 `Mutex<T>` 访问 `T`，跨线程发送该锁会破坏 `T` 的线程边界。
unsafe impl<T> Send for Mutex<T> where T: ?Sized + Send {}
unsafe impl<T> Sync for Mutex<T> where T: ?Sized + Send {}
unsafe impl<T> Sync for MutexGuard<'_, T> where T: ?Sized + Send + Sync {}
unsafe impl<T> Sync for OwnedMutexGuard<T> where T: ?Sized + Send + Sync {}
unsafe impl<'a, T> Sync for MappedMutexGuard<'a, T> where T: ?Sized + Sync + 'a {}
unsafe impl<'a, T> Send for MappedMutexGuard<'a, T> where T: ?Sized + Send + 'a {}

unsafe impl<T, U> Sync for OwnedMappedMutexGuard<T, U>
where
    T: ?Sized + Send + Sync,
    U: ?Sized + Send + Sync,
{
}
unsafe impl<T, U> Send for OwnedMappedMutexGuard<T, U>
where
    T: ?Sized + Send,
    U: ?Sized + Send,
{
}

/// [`Mutex::try_lock`]、[`RwLock::try_read`] 和 [`RwLock::try_write`] 返回的错误。
///
/// `Mutex::try_lock` 只有在互斥锁已经被持有时才会失败。
///
/// `RwLock::try_read` 只有在锁当前由独占写者持有时才会失败。
///
/// `RwLock::try_write` 只有在锁当前由任意读者或独占写者持有时才会失败。
///
/// [`Mutex::try_lock`]: Mutex::try_lock
/// [`RwLock::try_read`]: fn@super::RwLock::try_read
/// [`RwLock::try_write`]: fn@super::RwLock::try_write
#[derive(Debug)]
pub struct TryLockError(pub(super) ());

impl fmt::Display for TryLockError {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(fmt, "operation would block")
    }
}

impl Error for TryLockError {}

#[test]
#[cfg(not(loom))]
fn bounds() {
    fn check_send<T: Send>() {}
    fn check_unpin<T: Unpin>() {}
    // 这里必须接收具体值，因为 async fn 的返回类型无法直接命名。
    fn check_send_sync_val<T: Send + Sync>(_t: T) {}
    fn check_send_sync<T: Send + Sync>() {}
    fn check_static<T: 'static>() {}
    fn check_static_val<T: 'static>(_t: T) {}

    check_send::<MutexGuard<'_, u32>>();
    check_send::<OwnedMutexGuard<u32>>();
    check_unpin::<Mutex<u32>>();
    check_send_sync::<Mutex<u32>>();
    check_static::<OwnedMutexGuard<u32>>();

    let mutex = Mutex::new(1);
    check_send_sync_val(mutex.lock());
    let arc_mutex = Arc::new(Mutex::new(1));
    check_send_sync_val(arc_mutex.clone().lock_owned());
    check_static_val(arc_mutex.lock_owned());
}

impl<T: ?Sized> Mutex<T> {
    /// 创建一个可直接使用的未加锁互斥锁。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Mutex;
    ///
    /// let lock = Mutex::new(5);
    /// ```
    #[track_caller]
    pub fn new(t: T) -> Self
    where
        T: Sized,
    {
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let resource_span = {
            let location = std::panic::Location::caller();

            tracing::trace_span!(
                parent: None,
                "runtime.resource",
                concrete_type = "Mutex",
                kind = "Sync",
                loc.file = location.file(),
                loc.line = location.line(),
                loc.col = location.column(),
            )
        };

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let s = resource_span.in_scope(|| {
            tracing::trace!(
                target: "runtime::resource::state_update",
                locked = false,
            );
            semaphore::Semaphore::new(1)
        });

        #[cfg(any(not(tokio_unstable), not(feature = "tracing")))]
        let s = semaphore::Semaphore::new(1);

        Self {
            c: UnsafeCell::new(t),
            s,
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span,
        }
    }

    /// 创建一个可直接使用的未加锁互斥锁，可用于常量上下文。
    ///
    /// 启用 `tracing` [不稳定功能] 时，通过 `const_new` 创建的 `Mutex` 不会被插桩，
    /// 因而不会显示在 [`tokio-console`] 中。如果需要观测该锁，应使用 [`Mutex::new`] 创建带插桩的对象。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Mutex;
    ///
    /// static LOCK: Mutex<i32> = Mutex::const_new(5);
    /// ```
    ///
    /// [`tokio-console`]: https://github.com/tokio-rs/console
    /// [不稳定功能]: crate#unstable-features
    #[cfg(not(all(loom, test)))]
    pub const fn const_new(t: T) -> Self
    where
        T: Sized,
    {
        Self {
            c: UnsafeCell::new(t),
            s: semaphore::Semaphore::const_new(1),
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: tracing::Span::none(),
        }
    }

    /// 锁定此互斥锁，当前任务会让出执行权直到获取锁。
    /// 成功获取锁后，函数返回 [`MutexGuard`]。
    ///
    /// 如果互斥锁可以立即获取，此调用通常不会让出给运行时；但这个行为并非在所有情况下都保证。
    ///
    /// # 取消安全
    ///
    /// 此方法使用队列按请求顺序公平分配锁。取消一次 `lock` 调用会丢失当前在队列中的位置。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Mutex;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mutex = Mutex::new(1);
    ///
    /// let mut n = mutex.lock().await;
    /// *n = 2;
    /// # }
    /// ```
    pub async fn lock(&self) -> MutexGuard<'_, T> {
        let acquire_fut = async {
            self.acquire().await;

            MutexGuard {
                lock: self,
                #[cfg(all(tokio_unstable, feature = "tracing"))]
                resource_span: self.resource_span.clone(),
            }
        };

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let acquire_fut = trace::async_op(
            move || acquire_fut,
            self.resource_span.clone(),
            "Mutex::lock",
            "poll",
            false,
        );

        #[allow(clippy::let_and_return)] // 禁用 tracing 时会触发该 lint。
        let guard = acquire_fut.await;

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        self.resource_span.in_scope(|| {
            tracing::trace!(
                target: "runtime::resource::state_update",
                locked = true,
            );
        });

        guard
    }

    /// 以阻塞方式锁定此 `Mutex`。成功获取锁后，函数返回 [`MutexGuard`]。
    ///
    /// 该方法适用于同一个互斥锁既要在异步代码中使用，也要在同步代码中使用的场景。
    ///
    /// # 何时 panic
    ///
    /// 如果在异步执行上下文中调用此函数，则 panic。
    ///
    /// - 如果你已经处于异步执行上下文，但需要调用执行这类 `blocking_` 操作的同步函数，
    ///   请考虑把该调用包装在 [`spawn_blocking()`][crate::runtime::Handle::spawn_blocking]
    ///   或 [`block_in_place()`][crate::task::block_in_place] 中。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use std::sync::Arc;
    /// use tokio::sync::Mutex;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let mutex =  Arc::new(Mutex::new(1));
    ///     let lock = mutex.lock().await;
    ///
    ///     let mutex1 = Arc::clone(&mutex);
    ///     let blocking_task = tokio::task::spawn_blocking(move || {
    ///         // 这里会阻塞到 `lock` 被释放。
    ///         let mut n = mutex1.blocking_lock();
    ///         *n = 2;
    ///     });
    ///
    ///     assert_eq!(*lock, 1);
    ///     // 释放锁。
    ///     drop(lock);
    ///
    ///     // 等待阻塞任务完成。
    ///     blocking_task.await.unwrap();
    ///
    ///     // 确认此时没有竞争者。
    ///     let n = mutex.try_lock().unwrap();
    ///     assert_eq!(*n, 2);
    /// }
    /// # }
    /// ```
    #[track_caller]
    #[cfg(feature = "sync")]
    #[cfg_attr(docsrs, doc(alias = "lock_blocking"))]
    pub fn blocking_lock(&self) -> MutexGuard<'_, T> {
        crate::future::block_on(self.lock())
    }

    /// 以阻塞方式锁定此 `Mutex`。成功获取锁后，函数返回 [`OwnedMutexGuard`]。
    ///
    /// 此方法与 [`Mutex::blocking_lock`] 语义相同，但返回的保护对象通过 [`Arc`] 持有 `Mutex`，
    /// 而不是借用它。因此调用此方法时 `Mutex` 必须包在 `Arc` 中；保护对象通过持有 `Arc`
    /// 保证互斥锁仍然存活，所以可以拥有 `'static` 生命周期。
    ///
    /// # 何时 panic
    ///
    /// 如果在异步执行上下文中调用此函数，则 panic。
    ///
    /// - 如果你已经处于异步执行上下文，但需要调用执行这类 `blocking_` 操作的同步函数，
    ///   请考虑把该调用包装在 [`spawn_blocking()`][crate::runtime::Handle::spawn_blocking]
    ///   或 [`block_in_place()`][crate::task::block_in_place] 中。
    ///
    /// # 示例
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use std::sync::Arc;
    /// use tokio::sync::Mutex;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let mutex =  Arc::new(Mutex::new(1));
    ///     let lock = mutex.lock().await;
    ///
    ///     let mutex1 = Arc::clone(&mutex);
    ///     let blocking_task = tokio::task::spawn_blocking(move || {
    ///         // 这里会阻塞到 `lock` 被释放。
    ///         let mut n = mutex1.blocking_lock_owned();
    ///         *n = 2;
    ///     });
    ///
    ///     assert_eq!(*lock, 1);
    ///     // 释放锁。
    ///     drop(lock);
    ///
    ///     // 等待阻塞任务完成。
    ///     blocking_task.await.unwrap();
    ///
    ///     // 确认此时没有竞争者。
    ///     let n = mutex.try_lock().unwrap();
    ///     assert_eq!(*n, 2);
    /// }
    /// # }
    /// ```
    #[track_caller]
    #[cfg(feature = "sync")]
    pub fn blocking_lock_owned(self: Arc<Self>) -> OwnedMutexGuard<T> {
        crate::future::block_on(self.lock_owned())
    }

    /// 锁定此互斥锁，当前任务会让出执行权直到获取锁。
    /// 成功获取锁后，函数返回 [`OwnedMutexGuard`]。
    ///
    /// 如果互斥锁可以立即获取，此调用通常不会让出给运行时；但这个行为并非在所有情况下都保证。
    ///
    /// 此方法与 [`Mutex::lock`] 语义相同，但返回的保护对象通过 [`Arc`] 持有 `Mutex`，
    /// 而不是借用它。因此调用此方法时 `Mutex` 必须包在 `Arc` 中；保护对象通过持有 `Arc`
    /// 保证互斥锁仍然存活，所以可以拥有 `'static` 生命周期。
    ///
    /// # 取消安全
    ///
    /// 此方法使用队列按请求顺序公平分配锁。取消一次 `lock_owned` 调用会丢失当前在队列中的位置。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Mutex;
    /// use std::sync::Arc;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mutex = Arc::new(Mutex::new(1));
    ///
    /// let mut n = mutex.clone().lock_owned().await;
    /// *n = 2;
    /// # }
    /// ```
    ///
    /// [`Arc`]: std::sync::Arc
    pub async fn lock_owned(self: Arc<Self>) -> OwnedMutexGuard<T> {
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let resource_span = self.resource_span.clone();

        let acquire_fut = async {
            self.acquire().await;

            OwnedMutexGuard {
                #[cfg(all(tokio_unstable, feature = "tracing"))]
                resource_span: self.resource_span.clone(),
                lock: self,
            }
        };

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let acquire_fut = trace::async_op(
            move || acquire_fut,
            resource_span,
            "Mutex::lock_owned",
            "poll",
            false,
        );

        #[allow(clippy::let_and_return)] // 禁用 tracing 时会触发该 lint。
        let guard = acquire_fut.await;

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        guard.resource_span.in_scope(|| {
            tracing::trace!(
                target: "runtime::resource::state_update",
                locked = true,
            );
        });

        guard
    }

    async fn acquire(&self) {
        crate::trace::async_trace_leaf().await;

        self.s.acquire(1).await.unwrap_or_else(|_| {
            // 信号量不会被显式关闭；互斥锁独占持有它，因此这里理论上不可达。
            unreachable!()
        });
    }

    /// 尝试立即获取锁；如果锁当前已经在别处被持有，则返回 [`TryLockError`]。
    ///
    /// [`TryLockError`]: TryLockError
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Mutex;
    /// # async fn dox() -> Result<(), tokio::sync::TryLockError> {
    ///
    /// let mutex = Mutex::new(1);
    ///
    /// let n = mutex.try_lock()?;
    /// assert_eq!(*n, 1);
    /// # Ok(())
    /// # }
    /// ```
    pub fn try_lock(&self) -> Result<MutexGuard<'_, T>, TryLockError> {
        match self.s.try_acquire(1) {
            Ok(()) => {
                let guard = MutexGuard {
                    lock: self,
                    #[cfg(all(tokio_unstable, feature = "tracing"))]
                    resource_span: self.resource_span.clone(),
                };

                #[cfg(all(tokio_unstable, feature = "tracing"))]
                self.resource_span.in_scope(|| {
                    tracing::trace!(
                        target: "runtime::resource::state_update",
                        locked = true,
                    );
                });

                Ok(guard)
            }
            Err(_) => Err(TryLockError(())),
        }
    }

    /// 返回指向内部数据的可变引用。
    ///
    /// 由于此调用会可变借用整个 `Mutex`，无需实际加锁：
    /// 可变借用已经在静态层面保证不存在其他活动锁保护对象。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Mutex;
    ///
    /// fn main() {
    ///     let mut mutex = Mutex::new(1);
    ///
    ///     let n = mutex.get_mut();
    ///     *n = 2;
    /// }
    /// ```
    pub fn get_mut(&mut self) -> &mut T {
        self.c.get_mut()
    }

    /// 尝试立即获取锁；如果锁当前已经在别处被持有，则返回 [`TryLockError`]。
    ///
    /// 此方法与 [`Mutex::try_lock`] 语义相同，但返回的保护对象通过 [`Arc`] 持有 `Mutex`，
    /// 而不是借用它。因此调用此方法时 `Mutex` 必须包在 `Arc` 中；保护对象通过持有 `Arc`
    /// 保证互斥锁仍然存活，所以可以拥有 `'static` 生命周期。
    ///
    /// [`TryLockError`]: TryLockError
    /// [`Arc`]: std::sync::Arc
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Mutex;
    /// use std::sync::Arc;
    /// # async fn dox() -> Result<(), tokio::sync::TryLockError> {
    ///
    /// let mutex = Arc::new(Mutex::new(1));
    ///
    /// let n = mutex.clone().try_lock_owned()?;
    /// assert_eq!(*n, 1);
    /// # Ok(())
    /// # }
    pub fn try_lock_owned(self: Arc<Self>) -> Result<OwnedMutexGuard<T>, TryLockError> {
        match self.s.try_acquire(1) {
            Ok(()) => {
                let guard = OwnedMutexGuard {
                    #[cfg(all(tokio_unstable, feature = "tracing"))]
                    resource_span: self.resource_span.clone(),
                    lock: self,
                };

                #[cfg(all(tokio_unstable, feature = "tracing"))]
                guard.resource_span.in_scope(|| {
                    tracing::trace!(
                        target: "runtime::resource::state_update",
                        locked = true,
                    );
                });

                Ok(guard)
            }
            Err(_) => Err(TryLockError(())),
        }
    }

    /// 消费此互斥锁并返回内部数据。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Mutex;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mutex = Mutex::new(1);
    ///
    /// let n = mutex.into_inner();
    /// assert_eq!(n, 1);
    /// # }
    /// ```
    pub fn into_inner(self) -> T
    where
        T: Sized,
    {
        self.c.into_inner()
    }
}

impl<T> From<T> for Mutex<T> {
    fn from(s: T) -> Self {
        Self::new(s)
    }
}

impl<T> Default for Mutex<T>
where
    T: Default,
{
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T: ?Sized> std::fmt::Debug for Mutex<T>
where
    T: std::fmt::Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut d = f.debug_struct("Mutex");
        match self.try_lock() {
            Ok(inner) => d.field("data", &&*inner),
            Err(_) => d.field("data", &format_args!("<locked>")),
        };
        d.finish()
    }
}

// === `MutexGuard` 实现 ===

impl<'a, T: ?Sized> MutexGuard<'a, T> {
    fn skip_drop(self) -> MutexGuardInner<'a, T> {
        let me = mem::ManuallyDrop::new(self);
        // SAFETY: 这里复制 `resource_span`，随后遗忘原始保护对象。
        // 最终效果只是把字段移动出来，不会重复拥有或遗漏释放任何值。
        MutexGuardInner {
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: unsafe { std::ptr::read(&me.resource_span) },
            lock: me.lock,
        }
    }

    /// 为已加锁数据中的某个组成部分创建新的 [`MappedMutexGuard`]。
    ///
    /// 传入的 [`MutexGuard`] 已经持有互斥锁，因此该操作不会失败。
    ///
    /// 这是一个关联函数，需要以 `MutexGuard::map(...)` 的形式调用。
    /// 如果做成方法，会与受保护数据上同名方法的调用产生冲突。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::{Mutex, MutexGuard};
    ///
    /// #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    /// struct Foo(u32);
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let foo = Mutex::new(Foo(1));
    ///
    /// {
    ///     let mut mapped = MutexGuard::map(foo.lock().await, |f| &mut f.0);
    ///     *mapped = 2;
    /// }
    ///
    /// assert_eq!(Foo(2), *foo.lock().await);
    /// # }
    /// ```
    ///
    /// [`MutexGuard`]: struct@MutexGuard
    /// [`MappedMutexGuard`]: struct@MappedMutexGuard
    #[inline]
    pub fn map<U, F>(mut this: Self, f: F) -> MappedMutexGuard<'a, U>
    where
        U: ?Sized,
        F: FnOnce(&mut T) -> &mut U,
    {
        let data = f(&mut *this) as *mut U;
        let inner = this.skip_drop();
        MappedMutexGuard {
            s: &inner.lock.s,
            data,
            marker: PhantomData,
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: inner.resource_span,
        }
    }

    /// 尝试为已加锁数据中的某个组成部分创建新的 [`MappedMutexGuard`]。
    /// 如果闭包返回 `None`，则返回原始保护对象。
    ///
    /// 传入的 [`MutexGuard`] 已经持有互斥锁，因此该操作本身不会因为锁状态而失败。
    ///
    /// 这是一个关联函数，需要以 `MutexGuard::try_map(...)` 的形式调用。
    /// 如果做成方法，会与受保护数据上同名方法的调用产生冲突。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::{Mutex, MutexGuard};
    ///
    /// #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    /// struct Foo(u32);
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let foo = Mutex::new(Foo(1));
    ///
    /// {
    ///     let mut mapped = MutexGuard::try_map(foo.lock().await, |f| Some(&mut f.0))
    ///         .expect("should not fail");
    ///     *mapped = 2;
    /// }
    ///
    /// assert_eq!(Foo(2), *foo.lock().await);
    /// # }
    /// ```
    ///
    /// [`MutexGuard`]: struct@MutexGuard
    /// [`MappedMutexGuard`]: struct@MappedMutexGuard
    #[inline]
    pub fn try_map<U, F>(mut this: Self, f: F) -> Result<MappedMutexGuard<'a, U>, Self>
    where
        U: ?Sized,
        F: FnOnce(&mut T) -> Option<&mut U>,
    {
        let data = match f(&mut *this) {
            Some(data) => data as *mut U,
            None => return Err(this),
        };
        let inner = this.skip_drop();
        Ok(MappedMutexGuard {
            s: &inner.lock.s,
            data,
            marker: PhantomData,
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: inner.resource_span,
        })
    }

    /// 返回指向原始 `Mutex` 的引用。
    ///
    /// ```
    /// use tokio::sync::{Mutex, MutexGuard};
    ///
    /// async fn unlock_and_relock<'l>(guard: MutexGuard<'l, u32>) -> MutexGuard<'l, u32> {
    ///     println!("1. contains: {:?}", *guard);
    ///     let mutex = MutexGuard::mutex(&guard);
    ///     drop(guard);
    ///     let guard = mutex.lock().await;
    ///     println!("2. contains: {:?}", *guard);
    ///     guard
    /// }
    /// #
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// #     let mutex = Mutex::new(0u32);
    /// #     let guard = mutex.lock().await;
    /// #     let _guard = unlock_and_relock(guard).await;
    /// # }
    /// ```
    #[inline]
    pub fn mutex(this: &Self) -> &'a Mutex<T> {
        this.lock
    }
}

impl<T: ?Sized> Drop for MutexGuard<'_, T> {
    fn drop(&mut self) {
        self.lock.s.release(1);

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        self.resource_span.in_scope(|| {
            tracing::trace!(
                target: "runtime::resource::state_update",
                locked = false,
            );
        });
    }
}

impl<T: ?Sized> Deref for MutexGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &Self::Target {
        unsafe { &*self.lock.c.get() }
    }
}

impl<T: ?Sized> DerefMut for MutexGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        unsafe { &mut *self.lock.c.get() }
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for MutexGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized + fmt::Display> fmt::Display for MutexGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

// === `OwnedMutexGuard` 实现 ===

impl<T: ?Sized> OwnedMutexGuard<T> {
    fn skip_drop(self) -> OwnedMutexGuardInner<T> {
        let me = mem::ManuallyDrop::new(self);
        // SAFETY: 这里复制保护对象每个字段的值，随后遗忘原始保护对象。
        // 最终效果只是把字段移动出来，不会让任何值被重复拥有。
        unsafe {
            OwnedMutexGuardInner {
                lock: ptr::read(&me.lock),
                #[cfg(all(tokio_unstable, feature = "tracing"))]
                resource_span: ptr::read(&me.resource_span),
            }
        }
    }

    /// 为已加锁数据中的某个组成部分创建新的 [`OwnedMappedMutexGuard`]。
    ///
    /// 传入的 [`OwnedMutexGuard`] 已经持有互斥锁，因此该操作不会失败。
    ///
    /// 这是一个关联函数，需要以 `OwnedMutexGuard::map(...)` 的形式调用。
    /// 如果做成方法，会与受保护数据上同名方法的调用产生冲突。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::{Mutex, OwnedMutexGuard};
    /// use std::sync::Arc;
    ///
    /// #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    /// struct Foo(u32);
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let foo = Arc::new(Mutex::new(Foo(1)));
    ///
    /// {
    ///     let mut mapped = OwnedMutexGuard::map(foo.clone().lock_owned().await, |f| &mut f.0);
    ///     *mapped = 2;
    /// }
    ///
    /// assert_eq!(Foo(2), *foo.lock().await);
    /// # }
    /// ```
    ///
    /// [`OwnedMutexGuard`]: struct@OwnedMutexGuard
    /// [`OwnedMappedMutexGuard`]: struct@OwnedMappedMutexGuard
    #[inline]
    pub fn map<U, F>(mut this: Self, f: F) -> OwnedMappedMutexGuard<T, U>
    where
        U: ?Sized,
        F: FnOnce(&mut T) -> &mut U,
    {
        let data = f(&mut *this) as *mut U;
        let inner = this.skip_drop();
        OwnedMappedMutexGuard {
            data,
            lock: inner.lock,
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: inner.resource_span,
        }
    }

    /// 尝试为已加锁数据中的某个组成部分创建新的 [`OwnedMappedMutexGuard`]。
    /// 如果闭包返回 `None`，则返回原始保护对象。
    ///
    /// 传入的 [`OwnedMutexGuard`] 已经持有互斥锁，因此该操作本身不会因为锁状态而失败。
    ///
    /// 这是一个关联函数，需要以 `OwnedMutexGuard::try_map(...)` 的形式调用。
    /// 如果做成方法，会与受保护数据上同名方法的调用产生冲突。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::{Mutex, OwnedMutexGuard};
    /// use std::sync::Arc;
    ///
    /// #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    /// struct Foo(u32);
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let foo = Arc::new(Mutex::new(Foo(1)));
    ///
    /// {
    ///     let mut mapped = OwnedMutexGuard::try_map(foo.clone().lock_owned().await, |f| Some(&mut f.0))
    ///         .expect("should not fail");
    ///     *mapped = 2;
    /// }
    ///
    /// assert_eq!(Foo(2), *foo.lock().await);
    /// # }
    /// ```
    ///
    /// [`OwnedMutexGuard`]: struct@OwnedMutexGuard
    /// [`OwnedMappedMutexGuard`]: struct@OwnedMappedMutexGuard
    #[inline]
    pub fn try_map<U, F>(mut this: Self, f: F) -> Result<OwnedMappedMutexGuard<T, U>, Self>
    where
        U: ?Sized,
        F: FnOnce(&mut T) -> Option<&mut U>,
    {
        let data = match f(&mut *this) {
            Some(data) => data as *mut U,
            None => return Err(this),
        };
        let inner = this.skip_drop();
        Ok(OwnedMappedMutexGuard {
            data,
            lock: inner.lock,
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: inner.resource_span,
        })
    }

    /// 返回指向原始 `Arc<Mutex>` 的引用。
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::{Mutex, OwnedMutexGuard};
    ///
    /// async fn unlock_and_relock(guard: OwnedMutexGuard<u32>) -> OwnedMutexGuard<u32> {
    ///     println!("1. contains: {:?}", *guard);
    ///     let mutex: Arc<Mutex<u32>> = OwnedMutexGuard::mutex(&guard).clone();
    ///     drop(guard);
    ///     let guard = mutex.lock_owned().await;
    ///     println!("2. contains: {:?}", *guard);
    ///     guard
    /// }
    /// #
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// #     let mutex = Arc::new(Mutex::new(0u32));
    /// #     let guard = mutex.lock_owned().await;
    /// #     unlock_and_relock(guard).await;
    /// # }
    /// ```
    #[inline]
    pub fn mutex(this: &Self) -> &Arc<Mutex<T>> {
        &this.lock
    }
}

impl<T: ?Sized> Drop for OwnedMutexGuard<T> {
    fn drop(&mut self) {
        self.lock.s.release(1);

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        self.resource_span.in_scope(|| {
            tracing::trace!(
                target: "runtime::resource::state_update",
                locked = false,
            );
        });
    }
}

impl<T: ?Sized> Deref for OwnedMutexGuard<T> {
    type Target = T;
    fn deref(&self) -> &Self::Target {
        unsafe { &*self.lock.c.get() }
    }
}

impl<T: ?Sized> DerefMut for OwnedMutexGuard<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        unsafe { &mut *self.lock.c.get() }
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for OwnedMutexGuard<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized + fmt::Display> fmt::Display for OwnedMutexGuard<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

// === `MappedMutexGuard` 实现 ===

impl<'a, T: ?Sized> MappedMutexGuard<'a, T> {
    fn skip_drop(self) -> MappedMutexGuardInner<'a, T> {
        let me = mem::ManuallyDrop::new(self);
        MappedMutexGuardInner {
            s: me.s,
            data: me.data,
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: unsafe { std::ptr::read(&me.resource_span) },
        }
    }

    /// 为已加锁数据中的某个组成部分创建新的 [`MappedMutexGuard`]。
    ///
    /// 传入的 [`MappedMutexGuard`] 已经持有互斥锁，因此该操作不会失败。
    ///
    /// 这是一个关联函数，需要以 `MappedMutexGuard::map(...)` 的形式调用。
    /// 如果做成方法，会与受保护数据上同名方法的调用产生冲突。
    ///
    /// [`MappedMutexGuard`]: struct@MappedMutexGuard
    #[inline]
    pub fn map<U, F>(mut this: Self, f: F) -> MappedMutexGuard<'a, U>
    where
        F: FnOnce(&mut T) -> &mut U,
    {
        let data = f(&mut *this) as *mut U;
        let inner = this.skip_drop();
        MappedMutexGuard {
            s: inner.s,
            data,
            marker: PhantomData,
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: inner.resource_span,
        }
    }

    /// 尝试为已加锁数据中的某个组成部分创建新的 [`MappedMutexGuard`]。
    /// 如果闭包返回 `None`，则返回原始保护对象。
    ///
    /// 传入的 [`MappedMutexGuard`] 已经持有互斥锁，因此该操作本身不会因为锁状态而失败。
    ///
    /// 这是一个关联函数，需要以 `MappedMutexGuard::try_map(...)` 的形式调用。
    /// 如果做成方法，会与受保护数据上同名方法的调用产生冲突。
    ///
    /// [`MappedMutexGuard`]: struct@MappedMutexGuard
    #[inline]
    pub fn try_map<U, F>(mut this: Self, f: F) -> Result<MappedMutexGuard<'a, U>, Self>
    where
        F: FnOnce(&mut T) -> Option<&mut U>,
    {
        let data = match f(&mut *this) {
            Some(data) => data as *mut U,
            None => return Err(this),
        };
        let inner = this.skip_drop();
        Ok(MappedMutexGuard {
            s: inner.s,
            data,
            marker: PhantomData,
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: inner.resource_span,
        })
    }
}

impl<'a, T: ?Sized> Drop for MappedMutexGuard<'a, T> {
    fn drop(&mut self) {
        self.s.release(1);

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        self.resource_span.in_scope(|| {
            tracing::trace!(
                target: "runtime::resource::state_update",
                locked = false,
            );
        });
    }
}

impl<'a, T: ?Sized> Deref for MappedMutexGuard<'a, T> {
    type Target = T;
    fn deref(&self) -> &Self::Target {
        unsafe { &*self.data }
    }
}

impl<'a, T: ?Sized> DerefMut for MappedMutexGuard<'a, T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        unsafe { &mut *self.data }
    }
}

impl<'a, T: ?Sized + fmt::Debug> fmt::Debug for MappedMutexGuard<'a, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<'a, T: ?Sized + fmt::Display> fmt::Display for MappedMutexGuard<'a, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

// === `OwnedMappedMutexGuard` 实现 ===

impl<T: ?Sized, U: ?Sized> OwnedMappedMutexGuard<T, U> {
    fn skip_drop(self) -> OwnedMappedMutexGuardInner<T, U> {
        let me = mem::ManuallyDrop::new(self);
        // SAFETY: 这里复制保护对象每个字段的值，随后遗忘原始保护对象。
        // 最终效果只是把字段移动出来，不会让任何值被重复拥有。
        unsafe {
            OwnedMappedMutexGuardInner {
                data: me.data,
                lock: ptr::read(&me.lock),
                #[cfg(all(tokio_unstable, feature = "tracing"))]
                resource_span: ptr::read(&me.resource_span),
            }
        }
    }

    /// 为已加锁数据中的某个组成部分创建新的 [`OwnedMappedMutexGuard`]。
    ///
    /// 传入的 [`OwnedMappedMutexGuard`] 已经持有互斥锁，因此该操作不会失败。
    ///
    /// 这是一个关联函数，需要以 `OwnedMappedMutexGuard::map(...)` 的形式调用。
    /// 如果做成方法，会与受保护数据上同名方法的调用产生冲突。
    ///
    /// [`OwnedMappedMutexGuard`]: struct@OwnedMappedMutexGuard
    #[inline]
    pub fn map<S, F>(mut this: Self, f: F) -> OwnedMappedMutexGuard<T, S>
    where
        F: FnOnce(&mut U) -> &mut S,
    {
        let data = f(&mut *this) as *mut S;
        let inner = this.skip_drop();
        OwnedMappedMutexGuard {
            data,
            lock: inner.lock,
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: inner.resource_span,
        }
    }

    /// 尝试为已加锁数据中的某个组成部分创建新的 [`OwnedMappedMutexGuard`]。
    /// 如果闭包返回 `None`，则返回原始保护对象。
    ///
    /// 传入的 [`OwnedMutexGuard`] 已经持有互斥锁，因此该操作本身不会因为锁状态而失败。
    ///
    /// 这是一个关联函数，需要以 `OwnedMutexGuard::try_map(...)` 的形式调用。
    /// 如果做成方法，会与受保护数据上同名方法的调用产生冲突。
    ///
    /// [`OwnedMutexGuard`]: struct@OwnedMutexGuard
    /// [`OwnedMappedMutexGuard`]: struct@OwnedMappedMutexGuard
    #[inline]
    pub fn try_map<S, F>(mut this: Self, f: F) -> Result<OwnedMappedMutexGuard<T, S>, Self>
    where
        F: FnOnce(&mut U) -> Option<&mut S>,
    {
        let data = match f(&mut *this) {
            Some(data) => data as *mut S,
            None => return Err(this),
        };
        let inner = this.skip_drop();
        Ok(OwnedMappedMutexGuard {
            data,
            lock: inner.lock,
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: inner.resource_span,
        })
    }
}

impl<T: ?Sized, U: ?Sized> Drop for OwnedMappedMutexGuard<T, U> {
    fn drop(&mut self) {
        self.lock.s.release(1);

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        self.resource_span.in_scope(|| {
            tracing::trace!(
                target: "runtime::resource::state_update",
                locked = false,
            );
        });
    }
}

impl<T: ?Sized, U: ?Sized> Deref for OwnedMappedMutexGuard<T, U> {
    type Target = U;
    fn deref(&self) -> &Self::Target {
        unsafe { &*self.data }
    }
}

impl<T: ?Sized, U: ?Sized> DerefMut for OwnedMappedMutexGuard<T, U> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        unsafe { &mut *self.data }
    }
}

impl<T: ?Sized, U: ?Sized + fmt::Debug> fmt::Debug for OwnedMappedMutexGuard<T, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: ?Sized, U: ?Sized + fmt::Display> fmt::Display for OwnedMappedMutexGuard<T, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}
