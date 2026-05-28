use crate::sync::batch_semaphore::{Semaphore, TryAcquireError};
use crate::sync::mutex::TryLockError;
#[cfg(all(tokio_unstable, feature = "tracing"))]
use crate::util::trace;
use std::cell::UnsafeCell;
use std::marker;
use std::marker::PhantomData;
use std::sync::Arc;

pub(crate) mod owned_read_guard;
pub(crate) mod owned_write_guard;
pub(crate) mod owned_write_guard_mapped;
pub(crate) mod read_guard;
pub(crate) mod write_guard;
pub(crate) mod write_guard_mapped;
pub(crate) use owned_read_guard::OwnedRwLockReadGuard;
pub(crate) use owned_write_guard::OwnedRwLockWriteGuard;
pub(crate) use owned_write_guard_mapped::OwnedRwLockMappedWriteGuard;
pub(crate) use read_guard::RwLockReadGuard;
pub(crate) use write_guard::RwLockWriteGuard;
pub(crate) use write_guard_mapped::RwLockMappedWriteGuard;

#[cfg(not(loom))]
const MAX_READS: u32 = u32::MAX >> 3;

#[cfg(loom)]
const MAX_READS: u32 = 10;

/// 异步读写锁。
///
/// 这种锁在任意时刻允许多个读者同时持有共享访问权，或者最多一个写者持有独占访问权。
/// 写锁通常用于修改被保护的数据，读锁通常只提供只读访问。
///
/// 与 [`Mutex`] 相比，[`RwLock`] 会区分读者和写者。只要当前没有写者持锁，
/// 任意数量的读者都可以同时进入临界区；而 `Mutex` 不区分访问模式，所有等待者都必须等到锁完全空闲。
///
/// Tokio 的读写锁采用公平策略，也就是 [_write-preferring_] 写优先策略，以避免写者被持续到来的读者饿死。
/// 等待者会进入先进先出的队列；如果某个写锁请求已经排在前面，后续读锁请求必须等该写锁完成获取并释放后才会被授予。
/// 这与标准库的 `std::sync::RwLock` 不同，后者的优先级策略取决于操作系统实现。
///
/// 类型参数 `T` 是锁保护的数据。跨线程共享 `RwLock<T>` 时，`T` 必须满足 [`Send`]。
/// 加锁方法返回的 RAII 保护对象会实现 [`Deref`](trait@std::ops::Deref)，写保护对象还会实现
/// [`DerefMut`](trait@std::ops::DerefMut)，从而把受保护数据的访问绑定到保护对象生命周期。
///
/// # 示例
///
/// ```
/// use tokio::sync::RwLock;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let lock = RwLock::new(5);
///
/// // 可以同时持有多个读锁。
/// {
///     let r1 = lock.read().await;
///     let r2 = lock.read().await;
///     assert_eq!(*r1, 5);
///     assert_eq!(*r2, 5);
/// } // 读锁在这里被释放。
///
/// // 写锁是独占的，同一时间只能持有一个。
/// {
///     let mut w = lock.write().await;
///     *w += 1;
///     assert_eq!(*w, 6);
/// } // 写锁在这里被释放。
/// # }
/// ```
///
/// [`Mutex`]: struct@super::Mutex
/// [`RwLock`]: struct@RwLock
/// [`RwLockReadGuard`]: struct@RwLockReadGuard
/// [`RwLockWriteGuard`]: struct@RwLockWriteGuard
/// [`Send`]: trait@std::marker::Send
/// [_write-preferring_]: https://en.wikipedia.org/wiki/Readers%E2%80%93writer_lock#Priority_policies
pub struct RwLock<T: ?Sized> {
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    resource_span: tracing::Span,

    // 允许同时持有读锁的最大读者数。
    mr: u32,

    // 用于协调 `T` 的读访问和写访问的信号量。
    s: Semaphore,

    // 被读写锁保护的内部数据。
    c: UnsafeCell<T>,
}

#[test]
#[cfg(not(loom))]
fn bounds() {
    fn check_send<T: Send>() {}
    fn check_sync<T: Sync>() {}
    fn check_unpin<T: Unpin>() {}
    // 这里必须接收具体值，因为 async fn 的返回类型无法直接命名。
    fn check_send_sync_val<T: Send + Sync>(_t: T) {}

    check_send::<RwLock<u32>>();
    check_sync::<RwLock<u32>>();
    check_unpin::<RwLock<u32>>();

    check_send::<RwLockReadGuard<'_, u32>>();
    check_sync::<RwLockReadGuard<'_, u32>>();
    check_unpin::<RwLockReadGuard<'_, u32>>();

    check_send::<OwnedRwLockReadGuard<u32, i32>>();
    check_sync::<OwnedRwLockReadGuard<u32, i32>>();
    check_unpin::<OwnedRwLockReadGuard<u32, i32>>();

    check_send::<RwLockWriteGuard<'_, u32>>();
    check_sync::<RwLockWriteGuard<'_, u32>>();
    check_unpin::<RwLockWriteGuard<'_, u32>>();

    check_send::<RwLockMappedWriteGuard<'_, u32>>();
    check_sync::<RwLockMappedWriteGuard<'_, u32>>();
    check_unpin::<RwLockMappedWriteGuard<'_, u32>>();

    check_send::<OwnedRwLockWriteGuard<u32>>();
    check_sync::<OwnedRwLockWriteGuard<u32>>();
    check_unpin::<OwnedRwLockWriteGuard<u32>>();

    check_send::<OwnedRwLockMappedWriteGuard<u32, i32>>();
    check_sync::<OwnedRwLockMappedWriteGuard<u32, i32>>();
    check_unpin::<OwnedRwLockMappedWriteGuard<u32, i32>>();

    let rwlock = Arc::new(RwLock::new(0));
    check_send_sync_val(rwlock.read());
    check_send_sync_val(Arc::clone(&rwlock).read_owned());
    check_send_sync_val(rwlock.write());
    check_send_sync_val(Arc::clone(&rwlock).write_owned());
}

// 只要 `T: Send + Sync`，在线程之间发送和共享 `RwLock<T>` 就是安全的。
// 如果 `T` 不是 `Send`，通过 `RwLock<T>` 仍然可以访问 `T`，跨线程发送该锁会破坏 `T` 的线程边界。
unsafe impl<T> Send for RwLock<T> where T: ?Sized + Send {}
unsafe impl<T> Sync for RwLock<T> where T: ?Sized + Send + Sync {}
// 这些实现需要显式写出，因为保护对象内部保存的是原始指针。
// Safety: 保护对象只保存指向 `T` 的原始指针；当 `T: Sync` 时，跨线程移动只读保护对象不会允许非同步的可变访问。
unsafe impl<T> Send for RwLockReadGuard<'_, T> where T: ?Sized + Sync {}
unsafe impl<T> Sync for RwLockReadGuard<'_, T> where T: ?Sized + Send + Sync {}
// `OwnedRwLockReadGuard` 持有 `Arc<RwLock<T>>`，因此可能成为释放锁内 `T` 的最后一个所有者；
// 不同于借用型 `RwLockReadGuard`，这里要求 `T: Send` 来保证跨线程释放的语义安全。
unsafe impl<T, U> Send for OwnedRwLockReadGuard<T, U>
where
    T: ?Sized + Send + Sync,
    U: ?Sized + Sync,
{
}
unsafe impl<T, U> Sync for OwnedRwLockReadGuard<T, U>
where
    T: ?Sized + Send + Sync,
    U: ?Sized + Send + Sync,
{
}
unsafe impl<T> Sync for RwLockWriteGuard<'_, T> where T: ?Sized + Send + Sync {}
unsafe impl<T> Sync for OwnedRwLockWriteGuard<T> where T: ?Sized + Send + Sync {}
unsafe impl<T> Sync for RwLockMappedWriteGuard<'_, T> where T: ?Sized + Send + Sync {}
unsafe impl<T, U> Sync for OwnedRwLockMappedWriteGuard<T, U>
where
    T: ?Sized + Send + Sync,
    U: ?Sized + Send + Sync,
{
}
// Safety: 写保护对象保存指向 `T` 的原始指针，并提供独占可变访问。
// 因此除了 `T: Sync` 以外，还必须要求 `T: Send`，确保保护对象被移动到其他线程后仍能安全地访问和释放该值。
unsafe impl<T> Send for RwLockWriteGuard<'_, T> where T: ?Sized + Send + Sync {}
unsafe impl<T> Send for OwnedRwLockWriteGuard<T> where T: ?Sized + Send + Sync {}
unsafe impl<T> Send for RwLockMappedWriteGuard<'_, T> where T: ?Sized + Send + Sync {}
unsafe impl<T, U> Send for OwnedRwLockMappedWriteGuard<T, U>
where
    T: ?Sized + Send + Sync,
    U: ?Sized + Send + Sync,
{
}

impl<T: ?Sized> RwLock<T> {
    /// 创建一个未加锁的 `RwLock<T>`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::RwLock;
    ///
    /// let lock = RwLock::new(5);
    /// ```
    #[track_caller]
    pub fn new(value: T) -> RwLock<T>
    where
        T: Sized,
    {
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let resource_span = {
            let location = std::panic::Location::caller();
            let resource_span = tracing::trace_span!(
                parent: None,
                "runtime.resource",
                concrete_type = "RwLock",
                kind = "Sync",
                loc.file = location.file(),
                loc.line = location.line(),
                loc.col = location.column(),
            );

            resource_span.in_scope(|| {
                tracing::trace!(
                    target: "runtime::resource::state_update",
                    max_readers = MAX_READS,
                );

                tracing::trace!(
                    target: "runtime::resource::state_update",
                    write_locked = false,
                );

                tracing::trace!(
                    target: "runtime::resource::state_update",
                    current_readers = 0,
                );
            });

            resource_span
        };

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let s = resource_span.in_scope(|| Semaphore::new(MAX_READS as usize));

        #[cfg(any(not(tokio_unstable), not(feature = "tracing")))]
        let s = Semaphore::new(MAX_READS as usize);

        RwLock {
            mr: MAX_READS,
            c: UnsafeCell::new(value),
            s,
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span,
        }
    }

    /// 创建一个未加锁的 `RwLock<T>`，并限制最多允许 `max_reads` 个读者同时持有读锁。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::RwLock;
    ///
    /// let lock = RwLock::with_max_readers(5, 1024);
    /// ```
    ///
    /// # 何时 panic
    ///
    /// 如果 `max_reads` 为 `0` 或大于 `u32::MAX >> 3`，则 panic。
    #[track_caller]
    pub fn with_max_readers(value: T, max_reads: u32) -> RwLock<T>
    where
        T: Sized,
    {
        assert_ne!(max_reads, 0, "a RwLock may not be created with 0 readers");
        assert!(
            max_reads <= MAX_READS,
            "a RwLock may not be created with more than {MAX_READS} readers"
        );

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let resource_span = {
            let location = std::panic::Location::caller();

            let resource_span = tracing::trace_span!(
                parent: None,
                "runtime.resource",
                concrete_type = "RwLock",
                kind = "Sync",
                loc.file = location.file(),
                loc.line = location.line(),
                loc.col = location.column(),
            );

            resource_span.in_scope(|| {
                tracing::trace!(
                    target: "runtime::resource::state_update",
                    max_readers = max_reads,
                );

                tracing::trace!(
                    target: "runtime::resource::state_update",
                    write_locked = false,
                );

                tracing::trace!(
                    target: "runtime::resource::state_update",
                    current_readers = 0,
                );
            });

            resource_span
        };

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let s = resource_span.in_scope(|| Semaphore::new(max_reads as usize));

        #[cfg(any(not(tokio_unstable), not(feature = "tracing")))]
        let s = Semaphore::new(max_reads as usize);

        RwLock {
            mr: max_reads,
            c: UnsafeCell::new(value),
            s,
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span,
        }
    }

    /// 创建一个未加锁的 `RwLock<T>`，可用于常量上下文。
    ///
    /// 启用 `tracing` [不稳定功能] 时，通过 `const_new` 创建的 `RwLock` 不会被插桩，
    /// 因而不会显示在 [`tokio-console`] 中。如果需要观测该锁，应使用 [`RwLock::new`] 创建带插桩的对象。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::RwLock;
    ///
    /// static LOCK: RwLock<i32> = RwLock::const_new(5);
    /// ```
    ///
    /// [`tokio-console`]: https://github.com/tokio-rs/console
    /// [不稳定功能]: crate#unstable-features
    #[cfg(not(all(loom, test)))]
    pub const fn const_new(value: T) -> RwLock<T>
    where
        T: Sized,
    {
        RwLock {
            mr: MAX_READS,
            c: UnsafeCell::new(value),
            s: Semaphore::const_new(MAX_READS as usize),
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: tracing::Span::none(),
        }
    }

    /// 创建一个未加锁的 `RwLock<T>`，可用于常量上下文，并限制最多允许 `max_reads` 个读者同时持有读锁。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::RwLock;
    ///
    /// static LOCK: RwLock<i32> = RwLock::const_with_max_readers(5, 1024);
    /// ```
    ///
    /// # 何时 panic
    ///
    /// 如果 `max_reads` 为 `0` 或大于 `u32::MAX >> 3`，则 panic。
    #[cfg(not(all(loom, test)))]
    pub const fn const_with_max_readers(value: T, max_reads: u32) -> RwLock<T>
    where
        T: Sized,
    {
        assert!(max_reads != 0, "a RwLock may not be created with 0 readers");
        assert!(max_reads <= MAX_READS);

        RwLock {
            mr: max_reads,
            c: UnsafeCell::new(value),
            s: Semaphore::const_new(max_reads as usize),
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: tracing::Span::none(),
        }
    }

    /// 以共享读访问锁定此 `RwLock`，当前任务会让出执行权直到获取读锁。
    ///
    /// 调用任务会等待到没有写者持锁为止。任务恢复执行时，临界区内可能仍有其他读者。
    ///
    /// 根据 [`RwLock`] 的优先级策略，为了避免写者饥饿，排在前面的写锁请求未完成前不会授予后续读锁。
    /// 因此，如果当前任务已经持有读锁，又尝试获取写锁，随后再次尝试获取读锁，可能造成死锁。
    ///
    /// 返回一个 RAII 保护对象；该对象被释放时会释放对 `RwLock` 的读访问。
    ///
    /// # 取消安全
    ///
    /// 此方法使用队列按请求顺序公平分配锁。取消一次 `read` 调用会丢失当前在队列中的位置。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::RwLock;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let lock = Arc::new(RwLock::new(1));
    /// let c_lock = lock.clone();
    ///
    /// let n = lock.read().await;
    /// assert_eq!(*n, 1);
    ///
    /// tokio::spawn(async move {
    ///     // main 持有读锁时，另一个任务也可以获取读锁。
    ///     let r = c_lock.read().await;
    ///     assert_eq!(*r, 1);
    /// }).await.expect("The spawned task has panicked");
    ///
    /// // 派生任务结束后再释放保护对象。
    /// drop(n);
    /// # }
    /// ```
    pub async fn read(&self) -> RwLockReadGuard<'_, T> {
        let acquire_fut = async {
            self.s.acquire(1).await.unwrap_or_else(|_| {
                // 信号量不会被显式关闭；当前锁仍持有它的句柄，因此这里理论上不可达。
                unreachable!()
            });

            RwLockReadGuard {
                s: &self.s,
                data: self.c.get(),
                marker: PhantomData,
                #[cfg(all(tokio_unstable, feature = "tracing"))]
                resource_span: self.resource_span.clone(),
            }
        };

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let acquire_fut = trace::async_op(
            move || acquire_fut,
            self.resource_span.clone(),
            "RwLock::read",
            "poll",
            false,
        );

        #[allow(clippy::let_and_return)] // 禁用 tracing 时会触发该 lint。
        let guard = acquire_fut.await;

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        self.resource_span.in_scope(|| {
            tracing::trace!(
            target: "runtime::resource::state_update",
            current_readers = 1,
            current_readers.op = "add",
            )
        });

        guard
    }

    /// 以阻塞方式获取此 `RwLock` 的共享读访问。
    ///
    /// 该方法适用于同一个读写锁既要在异步代码中使用，也要在同步代码中使用的场景。
    ///
    /// 返回一个 RAII 保护对象；该对象被释放时会释放对 `RwLock` 的读访问。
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
    /// use tokio::sync::RwLock;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let rwlock = Arc::new(RwLock::new(1));
    ///     let mut write_lock = rwlock.write().await;
    ///
    ///     let blocking_task = tokio::task::spawn_blocking({
    ///         let rwlock = Arc::clone(&rwlock);
    ///         move || {
    ///             // 这里会阻塞到 `write_lock` 被释放。
    ///             let read_lock = rwlock.blocking_read();
    ///             assert_eq!(*read_lock, 0);
    ///         }
    ///     });
    ///
    ///     *write_lock -= 1;
    ///     drop(write_lock); // 释放锁。
    ///
    ///     // 等待阻塞任务完成。
    ///     blocking_task.await.unwrap();
    ///
    ///     // 确认此时没有竞争者。
    ///     assert!(rwlock.try_write().is_ok());
    /// }
    /// # }
    /// ```
    #[track_caller]
    #[cfg(feature = "sync")]
    pub fn blocking_read(&self) -> RwLockReadGuard<'_, T> {
        crate::future::block_on(self.read())
    }

    /// 以共享读访问锁定此 `RwLock`，当前任务会让出执行权直到获取读锁。
    ///
    /// 调用任务会等待到没有写者持锁为止。任务恢复执行时，临界区内可能仍有其他读者。
    ///
    /// 此方法与 [`RwLock::read`] 语义相同，但返回的保护对象通过 [`Arc`] 持有 `RwLock`，
    /// 而不是借用它。因此调用此方法时 `RwLock` 必须包在 `Arc` 中；保护对象通过持有 `Arc`
    /// 保证锁仍然存活，所以可以拥有 `'static` 生命周期。
    ///
    /// 根据 [`RwLock`] 的优先级策略，为了避免写者饥饿，排在前面的写锁请求未完成前不会授予后续读锁。
    /// 因此，如果当前任务已经持有读锁，又尝试获取写锁，随后再次尝试获取读锁，可能造成死锁。
    ///
    /// 返回一个 RAII 保护对象；该对象被释放时会释放对 `RwLock` 的读访问。
    ///
    /// # 取消安全
    ///
    /// 此方法使用队列按请求顺序公平分配锁。取消一次 `read_owned` 调用会丢失当前在队列中的位置。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::RwLock;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let lock = Arc::new(RwLock::new(1));
    /// let c_lock = lock.clone();
    ///
    /// let n = lock.read_owned().await;
    /// assert_eq!(*n, 1);
    ///
    /// tokio::spawn(async move {
    ///     // main 持有读锁时，另一个任务也可以获取读锁。
    ///     let r = c_lock.read_owned().await;
    ///     assert_eq!(*r, 1);
    /// }).await.expect("The spawned task has panicked");
    ///
    /// // 派生任务结束后再释放保护对象。
    /// drop(n);
    ///}
    /// ```
    pub async fn read_owned(self: Arc<Self>) -> OwnedRwLockReadGuard<T> {
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let resource_span = self.resource_span.clone();

        let acquire_fut = async {
            self.s.acquire(1).await.unwrap_or_else(|_| {
                // 信号量不会被显式关闭；当前锁仍持有它的句柄，因此这里理论上不可达。
                unreachable!()
            });

            OwnedRwLockReadGuard {
                #[cfg(all(tokio_unstable, feature = "tracing"))]
                resource_span: self.resource_span.clone(),
                data: self.c.get(),
                lock: self,
                _p: PhantomData,
            }
        };

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let acquire_fut = trace::async_op(
            move || acquire_fut,
            resource_span,
            "RwLock::read_owned",
            "poll",
            false,
        );

        #[allow(clippy::let_and_return)] // 禁用 tracing 时会触发该 lint。
        let guard = acquire_fut.await;

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        guard.resource_span.in_scope(|| {
            tracing::trace!(
            target: "runtime::resource::state_update",
            current_readers = 1,
            current_readers.op = "add",
            )
        });

        guard
    }

    /// 尝试立即获取此 `RwLock` 的共享读访问。
    ///
    /// 如果无法立即获取访问权，则返回 [`TryLockError`]。否则返回一个 RAII 保护对象；
    /// 该对象被释放时会释放读访问。
    ///
    /// [`TryLockError`]: TryLockError
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::RwLock;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let lock = Arc::new(RwLock::new(1));
    /// let c_lock = lock.clone();
    ///
    /// let v = lock.try_read().unwrap();
    /// assert_eq!(*v, 1);
    ///
    /// tokio::spawn(async move {
    ///     // main 持有读锁时，另一个任务也可以获取读锁。
    ///     let n = c_lock.read().await;
    ///     assert_eq!(*n, 1);
    /// }).await.expect("The spawned task has panicked");
    ///
    /// // 派生任务结束后释放保护对象。
    /// drop(v);
    /// # }
    /// ```
    pub fn try_read(&self) -> Result<RwLockReadGuard<'_, T>, TryLockError> {
        match self.s.try_acquire(1) {
            Ok(permit) => permit,
            Err(TryAcquireError::NoPermits) => return Err(TryLockError(())),
            Err(TryAcquireError::Closed) => unreachable!(),
        }

        let guard = RwLockReadGuard {
            s: &self.s,
            data: self.c.get(),
            marker: marker::PhantomData,
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: self.resource_span.clone(),
        };

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        self.resource_span.in_scope(|| {
            tracing::trace!(
            target: "runtime::resource::state_update",
            current_readers = 1,
            current_readers.op = "add",
            )
        });

        Ok(guard)
    }

    /// 尝试立即获取此 `RwLock` 的共享读访问。
    ///
    /// 如果无法立即获取访问权，则返回 [`TryLockError`]。否则返回一个 RAII 保护对象；
    /// 该对象被释放时会释放读访问。
    ///
    /// 此方法与 [`RwLock::try_read`] 语义相同，但返回的保护对象通过 [`Arc`] 持有 `RwLock`，
    /// 而不是借用它。因此调用此方法时 `RwLock` 必须包在 `Arc` 中；保护对象通过持有 `Arc`
    /// 保证锁仍然存活，所以可以拥有 `'static` 生命周期。
    ///
    /// [`TryLockError`]: TryLockError
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::RwLock;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let lock = Arc::new(RwLock::new(1));
    /// let c_lock = lock.clone();
    ///
    /// let v = lock.try_read_owned().unwrap();
    /// assert_eq!(*v, 1);
    ///
    /// tokio::spawn(async move {
    ///     // main 持有读锁时，另一个任务也可以获取读锁。
    ///     let n = c_lock.read_owned().await;
    ///     assert_eq!(*n, 1);
    /// }).await.expect("The spawned task has panicked");
    ///
    /// // 派生任务结束后释放保护对象。
    /// drop(v);
    /// # }
    /// ```
    pub fn try_read_owned(self: Arc<Self>) -> Result<OwnedRwLockReadGuard<T>, TryLockError> {
        match self.s.try_acquire(1) {
            Ok(permit) => permit,
            Err(TryAcquireError::NoPermits) => return Err(TryLockError(())),
            Err(TryAcquireError::Closed) => unreachable!(),
        }

        let guard = OwnedRwLockReadGuard {
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: self.resource_span.clone(),
            data: self.c.get(),
            lock: self,
            _p: PhantomData,
        };

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        guard.resource_span.in_scope(|| {
            tracing::trace!(
            target: "runtime::resource::state_update",
            current_readers = 1,
            current_readers.op = "add",
            )
        });

        Ok(guard)
    }

    /// 以独占写访问锁定此 `RwLock`，当前任务会让出执行权直到获取写锁。
    ///
    /// 只要仍有其他写者或读者持有该锁，调用任务就会继续等待。
    ///
    /// 返回一个 RAII 保护对象；该对象被释放时会释放对 `RwLock` 的写访问。
    ///
    /// # 取消安全
    ///
    /// 此方法使用队列按请求顺序公平分配锁。取消一次 `write` 调用会丢失当前在队列中的位置。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::RwLock;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let lock = RwLock::new(1);
    ///
    /// let mut n = lock.write().await;
    /// *n = 2;
    /// # }
    /// ```
    pub async fn write(&self) -> RwLockWriteGuard<'_, T> {
        let acquire_fut = async {
            debug_assert_ne!(self.mr, 0);
            self.s.acquire(self.mr as usize).await.unwrap_or_else(|_| {
                // 信号量不会被显式关闭；当前锁仍持有它的句柄，因此这里理论上不可达。
                unreachable!()
            });

            RwLockWriteGuard {
                permits_acquired: self.mr,
                s: &self.s,
                data: self.c.get(),
                marker: marker::PhantomData,
                #[cfg(all(tokio_unstable, feature = "tracing"))]
                resource_span: self.resource_span.clone(),
            }
        };

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let acquire_fut = trace::async_op(
            move || acquire_fut,
            self.resource_span.clone(),
            "RwLock::write",
            "poll",
            false,
        );

        #[allow(clippy::let_and_return)] // 禁用 tracing 时会触发该 lint。
        let guard = acquire_fut.await;

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        self.resource_span.in_scope(|| {
            tracing::trace!(
            target: "runtime::resource::state_update",
            write_locked = true,
            write_locked.op = "override",
            )
        });

        guard
    }

    /// 以阻塞方式获取此 `RwLock` 的独占写访问。
    ///
    /// 该方法适用于同一个读写锁既要在异步代码中使用，也要在同步代码中使用的场景。
    ///
    /// 返回一个 RAII 保护对象；该对象被释放时会释放对 `RwLock` 的写访问。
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
    /// use tokio::{sync::RwLock};
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let rwlock =  Arc::new(RwLock::new(1));
    ///     let read_lock = rwlock.read().await;
    ///
    ///     let blocking_task = tokio::task::spawn_blocking({
    ///         let rwlock = Arc::clone(&rwlock);
    ///         move || {
    ///             // 这里会阻塞到 `read_lock` 被释放。
    ///             let mut write_lock = rwlock.blocking_write();
    ///             *write_lock = 2;
    ///         }
    ///     });
    ///
    ///     assert_eq!(*read_lock, 1);
    ///     // 释放最后一个仍持有的读锁。
    ///     drop(read_lock);
    ///
    ///     // 等待阻塞任务完成。
    ///     blocking_task.await.unwrap();
    ///
    ///     // 确认此时没有竞争者。
    ///     let read_lock = rwlock.try_read().unwrap();
    ///     assert_eq!(*read_lock, 2);
    /// }
    /// # }
    /// ```
    #[track_caller]
    #[cfg(feature = "sync")]
    pub fn blocking_write(&self) -> RwLockWriteGuard<'_, T> {
        crate::future::block_on(self.write())
    }

    /// 以独占写访问锁定此 `RwLock`，当前任务会让出执行权直到获取写锁。
    ///
    /// 只要仍有其他写者或读者持有该锁，调用任务就会继续等待。
    ///
    /// 此方法与 [`RwLock::write`] 语义相同，但返回的保护对象通过 [`Arc`] 持有 `RwLock`，
    /// 而不是借用它。因此调用此方法时 `RwLock` 必须包在 `Arc` 中；保护对象通过持有 `Arc`
    /// 保证锁仍然存活，所以可以拥有 `'static` 生命周期。
    ///
    /// 返回一个 RAII 保护对象；该对象被释放时会释放对 `RwLock` 的写访问。
    ///
    /// # 取消安全
    ///
    /// 此方法使用队列按请求顺序公平分配锁。取消一次 `write_owned` 调用会丢失当前在队列中的位置。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::RwLock;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let lock = Arc::new(RwLock::new(1));
    ///
    /// let mut n = lock.write_owned().await;
    /// *n = 2;
    ///}
    /// ```
    pub async fn write_owned(self: Arc<Self>) -> OwnedRwLockWriteGuard<T> {
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let resource_span = self.resource_span.clone();

        let acquire_fut = async {
            debug_assert_ne!(self.mr, 0);
            self.s.acquire(self.mr as usize).await.unwrap_or_else(|_| {
                // 信号量不会被显式关闭；当前锁仍持有它的句柄，因此这里理论上不可达。
                unreachable!()
            });

            OwnedRwLockWriteGuard {
                #[cfg(all(tokio_unstable, feature = "tracing"))]
                resource_span: self.resource_span.clone(),
                permits_acquired: self.mr,
                data: self.c.get(),
                lock: self,
                _p: PhantomData,
            }
        };

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let acquire_fut = trace::async_op(
            move || acquire_fut,
            resource_span,
            "RwLock::write_owned",
            "poll",
            false,
        );

        #[allow(clippy::let_and_return)] // 禁用 tracing 时会触发该 lint。
        let guard = acquire_fut.await;

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        guard.resource_span.in_scope(|| {
            tracing::trace!(
            target: "runtime::resource::state_update",
            write_locked = true,
            write_locked.op = "override",
            )
        });

        guard
    }

    /// 尝试立即获取此 `RwLock` 的独占写访问。
    ///
    /// 如果无法立即获取访问权，则返回 [`TryLockError`]。否则返回一个 RAII 保护对象；
    /// 该对象被释放时会释放写访问。
    ///
    /// [`TryLockError`]: TryLockError
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::RwLock;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let rw = RwLock::new(1);
    ///
    /// let v = rw.read().await;
    /// assert_eq!(*v, 1);
    ///
    /// assert!(rw.try_write().is_err());
    /// # }
    /// ```
    pub fn try_write(&self) -> Result<RwLockWriteGuard<'_, T>, TryLockError> {
        debug_assert_ne!(self.mr, 0);
        match self.s.try_acquire(self.mr as usize) {
            Ok(permit) => permit,
            Err(TryAcquireError::NoPermits) => return Err(TryLockError(())),
            Err(TryAcquireError::Closed) => unreachable!(),
        }

        let guard = RwLockWriteGuard {
            permits_acquired: self.mr,
            s: &self.s,
            data: self.c.get(),
            marker: marker::PhantomData,
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: self.resource_span.clone(),
        };

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        self.resource_span.in_scope(|| {
            tracing::trace!(
            target: "runtime::resource::state_update",
            write_locked = true,
            write_locked.op = "override",
            )
        });

        Ok(guard)
    }

    /// 尝试立即获取此 `RwLock` 的独占写访问。
    ///
    /// 如果无法立即获取访问权，则返回 [`TryLockError`]。否则返回一个 RAII 保护对象；
    /// 该对象被释放时会释放写访问。
    ///
    /// 此方法与 [`RwLock::try_write`] 语义相同，但返回的保护对象通过 [`Arc`] 持有 `RwLock`，
    /// 而不是借用它。因此调用此方法时 `RwLock` 必须包在 `Arc` 中；保护对象通过持有 `Arc`
    /// 保证锁仍然存活，所以可以拥有 `'static` 生命周期。
    ///
    /// [`TryLockError`]: TryLockError
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::RwLock;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let rw = Arc::new(RwLock::new(1));
    ///
    /// let v = Arc::clone(&rw).read_owned().await;
    /// assert_eq!(*v, 1);
    ///
    /// assert!(rw.try_write_owned().is_err());
    /// # }
    /// ```
    pub fn try_write_owned(self: Arc<Self>) -> Result<OwnedRwLockWriteGuard<T>, TryLockError> {
        debug_assert_ne!(self.mr, 0);
        match self.s.try_acquire(self.mr as usize) {
            Ok(permit) => permit,
            Err(TryAcquireError::NoPermits) => return Err(TryLockError(())),
            Err(TryAcquireError::Closed) => unreachable!(),
        }

        let guard = OwnedRwLockWriteGuard {
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: self.resource_span.clone(),
            permits_acquired: self.mr,
            data: self.c.get(),
            lock: self,
            _p: PhantomData,
        };

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        guard.resource_span.in_scope(|| {
            tracing::trace!(
            target: "runtime::resource::state_update",
            write_locked = true,
            write_locked.op = "override",
            )
        });

        Ok(guard)
    }

    /// 返回指向内部数据的可变引用。
    ///
    /// 由于此调用会可变借用整个 `RwLock`，无需实际加锁：
    /// 可变借用已经在静态层面保证不存在其他活动保护对象。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::RwLock;
    ///
    /// fn main() {
    ///     let mut lock = RwLock::new(1);
    ///
    ///     let n = lock.get_mut();
    ///     *n = 2;
    /// }
    /// ```
    pub fn get_mut(&mut self) -> &mut T {
        self.c.get_mut()
    }

    /// 消费此锁并返回内部数据。
    pub fn into_inner(self) -> T
    where
        T: Sized,
    {
        self.c.into_inner()
    }
}

impl<T> From<T> for RwLock<T> {
    fn from(s: T) -> Self {
        Self::new(s)
    }
}

impl<T> Default for RwLock<T>
where
    T: Default,
{
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T: ?Sized> std::fmt::Debug for RwLock<T>
where
    T: std::fmt::Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut d = f.debug_struct("RwLock");
        match self.try_read() {
            Ok(inner) => d.field("data", &&*inner),
            Err(_) => d.field("data", &format_args!("<locked>")),
        };
        d.finish()
    }
}
