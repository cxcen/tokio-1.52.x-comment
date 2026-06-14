// # 底层实现
//
// `batch_semaphore` 持有公平等待队列、permit 记账和取消回灌逻辑；本文件负责公开 API
// 与 permit RAII 类型。
use super::batch_semaphore as ll;
use super::{AcquireError, TryAcquireError};
#[cfg(all(tokio_unstable, feature = "tracing"))]
use crate::util::trace;
use std::sync::Arc;

/// 执行异步 permit 获取的计数信号量。
///
/// semaphore 维护一组 permit。permit 用于同步对共享资源的访问。semaphore 与 mutex 的区别在于：
/// 它可以允许多个并发调用方同时访问共享资源。
///
/// 调用 `acquire` 且 semaphore 仍有剩余 permit 时，该函数会立即返回一个 permit。
/// 如果没有剩余 permit 可用，`acquire` 会异步等待，直到某个已发放 permit 被 drop。
/// 此时释放出的 permit 会分配给调用方。
///
/// 这个 `Semaphore` 是公平的，也就是说 permit 会按请求顺序发放。涉及 `acquire_many` 时同样适用
/// 这个公平性：如果队首的 `acquire_many` 调用请求的 permit 数超过当前可用 permit 数，
/// 它可能会阻止某个 `acquire` 调用完成，即使 semaphore 当前有足够 permit 完成该
/// `acquire` 调用。
///
/// 如果要在 poll 函数中使用 `Semaphore`，可以使用 [`PollSemaphore`] 工具。
///
/// # 示例
///
/// 基本用法：
///
/// ```
/// use tokio::sync::{Semaphore, TryAcquireError};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let semaphore = Semaphore::new(3);
///
/// let a_permit = semaphore.acquire().await.unwrap();
/// let two_permits = semaphore.acquire_many(2).await.unwrap();
///
/// assert_eq!(semaphore.available_permits(), 0);
///
/// let permit_attempt = semaphore.try_acquire();
/// assert_eq!(permit_attempt.err(), Some(TryAcquireError::NoPermits));
/// # }
/// ```
///
/// ## 限制程序中同时打开的文件数量
///
/// 大多数操作系统都会限制打开文件句柄的数量。即使某些系统没有显式限制，资源约束也会隐式设置
/// 打开文件数量的上限。如果程序尝试打开大量文件并超过该限制，就会产生错误。
///
/// 该示例使用一个有 100 个 permit 的 Semaphore。访问文件前先从 Semaphore 获取 permit，
/// 就能确保程序同一时刻打开的文件不超过 100 个。尝试打开第 101 个文件时，程序会等待，
/// 直到有 permit 可用后才继续打开另一个文件。
/// ```
/// # #[cfg(not(target_family = "wasm"))]
/// # {
/// use std::io::Result;
/// use tokio::fs::File;
/// use tokio::sync::Semaphore;
/// use tokio::io::AsyncWriteExt;
///
/// static PERMITS: Semaphore = Semaphore::const_new(100);
///
/// async fn write_to_file(message: &[u8]) -> Result<()> {
///     let _permit = PERMITS.acquire().await.unwrap();
///     let mut buffer = File::create("example.txt").await?;
///     buffer.write_all(message).await?;
///     Ok(()) // Permit 在这里离开作用域，之后又可被获取。
/// }
/// # }
/// ```
///
/// ## 限制同时发出的出站请求数量
///
/// 某些场景可能需要限制并行发送的出站请求数量。这可能是因为被调用 API 有限制，
/// 或者应用所在系统的网络资源有限。
///
/// 该示例使用一个带 10 个 permit 的 `Arc<Semaphore>`。每个生成的任务都会通过 clone
/// `Arc<Semaphore>` 得到 semaphore 引用。任务发送请求前，必须调用 [`Semaphore::acquire`]
/// 从 semaphore 获取 permit。这确保任意时刻最多并行发送 10 个请求。任务发送请求后，
/// 会 drop permit，使其他任务可以发送请求。
///
/// ```
/// use std::sync::Arc;
/// use tokio::sync::Semaphore;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// // 定义最大并行请求数。
/// let semaphore = Arc::new(Semaphore::new(5));
/// // 生成许多会发送请求的任务。
/// let mut jhs = Vec::new();
/// for task_id in 0..50 {
///     let semaphore = semaphore.clone();
///     let jh = tokio::spawn(async move {
///         // 发送请求前获取 permit。
///         let _permit = semaphore.acquire().await.unwrap();
///         // 发送请求。
///         let response = send_request(task_id).await;
///         // 请求发送后 drop permit。
///         drop(_permit);
///         // 处理响应。
///         // ...
///
///         response
///     });
///     jhs.push(jh);
/// }
/// // 收集任务响应。
/// let mut responses = Vec::new();
/// for jh in jhs {
///     let response = jh.await.unwrap();
///     responses.push(response);
/// }
/// // 处理响应。
/// // ...
/// # }
/// # async fn send_request(task_id: usize) {
/// #     // 发送请求。
/// # }
/// ```
///
/// ## 限制同时处理的入站请求数量
///
/// 与限制同时打开的文件数量类似，网络句柄也是有限资源。允许处理无界数量的请求可能导致
/// denial-of-service 等问题。
///
/// 该示例使用 `Arc<Semaphore>`，而不是全局变量。为了限制同一时刻可处理的请求数量，
/// 会在生成每个任务前先获取 permit。获取后生成新任务；任务完成后在任务内部 drop permit，
/// 允许继续生成其他任务。permit 必须通过 [`Semaphore::acquire_owned`] 获取，
/// 这样才能跨任务边界移动。（因为这里的 semaphore 不是全局变量；如果是全局变量，
/// 使用 `acquire` 就足够了。）
///
/// ```no_run
/// # #[cfg(not(target_family = "wasm"))]
/// # {
/// use std::sync::Arc;
/// use tokio::sync::Semaphore;
/// use tokio::net::TcpListener;
///
/// #[tokio::main]
/// async fn main() -> std::io::Result<()> {
///     let semaphore = Arc::new(Semaphore::new(3));
///     let listener = TcpListener::bind("127.0.0.1:8080").await?;
///
///     loop {
///         // 接受下一个 socket 前先获取 permit。
///         //
///         // 这里使用 `acquire_owned`，这样可以把 `permit` 移入其他任务。
///         let permit = semaphore.clone().acquire_owned().await.unwrap();
///         let (mut socket, _) = listener.accept().await?;
///
///         tokio::spawn(async move {
///             // 使用 socket 执行工作。
///             handle_connection(&mut socket).await;
///             // 在 permit 仍存活时 drop socket。
///             drop(socket);
///             // Drop permit，从而可以创建更多任务。
///             drop(permit);
///         });
///     }
/// }
/// # async fn handle_connection(_socket: &mut tokio::net::TcpStream) {
/// #   // 执行工作。
/// # }
/// # }
/// ```
///
/// ## 防止测试并行运行
///
/// 默认情况下，Rust 会并行运行同一文件中的测试。不过在某些情况下，并行运行两个测试可能产生问题。
/// 例如，当测试使用同一个数据库时就可能发生这种情况。
///
/// 考虑以下场景：
/// 1. `test_insert`：向数据库插入一对 key-value，然后用同一个 key 取回值以验证插入。
/// 2. `test_update`：插入一个 key，然后把该 key 更新为新值，并验证值已准确更新。
/// 3. `test_others`：第三个不修改数据库状态的测试。它可以与其他测试并行运行。
///
/// 在该示例中，`test_insert` 和 `test_update` 必须顺序运行才能正常工作，但哪个测试先运行并不重要。
/// 可以利用一个只有单个 permit 的 semaphore 解决这个问题。
///
/// ```
/// # use tokio::sync::Mutex;
/// # use std::collections::BTreeMap;
/// # struct Database {
/// #   map: Mutex<BTreeMap<String, i32>>,
/// # }
/// # impl Database {
/// #    pub const fn setup() -> Database {
/// #        Database {
/// #            map: Mutex::const_new(BTreeMap::new()),
/// #        }
/// #    }
/// #    pub async fn insert(&self, key: &str, value: i32) {
/// #        self.map.lock().await.insert(key.to_string(), value);
/// #    }
/// #    pub async fn update(&self, key: &str, value: i32) {
/// #        self.map.lock().await
/// #            .entry(key.to_string())
/// #            .and_modify(|origin| *origin = value);
/// #    }
/// #    pub async fn delete(&self, key: &str) {
/// #        self.map.lock().await.remove(key);
/// #    }
/// #    pub async fn get(&self, key: &str) -> i32 {
/// #        *self.map.lock().await.get(key).unwrap()
/// #    }
/// # }
/// use tokio::sync::Semaphore;
///
/// // 初始化一个只有一个 permit 的静态 semaphore，用于防止 test_insert 和
/// // test_update 并行运行。
/// static PERMIT: Semaphore = Semaphore::const_new(1);
///
/// // 初始化后续测试使用的数据库。
/// static DB: Database = Database::setup();
///
/// #[tokio::test]
/// # async fn fake_test_insert() {}
/// async fn test_insert() {
///     // 继续前先获取 permit。由于该 semaphore 只有一个 permit，如果 permit 已被其他测试获取，
///     // 当前测试会等待。
///     let permit = PERMIT.acquire().await.unwrap();
///
///     // 使用数据库执行实际测试逻辑。
///
///     // 向数据库插入 key-value 对。
///     let (key, value) = ("name", 0);
///     DB.insert(key, value).await;
///
///     // 验证值已正确插入。
///     assert_eq!(DB.get(key).await, value);
///
///     // 撤销插入，使数据库在测试结束时为空。
///     DB.delete(key).await;
///
///     // Drop permit，允许另一个测试开始运行。
///     drop(permit);
/// }
///
/// #[tokio::test]
/// # async fn fake_test_update() {}
/// async fn test_update() {
///     // 继续前先获取 permit。由于该 semaphore 只有一个 permit，如果 permit 已被其他测试获取，
///     // 当前测试会等待。
///     let permit = PERMIT.acquire().await.unwrap();
///
///     // 执行相同的插入。
///     let (key, value) = ("name", 0);
///     DB.insert(key, value).await;
///
///     // 用新值更新现有值。
///     let new_value = 1;
///     DB.update(key, new_value).await;
///
///     // 验证值已正确更新。
///     assert_eq!(DB.get(key).await, new_value);
///
///     // 撤销所有修改。
///     DB.delete(key).await;
///
///     // Drop permit，允许另一个测试开始运行。
///     drop(permit);
/// }
///
/// #[tokio::test]
/// # async fn fake_test_others() {}
/// async fn test_others() {
///     // 该测试可以与 test_insert 和 test_update 并行运行，因此不使用 PERMIT。
/// }
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// #   test_insert().await;
/// #   test_update().await;
/// #   test_others().await;
/// # }
/// ```
///
/// ## 使用 token bucket 进行速率限制
///
/// 该示例展示 [`add_permits`] 和 [`SemaphorePermit::forget`] 方法。
///
/// 许多应用和系统会约束某些操作发生的速率。超过该速率可能导致性能不佳，甚至发生错误。
///
/// 该示例使用 [token bucket] 实现速率限制。token bucket 是一种不会立即生效的速率限制形式，
/// 以允许同一时刻到达的短暂请求突发。
///
/// 使用 token bucket 时，每个入站请求会消费一个 token，token 会按定义速率限制的固定速率补充。
/// 当请求突发到达时，会立即发放 token，直到 bucket 为空。一旦 bucket 为空，请求必须等待新 token
/// 被加入。
///
/// 不同于限制同时可处理请求数量的示例，这里不会在请求处理完成后把 token 加回去；
/// token 只会由定时器任务添加。
///
/// 注意，当 duration 很小时，该实现并不理想，因为它会持续循环和休眠，消耗大量 CPU。
///
/// [token bucket]: https://en.wikipedia.org/wiki/Token_bucket
/// [`add_permits`]: crate::sync::Semaphore::add_permits
/// [`SemaphorePermit::forget`]: crate::sync::SemaphorePermit::forget
/// ```
/// use std::sync::Arc;
/// use tokio::sync::Semaphore;
/// use tokio::time::{interval, Duration};
///
/// struct TokenBucket {
///     sem: Arc<Semaphore>,
///     jh: tokio::task::JoinHandle<()>,
/// }
///
/// impl TokenBucket {
///     fn new(duration: Duration, capacity: usize) -> Self {
///         let sem = Arc::new(Semaphore::new(capacity));
///
///         // 在每个 interval 结束时补充 token。
///         let jh = tokio::spawn({
///             let sem = sem.clone();
///             let mut interval = interval(duration);
///             interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
///
///             async move {
///                 loop {
///                     interval.tick().await;
///
///                     if sem.available_permits() < capacity {
///                         sem.add_permits(1);
///                     }
///                 }
///             }
///         });
///
///         Self { jh, sem }
///     }
///
///     async fn acquire(&self) {
///         // 如果 semaphore 已关闭，这里可能返回错误。但我们从不关闭它，因此该错误不会发生。
///         let permit = self.sem.acquire().await.unwrap();
///         // 为避免把 permit 释放回 semaphore，使用 `SemaphorePermit::forget` 方法。
///         permit.forget();
///     }
/// }
///
/// impl Drop for TokenBucket {
///     fn drop(&mut self) {
///         // 终止后台任务，避免不再需要时继续占用资源。
///         self.jh.abort();
///     }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn _hidden() {}
/// # #[tokio::main(flavor = "current_thread", start_paused = true)]
/// # async fn main() {
/// let capacity = 5;
/// let update_interval = Duration::from_secs_f32(1.0 / capacity as f32);
/// let bucket = TokenBucket::new(update_interval, capacity);
///
/// for _ in 0..5 {
///     bucket.acquire().await;
///
///     // 执行操作。
/// }
/// # }
/// ```
///
/// [`PollSemaphore`]: https://docs.rs/tokio-util/latest/tokio_util/sync/struct.PollSemaphore.html
/// [`Semaphore::acquire_owned`]: crate::sync::Semaphore::acquire_owned
#[derive(Debug)]
pub struct Semaphore {
    /// 底层 semaphore。
    ///
    /// 内部负责 permit 原子记账、FIFO waiter 队列、公平发放和取消回灌。
    ll_sem: ll::Semaphore,
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    resource_span: tracing::Span,
}

/// 从 semaphore 获取的 permit。
///
/// 该类型由 [`acquire`] 方法创建。
///
/// [`acquire`]: crate::sync::Semaphore::acquire()
#[must_use]
#[clippy::has_significant_drop]
#[derive(Debug)]
pub struct SemaphorePermit<'a> {
    /// 借用的 semaphore；permit drop 时会把持有数量返还给它。
    sem: &'a Semaphore,
    /// 当前 permit 对象持有的许可数。
    ///
    /// `forget`、`split` 和 `merge` 只修改这个本地计数，不直接触碰底层队列。
    permits: u32,
}

/// 从 semaphore 获取的 owned permit。
///
/// 该类型由 [`acquire_owned`] 方法创建。
///
/// [`acquire_owned`]: crate::sync::Semaphore::acquire_owned()
#[must_use]
#[clippy::has_significant_drop]
#[derive(Debug)]
pub struct OwnedSemaphorePermit {
    /// 拥有的 semaphore 引用，使 permit 可以跨任务移动。
    sem: Arc<Semaphore>,
    /// 当前 owned permit 持有的许可数。
    permits: u32,
}

#[test]
#[cfg(not(loom))]
fn bounds() {
    fn check_unpin<T: Unpin>() {}
    // 这里必须接受一个值，因为 async fn 的返回类型无法命名。
    fn check_send_sync_val<T: Send + Sync>(_t: T) {}
    fn check_send_sync<T: Send + Sync>() {}
    check_unpin::<Semaphore>();
    check_unpin::<SemaphorePermit<'_>>();
    check_send_sync::<Semaphore>();

    let semaphore = Semaphore::new(0);
    check_send_sync_val(semaphore.acquire());
}

impl Semaphore {
    /// semaphore 可持有的最大 permit 数。该值为 `usize::MAX >> 3`。
    ///
    /// 超过该限制通常会导致 panic。
    pub const MAX_PERMITS: usize = super::batch_semaphore::Semaphore::MAX_PERMITS;

    /// 创建一个带初始 permit 数的新 semaphore。
    ///
    /// 如果 `permits` 超过 [`Semaphore::MAX_PERMITS`]，则会 panic。
    #[track_caller]
    pub fn new(permits: usize) -> Self {
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let resource_span = {
            let location = std::panic::Location::caller();

            tracing::trace_span!(
                parent: None,
                "runtime.resource",
                concrete_type = "Semaphore",
                kind = "Sync",
                loc.file = location.file(),
                loc.line = location.line(),
                loc.col = location.column(),
                inherits_child_attrs = true,
            )
        };

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let ll_sem = resource_span.in_scope(|| ll::Semaphore::new(permits));

        #[cfg(any(not(tokio_unstable), not(feature = "tracing")))]
        let ll_sem = ll::Semaphore::new(permits);

        Self {
            ll_sem,
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span,
        }
    }

    /// 创建一个带初始 permit 数的新 semaphore。
    ///
    /// 使用 `tracing` [unstable feature] 时，通过 `const_new` 创建的 `Semaphore`
    /// 不会被 instrument，因此不会显示在 [`tokio-console`] 中。如果需要创建被
    /// instrument 的对象，应改用 [`Semaphore::new`]。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Semaphore;
    ///
    /// static SEM: Semaphore = Semaphore::const_new(10);
    /// ```
    ///
    /// [`tokio-console`]: https://github.com/tokio-rs/console
    /// [unstable feature]: crate#unstable-features
    #[cfg(not(all(loom, test)))]
    pub const fn const_new(permits: usize) -> Self {
        Self {
            ll_sem: ll::Semaphore::const_new(permits),
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: tracing::Span::none(),
        }
    }

    /// 创建一个带 0 个 permit 的新 closed semaphore。
    pub(crate) fn new_closed() -> Self {
        Self {
            ll_sem: ll::Semaphore::new_closed(),
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: tracing::Span::none(),
        }
    }

    /// 创建一个带 0 个 permit 的新 closed semaphore。
    #[cfg(not(all(loom, test)))]
    pub(crate) const fn const_new_closed() -> Self {
        Self {
            ll_sem: ll::Semaphore::const_new_closed(),
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: tracing::Span::none(),
        }
    }

    /// 返回当前可用 permit 数。
    pub fn available_permits(&self) -> usize {
        self.ll_sem.available_permits()
    }

    /// 向 semaphore 添加 `n` 个新 permit。
    ///
    /// permit 最大数量为 [`Semaphore::MAX_PERMITS`]；如果超过该限制，该函数会 panic。
    pub fn add_permits(&self, n: usize) {
        // 底层会优先按 FIFO 顺序满足等待者；只有等待队列被清空后，剩余许可才回到计数器。
        self.ll_sem.release(n);
    }

    /// 最多减少 semaphore 的 `n` 个 permit。
    ///
    /// 如果 permit 不足，无法减少 `n` 个，则返回实际减少的 permit 数。
    pub fn forget_permits(&self, n: usize) -> usize {
        // 只减少当前可用计数，不会从已经排队的 waiter 或已发放的 permit 中回收许可。
        self.ll_sem.forget_permits(n)
    }

    /// 从 semaphore 获取一个 permit。
    ///
    /// 如果 semaphore 已关闭，则返回 [`AcquireError`]。否则返回表示已获取 permit 的
    /// [`SemaphorePermit`]。
    ///
    /// # 取消安全性
    ///
    /// 该方法使用队列按请求顺序公平分发 permit。取消一次 `acquire` 调用会丢失其在队列中的位置。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Semaphore;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let semaphore = Semaphore::new(2);
    ///
    /// let permit_1 = semaphore.acquire().await.unwrap();
    /// assert_eq!(semaphore.available_permits(), 1);
    ///
    /// let permit_2 = semaphore.acquire().await.unwrap();
    /// assert_eq!(semaphore.available_permits(), 0);
    ///
    /// drop(permit_1);
    /// assert_eq!(semaphore.available_permits(), 1);
    /// # }
    /// ```
    ///
    /// [`AcquireError`]: crate::sync::AcquireError
    /// [`SemaphorePermit`]: crate::sync::SemaphorePermit
    pub async fn acquire(&self) -> Result<SemaphorePermit<'_>, AcquireError> {
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let inner = trace::async_op(
            || self.ll_sem.acquire(1),
            self.resource_span.clone(),
            "Semaphore::acquire",
            "poll",
            true,
        );
        #[cfg(not(all(tokio_unstable, feature = "tracing")))]
        let inner = self.ll_sem.acquire(1);

        inner.await?;
        Ok(SemaphorePermit {
            sem: self,
            permits: 1,
        })
    }

    /// 从 semaphore 获取 `n` 个 permit。
    ///
    /// 如果 semaphore 已关闭，则返回 [`AcquireError`]。否则返回表示已获取 permit 的
    /// [`SemaphorePermit`]。
    ///
    /// # 取消安全性
    ///
    /// 该方法使用队列按请求顺序公平分发 permit。取消一次 `acquire_many` 调用会丢失其在队列中的位置。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Semaphore;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let semaphore = Semaphore::new(5);
    ///
    /// let permit = semaphore.acquire_many(3).await.unwrap();
    /// assert_eq!(semaphore.available_permits(), 2);
    /// # }
    /// ```
    ///
    /// [`AcquireError`]: crate::sync::AcquireError
    /// [`SemaphorePermit`]: crate::sync::SemaphorePermit
    pub async fn acquire_many(&self, n: u32) -> Result<SemaphorePermit<'_>, AcquireError> {
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        trace::async_op(
            || self.ll_sem.acquire(n as usize),
            self.resource_span.clone(),
            "Semaphore::acquire_many",
            "poll",
            true,
        )
        .await?;

        #[cfg(not(all(tokio_unstable, feature = "tracing")))]
        self.ll_sem.acquire(n as usize).await?;

        Ok(SemaphorePermit {
            sem: self,
            permits: n,
        })
    }

    /// 尝试从 semaphore 获取一个 permit。
    ///
    /// 如果 semaphore 已关闭，则返回 [`TryAcquireError::Closed`]；如果没有剩余 permit，
    /// 则返回 [`TryAcquireError::NoPermits`]。否则返回表示已获取 permit 的 [`SemaphorePermit`]。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::{Semaphore, TryAcquireError};
    ///
    /// # fn main() {
    /// let semaphore = Semaphore::new(2);
    ///
    /// let permit_1 = semaphore.try_acquire().unwrap();
    /// assert_eq!(semaphore.available_permits(), 1);
    ///
    /// let permit_2 = semaphore.try_acquire().unwrap();
    /// assert_eq!(semaphore.available_permits(), 0);
    ///
    /// let permit_3 = semaphore.try_acquire();
    /// assert_eq!(permit_3.err(), Some(TryAcquireError::NoPermits));
    /// # }
    /// ```
    ///
    /// [`TryAcquireError::Closed`]: crate::sync::TryAcquireError::Closed
    /// [`TryAcquireError::NoPermits`]: crate::sync::TryAcquireError::NoPermits
    /// [`SemaphorePermit`]: crate::sync::SemaphorePermit
    pub fn try_acquire(&self) -> Result<SemaphorePermit<'_>, TryAcquireError> {
        match self.ll_sem.try_acquire(1) {
            Ok(()) => Ok(SemaphorePermit {
                sem: self,
                permits: 1,
            }),
            Err(e) => Err(e),
        }
    }

    /// 尝试从 semaphore 获取 `n` 个 permit。
    ///
    /// 如果 semaphore 已关闭，则返回 [`TryAcquireError::Closed`]；如果剩余 permit 不足，
    /// 则返回 [`TryAcquireError::NoPermits`]。否则返回表示已获取 permit 的 [`SemaphorePermit`]。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::{Semaphore, TryAcquireError};
    ///
    /// # fn main() {
    /// let semaphore = Semaphore::new(4);
    ///
    /// let permit_1 = semaphore.try_acquire_many(3).unwrap();
    /// assert_eq!(semaphore.available_permits(), 1);
    ///
    /// let permit_2 = semaphore.try_acquire_many(2);
    /// assert_eq!(permit_2.err(), Some(TryAcquireError::NoPermits));
    /// # }
    /// ```
    ///
    /// [`TryAcquireError::Closed`]: crate::sync::TryAcquireError::Closed
    /// [`TryAcquireError::NoPermits`]: crate::sync::TryAcquireError::NoPermits
    /// [`SemaphorePermit`]: crate::sync::SemaphorePermit
    pub fn try_acquire_many(&self, n: u32) -> Result<SemaphorePermit<'_>, TryAcquireError> {
        match self.ll_sem.try_acquire(n as usize) {
            Ok(()) => Ok(SemaphorePermit {
                sem: self,
                permits: n,
            }),
            Err(e) => Err(e),
        }
    }

    /// 从 semaphore 获取一个 permit。
    ///
    /// 调用该方法时，semaphore 必须包在 [`Arc`] 中。如果 semaphore 已关闭，则返回
    /// [`AcquireError`]。否则返回表示已获取 permit 的 [`OwnedSemaphorePermit`]。
    ///
    /// # 取消安全性
    ///
    /// 该方法使用队列按请求顺序公平分发 permit。取消一次 `acquire_owned`
    /// 调用会丢失其在队列中的位置。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::Semaphore;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let semaphore = Arc::new(Semaphore::new(3));
    /// let mut join_handles = Vec::new();
    ///
    /// for _ in 0..5 {
    ///     let permit = semaphore.clone().acquire_owned().await.unwrap();
    ///     join_handles.push(tokio::spawn(async move {
    ///         // 执行任务。
    ///         // 在任务中显式拥有 `permit`。
    ///         drop(permit);
    ///     }));
    /// }
    ///
    /// for handle in join_handles {
    ///     handle.await.unwrap();
    /// }
    /// # }
    /// ```
    ///
    /// [`Arc`]: std::sync::Arc
    /// [`AcquireError`]: crate::sync::AcquireError
    /// [`OwnedSemaphorePermit`]: crate::sync::OwnedSemaphorePermit
    pub async fn acquire_owned(self: Arc<Self>) -> Result<OwnedSemaphorePermit, AcquireError> {
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let inner = trace::async_op(
            || self.ll_sem.acquire(1),
            self.resource_span.clone(),
            "Semaphore::acquire_owned",
            "poll",
            true,
        );
        #[cfg(not(all(tokio_unstable, feature = "tracing")))]
        let inner = self.ll_sem.acquire(1);

        inner.await?;
        Ok(OwnedSemaphorePermit {
            sem: self,
            permits: 1,
        })
    }

    /// 从 semaphore 获取 `n` 个 permit。
    ///
    /// 调用该方法时，semaphore 必须包在 [`Arc`] 中。如果 semaphore 已关闭，则返回
    /// [`AcquireError`]。否则返回表示已获取 permit 的 [`OwnedSemaphorePermit`]。
    ///
    /// # 取消安全性
    ///
    /// 该方法使用队列按请求顺序公平分发 permit。取消一次 `acquire_many_owned`
    /// 调用会丢失其在队列中的位置。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::Semaphore;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let semaphore = Arc::new(Semaphore::new(10));
    /// let mut join_handles = Vec::new();
    ///
    /// for _ in 0..5 {
    ///     let permit = semaphore.clone().acquire_many_owned(2).await.unwrap();
    ///     join_handles.push(tokio::spawn(async move {
    ///         // 执行任务。
    ///         // 在任务中显式拥有 `permit`。
    ///         drop(permit);
    ///     }));
    /// }
    ///
    /// for handle in join_handles {
    ///     handle.await.unwrap();
    /// }
    /// # }
    /// ```
    ///
    /// [`Arc`]: std::sync::Arc
    /// [`AcquireError`]: crate::sync::AcquireError
    /// [`OwnedSemaphorePermit`]: crate::sync::OwnedSemaphorePermit
    pub async fn acquire_many_owned(
        self: Arc<Self>,
        n: u32,
    ) -> Result<OwnedSemaphorePermit, AcquireError> {
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let inner = trace::async_op(
            || self.ll_sem.acquire(n as usize),
            self.resource_span.clone(),
            "Semaphore::acquire_many_owned",
            "poll",
            true,
        );
        #[cfg(not(all(tokio_unstable, feature = "tracing")))]
        let inner = self.ll_sem.acquire(n as usize);

        inner.await?;
        Ok(OwnedSemaphorePermit {
            sem: self,
            permits: n,
        })
    }

    /// 尝试从 semaphore 获取一个 permit。
    ///
    /// 调用该方法时，semaphore 必须包在 [`Arc`] 中。如果 semaphore 已关闭，则返回
    /// [`TryAcquireError::Closed`]；如果没有剩余 permit，则返回 [`TryAcquireError::NoPermits`]。
    /// 否则返回表示已获取 permit 的 [`OwnedSemaphorePermit`]。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::{Semaphore, TryAcquireError};
    ///
    /// # fn main() {
    /// let semaphore = Arc::new(Semaphore::new(2));
    ///
    /// let permit_1 = Arc::clone(&semaphore).try_acquire_owned().unwrap();
    /// assert_eq!(semaphore.available_permits(), 1);
    ///
    /// let permit_2 = Arc::clone(&semaphore).try_acquire_owned().unwrap();
    /// assert_eq!(semaphore.available_permits(), 0);
    ///
    /// let permit_3 = semaphore.try_acquire_owned();
    /// assert_eq!(permit_3.err(), Some(TryAcquireError::NoPermits));
    /// # }
    /// ```
    ///
    /// [`Arc`]: std::sync::Arc
    /// [`TryAcquireError::Closed`]: crate::sync::TryAcquireError::Closed
    /// [`TryAcquireError::NoPermits`]: crate::sync::TryAcquireError::NoPermits
    /// [`OwnedSemaphorePermit`]: crate::sync::OwnedSemaphorePermit
    pub fn try_acquire_owned(self: Arc<Self>) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        match self.ll_sem.try_acquire(1) {
            Ok(()) => Ok(OwnedSemaphorePermit {
                sem: self,
                permits: 1,
            }),
            Err(e) => Err(e),
        }
    }

    /// 尝试从 semaphore 获取 `n` 个 permit。
    ///
    /// 调用该方法时，semaphore 必须包在 [`Arc`] 中。如果 semaphore 已关闭，则返回
    /// [`TryAcquireError::Closed`]；如果没有剩余 permit，则返回 [`TryAcquireError::NoPermits`]。
    /// 否则返回表示已获取 permit 的 [`OwnedSemaphorePermit`]。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::{Semaphore, TryAcquireError};
    ///
    /// # fn main() {
    /// let semaphore = Arc::new(Semaphore::new(4));
    ///
    /// let permit_1 = Arc::clone(&semaphore).try_acquire_many_owned(3).unwrap();
    /// assert_eq!(semaphore.available_permits(), 1);
    ///
    /// let permit_2 = semaphore.try_acquire_many_owned(2);
    /// assert_eq!(permit_2.err(), Some(TryAcquireError::NoPermits));
    /// # }
    /// ```
    ///
    /// [`Arc`]: std::sync::Arc
    /// [`TryAcquireError::Closed`]: crate::sync::TryAcquireError::Closed
    /// [`TryAcquireError::NoPermits`]: crate::sync::TryAcquireError::NoPermits
    /// [`OwnedSemaphorePermit`]: crate::sync::OwnedSemaphorePermit
    pub fn try_acquire_many_owned(
        self: Arc<Self>,
        n: u32,
    ) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        match self.ll_sem.try_acquire(n as usize) {
            Ok(()) => Ok(OwnedSemaphorePermit {
                sem: self,
                permits: n,
            }),
            Err(e) => Err(e),
        }
    }

    /// 关闭 semaphore。
    ///
    /// 这会阻止 semaphore 发放新 permit，并通知所有 pending waiter。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::sync::Semaphore;
    /// use std::sync::Arc;
    /// use tokio::sync::TryAcquireError;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let semaphore = Arc::new(Semaphore::new(1));
    /// let semaphore2 = semaphore.clone();
    ///
    /// tokio::spawn(async move {
    ///     let permit = semaphore.acquire_many(2).await;
    ///     assert!(permit.is_err());
    ///     println!("waiter received error");
    /// });
    ///
    /// println!("closing semaphore");
    /// semaphore2.close();
    ///
    /// // 无法再获取更多 permit。
    /// assert_eq!(semaphore2.try_acquire().err(), Some(TryAcquireError::Closed))
    /// # }
    /// ```
    pub fn close(&self) {
        self.ll_sem.close();
    }

    /// 如果 semaphore 已关闭，则返回 true。
    pub fn is_closed(&self) -> bool {
        self.ll_sem.is_closed()
    }
}

impl<'a> SemaphorePermit<'a> {
    /// 忘记该 permit，**不会**把它释放回 semaphore。
    /// 这可用于减少 semaphore 中可用 permit 的数量。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::Semaphore;
    ///
    /// let sem = Arc::new(Semaphore::new(10));
    /// {
    ///     let permit = sem.try_acquire_many(5).unwrap();
    ///     assert_eq!(sem.available_permits(), 5);
    ///     permit.forget();
    /// }
    ///
    /// // 由于忘记了 permit，即使 permit 被 drop，可用 permit 也不会恢复到初始值。
    /// assert_eq!(sem.available_permits(), 5);
    /// ```
    pub fn forget(mut self) {
        self.permits = 0;
    }

    /// 合并两个 [`SemaphorePermit`] 实例，消费 `other`，但不释放它持有的 permit。
    ///
    /// `self` 和 `other` 持有的 permit 会在 `self` drop 时释放。
    ///
    /// # Panics
    ///
    /// 如果合并来自不同 [`Semaphore`] 实例的 permit，该函数会 panic。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::Semaphore;
    ///
    /// let sem = Arc::new(Semaphore::new(10));
    /// let mut permit = sem.try_acquire().unwrap();
    ///
    /// for _ in 0..9 {
    ///     let _permit = sem.try_acquire().unwrap();
    ///     // 把单独的 permit 合并成一个。
    ///     permit.merge(_permit)
    /// }
    ///
    /// assert_eq!(sem.available_permits(), 0);
    ///
    /// // 一次性释放所有 permit。
    /// drop(permit);
    ///
    /// assert_eq!(sem.available_permits(), 10);
    /// ```
    #[track_caller]
    pub fn merge(&mut self, mut other: Self) {
        assert!(
            std::ptr::eq(self.sem, other.sem),
            "merging permits from different semaphore instances"
        );
        self.permits += other.permits;
        other.permits = 0;
    }

    /// 从 `self` 中拆出 `n` 个 permit，并返回一个持有这 `n` 个 permit 的新 [`SemaphorePermit`] 实例。
    ///
    /// 如果 permit 不足，无法减少 `n` 个，则返回 `None`。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::Semaphore;
    ///
    /// let sem = Arc::new(Semaphore::new(3));
    ///
    /// let mut p1 = sem.try_acquire_many(3).unwrap();
    /// let p2 = p1.split(1).unwrap();
    ///
    /// assert_eq!(p1.num_permits(), 2);
    /// assert_eq!(p2.num_permits(), 1);
    /// ```
    pub fn split(&mut self, n: usize) -> Option<Self> {
        let n = u32::try_from(n).ok()?;

        if n > self.permits {
            return None;
        }

        self.permits -= n;

        Some(Self {
            sem: self.sem,
            permits: n,
        })
    }

    /// 返回 `self` 持有的 permit 数。
    pub fn num_permits(&self) -> usize {
        self.permits as usize
    }
}

impl OwnedSemaphorePermit {
    /// 忘记该 permit，**不会**把它释放回 semaphore。
    /// 这可用于减少 semaphore 中可用 permit 的数量。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::Semaphore;
    ///
    /// let sem = Arc::new(Semaphore::new(10));
    /// {
    ///     let permit = sem.clone().try_acquire_many_owned(5).unwrap();
    ///     assert_eq!(sem.available_permits(), 5);
    ///     permit.forget();
    /// }
    ///
    /// // 由于忘记了 permit，即使 permit 被 drop，可用 permit 也不会恢复到初始值。
    /// assert_eq!(sem.available_permits(), 5);
    /// ```
    pub fn forget(mut self) {
        self.permits = 0;
    }

    /// 合并两个 [`OwnedSemaphorePermit`] 实例，消费 `other`，但不释放它持有的 permit。
    ///
    /// `self` 和 `other` 持有的 permit 会在 `self` drop 时释放。
    ///
    /// # Panics
    ///
    /// 如果合并来自不同 [`Semaphore`] 实例的 permit，该函数会 panic。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::Semaphore;
    ///
    /// let sem = Arc::new(Semaphore::new(10));
    /// let mut permit = sem.clone().try_acquire_owned().unwrap();
    ///
    /// for _ in 0..9 {
    ///     let _permit = sem.clone().try_acquire_owned().unwrap();
    ///     // 把单独的 permit 合并成一个。
    ///     permit.merge(_permit)
    /// }
    ///
    /// assert_eq!(sem.available_permits(), 0);
    ///
    /// // 一次性释放所有 permit。
    /// drop(permit);
    ///
    /// assert_eq!(sem.available_permits(), 10);
    /// ```
    #[track_caller]
    pub fn merge(&mut self, mut other: Self) {
        assert!(
            Arc::ptr_eq(&self.sem, &other.sem),
            "merging permits from different semaphore instances"
        );
        self.permits += other.permits;
        other.permits = 0;
    }

    /// 从 `self` 中拆出 `n` 个 permit，并返回一个持有这 `n` 个 permit 的新
    /// [`OwnedSemaphorePermit`] 实例。
    ///
    /// 如果 permit 不足，无法减少 `n` 个，则返回 `None`。
    ///
    /// # 注意
    ///
    /// 它会 clone owned `Arc<Semaphore>` 来构造新实例。
    ///
    /// # 示例
    ///
    /// ```
    /// use std::sync::Arc;
    /// use tokio::sync::Semaphore;
    ///
    /// let sem = Arc::new(Semaphore::new(3));
    ///
    /// let mut p1 = sem.try_acquire_many_owned(3).unwrap();
    /// let p2 = p1.split(1).unwrap();
    ///
    /// assert_eq!(p1.num_permits(), 2);
    /// assert_eq!(p2.num_permits(), 1);
    /// ```
    pub fn split(&mut self, n: usize) -> Option<Self> {
        let n = u32::try_from(n).ok()?;

        if n > self.permits {
            return None;
        }

        self.permits -= n;

        Some(Self {
            sem: self.sem.clone(),
            permits: n,
        })
    }

    /// 返回获取该 permit 时使用的 [`Semaphore`]。
    pub fn semaphore(&self) -> &Arc<Semaphore> {
        &self.sem
    }

    /// 返回 `self` 持有的 permit 数。
    pub fn num_permits(&self) -> usize {
        self.permits as usize
    }
}

impl Drop for SemaphorePermit<'_> {
    fn drop(&mut self) {
        // Drop 是 permit 释放点；底层会把这些许可优先交给等待队列。
        self.sem.add_permits(self.permits as usize);
    }
}

impl Drop for OwnedSemaphorePermit {
    fn drop(&mut self) {
        // Owned permit 与借用 permit 释放语义一致，只是通过 `Arc` 保持 semaphore 存活。
        self.sem.add_permits(self.permits as usize);
    }
}
