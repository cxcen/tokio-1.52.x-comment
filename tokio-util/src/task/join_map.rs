use hashbrown::hash_table::Entry;
use hashbrown::{HashMap, HashTable};
use std::borrow::Borrow;
use std::collections::hash_map::RandomState;
use std::fmt;
use std::future::Future;
use std::hash::{BuildHasher, Hash};
use std::marker::PhantomData;
use tokio::runtime::Handle;
use tokio::task::{AbortHandle, Id, JoinError, JoinSet, LocalSet};

/// 一组派生在 Tokio 运行时上、并与哈希表键关联的任务集合。
///
/// 本类型与 `tokio::task` 中的 [`JoinSet`] 非常相似，区别在于为每个任务额外关联了一个键。
/// 借助这些键可以：按键 [中止单个任务][abort]、[按谓词中止多个任务][abort_matching]，或
/// [检查某个键对应的任务是否存在][contains]。
///
/// 此外，当 `JoinMap` 中的任务完成时，[`join_next`](Self::join_next) 会连同任务的输出一起
/// 返回其关联的键。
///
/// `JoinMap` 可用于等待集合中部分或全部任务完成。集合**无序**，任务按其**完成顺序**返回
/// （这与按派生顺序返回的 [`JoinQueue`] 相反）。
///
/// 所有任务必须具有相同的返回类型 `V`。
///
/// 当 `JoinMap` 被 drop 时，其中所有任务都会被**立即中止**。
///
/// # 键与任务的双向映射（实现要点）
///
/// `JoinMap` 内部维护两张表来支撑“按键”和“按 ID”两种查找：
///
/// - `tasks_by_key`：以键的哈希为索引，存放 `(K, AbortHandle)`，用于按键中止 / 查询。
/// - `hashes_by_task`：以任务 [`Id`] 为索引，存放该任务键的哈希值。任务完成时 `JoinSet` 只
///   告知我们任务 ID，需借此反查回 `tasks_by_key` 中的条目（哈希冲突时再用任务 ID 区分）。
///
/// 一个重要的边界语义：用相同的键再次 `spawn` 会**取消并替换**原任务，且被替换掉的旧任务
/// **不会**再从 `join_next` 中以“被取消”的形式返回（它会被直接从映射中抹去）。
///
/// # Examples
///
/// 派生多个任务并等待它们完成：
///
/// ```
/// use tokio_util::task::JoinMap;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let mut map = JoinMap::new();
///
/// for i in 0..10 {
///     // Spawn a task on the `JoinMap` with `i` as its key.
///     map.spawn(i, async move { /* ... */ });
/// }
///
/// let mut seen = [false; 10];
///
/// // When a task completes, `join_next` returns the task's key along
/// // with its output.
/// while let Some((key, res)) = map.join_next().await {
///     seen[key] = true;
///     assert!(res.is_ok(), "task {} completed successfully!", key);
/// }
///
/// for i in 0..10 {
///     assert!(seen[i]);
/// }
/// # }
/// ```
///
/// 按键取消任务：
///
/// ```
/// use tokio_util::task::JoinMap;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let mut map = JoinMap::new();
///
/// map.spawn("hello world", std::future::ready(1));
/// map.spawn("goodbye world", std::future::pending());
///
/// // Look up the "goodbye world" task in the map and abort it.
/// let aborted = map.abort("goodbye world");
///
/// // `JoinMap::abort` returns `true` if a task existed for the
/// // provided key.
/// assert!(aborted);
///
/// while let Some((key, res)) = map.join_next().await {
///     if key == "goodbye world" {
///         // The aborted task should complete with a cancelled `JoinError`.
///         assert!(res.unwrap_err().is_cancelled());
///     } else {
///         // Other tasks should complete normally.
///         assert_eq!(res.unwrap(), 1);
///     }
/// }
/// # }
/// ```
///
/// [`JoinSet`]: tokio::task::JoinSet
/// [abort]: fn@Self::abort
/// [abort_matching]: fn@Self::abort_matching
/// [contains]: fn@Self::contains_key
pub struct JoinMap<K, V, S = RandomState> {
    /// 派生在本 `JoinMap` 上的任务的 [`AbortHandle`]，以键为索引。
    tasks_by_key: HashTable<(K, AbortHandle)>,

    /// 从任务 ID 到其关联键哈希值的映射。
    ///
    /// 这张表用于按任务 ID 反查 `tasks_by_key` 中的任务。任务终止时，`JoinSet` 只把任务 ID
    /// 交给我们，于是我们先用 ID 在此查出该任务键的哈希值，再用这个原始哈希码到
    /// `tasks_by_key` 中定位条目（哈希冲突时通过比较任务 ID 消歧），最后移除。
    hashes_by_task: HashMap<Id, u64, S>,

    /// 真正等待本 `JoinMap` 上任务完成的底层 [`JoinSet`]。
    tasks: JoinSet<V>,
}

impl<K, V> JoinMap<K, V> {
    /// 创建一个空的 `JoinMap`。
    ///
    /// 初始容量为 0，因此在首次派生任务之前不会分配内存。
    ///
    /// # Examples
    ///
    /// ```
    /// use tokio_util::task::JoinMap;
    /// let map: JoinMap<&str, i32> = JoinMap::new();
    /// ```
    #[inline]
    #[must_use]
    pub fn new() -> Self {
        Self::with_hasher(RandomState::new())
    }

    /// 创建一个具有指定容量的空 `JoinMap`。
    ///
    /// 该 `JoinMap` 至少能容纳 `capacity` 个任务而无需重新分配。
    ///
    /// # Examples
    ///
    /// ```
    /// use tokio_util::task::JoinMap;
    /// let map: JoinMap<&str, i32> = JoinMap::with_capacity(10);
    /// ```
    #[inline]
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        JoinMap::with_capacity_and_hasher(capacity, Default::default())
    }
}

impl<K, V, S> JoinMap<K, V, S> {
    /// 创建一个空的 `JoinMap`，并使用给定的哈希构造器来对键做哈希。
    ///
    /// 创建出的 map 具有默认初始容量。
    ///
    /// 警告：`hash_builder` 通常是随机生成的，其目的是让 `JoinMap` 能抵御“构造大量哈希冲突
    /// 导致性能急剧下降”的攻击。若用本函数手动指定固定的构造器，可能引入 DoS 攻击面。
    ///
    /// 传入的 `hash_builder` 需实现 [`BuildHasher`] trait，`JoinMap` 才可用，详见其文档。
    #[inline]
    #[must_use]
    pub fn with_hasher(hash_builder: S) -> Self {
        Self::with_capacity_and_hasher(0, hash_builder)
    }

    /// 创建一个具有指定容量、并使用 `hash_builder` 对键做哈希的空 `JoinMap`。
    ///
    /// 该 `JoinMap` 至少能容纳 `capacity` 个元素而无需重新分配；若 `capacity` 为 0 则不分配。
    ///
    /// 警告：`hash_builder` 通常是随机生成的，其目的是让 HashMap 能抵御“构造大量哈希冲突
    /// 导致性能急剧下降”的攻击。若用本函数手动指定固定的构造器，可能引入 DoS 攻击面。
    ///
    /// 传入的 `hash_builder` 需实现 [`BuildHasher`] trait，`JoinMap` 才可用，详见其文档。
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_util::task::JoinMap;
    /// use std::collections::hash_map::RandomState;
    ///
    /// let s = RandomState::new();
    /// let mut map = JoinMap::with_capacity_and_hasher(10, s);
    /// map.spawn(1, async move { "hello world!" });
    /// # }
    /// ```
    #[inline]
    #[must_use]
    pub fn with_capacity_and_hasher(capacity: usize, hash_builder: S) -> Self {
        Self {
            tasks_by_key: HashTable::with_capacity(capacity),
            hashes_by_task: HashMap::with_capacity_and_hasher(capacity, hash_builder),
            tasks: JoinSet::new(),
        }
    }

    /// 返回当前 `JoinMap` 中的任务数量。
    pub fn len(&self) -> usize {
        let len = self.tasks_by_key.len();
        // 不变量：两张表的条目数必须始终一致。
        debug_assert_eq!(len, self.hashes_by_task.len());
        len
    }

    /// 返回 `JoinMap` 是否为空。
    pub fn is_empty(&self) -> bool {
        let empty = self.tasks_by_key.is_empty();
        // 不变量：两张表的“空”状态必须始终一致。
        debug_assert_eq!(empty, self.hashes_by_task.is_empty());
        empty
    }

    /// 返回该 map 在不重新分配的前提下可容纳的任务数量。
    ///
    /// 这是一个下界；`JoinMap` 实际可能容纳更多，但保证至少能容纳这么多。
    ///
    /// # Examples
    ///
    /// ```
    /// use tokio_util::task::JoinMap;
    ///
    /// let map: JoinMap<i32, i32> = JoinMap::with_capacity(100);
    /// assert!(map.capacity() >= 100);
    /// ```
    #[inline]
    pub fn capacity(&self) -> usize {
        let capacity = self.tasks_by_key.capacity();
        // 不变量：两张表的容量必须始终一致。
        debug_assert_eq!(capacity, self.hashes_by_task.capacity());
        capacity
    }
}

impl<K, V, S> JoinMap<K, V, S>
where
    K: Hash + Eq,
    V: 'static,
    S: BuildHasher,
{
    /// 派生给定任务，并以 `key` 为键存入本 `JoinMap`。
    ///
    /// 若该键此前已对应一个任务，则旧任务会被**取消并替换**为新任务。旧任务会直接从
    /// `JoinMap` 中移除——后续对 [`join_next`] 的调用**不会**为它返回一个“被取消”的
    /// [`JoinError`]，就好像它从未存在过。
    ///
    /// # Panics
    ///
    /// 在 Tokio 运行时之外调用本方法会 panic。
    ///
    /// [`join_next`]: Self::join_next
    #[track_caller]
    pub fn spawn<F>(&mut self, key: K, task: F)
    where
        F: Future<Output = V>,
        F: Send + 'static,
        V: Send,
    {
        let task = self.tasks.spawn(task);
        self.insert(key, task)
    }

    /// 在指定运行时 `handle` 上派生给定任务，并以 `key` 为键存入本 `JoinMap`。
    ///
    /// 若该键此前已对应一个任务，则旧任务会被**取消并替换**为新任务。旧任务会直接从
    /// `JoinMap` 中移除——后续对 [`join_next`] 的调用**不会**为它返回一个“被取消”的
    /// [`JoinError`]。
    ///
    /// [`join_next`]: Self::join_next
    #[track_caller]
    pub fn spawn_on<F>(&mut self, key: K, task: F, handle: &Handle)
    where
        F: Future<Output = V>,
        F: Send + 'static,
        V: Send,
    {
        let task = self.tasks.spawn_on(task, handle);
        self.insert(key, task);
    }

    /// 在阻塞线程池上派生一段阻塞代码，并以 `key` 为键存入本 `JoinMap`。
    ///
    /// 若该键此前已对应一个任务，则旧任务会被**取消并替换**为新任务。旧任务会直接从
    /// `JoinMap` 中移除——后续对 [`join_next`] 的调用**不会**为它返回一个“被取消”的
    /// [`JoinError`]。
    ///
    /// 注意：阻塞任务一旦开始执行便无法被取消。被替换掉的阻塞任务，若在替换发生时已经开始
    /// 执行，仍会运行至结束；只有尚未被调度到阻塞工作线程上的阻塞任务才会真正被取消。
    ///
    /// # Panics
    ///
    /// 在 Tokio 运行时之外调用本方法会 panic。
    ///
    /// [`join_next`]: Self::join_next
    #[track_caller]
    pub fn spawn_blocking<F>(&mut self, key: K, f: F)
    where
        F: FnOnce() -> V,
        F: Send + 'static,
        V: Send,
    {
        let task = self.tasks.spawn_blocking(f);
        self.insert(key, task)
    }

    /// 在指定运行时 `handle` 的阻塞线程池上派生一段阻塞代码，并以 `key` 为键存入本
    /// `JoinMap`。
    ///
    /// 若该键此前已对应一个任务，则旧任务会被**取消并替换**为新任务。旧任务会直接从
    /// `JoinMap` 中移除——后续对 [`join_next`] 的调用**不会**为它返回一个“被取消”的
    /// [`JoinError`]。
    ///
    /// 注意：阻塞任务一旦开始执行便无法被取消。被替换掉的阻塞任务，若在替换发生时已经开始
    /// 执行，仍会运行至结束；只有尚未被调度到阻塞工作线程上的阻塞任务才会真正被取消。
    ///
    /// [`join_next`]: Self::join_next
    #[track_caller]
    pub fn spawn_blocking_on<F>(&mut self, key: K, f: F, handle: &Handle)
    where
        F: FnOnce() -> V,
        F: Send + 'static,
        V: Send,
    {
        let task = self.tasks.spawn_blocking_on(f, handle);
        self.insert(key, task);
    }

    /// 在当前 [`LocalSet`] 或 [`LocalRuntime`] 上派生给定任务，并以 `key` 为键存入本
    /// `JoinMap`。
    ///
    /// 若该键此前已对应一个任务，则旧任务会被**取消并替换**为新任务。旧任务会直接从
    /// `JoinMap` 中移除——后续对 [`join_next`] 的调用**不会**为它返回一个“被取消”的
    /// [`JoinError`]。
    ///
    /// # Panics
    ///
    /// 在 `LocalSet` 或 `LocalRuntime` 之外调用本方法会 panic。
    ///
    /// [`LocalSet`]: tokio::task::LocalSet
    /// [`LocalRuntime`]: tokio::runtime::LocalRuntime
    /// [`join_next`]: Self::join_next
    #[track_caller]
    pub fn spawn_local<F>(&mut self, key: K, task: F)
    where
        F: Future<Output = V>,
        F: 'static,
    {
        let task = self.tasks.spawn_local(task);
        self.insert(key, task);
    }

    /// 在指定的 [`LocalSet`] 上派生给定任务，并以 `key` 为键存入本 `JoinMap`。
    ///
    /// 若该键此前已对应一个任务，则旧任务会被**取消并替换**为新任务。旧任务会直接从
    /// `JoinMap` 中移除——后续对 [`join_next`] 的调用**不会**为它返回一个“被取消”的
    /// [`JoinError`]。
    ///
    /// [`LocalSet`]: tokio::task::LocalSet
    /// [`join_next`]: Self::join_next
    #[track_caller]
    pub fn spawn_local_on<F>(&mut self, key: K, task: F, local_set: &LocalSet)
    where
        F: Future<Output = V>,
        F: 'static,
    {
        let task = self.tasks.spawn_local_on(task, local_set);
        self.insert(key, task)
    }

    /// 把新任务 `(key, abort)` 插入两张内部表，维持“按键”与“按 ID”双向映射的一致性。
    ///
    /// 这是所有 `spawn*` 方法的公共收口逻辑，也是“相同键替换旧任务”语义的实现处。
    fn insert(&mut self, mut key: K, mut abort: AbortHandle) {
        let hash_builder = self.hashes_by_task.hasher();
        let hash = hash_builder.hash_one(&key);
        let id = abort.id();

        // 在按键索引的表中查找该键的条目。闭包分别用于：判等（找到同键条目）与在 rehash
        // 时重新计算条目哈希。
        let entry =
            self.tasks_by_key
                .entry(hash, |(k, _)| *k == key, |(k, _)| hash_builder.hash_one(k));
        match entry {
            Entry::Occupied(occ) => {
                // 该键此前已存在任务。把新的 `(key, abort)` 换入条目，同时把旧的换出到
                // 局部变量 `(key, abort)` 中，稍后中止并丢弃。
                (key, abort) = std::mem::replace(occ.into_mut(), (key, abort));

                // 旧任务 ID 不再有意义，从“ID -> 哈希”表中移除。
                let _prev_hash = self.hashes_by_task.remove(&abort.id());
                debug_assert_eq!(Some(hash), _prev_hash);

                // 为新任务 ID 建立“ID -> 键哈希”的映射，供按 ID 反查使用。
                let _prev = self.hashes_by_task.insert(id, hash);
                debug_assert!(_prev.is_none(), "no prior task should have had the same ID");

                // 注意：必须在这里中止旧任务并 drop 旧 `key`。把这两步放在所有表更新完成
                // 之后，可以保证即便 `key` 的析构发生 panic，两张表也已处于一致状态，不会
                // 留下半更新的脏数据。
                abort.abort();
                drop(key);
            }
            Entry::Vacant(vac) => {
                vac.insert((key, abort));

                // 为新任务 ID 建立“ID -> 键哈希”的映射，供按 ID 反查使用。
                let _prev = self.hashes_by_task.insert(id, hash);
                debug_assert!(_prev.is_none(), "no prior task should have had the same ID");
            }
        };
    }

    /// 等待 map 中**某个**任务完成，返回其输出以及对应的键。
    ///
    /// 若 map 为空，返回 `None`。
    ///
    /// # 取消安全性（Cancel Safety）
    ///
    /// 本方法是取消安全的。若把 `join_next` 用作 [`tokio::select!`] 的一个分支，而其他分支
    /// 先完成导致本 future 被丢弃，则保证不会有任何任务被从本 `JoinMap` 中移除。
    ///
    /// # 返回值
    ///
    /// 本函数返回：
    ///
    ///  * `Some((key, Ok(value)))`：某个任务已成功完成，`value` 为其返回值，`key` 为其关联键。
    ///  * `Some((key, Err(err)))`：某个任务发生 panic 或被中止，`key` 为该任务的关联键。
    ///  * `None`：`JoinMap` 为空。
    ///
    /// # 内部循环说明
    ///
    /// 底层 `JoinSet` 完成时给出的是任务 ID。我们据此调用 `remove_by_id` 反查键；若反查不到
    /// （即该任务的键已因“同键替换”被移除，不应再向用户报告），则丢弃这个结果并继续等待下一个
    /// 完成的任务——这正是用 `loop` 而非单次取出的原因。
    pub async fn join_next(&mut self) -> Option<(K, Result<V, JoinError>)> {
        loop {
            let (res, id) = match self.tasks.join_next_with_id().await {
                Some(Ok((id, output))) => (Ok(output), id),
                Some(Err(e)) => {
                    let id = e.id();
                    (Err(e), id)
                }
                None => return None,
            };
            if let Some(key) = self.remove_by_id(id) {
                break Some((key, res));
            }
        }
    }

    /// 中止所有任务并等待它们完成关闭。
    ///
    /// 调用本方法等价于先调用 [`abort_all`]，再在循环中反复调用 [`join_next`] 直到返回
    /// `None`。
    ///
    /// 本方法会忽略任务在关闭过程中产生的任何 panic。调用返回时，`JoinMap` 必为空。
    ///
    /// [`abort_all`]: fn@Self::abort_all
    /// [`join_next`]: fn@Self::join_next
    pub async fn shutdown(&mut self) {
        self.abort_all();
        while self.join_next().await.is_some() {}
    }

    /// 中止 `key` 对应的任务。
    ///
    /// 若本 `JoinMap` 含有 `key` 对应的任务，则中止之并返回 `true`；否则返回 `false`。
    ///
    /// 注意：中止只是请求取消，**不会**立即把任务从 map 中移除——被中止的任务仍会在之后由
    /// [`join_next`](Self::join_next) 以一个“被取消”的 `JoinError` 连同其键返回。
    ///
    /// # Examples
    ///
    /// 按键中止任务：
    ///
    /// ```
    /// use tokio_util::task::JoinMap;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut map = JoinMap::new();
    ///
    /// map.spawn("hello world", std::future::ready(1));
    /// map.spawn("goodbye world", std::future::pending());
    ///
    /// // Look up the "goodbye world" task in the map and abort it.
    /// map.abort("goodbye world");
    ///
    /// while let Some((key, res)) = map.join_next().await {
    ///     if key == "goodbye world" {
    ///         // The aborted task should complete with a cancelled `JoinError`.
    ///         assert!(res.unwrap_err().is_cancelled());
    ///     } else {
    ///         // Other tasks should complete normally.
    ///         assert_eq!(res.unwrap(), 1);
    ///     }
    /// }
    /// # }
    /// ```
    ///
    /// 若成功中止了任务，`abort` 返回 `true`：
    /// ```
    /// use tokio_util::task::JoinMap;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut map = JoinMap::new();
    ///
    /// map.spawn("hello world", async move { /* ... */ });
    /// map.spawn("goodbye world", async move { /* ... */});
    ///
    /// // A task for the key "goodbye world" should exist in the map:
    /// assert!(map.abort("goodbye world"));
    ///
    /// // Aborting a key that does not exist will return `false`:
    /// assert!(!map.abort("goodbye universe"));
    /// # }
    /// ```
    pub fn abort<Q>(&mut self, key: &Q) -> bool
    where
        Q: ?Sized + Hash + Eq,
        K: Borrow<Q>,
    {
        match self.get_by_key(key) {
            Some((_, handle)) => {
                handle.abort();
                true
            }
            None => false,
        }
    }

    /// 中止所有键满足 `predicate` 的任务。
    ///
    /// `predicate` 会以 map 中每个键的引用为参数被调用；对某个键返回 `true` 时，对应任务
    /// 会被取消。
    ///
    /// 与 [`abort`](Self::abort) 一样，本方法只发出取消请求而**不移除**任何条目——被中止的
    /// 任务仍会在之后由 `join_next` 以“被取消”的 `JoinError` 连同其键返回。
    ///
    /// # Examples
    /// ```
    /// use tokio_util::task::JoinMap;
    ///
    /// # // use the current thread rt so that spawned tasks don't
    /// # // complete in the background before they can be aborted.
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut map = JoinMap::new();
    ///
    /// map.spawn("hello world", async move {
    ///     // ...
    ///     # tokio::task::yield_now().await; // don't complete immediately, get aborted!
    /// });
    /// map.spawn("goodbye world", async move {
    ///     // ...
    ///     # tokio::task::yield_now().await; // don't complete immediately, get aborted!
    /// });
    /// map.spawn("hello san francisco", async move {
    ///     // ...
    ///     # tokio::task::yield_now().await; // don't complete immediately, get aborted!
    /// });
    /// map.spawn("goodbye universe", async move {
    ///     // ...
    ///     # tokio::task::yield_now().await; // don't complete immediately, get aborted!
    /// });
    ///
    /// // Abort all tasks whose keys begin with "goodbye"
    /// map.abort_matching(|key| key.starts_with("goodbye"));
    ///
    /// let mut seen = 0;
    /// while let Some((key, res)) = map.join_next().await {
    ///     seen += 1;
    ///     if key.starts_with("goodbye") {
    ///         // The aborted task should complete with a cancelled `JoinError`.
    ///         assert!(res.unwrap_err().is_cancelled());
    ///     } else {
    ///         // Other tasks should complete normally.
    ///         assert!(key.starts_with("hello"));
    ///         assert!(res.is_ok());
    ///     }
    /// }
    ///
    /// // All spawned tasks should have completed.
    /// assert_eq!(seen, 4);
    /// # }
    /// ```
    pub fn abort_matching(&mut self, mut predicate: impl FnMut(&K) -> bool) {
        // 注意：本方法在遍历键与任务时**不删除**任何条目，这样被中止任务的键日后仍能通过
        // `join_next` 返回给用户（即“被取消”结果不会丢失）。
        for (key, task) in &self.tasks_by_key {
            if predicate(key) {
                task.abort();
            }
        }
    }

    /// 返回一个以任意顺序遍历本 `JoinMap` 中所有键的迭代器。
    ///
    /// 如果某个任务已经完成、但其输出尚未被 [`join_next`] 取走，本方法仍会返回它的键。
    ///
    /// [`join_next`]: fn@Self::join_next
    pub fn keys(&self) -> JoinMapKeys<'_, K, V> {
        JoinMapKeys {
            iter: self.tasks_by_key.iter(),
            _value: PhantomData,
        }
    }

    /// 若本 `JoinMap` 含有 `key` 对应的任务，返回 `true`。
    ///
    /// 如果该任务已经完成、但其输出尚未被 [`join_next`] 取走，本方法仍会返回 `true`。
    ///
    /// [`join_next`]: fn@Self::join_next
    pub fn contains_key<Q>(&self, key: &Q) -> bool
    where
        Q: ?Sized + Hash + Eq,
        K: Borrow<Q>,
    {
        self.get_by_key(key).is_some()
    }

    /// 若本 `JoinMap` 含有具备给定 [task ID] 的任务，返回 `true`。
    ///
    /// 如果该任务已经完成、但其输出尚未被 [`join_next`] 取走，本方法仍会返回 `true`。
    ///
    /// [`join_next`]: fn@Self::join_next
    /// [task ID]: tokio::task::Id
    pub fn contains_task(&self, task: &Id) -> bool {
        self.hashes_by_task.contains_key(task)
    }

    /// 预留容量，使本 `JoinMap` 至少能再派生 `additional` 个任务而无需为任务键映射重新分配。
    /// 实际可能预留更多以减少频繁的重新分配。
    ///
    /// 注意：派生任务本身仍会为任务分配内存，这与本方法预留的键映射容量无关。
    ///
    /// # Panics
    ///
    /// 当新的分配大小溢出 [`usize`] 时 panic。
    ///
    /// # Examples
    ///
    /// ```
    /// use tokio_util::task::JoinMap;
    ///
    /// let mut map: JoinMap<&str, i32> = JoinMap::new();
    /// map.reserve(10);
    /// ```
    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        self.tasks_by_key.reserve(additional, |(k, _)| {
            self.hashes_by_task.hasher().hash_one(k)
        });
        self.hashes_by_task.reserve(additional);
    }

    /// 尽可能收缩 `JoinMap` 的容量。容量会在遵守内部规则的前提下尽量降低，并可能依据扩容
    /// 策略保留少量富余空间。
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_util::task::JoinMap;
    ///
    /// let mut map: JoinMap<i32, i32> = JoinMap::with_capacity(100);
    /// map.spawn(1, async move { 2 });
    /// map.spawn(3, async move { 4 });
    /// assert!(map.capacity() >= 100);
    /// map.shrink_to_fit();
    /// assert!(map.capacity() >= 2);
    /// # }
    /// ```
    #[inline]
    pub fn shrink_to_fit(&mut self) {
        self.hashes_by_task.shrink_to_fit();
        self.tasks_by_key
            .shrink_to_fit(|(k, _)| self.hashes_by_task.hasher().hash_one(k));
    }

    /// 将 map 的容量收缩到一个下限。容量会在遵守内部规则的前提下尽量降低，但不会低于
    /// `min_capacity`，并可能依据扩容策略保留少量富余空间。
    ///
    /// 若当前容量已低于该下限，则本方法不做任何操作。
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// use tokio_util::task::JoinMap;
    ///
    /// let mut map: JoinMap<i32, i32> = JoinMap::with_capacity(100);
    /// map.spawn(1, async move { 2 });
    /// map.spawn(3, async move { 4 });
    /// assert!(map.capacity() >= 100);
    /// map.shrink_to(10);
    /// assert!(map.capacity() >= 10);
    /// map.shrink_to(0);
    /// assert!(map.capacity() >= 2);
    /// # }
    /// ```
    #[inline]
    pub fn shrink_to(&mut self, min_capacity: usize) {
        self.hashes_by_task.shrink_to(min_capacity);
        self.tasks_by_key.shrink_to(min_capacity, |(k, _)| {
            self.hashes_by_task.hasher().hash_one(k)
        })
    }

    /// 按键在 map 中查找任务，返回 `(键, AbortHandle)` 的引用。
    fn get_by_key<'map, Q>(&'map self, key: &Q) -> Option<&'map (K, AbortHandle)>
    where
        Q: ?Sized + Hash + Eq,
        K: Borrow<Q>,
    {
        let hash = self.hashes_by_task.hasher().hash_one(key);
        self.tasks_by_key.find(hash, |(k, _)| k.borrow() == key)
    }

    /// 按任务 ID 从 map 中移除任务，返回该任务的键。
    ///
    /// 流程：先从 `hashes_by_task` 取出该 ID 对应的键哈希（同时移除该条目）；再用这个哈希到
    /// `tasks_by_key` 中定位条目，哈希冲突时通过比较 `AbortHandle::id()` 与目标 ID 消歧；命中
    /// 后移除条目并返回其键。若任一步未命中（例如该任务的键早已被“同键替换”移除），返回
    /// `None`。
    fn remove_by_id(&mut self, id: Id) -> Option<K> {
        // 取出给定 ID 对应的键哈希。
        let hash = self.hashes_by_task.remove(&id)?;

        // 用该哈希定位条目，并以任务 ID 作为冲突消歧条件。
        let entry = self
            .tasks_by_key
            .find_entry(hash, |(_, abort)| abort.id() == id);
        let (key, _) = match entry {
            Ok(entry) => entry.remove().0,
            _ => return None,
        };
        Some(key)
    }
}

impl<K, V, S> JoinMap<K, V, S>
where
    V: 'static,
{
    /// 中止本 `JoinMap` 中的所有任务。
    ///
    /// 本方法**不会**把任务从 `JoinMap` 中移除。要等待这些任务完成取消，应在循环中调用
    /// `join_next` 直到 `JoinMap` 为空。
    pub fn abort_all(&mut self) {
        self.tasks.abort_all()
    }

    /// 把所有任务从本 `JoinMap` 中移除，但**不中止**它们。
    ///
    /// 被本方法移除的任务会继续在后台运行，即便该 `JoinMap` 随后被 drop 也不受影响。注意：
    /// 由于底层 `JoinSet` 已 detach、且两张键映射表都被清空，这些任务**不再**能通过键来中止。
    pub fn detach_all(&mut self) {
        self.tasks.detach_all();
        self.tasks_by_key.clear();
        self.hashes_by_task.clear();
    }
}

// 手写 `fmt::Debug` 实现，以避免要求 `V: Debug`——因为 map 中实际上从不存放任何 `V` 值
// （值都在底层 `JoinSet` 的任务里）。
impl<K: fmt::Debug, V, S> fmt::Debug for JoinMap<K, V, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // 为了把任务键与任务 ID 这一对信息打印得更友好，这里只输出“键 -> 任务 ID”，而不去
        // 格式化 `Key` 结构本身，也不格式化 `AbortHandle`（后者格式化出来同样只是任务 ID）。
        struct KeySet<'a, K: fmt::Debug>(&'a HashTable<(K, AbortHandle)>);
        impl<K: fmt::Debug> fmt::Debug for KeySet<'_, K> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_map()
                    .entries(self.0.iter().map(|(key, abort)| (key, abort.id())))
                    .finish()
            }
        }

        f.debug_struct("JoinMap")
            // 只有 `tasks_by_key` 含有真正值得呈现给用户的信息（任务的键与 ID）。其余字段
            // 基本属于实现细节，故不打印。
            .field("tasks", &KeySet(&self.tasks_by_key))
            .finish()
    }
}

impl<K, V> Default for JoinMap<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

/// 遍历 [`JoinMap`] 各个键的迭代器。
#[derive(Debug, Clone)]
pub struct JoinMapKeys<'a, K, V> {
    iter: hashbrown::hash_table::Iter<'a, (K, AbortHandle)>,
    /// 保留 `V` 作为泛型参数，以便日后改动 `JoinMap` 的内部表示时更方便（当前迭代器本身并不
    /// 涉及任何 `V` 值）。
    _value: PhantomData<&'a V>,
}

impl<'a, K, V> Iterator for JoinMapKeys<'a, K, V> {
    type Item = &'a K;

    fn next(&mut self) -> Option<&'a K> {
        self.iter.next().map(|(key, _)| key)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.iter.size_hint()
    }
}

impl<'a, K, V> ExactSizeIterator for JoinMapKeys<'a, K, V> {
    fn len(&self) -> usize {
        self.iter.len()
    }
}

impl<'a, K, V> std::iter::FusedIterator for JoinMapKeys<'a, K, V> {}
