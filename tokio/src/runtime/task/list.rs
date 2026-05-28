// # 任务所有权列表模块
//
// 提供两种任务所有权容器：
//
// - `OwnedTasks<S>`：线程安全，只能存储 `Send` 任务，使用分片链表减少锁竞争。
// - `LocalOwnedTasks<S>`：非线程安全，可存储 non-Send 任务，使用单链表。
//
// ## 核心职责
//
// 1. 在任务 spawn 时将其绑定（`bind`）到容器，建立所有权关系。
// 2. 在运行时关闭时批量取消（`shutdown`）所有任务。
// 3. 任务完成后从容器中移除（`release`）。
//
// 每个容器有唯一 ID（`owner_id`），任务的 `Header::owner_id` 字段记录其所属容器。
// 这用于在 `assert_owner` 时验证任务归属，防止跨调度器执行。

use crate::future::Future;
use crate::loom::cell::UnsafeCell;
use crate::runtime::task::{JoinHandle, LocalNotified, Notified, Schedule, SpawnLocation, Task};
use crate::util::linked_list::{Link, LinkedList};
use crate::util::sharded_list;

use crate::loom::sync::atomic::{AtomicBool, Ordering};
use std::marker::PhantomData;
use std::num::NonZeroU64;

// 全局 `OwnedTasks` ID 计数器，从 1 开始（0 保留给“无所有者”状态）。
//
// 若计数器溢出，某些 bug 可能无法被检测到（两个运行时恰好有相同 ID），
// 但这种情况极为罕见，可以接受。
cfg_has_atomic_u64! {
    use std::sync::atomic::AtomicU64;

    static NEXT_OWNED_TASKS_ID: AtomicU64 = AtomicU64::new(1);

    fn get_next_id() -> NonZeroU64 {
        loop {
            let id = NEXT_OWNED_TASKS_ID.fetch_add(1, Ordering::Relaxed);
            if let Some(id) = NonZeroU64::new(id) {
                return id;
            }
        }
    }
}

cfg_not_has_atomic_u64! {
    use std::sync::atomic::AtomicU32;

    static NEXT_OWNED_TASKS_ID: AtomicU32 = AtomicU32::new(1);

    fn get_next_id() -> NonZeroU64 {
        loop {
            let id = NEXT_OWNED_TASKS_ID.fetch_add(1, Ordering::Relaxed);
            if let Some(id) = NonZeroU64::new(u64::from(id)) {
                return id;
            }
        }
    }
}

/// # 线程安全的任务所有权容器
///
/// 仅支持 `Send` 任务。
///
/// 使用分片链表（`ShardedList`）减少多线程并发访问时的锁竞争：
///
/// - 分片数量：`min(MAX_SHARED_LIST_SIZE, num_cores.next_power_of_two() * 4)`。
/// - 每个分片有独立的锁，不同分片的操作可以并发进行。
///
/// 关闭流程：
///
/// 1. 设置 `closed=true`，防止新任务绑定。
/// 2. 各 worker 从随机分片开始，并行取出并取消所有任务。
pub(crate) struct OwnedTasks<S: 'static> {
    /// 分片链表，存储所有活跃任务的所有权引用。
    list: List<S>,
    /// 此容器的唯一 ID（写入每个任务的 `Header::owner_id`）。
    pub(crate) id: NonZeroU64,
    /// 关闭标志（设置后不再接受新任务绑定）。
    closed: AtomicBool,
}

/// 分片链表类型别名。
type List<S> = sharded_list::ShardedList<Task<S>, <Task<S> as Link>::Target>;

/// # 非线程安全的任务所有权容器
///
/// 支持 non-`Send` 任务，用于 `LocalSet` 和 `current_thread` 调度器。
///
/// 使用 `UnsafeCell` 包装内部状态，通过 `PhantomData<*const ()>` 标记为 `!Send + !Sync`。
pub(crate) struct LocalOwnedTasks<S: 'static> {
    inner: UnsafeCell<OwnedTasksInner<S>>,
    /// 此容器的唯一 ID。
    pub(crate) id: NonZeroU64,
    /// 标记为 `!Send + !Sync`（non-`Send` 任务只能在创建线程上执行）。
    _not_send_or_sync: PhantomData<*const ()>,
}

/// `LocalOwnedTasks` 的内部状态。
///
/// 通过 `UnsafeCell` 提供内部可变性。
struct OwnedTasksInner<S: 'static> {
    /// 单链表，存储所有活跃任务。
    list: LinkedList<Task<S>, <Task<S> as Link>::Target>,
    /// 关闭标志。
    closed: bool,
}

impl<S: 'static> OwnedTasks<S> {
    /// 创建新的 `OwnedTasks`，根据 worker 数量确定分片大小。
    pub(crate) fn new(num_cores: usize) -> Self {
        let shard_size = Self::gen_shared_list_size(num_cores);
        Self {
            list: List::new(shard_size),
            closed: AtomicBool::new(false),
            id: get_next_id(),
        }
    }

    /// 将 `Send` 任务绑定到此容器。
    ///
    /// 流程：
    ///
    /// 1. 调用 `new_task` 分配任务内存（`Cell<T, S>`），创建 `Task`、`Notified`
    ///    和 `JoinHandle` 三个句柄。
    /// 2. 设置任务的 `owner_id` 为此容器的 ID。
    /// 3. 锁定对应分片，检查 `closed` 标志：
    ///    - 已关闭：立即取消任务，返回 `(JoinHandle, None)`。
    ///    - 未关闭：将任务加入分片链表，返回 `(JoinHandle, Some(Notified))`。
    ///
    /// 返回的 `Notified` 需要提交到运行队列才能开始执行。
    pub(crate) fn bind<T>(
        &self,
        task: T,
        scheduler: S,
        id: super::Id,
        spawned_at: SpawnLocation,
    ) -> (JoinHandle<T::Output>, Option<Notified<S>>)
    where
        S: Schedule,
        T: Future + Send + 'static,
        T::Output: Send + 'static,
    {
        let (task, notified, join) = super::new_task(task, scheduler, id, spawned_at);
        let notified = unsafe { self.bind_inner(task, notified) };
        (join, notified)
    }

    /// 将 non-`Send` 任务绑定到此容器（仅用于 `LocalRuntime`）。
    ///
    /// # Safety
    ///
    /// 只能在 `LocalRuntime` 中使用，任务不能跨线程移动。
    pub(crate) unsafe fn bind_local<T>(
        &self,
        task: T,
        scheduler: S,
        id: super::Id,
        spawned_at: SpawnLocation,
    ) -> (JoinHandle<T::Output>, Option<Notified<S>>)
    where
        S: Schedule,
        T: Future + 'static,
        T::Output: 'static,
    {
        let (task, notified, join) = super::new_task(task, scheduler, id, spawned_at);
        let notified = unsafe { self.bind_inner(task, notified) };
        (join, notified)
    }

    /// `bind` 的公共内部实现（`Send` 和 non-`Send` 任务共用）。
    ///
    /// 关键点：
    ///
    /// - 在持有分片锁的情况下检查 `closed` 标志。
    /// - 确保关闭操作和绑定操作之间不存在竞争窗口。
    unsafe fn bind_inner(&self, task: Task<S>, notified: Notified<S>) -> Option<Notified<S>>
    where
        S: Schedule,
    {
        unsafe {
            // Safety: 任务刚创建，我们有独占访问权。
            task.header().set_owner_id(self.id);
        }

        // 锁定对应分片（根据任务指针哈希选择分片）。
        let shard = self.list.lock_shard(&task);

        // 在持锁状态下检查 `closed` 标志，防止 TOCTOU 竞争。
        if self.closed.load(Ordering::Acquire) {
            drop(shard);
            // 容器已关闭，立即取消任务（不提交到运行队列）。
            task.shutdown();
            return None;
        }

        // 将任务加入分片链表（建立所有权）。
        shard.push(task);
        Some(notified)
    }

    /// 验证任务归属并转换为 LocalNotified（授权当前线程 poll 此任务）。
    ///
        /// `Send` 任务可以在任意线程上 `poll`，因此此转换总是安全的。
    #[inline]
    pub(crate) fn assert_owner(&self, task: Notified<S>) -> LocalNotified<S> {
        debug_assert_eq!(task.header().get_owner_id(), Some(self.id));
            // Safety: 所有绑定到此 `OwnedTasks` 的任务都是 `Send`，
            // 因此在任意线程上 `poll` 都是安全的。
        LocalNotified {
            task: task.0,
            _not_send: PhantomData,
        }
    }

    /// 关闭容器并取消所有任务（并行执行，各 worker 从不同分片开始）。
    ///
        /// - `start` 参数：起始分片索引（不同 worker 使用不同起始值，减少竞争）。
        /// - 关闭后不再接受新任务绑定（`bind_inner` 中的 `closed` 检查会拒绝新任务）。
    pub(crate) fn close_and_shutdown_all(&self, start: usize)
    where
        S: Schedule,
    {
            // 设置关闭标志（`Release` 顺序），确保后续的 `bind_inner` 能看到此标志。
            self.closed.store(true, Ordering::Release);

            // 从 `start` 分片开始，循环遍历所有分片，取出并取消每个任务。
        for i in start..self.get_shard_size() + start {
            loop {
                let task = self.list.pop_back(i);
                match task {
                    Some(task) => task.shutdown(),
                    None => break,
                }
            }
        }
    }

        /// 返回分片数量。
    #[inline]
    pub(crate) fn get_shard_size(&self) -> usize {
        self.list.shard_size()
    }

        /// 返回当前活跃任务数量。
    pub(crate) fn num_alive_tasks(&self) -> usize {
        self.list.len()
    }

    cfg_unstable_metrics! {
        cfg_64bit_metrics! {
                /// 返回历史上 spawn 的任务总数（包括已完成的）。
            pub(crate) fn spawned_tasks_count(&self) -> u64 {
                self.list.added()
            }
        }
    }

    /// 从容器中移除指定任务（任务完成后由 Schedule::release 调用）。
    ///
    /// 若任务的 owner_id 为 None，说明不在任何列表中，直接返回 None。
    pub(crate) fn remove(&self, task: &Task<S>) -> Option<Task<S>> {
        let task_id = task.header().get_owner_id()?;
        assert_eq!(task_id, self.id);
            // Safety: 已验证任务属于此列表。
            unsafe { self.list.remove(task.header_ptr()) }
    }

        /// 容器是否为空。
    pub(crate) fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    /// 根据 worker 数量计算分片大小。
    ///
    /// 分片越多，锁竞争越少，但内存连续性越差（链表节点分散）。
    /// 上限为 MAX_SHARED_LIST_SIZE（65536），防止过多分片带来的构建开销。
    fn gen_shared_list_size(num_cores: usize) -> usize {
        const MAX_SHARED_LIST_SIZE: usize = 1 << 16;
        usize::min(MAX_SHARED_LIST_SIZE, num_cores.next_power_of_two() * 4)
    }
}

cfg_taskdump! {
    impl<S: 'static> OwnedTasks<S> {
        /// 遍历所有任务（用于 taskdump 功能）。
        pub(crate) fn for_each<F>(&self, f: F)
        where
            F: FnMut(&Task<S>),
        {
            self.list.for_each(f);
        }
    }
}

impl<S: 'static> LocalOwnedTasks<S> {
    /// 创建新的 `LocalOwnedTasks`。
    pub(crate) fn new() -> Self {
        Self {
            inner: UnsafeCell::new(OwnedTasksInner {
                list: LinkedList::new(),
                closed: false,
            }),
            id: get_next_id(),
            _not_send_or_sync: PhantomData,
        }
    }

        /// 将任务绑定到此容器（non-`Send` 任务）。
        ///
        /// 与 `OwnedTasks::bind` 类似，但使用单链表和非原子操作（单线程访问）。
    pub(crate) fn bind<T>(
        &self,
        task: T,
        scheduler: S,
        id: super::Id,
        spawned_at: SpawnLocation,
    ) -> (JoinHandle<T::Output>, Option<Notified<S>>)
    where
        S: Schedule,
        T: Future + 'static,
        T::Output: 'static,
    {
        let (task, notified, join) = super::new_task(task, scheduler, id, spawned_at);

        unsafe {
                // Safety: 任务刚创建，我们有独占访问权。
                task.header().set_owner_id(self.id);
            }

            if self.is_closed() {
                // 容器已关闭，立即取消任务。
            drop(notified);
            task.shutdown();
            (join, None)
        } else {
            self.with_inner(|inner| {
                inner.list.push_front(task);
            });
            (join, Some(notified))
        }
    }

        /// 关闭容器并取消所有任务（单线程执行）。
    pub(crate) fn close_and_shutdown_all(&self)
    where
        S: Schedule,
    {
        self.with_inner(|inner| inner.closed = true);

        while let Some(task) = self.with_inner(|inner| inner.list.pop_back()) {
            task.shutdown();
        }
    }

        /// 从容器中移除指定任务。
    pub(crate) fn remove(&self, task: &Task<S>) -> Option<Task<S>> {
        let task_id = task.header().get_owner_id()?;
        assert_eq!(task_id, self.id);
        self.with_inner(|inner|
                // Safety: 已验证任务属于此列表。
                unsafe { inner.list.remove(task.header_ptr()) })
    }

    /// 验证任务归属并转换为 LocalNotified（授权当前线程 poll 此任务）。
    ///
        /// non-`Send` 任务只能在 spawn 线程上 `poll`。
        /// `LocalOwnedTasks` 本身是 `!Send + !Sync`，保证了这一点。
    #[inline]
    pub(crate) fn assert_owner(&self, task: Notified<S>) -> LocalNotified<S> {
        assert_eq!(task.header().get_owner_id(), Some(self.id));
            // Safety: 任务绑定到此 `LocalOwnedTasks`，而 `LocalOwnedTasks` 是 `!Send + !Sync`，
            // 因此我们一定在正确的线程上。
        LocalNotified {
            task: task.0,
            _not_send: PhantomData,
        }
    }

        /// 通过 `UnsafeCell` 访问内部状态（单线程，无并发）。
    #[inline]
    fn with_inner<F, T>(&self, f: F) -> T
    where
        F: FnOnce(&mut OwnedTasksInner<S>) -> T,
    {
            // Safety: 此类型是 `!Sync`，不存在并发调用；
            // 且所有调用都不会递归调用 `with_inner`。
        self.inner.with_mut(|ptr| unsafe { f(&mut *ptr) })
    }

        /// 容器是否已关闭。
    pub(crate) fn is_closed(&self) -> bool {
        self.with_inner(|inner| inner.closed)
    }

        /// 容器是否为空。
    pub(crate) fn is_empty(&self) -> bool {
        self.with_inner(|inner| inner.list.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // 验证 ID 单调递增；此测试可能与其他测试并行运行，因此只验证顺序性。
    #[test]
    fn test_id_not_broken() {
        let mut last_id = get_next_id();

        for _ in 0..1000 {
            let next_id = get_next_id();
            assert!(last_id < next_id);
            last_id = next_id;
        }
    }
}
