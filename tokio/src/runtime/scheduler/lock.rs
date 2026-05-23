// 锁（Lock）trait — 注入队列的通用锁抽象
//
// 注入队列的批量推入（push_batch）需要持有 Synced 的可变引用。
// 在不同场景下，获取 Synced 的方式不同：
//   - 单线程调度器：通过 Mutex::lock() 获取 MutexGuard
//   - 多线程调度器：调用者已持有 &mut Synced（在更大的锁范围内）
//
// Lock trait 统一了这两种情况，使 push_batch 可以接受任意一种形式。

/// 锁（互斥量）trait，产生对泛型数据的可变访问。
///
/// 实现此 trait 的类型可以作为 push_batch 的锁参数：
///   - `&mut Synced`：已持有锁，直接返回自身
///   - `MutexGuard<Synced>`：通过 Mutex 获取的锁守卫
pub(crate) trait Lock<T> {
    /// 锁守卫类型（实现 AsMut<T>，提供对 T 的可变访问）
    type Handle: AsMut<T>;

    /// 获取锁，返回守卫
    fn lock(self) -> Self::Handle;
}
