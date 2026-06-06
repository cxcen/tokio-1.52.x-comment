use std::borrow::Borrow;
use std::cmp::Eq;
use std::hash::Hash;

/// 抽象出时间轮追踪超时项所需的「栈」操作。
///
/// 时间轮的每个槽（slot）都持有一个 `Stack`，用于存放被哈希到该槽的所有超时项。
/// 之所以做成 trait 而不是写死某种容器，是为了让存储后端可替换：
///
/// * 元素本身可以直接存在堆上（此时 `Store` 为 `()`）；
/// * 也可以把元素放进 slab，由槽内仅保存指向 slab 的 `Key`，从而摊薄分配成本、
///   复用已回收条目的内存。
///
/// 由于后一种情况下槽里只有键，真正的节点数据存在外部，所以几乎所有方法都需要把
/// 外部存储 `store` 透传进来，实现才能据此查找/改写条目（例如维护侵入式链表的
/// 前驱/后继指针）。`DelayQueue` 用的就是 slab 后端，其链表指针存在 `Data`
/// 节点内部。
pub(crate) trait Stack: Default {
    /// 栈中存储的「拥有所有权」的元素类型。
    ///
    /// 对 `DelayQueue` 而言这是一个 `Key`：键本身即代表对 slab 中某条目的逻辑
    /// 所有权，push/pop 在槽之间转移的是这份所有权而非数据本体。
    type Owned: Borrow<Self::Borrowed>;

    /// 元素的「借用」形式，用于按值定位/比较条目。
    ///
    /// 必须满足 `Eq + Hash`，因为时间轮会以它作为查找键来移除指定条目。
    type Borrowed: Eq + Hash;

    /// 元素的外部存储。把它独立出来，使得可以用 slab 代替纯堆分配。
    type Store;

    /// 当栈为空（不含任何条目）时返回 `true`。
    fn is_empty(&self) -> bool;

    /// 将一个条目压入栈顶。
    ///
    /// `store` 提供对节点数据的可变访问，实现需在其中更新链表指针等元数据。
    fn push(&mut self, item: Self::Owned, store: &mut Self::Store);

    /// 从栈顶弹出一个条目；栈空时返回 `None`。
    fn pop(&mut self, store: &mut Self::Store) -> Option<Self::Owned>;

    /// 查看栈顶条目而不将其弹出。
    fn peek(&self) -> Option<Self::Owned>;

    /// 从栈中移除指定条目（按其借用形式定位）。
    ///
    /// 调用方需保证该条目确实位于本栈中，否则行为未定义（实现中通常带有
    /// `debug_assert` 校验）。
    fn remove(&mut self, item: &Self::Borrowed, store: &mut Self::Store);

    /// 返回指定条目的到期时刻（自时间轮创建起的毫秒数）。
    ///
    /// 这是一个关联函数而非方法：移除/降级条目时需要知道它原本的截止时间，但此时
    /// 不一定持有所属栈的引用，只需借助 `store` 即可查得。
    fn when(item: &Self::Borrowed, store: &Self::Store) -> u64;
}
