//! 本模块实现了 `CancellationToken` 内部树结构的核心逻辑。
//!
//! `CancellationToken` 只是持有指向 [`TreeNode`] 引用的轻量句柄，全部逻辑实际上都
//! 实现在 [`TreeNode`] 上。
//!
//! 一个 [`TreeNode`] 是取消树的一部分，它可以有一个父节点和任意数量的子节点。
//!
//! [`TreeNode`] 可以通过 `CancellationToken` 收到执行取消的请求，该请求会取消此节点
//! 及其所有后代。
//!
//! 一旦某个节点再也不可能被取消（因为它已经被取消，或者再没有任何 `CancellationToken`
//! 指向它），它就会被从树中移除，以尽量保持树的精简。
//!
//! # 不变量（Invariants）
//!
//! 以下不变量在任何时刻都应当成立。
//!
//! 1. 既没有父节点、也没有句柄的节点，将永远不可能再被取消。
//!    这一点在取消与引用计数两个流程中都很重要。
//!
//! 2. 如果节点 B *是* 或 *曾是* 节点 A 的子节点，那么节点 B 的创建时间晚于节点 A。
//!    这对避免死锁至关重要，因为它被用作加锁顺序。
//!    节点 B 只能通过以下两种方式成为节点 A 的子节点：
//!    - 通过 `child_node()` 创建，这种情况下“节点 B 创建时节点 A 已存在”显然成立；
//!    - 在 `decrease_handle_refcount()` 或 `cancel()` 中，因节点 C 被移除而把链条
//!      A->C->B 收缩为 A->B。这种情况下不变量依然成立：B 比 C 年轻，C 比 A 年轻，
//!      因此 B 也比 A 年轻。
//!
//! 3. 如果两个节点都处于未加锁状态，且节点 A 是节点 B 的父节点，那么节点 B 就是节点 A
//!    的子节点。在释放某个节点的锁之前，务必先恢复这条不变量。
//!
//! # 死锁安全性（Deadlock safety）
//!
//! 我们始终按创建时间的先后顺序加锁。这一点可由不变量 #2 证明：具体来说，根据不变量
//! #2，我们总是必须先锁父节点、再锁子节点。
//!
use crate::loom::sync::{Arc, Mutex, MutexGuard};

/// 取消树结构中的一个节点。
///
/// 它实际持有的数据被包裹在一个 mutex 里以便同步。
pub(crate) struct TreeNode {
    inner: Mutex<Inner>,
    waker: tokio::sync::Notify,
}
impl TreeNode {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                parent: None,
                parent_idx: 0,
                children: vec![],
                is_cancelled: false,
                num_handles: 1,
            }),
            waker: tokio::sync::Notify::new(),
        }
    }

    pub(crate) fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.waker.notified()
    }
}

/// `TreeNode` 内部所承载的数据。
///
/// 单独抽出这个结构体，是为了把节点的数据整体包进一个 Mutex 里。
struct Inner {
    parent: Option<Arc<TreeNode>>,
    parent_idx: usize,
    children: Vec<Arc<TreeNode>>,
    is_cancelled: bool,
    num_handles: usize,
}

/// 返回该节点是否已被取消。
pub(crate) fn is_cancelled(node: &Arc<TreeNode>) -> bool {
    node.inner.lock().unwrap().is_cancelled
}

/// 创建一个子节点。
pub(crate) fn child_node(parent: &Arc<TreeNode>) -> Arc<TreeNode> {
    let mut locked_parent = parent.inner.lock().unwrap();

    // 如果自己已经处于取消状态，就不要登记为子节点。
    // 已取消的树永远无法再被“反取消”，因此它不再需要与父、子节点保持任何连接。
    if locked_parent.is_cancelled {
        return Arc::new(TreeNode {
            inner: Mutex::new(Inner {
                parent: None,
                parent_idx: 0,
                children: vec![],
                is_cancelled: true,
                num_handles: 1,
            }),
            waker: tokio::sync::Notify::new(),
        });
    }

    let child = Arc::new(TreeNode {
        inner: Mutex::new(Inner {
            parent: Some(parent.clone()),
            parent_idx: locked_parent.children.len(),
            children: vec![],
            is_cancelled: false,
            num_handles: 1,
        }),
        waker: tokio::sync::Notify::new(),
    });

    locked_parent.children.push(child.clone());

    child
}

/// 断开给定父节点与它所有子节点之间的连接。
///
/// 参数取 [Inner] 的引用，以此确保父节点已经处于加锁状态。
fn disconnect_children(node: &mut Inner) {
    for child in std::mem::take(&mut node.children) {
        let mut locked_child = child.inner.lock().unwrap();
        locked_child.parent_idx = 0;
        locked_child.parent = None;
    }
}

/// 确定节点的父节点，并原子地（同时）锁住该节点及其父节点。
///
/// 在树中避免死锁的基本原则是：我们总是先锁父节点、再锁子节点。
/// 更多信息见 *死锁安全性* 与 *不变量 #2*。
///
/// 遗憾的是，不先锁住一个节点就无法得知它的父节点。为了保持加锁顺序的一致性，必须在
/// 锁父节点之前先把该节点解锁。这就留下了一个很小的窗口：此时我们已经认为知道了父节点
/// 是谁，但父节点和该节点都没有被锁住，因此父节点有可能发生变化。
///
/// 为了避免这一问题渗透到代码其余部分，它被抽象封装在了本函数中。
///
/// 已加锁的子节点，以及（如果存在的话）已加锁的父节点，会通过 (node, None) 或
/// (node, Some(parent)) 的形式传给 `func` 参数。
fn with_locked_node_and_parent<F, Ret>(node: &Arc<TreeNode>, func: F) -> Ret
where
    F: FnOnce(MutexGuard<'_, Inner>, Option<MutexGuard<'_, Inner>>) -> Ret,
{
    use std::sync::TryLockError;

    let mut locked_node = node.inner.lock().unwrap();

    // 每当下面这次尝试失败，节点的祖先数量都会减少，因此循环必然在有限次迭代后成功。
    loop {
        // 查找当前已加锁节点的父节点。
        let potential_parent = match locked_node.parent.as_ref() {
            Some(potential_parent) => potential_parent.clone(),
            None => return func(locked_node, None),
        };

        // 锁住父节点。这可能需要先把子节点解锁。
        let locked_parent = match potential_parent.inner.try_lock() {
            Ok(locked_parent) => locked_parent,
            Err(TryLockError::WouldBlock) => {
                drop(locked_node);
                // 死锁安全性：
                //
                // 根据不变量 #2，潜在的父节点在创建顺序上必然先于子节点。因此，我们
                // 可以在持有父节点锁的同时安全地锁住子节点。
                let locked_parent = potential_parent.inner.lock().unwrap();
                locked_node = node.inner.lock().unwrap();
                locked_parent
            }
            // https://github.com/tokio-rs/tokio/pull/6273#discussion_r1443752911
            #[allow(clippy::unnecessary_literal_unwrap)]
            Err(TryLockError::Poisoned(err)) => Err(err).unwrap(),
        };

        // 如果我们曾把子节点解锁，那么它的父节点可能已经改变。检查一下父节点是否仍是
        // 我们认为的那个。
        if let Some(actual_parent) = locked_node.parent.as_ref() {
            if Arc::ptr_eq(actual_parent, &potential_parent) {
                return func(locked_node, Some(locked_parent));
            }
        }
    }
}

/// 把 `node` 的所有子节点全部转移到 `parent` 名下。
///
/// 在 `node` 与 `parent` 都被锁住的那一刻，`parent` 必须确实是 `node` 的父节点，
/// 否则会违反不变量 #2，存在死锁风险。
///
/// 要获取 node 与 parent 的锁，请使用 [`with_locked_node_and_parent`]。
fn move_children_to_parent(node: &mut Inner, parent: &mut Inner) {
    // 出于性能考虑，先在父节点中预留容量。
    parent.children.reserve(node.children.len());

    for child in std::mem::take(&mut node.children) {
        {
            let mut child_locked = child.inner.lock().unwrap();
            child_locked.parent.clone_from(&node.parent);
            child_locked.parent_idx = parent.children.len();
        }
        parent.children.push(child);
    }
}

/// 从父节点中移除一个子节点。
///
/// `parent` 必须是 `node` 的父节点。
/// 要获取 node 与 parent 的锁，请使用 [`with_locked_node_and_parent`]。
fn remove_child(parent: &mut Inner, mut node: MutexGuard<'_, Inner>) {
    // 取出要移除节点所在的位置
    let pos = node.parent_idx;
    node.parent = None;
    node.parent_idx = 0;

    // 解锁 node，使得任意时刻只有一个子节点处于加锁状态。
    // 否则就会违反加锁顺序（见“死锁安全性”），因为我们并不知道各子节点之间的创建顺序。
    drop(node);

    // 如果 `node` 是列表中的最后一个元素，就不需要做任何交换
    if parent.children.len() == pos + 1 {
        parent.children.pop().unwrap();
    } else {
        // 如果 `node` 不是列表中的最后一个元素，就用最后一个元素来替换它
        let replacement_child = parent.children.pop().unwrap();
        replacement_child.inner.lock().unwrap().parent_idx = pos;
        parent.children[pos] = replacement_child;
    }

    let len = parent.children.len();
    if 4 * len <= parent.children.capacity() {
        parent.children.shrink_to(2 * len);
    }
}

/// 增加句柄的引用计数。
pub(crate) fn increase_handle_refcount(node: &Arc<TreeNode>) {
    let mut locked_node = node.inner.lock().unwrap();

    // 一旦不再有任何句柄存活，节点就会从树中被摘除。
    // 而当所有句柄都被丢弃之后，就不应当再出现新的句柄。
    assert!(locked_node.num_handles > 0);

    locked_node.num_handles += 1;
}

/// 减少句柄的引用计数。
///
/// 一旦再无句柄存活，我们就可以把该节点从树中移除，并把它的父节点直接连到它的子节点上。
pub(crate) fn decrease_handle_refcount(node: &Arc<TreeNode>) {
    let num_handles = {
        let mut locked_node = node.inner.lock().unwrap();
        locked_node.num_handles -= 1;
        locked_node.num_handles
    };

    if num_handles == 0 {
        with_locked_node_and_parent(node, |mut node, parent| {
            // 把节点从树中移除
            match parent {
                Some(mut parent) => {
                    // 由于我们想把自己从树中摘掉，必须先把子节点转移给父节点，
                    // 这样它们在没有我们的情况下仍能收到取消事件。
                    // 这样的转移不会违反不变量 #1。
                    move_children_to_parent(&mut node, &mut parent);

                    // 把节点从父节点中移除
                    remove_child(&mut parent, node);
                }
                None => {
                    // 根据不变量 #1，可以断定我们的子节点已无法再通过我们被取消
                    //（因为此刻我们既没有父节点、也没有句柄）。
                    // 因此可以直接断开它们的连接。
                    disconnect_children(&mut node);
                }
            }
        });
    }
}

/// 取消一个节点及其所有子节点。
pub(crate) fn cancel(node: &Arc<TreeNode>) {
    let mut locked_node = node.inner.lock().unwrap();

    if locked_node.is_cancelled {
        return;
    }

    // 逐个处理：先收养孙节点，再取消并断开该子节点
    while let Some(child) = locked_node.children.pop() {
        // 这里不会死锁，因为我们已经持有的锁正是 child 的父节点。
        let mut locked_child = child.inner.lock().unwrap();

        // 把子节点从 node 上断开
        // 无需修改 node.children，因为该子节点已经通过 `.pop` 被移除了
        locked_child.parent = None;
        locked_child.parent_idx = 0;

        // 如果子节点已经被取消，断开连接就足够了
        if locked_child.is_cancelled {
            continue;
        }

        // 取消或收养孙节点
        while let Some(grandchild) = locked_child.children.pop() {
            // 这里不会死锁，因为我们已经持有的两个锁正是 grandchild 的父节点与祖父节点。
            let mut locked_grandchild = grandchild.inner.lock().unwrap();

            // 断开孙节点
            locked_grandchild.parent = None;
            locked_grandchild.parent_idx = 0;

            // 如果孙节点已经被取消，断开连接就足够了
            if locked_grandchild.is_cancelled {
                continue;
            }

            // 出于性能考虑，只收养那些自己还有子节点的孙节点。
            // 否则直接就地取消它们即可，无需再多一轮迭代。
            if locked_grandchild.children.is_empty() {
                // 取消该孙节点
                locked_grandchild.is_cancelled = true;
                locked_grandchild.children = Vec::new();
                drop(locked_grandchild);
                grandchild.waker.notify_waiters();
            } else {
                // 否则，收养该孙节点
                locked_grandchild.parent = Some(node.clone());
                locked_grandchild.parent_idx = locked_node.children.len();
                drop(locked_grandchild);
                locked_node.children.push(grandchild);
            }
        }

        // 取消该子节点
        locked_child.is_cancelled = true;
        locked_child.children = Vec::new();
        drop(locked_child);
        child.waker.notify_waiters();

        // 至此该子节点已被取消并断开，其所有子节点也已被收养。
        // 继续循环即可，直到所有（包括被收养的）子节点都被取消并断开。
    }

    // 取消节点自身。
    locked_node.is_cancelled = true;
    locked_node.children = Vec::new();
    drop(locked_node);
    node.waker.notify_waiters();
}
