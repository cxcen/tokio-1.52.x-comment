// 注入队列共享状态（Shared）
//
// 全局注入队列（inject queue）是调度器接收“非本地提交任务”的入口。它用于：
//   1. 从 runtime 外部或非当前 worker 上下文调度任务
//   2. multi-thread worker 本地固定容量队列满时接收溢出的任务批次
//
// # 设计
//
// 队列由两部分组成：
//   - Shared：跨线程共享的原子计数器 len，用于快速判断队列是否为空
//   - Synced：链表头尾指针和关闭标志，必须在对应 mutex 临界区中访问
//
// 这种分离让消费者可以先通过 Acquire load 观察 len。只有 len 非零、确实可能有任务
// 可取时，才进入锁保护的链表操作，降低空队列热路径上的锁竞争。
//
// # 链表结构
//
// 任务通过 `Header::queue_next` 字段串联成单链表：
//   Synced::head（头） → task1.queue_next → task2.queue_next → ... → None（空）
//                                                          ↑
//                                                    Synced::tail
//
// 推入：追加到 tail（O(1)）
// 弹出：从 head 取出（O(1)）

use super::{Pop, Synced};

use crate::loom::sync::atomic::AtomicUsize;
use crate::runtime::task;

use std::marker::PhantomData;
use std::sync::atomic::Ordering::{Acquire, Release};

/// 注入队列的可共享部分。
///
/// `Shared` 自身只保存无锁可读的长度计数；真正的链表状态在 [`Synced`] 中。
/// 两者必须成对使用，不能把一个 `Shared` 和另一个队列的 `Synced` 混用。
pub(crate) struct Shared<T: 'static> {
    /// 队列中待处理任务的数量。
    ///
    /// 修改发生在持有对应 [`Synced`] 锁时，但读取可以无锁完成。Release 写入与
    /// Acquire 读取配对，确保观察到非零长度的线程随后加锁时能看到链表更新。
    pub(super) len: AtomicUsize,

    /// 调度器类型标记，只用于保留 `Notified<T>` 的类型关系。
    _p: PhantomData<T>,
}

unsafe impl<T> Send for Shared<T> {}
unsafe impl<T> Sync for Shared<T> {}

impl<T: 'static> Shared<T> {
    /// 创建一组新的注入队列状态。
    ///
    /// 返回的 `(Shared, Synced)` 必须一直配对使用。`Inject` 会把 `Synced` 放入自己的
    /// mutex；multi-thread 调度器则会把它放入更大的共享锁结构中。
    pub(crate) fn new() -> (Shared<T>, Synced) {
        let inject = Shared {
            len: AtomicUsize::new(0),
            _p: PhantomData,
        };

        let synced = Synced {
            is_closed: false,
            head: None,
            tail: None,
        };

        (inject, synced)
    }

    /// 队列是否为空的无锁快路径。
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 检查队列是否已关闭。
    ///
    /// 调用方必须已经持有保护该 `Synced` 的锁。
    #[cfg(any(feature = "taskdump", feature = "rt-multi-thread"))]
    pub(crate) fn is_closed(&self, synced: &Synced) -> bool {
        synced.is_closed
    }

    /// 关闭队列。
    ///
    /// 调用方必须已经持有保护该 `Synced` 的锁。关闭后不再接受新任务推入；
    /// 返回 `true` 表示本次调用完成了状态转换。
    pub(crate) fn close(&self, synced: &mut Synced) -> bool {
        if synced.is_closed {
            return false;
        }
        synced.is_closed = true;
        true
    }

    /// 返回队列中的任务数量。
    ///
    /// 使用 Acquire 顺序，与 `push`/`pop_n`/`push_batch` 的 Release 写入配对。
    pub(crate) fn len(&self) -> usize {
        self.len.load(Acquire)
    }

    /// 将任务推入队列尾部。
    ///
    /// 若队列已关闭，传入的任务不会入队，函数返回时会被 drop。
    ///
    /// 操作顺序：
    ///   1. 检查 is_closed（持锁保证原子性）
    ///   2. 读取当前 len（持锁下使用 `unsync_load`）
    ///   3. 将任务追加到链表尾部
    ///   4. 更新 len（Release 顺序，与 len() 的 Acquire 配对）
    ///
    /// # Safety
    ///
    /// `synced` 必须是与当前 `Shared` 同时创建的那一个，并且调用方必须持有保护它的锁。
    pub(crate) unsafe fn push(&self, synced: &mut Synced, task: task::Notified<T>) {
        if synced.is_closed {
            return;
        }

        // Safety: 持有对应锁时，没有其他线程会同时修改 `len`。
        let len = unsafe { self.len.unsync_load() };
        let task = task.into_raw();

        // 入队前任务不应已经挂在任何 intrusive 队列中。
        debug_assert!(unsafe { task.get_queue_next().is_none() });

        if let Some(tail) = synced.tail {
            // 链表非空：把当前尾节点指向新任务。
            // Safety: 持有队列锁，且新任务由本函数取得 raw 所有权。
            unsafe { tail.set_queue_next(Some(task)) };
        } else {
            // 链表为空：新任务同时成为头部。
            synced.head = Some(task);
        }

        synced.tail = Some(task);
        // Release 顺序发布链表写入；无锁读取 `len` 的消费者使用 Acquire 观察它。
        self.len.store(len + 1, Release);
    }

    /// 从队列头部弹出一个任务。
    ///
    /// # Safety
    ///
    /// `synced` 必须是与当前 `Shared` 同时创建的那一个，并且调用方必须持有保护它的锁。
    pub(crate) unsafe fn pop(&self, synced: &mut Synced) -> Option<task::Notified<T>> {
        // 复用批量弹出路径，保持 len 预扣减和链表弹出协议一致。
        unsafe { self.pop_n(synced, 1).next() }
    }

    /// 从队列头部批量弹出最多 `n` 个任务。
    ///
    /// 创建 [`Pop`] 时先把 `len` 扣掉，随后迭代器逐个从链表中摘除任务。这样调用方
    /// 可以一次性预留一批任务，同时仍按迭代器接口消费它们。
    ///
    /// # Safety
    ///
    /// `synced` 必须是与当前 `Shared` 同时创建的那一个，并且调用方必须持有保护它的锁。
    pub(crate) unsafe fn pop_n<'a>(&'a self, synced: &'a mut Synced, n: usize) -> Pop<'a, T> {
        use std::cmp;

        debug_assert!(n > 0);

        // Safety: 持有对应锁时，没有其他线程会同时修改 `len`。
        let len = unsafe { self.len.unsync_load() };

        // 实际弹出数量不超过当前队列长度。
        let n = cmp::min(n, len);

        // 预先减少 len 计数；`Pop` 的 Drop 会消费完预留任务，保证计数和链表一致。
        self.len.store(len - n, Release);

        Pop::new(n, synced)
    }
}
