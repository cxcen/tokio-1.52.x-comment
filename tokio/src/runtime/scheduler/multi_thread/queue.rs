//! 工作窃取运行队列（Work-Stealing Run Queue）
//!
//! 实现了多线程调度器的核心数据结构：每个 worker 线程拥有一个本地队列（Local），
//! 其他线程可以通过 Steal 句柄从该队列窃取任务。
//!
//! # 队列结构
//!
//! 队列是一个固定大小的环形缓冲区（LOCAL_QUEUE_CAPACITY = 256）。
//! 使用两个索引管理队列状态：
//!   - tail：只由生产者（Local）更新，指向下一个写入位置
//!   - head：由消费者（Local::pop）和窃取者（Steal）更新，编码为两个 UnsignedShort：
//!       - 低半部分（real）：真实的队列头部
//!       - 高半部分（steal）：正在被窃取的起始位置
//!     当 steal == real 时，没有活跃的窃取操作。
//!
//! # ABA 问题缓解
//!
//! 使用比严格必要更宽的整数类型（u32/u64 而非 u16/u32）来增加 ABA 问题的抵抗力。
//! 参见 issue #5041。
//!
//! # 溢出处理
//!
//! 当本地队列满时，将队列后半部分的任务批量移入全局注入队列（inject queue），
//! 为新任务腾出空间。这样其他 worker 可以从注入队列获取这些任务。
//!
//! # 为什么这个队列设计得这么“拧巴”
//!
//! 这个结构同时要满足几件事：
//!
//! - 本地 worker 自己 push / pop 要非常快
//! - 其他 worker 可以并发 steal
//! - 单个任务不想每次都走全局注入队列
//! - 队列满时还能批量溢出到 inject queue
//!
//! 因此它不是一个“多生产者多消费者通用队列”，而是刻意针对 Tokio 调度模式定制的：
//!
//! - **单生产者**
//!   - 只有本地 worker 会向自己的 `Local` 队列尾部写入
//! - **单本地消费者**
//!   - 只有本地 worker 会从头部正常 `pop`
//! - **多窃取者**
//!   - 其他 worker 只能通过 `Steal` 从头部批量窃取
//!
//! 正因为角色划分这么明确，Tokio 才能把很多状态更新做得比通用并发队列更便宜。

use crate::loom::cell::UnsafeCell;
use crate::loom::sync::Arc;
use crate::runtime::scheduler::multi_thread::{Overflow, Stats};
use crate::runtime::task;

use std::mem::{self, MaybeUninit};
use std::ptr;
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release};

// 使用更宽的整数类型增加 ABA 抵抗力（见 issue #5041）
cfg_has_atomic_u64! {
    type UnsignedShort = u32;   // 队列索引类型（实际只用低 8 位）
    type UnsignedLong = u64;    // head 原子变量类型（编码 steal + real 两个索引）
    type AtomicUnsignedShort = crate::loom::sync::atomic::AtomicU32;
    type AtomicUnsignedLong = crate::loom::sync::atomic::AtomicU64;
}
cfg_not_has_atomic_u64! {
    type UnsignedShort = u16;
    type UnsignedLong = u32;
    type AtomicUnsignedShort = crate::loom::sync::atomic::AtomicU16;
    type AtomicUnsignedLong = crate::loom::sync::atomic::AtomicU32;
}

/// 本地队列句柄（生产者端）：只能由单个线程使用
pub(crate) struct Local<T: 'static> {
    /// 指向共享队列内部状态。
    ///
    /// `Local` 自己不额外保存 head/tail 缓存，所有真实状态都在 `Inner`。
    inner: Arc<Inner<T>>,
}

/// 窃取句柄（消费者端）：可以被多个线程共享使用
pub(crate) struct Steal<T: 'static>(Arc<Inner<T>>);

/// 队列内部共享状态（通过 Arc 在 Local 和 Steal 之间共享）
pub(crate) struct Inner<T: 'static> {
    /// 队列头部索引，由多个线程并发更新。
    ///
    /// 编码为两个 UnsignedShort 值：
    ///   - LSB（低半部分）：真实的队列头部（real head）
    ///   - MSB（高半部分）：正在窃取的起始位置（steal head）
    ///
    /// 当两个值相等时，没有活跃的窃取操作。
    /// 窃取者通过将 real 向前移动（但保持 steal 不变）来"声明"一批任务，
    /// 防止其他窃取者同时窃取同一批任务（类似乐观锁）。
    ///
    /// 使用比严格必要更宽的整数类型来缓解 ABA 问题。
    head: AtomicUnsignedLong,

    /// 队列尾部索引，只由生产者线程更新，但可被多个线程读取。
    tail: AtomicUnsignedShort,

    /// 环形缓冲区本体。
    ///
    /// 每个槽位保存一个 `task::Notified<T>`，但初始时都是未初始化内存。
    /// 之所以用 `MaybeUninit` + `UnsafeCell`，是因为：
    ///
    /// - 任务对象 move 进出频繁
    /// - 需要手工控制“哪个线程在什么时候拥有某个槽位”
    /// - 不希望为每个槽位引入额外同步包装
    buffer: Box<[UnsafeCell<MaybeUninit<task::Notified<T>>>; LOCAL_QUEUE_CAPACITY]>,
}

unsafe impl<T> Send for Inner<T> {}
unsafe impl<T> Sync for Inner<T> {}

/// 本地队列容量（正常模式 256，loom 测试模式 4）
#[cfg(not(loom))]
const LOCAL_QUEUE_CAPACITY: usize = 256;

// loom 测试时缩小队列容量，让 loom 在合理时间内测试更多边界情况
#[cfg(loom)]
const LOCAL_QUEUE_CAPACITY: usize = 4;

/// 环形缓冲区索引掩码（capacity - 1，用于快速取模）
const MASK: usize = LOCAL_QUEUE_CAPACITY - 1;

/// 将 Vec<T> 转换为固定大小数组的辅助函数
fn make_fixed_size<T>(buffer: Box<[T]>) -> Box<[T; LOCAL_QUEUE_CAPACITY]> {
    assert_eq!(buffer.len(), LOCAL_QUEUE_CAPACITY);
    unsafe { Box::from_raw(Box::into_raw(buffer).cast()) }
}

/// 创建一对本地队列句柄：(Steal, Local)
///
/// Steal 可以被克隆并分发给其他 worker 线程用于窃取任务。
/// Local 只能由拥有该队列的 worker 线程使用。
pub(crate) fn local<T: 'static>() -> (Steal<T>, Local<T>) {
    // 先显式构造一整块未初始化槽位。
    //
    // 这里不直接创建 `[MaybeUninit<_>; N]`，而是走 `Vec -> Box<[T]> -> Box<[T; N]>`
    // 的路径，便于在 stable Rust 上稳定构造。
    let mut buffer = Vec::with_capacity(LOCAL_QUEUE_CAPACITY);

    for _ in 0..LOCAL_QUEUE_CAPACITY {
        buffer.push(UnsafeCell::new(MaybeUninit::uninit()));
    }

    let inner = Arc::new(Inner {
        head: AtomicUnsignedLong::new(0),
        tail: AtomicUnsignedShort::new(0),
        buffer: make_fixed_size(buffer.into_boxed_slice()),
    });

    let local = Local {
        inner: inner.clone(),
    };

    let remote = Steal(inner);

    (remote, local)
}

impl<T> Local<T> {
    /// 返回队列中的任务数量
    pub(crate) fn len(&self) -> usize {
        let (_, head) = unpack(self.inner.head.load(Acquire));
        // Safety:
        // - 只有 `Local` 所在的那个生产者线程会写 tail
        // - 因此本线程可以无同步地读取它
        let tail = unsafe { self.inner.tail.unsync_load() };
        len(head, tail)
    }

    /// 返回队列中剩余的可用槽位数量
    pub(crate) fn remaining_slots(&self) -> usize {
        let (steal, _) = unpack(self.inner.head.load(Acquire));
        let tail = unsafe { self.inner.tail.unsync_load() };
        // 这里要用 `steal` 而不是 `real`。
        //
        // 原因是：
        // - `real` 只表示“已经正式从头部消费掉”的位置
        // - `steal` 还额外编码了“是否有窃取者临时声明了一批槽位”
        //
        // 若用 `real` 计算空位，会忽略那些“已经被窃取者抢占、但尚未完成复制”的槽位，
        // 从而高估可写空间。
        LOCAL_QUEUE_CAPACITY - len(steal, tail)
    }

    pub(crate) fn max_capacity(&self) -> usize {
        LOCAL_QUEUE_CAPACITY
    }

    /// 队列是否有任务（用于判断是否需要通知其他 worker）
    pub(crate) fn has_tasks(&self) -> bool {
        self.len() != 0
    }

    /// 批量将任务推入队列尾部（所有任务必须能放入队列）。
    ///
    /// # Panics
    ///
    /// 若队列容量不足则 panic。
    pub(crate) fn push_back(&mut self, tasks: impl ExactSizeIterator<Item = task::Notified<T>>) {
        let len = tasks.len();
        assert!(len <= LOCAL_QUEUE_CAPACITY);

        if len == 0 {
            return;
        }

        let head = self.inner.head.load(Acquire);
        let (steal, _) = unpack(head);

        let mut tail = unsafe { self.inner.tail.unsync_load() };

        if tail.wrapping_sub(steal) > (LOCAL_QUEUE_CAPACITY - len) as UnsignedShort {
            panic!()
        }

        for task in tasks {
            let idx = tail as usize & MASK;

            self.inner.buffer[idx].with_mut(|ptr| {
                // Safety:
                // - 只有本地生产者线程会向 tail 方向写入
                // - 上面的容量检查保证不会覆盖仍然有效的槽位
                unsafe {
                    ptr::write((*ptr).as_mut_ptr(), task);
                }
            });

            tail = tail.wrapping_add(1);
        }

        self.inner.tail.store(tail, Release);
    }

    /// 将任务推入队列尾部；若队列满则触发溢出处理。
    ///
    /// 溢出时将队列后半部分的任务批量移入注入队列（inject queue），
    /// 为新任务腾出空间。这样其他 worker 可以从注入队列获取这些任务。
    pub(crate) fn push_back_or_overflow<O: Overflow<T>>(
        &mut self,
        mut task: task::Notified<T>,
        overflow: &O,
        stats: &mut Stats,
    ) {
        let tail = loop {
            let head = self.inner.head.load(Acquire);
            let (steal, real) = unpack(head);

            let tail = unsafe { self.inner.tail.unsync_load() };

            // 这里必须按 `steal` 与 tail 的距离判断是否已满，
            // 因为 `steal` 可能领先于 `real`，代表有窃取者已经先占住了一批槽位。
            if tail.wrapping_sub(steal) < LOCAL_QUEUE_CAPACITY as UnsignedShort {
                // 队列仍有可写空间，走普通 push 路径。
                break tail;
            } else if steal != real {
                // 当前本地队列看起来满了，而且正好还有窃取者在操作。
                //
                // 这时不等待窃取完成，而是直接把当前任务扔到 inject queue。
                // 原因是本地 worker 作为热路径，不值得为了这一个任务停下来等 steal 结束。
                overflow.push(task);
                return;
            } else {
                // 队列真满，且没有并发 steal 干扰：
                // 这时可以安全执行 overflow，把队列后半段连同当前任务一起转移出去。
                match self.push_overflow(task, real, tail, overflow, stats) {
                    Ok(_) => return,
                    Err(v) => {
                        // CAS 失败（竞争），重试
                        task = v;
                    }
                }
            }
        };

        self.push_back_finish(task, tail);
    }

    /// `push_back` 的收尾步骤：写槽位并推进 tail。
    fn push_back_finish(&self, task: task::Notified<T>, tail: UnsignedShort) {
        let idx = tail as usize & MASK;

        self.inner.buffer[idx].with_mut(|ptr| {
            // Safety: 只有生产者线程写入，且已确认该槽位可用
            unsafe {
                ptr::write((*ptr).as_mut_ptr(), task);
            }
        });

        // 这里用 Release 发布新的 tail。
        //
        // 与 steal 路径中的 Acquire 配合，确保：
        // - 窃取者一旦看见新的 tail
        // - 就一定也能看见前面对 buffer 槽位的写入
        self.inner.tail.store(tail.wrapping_add(1), Release);
    }

    /// 队列溢出处理：把队列后半部分的任务批量移入注入队列。
    ///
    /// 这里选择“搬走后半部分”，而不是随便搬一半，原因很关键：
    ///
    /// - 注入队列取回来的任务倾向于先回到本地队列较前位置
    /// - 若又把前半部分直接溢出回 inject queue，会出现任务在本地和全局之间来回抖动
    /// - 搬走后半部分可以减少这种无意义往返
    ///
    /// 返回 Ok(()) 表示成功，Err(task) 表示 CAS 失败需要重试。
    #[inline(never)]
    fn push_overflow<O: Overflow<T>>(
        &mut self,
        task: task::Notified<T>,
        head: UnsignedShort,
        tail: UnsignedShort,
        overflow: &O,
        stats: &mut Stats,
    ) -> Result<(), task::Notified<T>> {
        /// 从本地队列取出的任务数量（队列容量的一半减一，因为还要加上当前任务）
        const NUM_TASKS_TAKEN: UnsignedShort = (LOCAL_QUEUE_CAPACITY / 2) as UnsignedShort;

        assert_eq!(
            tail.wrapping_sub(head) as usize,
            LOCAL_QUEUE_CAPACITY,
            "queue is not full; tail = {tail}; head = {head}"
        );

        // 第一步：先用 CAS 把整段区间“声明”给自己。
        //
        // 这里直接把 head 从 `(head, head)` 推到 `(tail, tail)`，
        // 等价于说：
        // - 队列中原有任务全部先归当前线程独占处理
        // - 其他消费者/窃取者此时都不该再碰这段区间
        //
        // 注意：这是在真正读取槽位之前先声明所有权。
        if self
            .inner
            .head
            .compare_exchange_weak(pack(head, head), pack(tail, tail), Release, Relaxed)
            .is_err()
        {
            // CAS 失败，队列可能不再满了，返回重试
            return Err(task);
        }

        // 第二步：把“保留下来的前半段”重新发布为本地队列内容。
        //
        // 因为我们要移走后半段，所以新的 tail 应该落在
        // “原 tail + 前半段保留数量”位置上。
        self.inner
            .tail
            .store(tail.wrapping_add(NUM_TASKS_TAKEN), Release);

        /// 从环形缓冲区批量读出“被溢出的那一半任务”的迭代器。
        struct BatchTaskIter<'a, T: 'static> {
            buffer: &'a [UnsafeCell<MaybeUninit<task::Notified<T>>>; LOCAL_QUEUE_CAPACITY],
            head: UnsignedLong,
            i: UnsignedLong,
        }
        impl<'a, T: 'static> Iterator for BatchTaskIter<'a, T> {
            type Item = task::Notified<T>;

            #[inline]
            fn next(&mut self) -> Option<task::Notified<T>> {
                if self.i == UnsignedLong::from(NUM_TASKS_TAKEN) {
                    None
                } else {
                    let i_idx = self.i.wrapping_add(self.head) as usize & MASK;
                    let slot = &self.buffer[i_idx];

                    // Safety:
                    // - 上面的 CAS 已把这批槽位声明给当前线程
                    // - 因此这里可以把任务按值 move 出来
                    let task = slot.with(|ptr| unsafe { ptr::read((*ptr).as_ptr()) });

                    self.i += 1;
                    Some(task)
                }
            }
        }

        // 这里从“后半段起点”开始构造迭代器，
        // 表示真正被移出到 inject queue 的是后半部分槽位。
        let batch_iter = BatchTaskIter {
            buffer: &self.inner.buffer,
            head: head.wrapping_add(NUM_TASKS_TAKEN) as UnsignedLong, // 从后半部分开始
            i: 0,
        };
        // 最终真正被送进 inject queue 的是：
        // - 本地队列后半部分任务
        // - 当前这个新进来的 `task`
        overflow.push_batch(batch_iter.chain(std::iter::once(task)));

        stats.incr_overflow_count();

        Ok(())
    }

    /// 从本地队列头部弹出一个任务。
    ///
    /// 这是“本地 worker 消费自己任务”的路径。
    ///
    /// 难点在于它必须和 steal 并发共存：
    ///
    /// - 本地 `pop` 会推进 `real head`
    /// - 窃取者也会通过 `head` 字段里的双索引协议声明任务区间
    ///
    /// 因此这里必须用 CAS 反复重试，而不能简单做原子加一。
    pub(crate) fn pop(&mut self) -> Option<task::Notified<T>> {
        let mut head = self.inner.head.load(Acquire);

        let idx = loop {
            let (steal, real) = unpack(head);

            let tail = unsafe { self.inner.tail.unsync_load() };

            if real == tail {
                // 队列为空
                return None;
            }

            let next_real = real.wrapping_add(1);

            // 若 `steal == real`，说明没有活跃窃取者，
            // 本地 pop 可以把两者同步推进。
            //
            // 若 `steal != real`，说明某个窃取者已经声明了一批任务，
            // 此时本地线程只能推进 `real`，不能破坏对方的 steal 区间标记。
            let next = if steal == real {
                pack(next_real, next_real)
            } else {
                assert_ne!(steal, next_real);
                pack(steal, next_real)
            };

            // CAS 声明该任务
            let res = self
                .inner
                .head
                .compare_exchange_weak(head, next, AcqRel, Acquire);

            match res {
                Ok(_) => break real as usize & MASK,
                Err(actual) => head = actual, // 竞争失败，重试
            }
        };

        Some(self.inner.buffer[idx].with(|ptr| unsafe { ptr::read(ptr).assume_init() }))
    }
}

impl<T> Steal<T> {
    /// 返回队列中的任务数量。
    ///
    /// 这是一个近似观察值；并发 push/pop/steal 下不保证精确。
    pub(crate) fn len(&self) -> usize {
        let (_, head) = unpack(self.0.head.load(Acquire));
        let tail = self.0.tail.load(Acquire);
        len(head, tail)
    }

    /// 队列是否为空
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 从源队列窃取约一半的任务放入 `dst`，并返回其中一个任务直接执行。
    ///
    /// 这里不是把所有窃取到的任务都塞进 `dst` 再让调用方自己 pop 一个，
    /// 而是：
    ///
    /// - 其余任务进 `dst`
    /// - 最后一个任务直接返回给调用方
    ///
    /// 这样调用方拿到返回值后可以立刻执行它，减少一次额外的入队再出队。
    pub(crate) fn steal_into(
        &self,
        dst: &mut Local<T>,
        dst_stats: &mut Stats,
    ) -> Option<task::Notified<T>> {
        // Safety: 调用者是唯一更新 dst.tail 的线程
        let dst_tail = unsafe { dst.inner.tail.unsync_load() };

        // 目标队列至少要腾出“半个队列”的空间，
        // 否则这次 steal 可能把目标队列也挤满。
        let (steal, _) = unpack(dst.inner.head.load(Acquire));

        if dst_tail.wrapping_sub(steal) > LOCAL_QUEUE_CAPACITY as UnsignedShort / 2 {
            // dst 队列空间不足，放弃窃取
            return None;
        }

        // 先把任务写到 `dst` 的缓冲区里，但先不更新 `dst.tail`。
        // 这样在发布之前，这批任务对其他线程仍然不可见。
        let mut n = self.steal_into2(dst, dst_tail);

        if n == 0 {
            return None;
        }

        dst_stats.incr_steal_count(n as u16);
        dst_stats.incr_steal_operations();

        // 最后一个任务直接交给当前窃取者执行，
        // 剩下的任务才发布到 `dst`。
        n -= 1;

        let ret_pos = dst_tail.wrapping_add(n);
        let ret_idx = ret_pos as usize & MASK;

        // Safety: 该任务由 steal_into2 写入，尚未对其他线程可见
        let ret = dst.inner.buffer[ret_idx].with(|ptr| unsafe { ptr::read((*ptr).as_ptr()) });

        if n == 0 {
            // 只窃取了一个任务，直接返回，不更新 dst.tail
            return Some(ret);
        }

        // 现在再发布 `dst.tail`，其余被窃取任务才正式对别的线程可见。
        dst.inner.tail.store(dst_tail.wrapping_add(n), Release);

        Some(ret)
    }

    /// 内部窃取实现：把源队列中约一半的任务复制到 `dst` 缓冲区。
    ///
    /// 这是整个 work-stealing 队列最关键的并发协议。
    ///
    /// 它分两段 CAS：
    ///
    /// 1. **声明阶段**
    ///    - 更新 `real head`
    ///    - 但保持 `steal head` 不变
    ///    - 这样其他窃取者会观察到 `steal != real`，从而放弃并发 steal
    /// 2. **完成阶段**
    ///    - 复制完任务后，再把 `steal head` 追平到 `real head`
    ///    - 表示这次 steal 已完成，队列重新允许别人来偷
    ///
    /// 返回实际窃取的任务数量。
    fn steal_into2(&self, dst: &mut Local<T>, dst_tail: UnsignedShort) -> UnsignedShort {
        let mut prev_packed = self.0.head.load(Acquire);
        let mut next_packed;

        let n = loop {
            let (src_head_steal, src_head_real) = unpack(prev_packed);
            let src_tail = self.0.tail.load(Acquire);

            // 若 `steal != real`，说明已经有别的窃取者在偷。
            // 当前线程直接放弃，避免多窃取者争抢同一批区间。
            if src_head_steal != src_head_real {
                return 0;
            }

            // 这里窃取“约一半”而不是全部，有两个目的：
            // - 给受害者 worker 留下一部分局部工作
            // - 降低一次 steal 对局部性的破坏
            let n = src_tail.wrapping_sub(src_head_real);
            let n = n - n / 2;

            if n == 0 {
                return 0;
            }

            // 第一阶段 CAS：声明这批任务区间归当前窃取者所有。
            let steal_to = src_head_real.wrapping_add(n);
            assert_ne!(src_head_steal, steal_to);
            next_packed = pack(src_head_steal, steal_to);

            let res = self
                .0
                .head
                .compare_exchange_weak(prev_packed, next_packed, AcqRel, Acquire);

            match res {
                Ok(_) => break n,
                Err(actual) => prev_packed = actual, // 竞争失败，重试
            }
        };

        assert!(
            n <= LOCAL_QUEUE_CAPACITY as UnsignedShort / 2,
            "actual = {n}"
        );

        let (first, _) = unpack(next_packed);

        // 在“声明成功但还未完成发布”的窗口期，
        // 当前窃取者可以安全地把任务逐个从 src move 到 dst。
        for i in 0..n {
            let src_pos = first.wrapping_add(i);
            let dst_pos = dst_tail.wrapping_add(i);

            let src_idx = src_pos as usize & MASK;
            let dst_idx = dst_pos as usize & MASK;

            // Safety:
            // - 第一阶段 CAS 已声明了这批槽位
            // - 因此当前窃取者对这些源槽位拥有独占读取权
            let task = self.0.buffer[src_idx].with(|ptr| unsafe { ptr::read((*ptr).as_ptr()) });

            // Safety:
            // - `dst` 的写入只能由它的本地生产者线程进行
            // - 当前 steal 路径经过上层保证，不会和本地生产者冲突覆盖这段空间
            dst.inner.buffer[dst_idx]
                .with_mut(|ptr| unsafe { ptr::write((*ptr).as_mut_ptr(), task) });
        }

        let mut prev_packed = next_packed;

        // 第二阶段 CAS：把 `steal head` 追平到 `real head`，
        // 表示“这次窃取协议已经结束，其他窃取者现在可以重新竞争了”。
        loop {
            let head = unpack(prev_packed).1;
            next_packed = pack(head, head);

            let res = self
                .0
                .head
                .compare_exchange_weak(prev_packed, next_packed, AcqRel, Acquire);

            match res {
                Ok(_) => return n,
                Err(actual) => prev_packed = actual,
            }
        }
    }
}

impl<T> Clone for Steal<T> {
    fn clone(&self) -> Steal<T> {
        Steal(self.0.clone())
    }
}

impl<T> Drop for Local<T> {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            // 正常 drop 时，本地队列理论上必须已经被清空。
            // 若这里还有任务，说明调度器关闭路径有 bug。
            assert!(self.pop().is_none(), "queue not empty");
        }
    }
}

/// 计算队列长度。
///
/// 通过 `wrapping_sub` 处理环形索引回绕。
fn len(head: UnsignedShort, tail: UnsignedShort) -> usize {
    tail.wrapping_sub(head) as usize
}

/// 将 `head` 原子字段解包为 `(steal, real)` 两个索引。
///
/// 位布局：
///
/// - 高半部分：`steal`
/// - 低半部分：`real`
fn unpack(n: UnsignedLong) -> (UnsignedShort, UnsignedShort) {
    let real = n & UnsignedShort::MAX as UnsignedLong;
    let steal = n >> (mem::size_of::<UnsignedShort>() * 8);

    (steal as UnsignedShort, real as UnsignedShort)
}

/// 将 `(steal, real)` 两个索引重新打包进 `head` 原子字段。
fn pack(steal: UnsignedShort, real: UnsignedShort) -> UnsignedLong {
    (real as UnsignedLong) | ((steal as UnsignedLong) << (mem::size_of::<UnsignedShort>() * 8))
}

#[test]
fn test_local_queue_capacity() {
    assert!(LOCAL_QUEUE_CAPACITY - 1 <= u8::MAX as usize);
}
