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

    /// 环形缓冲区，存储任务指针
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
        // Safety: 只有生产者线程更新 tail
        let tail = unsafe { self.inner.tail.unsync_load() };
        len(head, tail)
    }

    /// 返回队列中剩余的可用槽位数量
    pub(crate) fn remaining_slots(&self) -> usize {
        let (steal, _) = unpack(self.inner.head.load(Acquire));
        let tail = unsafe { self.inner.tail.unsync_load() };
        // 使用 steal 而非 real，因为窃取者可能正在占用部分槽位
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

        if tail.wrapping_sub(steal) <= (LOCAL_QUEUE_CAPACITY - len) as UnsignedShort {
            // 有足够容量
        } else {
            panic!()
        }

        for task in tasks {
            let idx = tail as usize & MASK;

            self.inner.buffer[idx].with_mut(|ptr| {
                // Safety: 只有生产者线程写入，且上面的检查确保不会覆盖有效数据
                unsafe {
                    ptr::write((*ptr).as_mut_ptr(), task);
                }
            });

            tail = tail.wrapping_add(1);
        }

        self.inner.tail.store(tail, Release);
    }

    /// 将任务推入队列尾部，若队列满则触发溢出处理。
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

            if tail.wrapping_sub(steal) < LOCAL_QUEUE_CAPACITY as UnsignedShort {
                // 队列有空间，跳出循环
                break tail;
            } else if steal != real {
                // 有并发窃取操作正在进行，窃取完成后会释放空间
                // 直接将任务推入注入队列（避免等待窃取完成）
                overflow.push(task);
                return;
            } else {
                // 队列已满且没有并发窃取：将当前任务和队列后半部分推入注入队列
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

    /// push_back 的第二步：将任务写入缓冲区并更新 tail
    fn push_back_finish(&self, task: task::Notified<T>, tail: UnsignedShort) {
        let idx = tail as usize & MASK;

        self.inner.buffer[idx].with_mut(|ptr| {
            // Safety: 只有生产者线程写入，且已确认该槽位可用
            unsafe {
                ptr::write((*ptr).as_mut_ptr(), task);
            }
        });

        // Release 顺序：与 steal_into2 中的 Acquire 加载配对
        self.inner.tail.store(tail.wrapping_add(1), Release);
    }

    /// 溢出处理：将队列后半部分的任务批量移入注入队列。
    ///
    /// 策略：移出后半部分（而非前半部分），原因：
    ///   - 从注入队列取出的任务总是放入本地队列的前半部分
    ///   - 后半部分的任务肯定不是刚从注入队列取出的
    ///   - 这确保从注入队列取出的任务不会立即被推回注入队列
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

        // 通过 CAS 声明所有任务的所有权（将 head 移到 tail）。
        // 在读取任务之前就声明所有权是安全的，因为只有当前线程能推入新任务。
        // 内存顺序：Release 足够（所有任务都由当前线程推入）
        if self
            .inner
            .head
            .compare_exchange_weak(pack(head, head), pack(tail, tail), Release, Relaxed)
            .is_err()
        {
            // CAS 失败，队列可能不再满了，返回重试
            return Err(task);
        }

        // 将前半部分任务放回队列（通过更新 tail 使其可见）。
        // 我们移出后半部分，保留前半部分，原因见上方注释。
        self.inner
            .tail
            .store(tail.wrapping_add(NUM_TASKS_TAKEN), Release);

        /// 从环形缓冲区批量读取任务的迭代器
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

                    // Safety: CAS 已声明这些任务的独占所有权
                    let task = slot.with(|ptr| unsafe { ptr::read((*ptr).as_ptr()) });

                    self.i += 1;
                    Some(task)
                }
            }
        }

        // Safety: CAS 确保没有消费者会访问这些槽位，且我们是唯一的生产者
        let batch_iter = BatchTaskIter {
            buffer: &self.inner.buffer,
            head: head.wrapping_add(NUM_TASKS_TAKEN) as UnsignedLong, // 从后半部分开始
            i: 0,
        };
        // 将后半部分任务 + 当前任务一起推入注入队列
        overflow.push_batch(batch_iter.chain(std::iter::once(task)));

        stats.incr_overflow_count();

        Ok(())
    }

    /// 从本地队列头部弹出一个任务（生产者线程消费自己的任务）。
    ///
    /// 使用 CAS 更新 head，处理与窃取者的并发竞争。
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

            // 若没有并发窃取（steal == real），同时更新 steal 和 real；
            // 否则只更新 real（保持 steal 不变，让窃取者继续）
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
    /// 返回队列中的任务数量（近似值，可能因并发操作而不准确）
    pub(crate) fn len(&self) -> usize {
        let (_, head) = unpack(self.0.head.load(Acquire));
        let tail = self.0.tail.load(Acquire);
        len(head, tail)
    }

    /// 队列是否为空
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 从 self 窃取约一半的任务放入 dst 队列，并返回其中一个任务。
    ///
    /// 窃取策略：
    ///   1. 检查 dst 队列是否有足够空间（至少一半容量空闲）
    ///   2. 通过 steal_into2 将任务复制到 dst 的缓冲区
    ///   3. 返回最后一个被窃取的任务（直接执行，不放入队列）
    ///   4. 更新 dst 的 tail，使其余任务对其他窃取者可见
    pub(crate) fn steal_into(
        &self,
        dst: &mut Local<T>,
        dst_stats: &mut Stats,
    ) -> Option<task::Notified<T>> {
        // Safety: 调用者是唯一更新 dst.tail 的线程
        let dst_tail = unsafe { dst.inner.tail.unsync_load() };

        // 检查 dst 是否有足够空间（考虑并发窃取者可能正在占用部分槽位）
        let (steal, _) = unpack(dst.inner.head.load(Acquire));

        if dst_tail.wrapping_sub(steal) > LOCAL_QUEUE_CAPACITY as UnsignedShort / 2 {
            // dst 队列空间不足，放弃窃取
            return None;
        }

        // 将任务复制到 dst 的缓冲区（此时任务对其他线程不可见）
        let mut n = self.steal_into2(dst, dst_tail);

        if n == 0 {
            return None;
        }

        dst_stats.incr_steal_count(n as u16);
        dst_stats.incr_steal_operations();

        // 最后一个任务直接返回（不放入 dst 队列）
        n -= 1;

        let ret_pos = dst_tail.wrapping_add(n);
        let ret_idx = ret_pos as usize & MASK;

        // Safety: 该任务由 steal_into2 写入，尚未对其他线程可见
        let ret = dst.inner.buffer[ret_idx].with(|ptr| unsafe { ptr::read((*ptr).as_ptr()) });

        if n == 0 {
            // 只窃取了一个任务，直接返回，不更新 dst.tail
            return Some(ret);
        }

        // 更新 dst.tail，使其余被窃取的任务对其他窃取者可见
        dst.inner.tail.store(dst_tail.wrapping_add(n), Release);

        Some(ret)
    }

    /// 内部窃取实现：将 self 中约一半的任务复制到 dst 的缓冲区。
    ///
    /// 通过 CAS 操作声明任务所有权（更新 src 的 real head，但保持 steal head 不变），
    /// 防止其他窃取者同时窃取同一批任务。
    /// 窃取完成后，将 steal head 更新为与 real head 相同，表示窃取操作结束。
    ///
    /// 返回实际窃取的任务数量。
    fn steal_into2(&self, dst: &mut Local<T>, dst_tail: UnsignedShort) -> UnsignedShort {
        let mut prev_packed = self.0.head.load(Acquire);
        let mut next_packed;

        let n = loop {
            let (src_head_steal, src_head_real) = unpack(prev_packed);
            let src_tail = self.0.tail.load(Acquire);

            // 若 steal != real，说明有其他窃取者正在操作，放弃
            if src_head_steal != src_head_real {
                return 0;
            }

            // 计算可窃取的任务数量（约一半）
            let n = src_tail.wrapping_sub(src_head_real);
            let n = n - n / 2;

            if n == 0 {
                return 0;
            }

            // 通过 CAS 声明这批任务：更新 real head（但保持 steal head 不变）
            // 这样其他窃取者看到 steal != real，会放弃窃取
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

        // 将任务从 src 复制到 dst 的缓冲区
        for i in 0..n {
            let src_pos = first.wrapping_add(i);
            let dst_pos = dst_tail.wrapping_add(i);

            let src_idx = src_pos as usize & MASK;
            let dst_idx = dst_pos as usize & MASK;

            // Safety: CAS 已声明这些任务的独占所有权
            let task = self.0.buffer[src_idx].with(|ptr| unsafe { ptr::read((*ptr).as_ptr()) });

            // Safety: dst 队列为空且我们是唯一的生产者
            dst.inner.buffer[dst_idx]
                .with_mut(|ptr| unsafe { ptr::write((*ptr).as_mut_ptr(), task) });
        }

        let mut prev_packed = next_packed;

        // 窃取完成：将 steal head 更新为与 real head 相同，表示窃取操作结束
        // 这允许其他窃取者再次从该队列窃取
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
            assert!(self.pop().is_none(), "queue not empty");
        }
    }
}

/// 计算队列长度（处理环形缓冲区的回绕）
fn len(head: UnsignedShort, tail: UnsignedShort) -> usize {
    tail.wrapping_sub(head) as usize
}

/// 将 head 原子变量解包为 (steal, real) 两个索引
///
/// 布局：高半部分是 steal，低半部分是 real
fn unpack(n: UnsignedLong) -> (UnsignedShort, UnsignedShort) {
    let real = n & UnsignedShort::MAX as UnsignedLong;
    let steal = n >> (mem::size_of::<UnsignedShort>() * 8);

    (steal as UnsignedShort, real as UnsignedShort)
}

/// 将 (steal, real) 两个索引打包为 head 原子变量的值
fn pack(steal: UnsignedShort, real: UnsignedShort) -> UnsignedLong {
    (real as UnsignedLong) | ((steal as UnsignedLong) << (mem::size_of::<UnsignedShort>() * 8))
}

#[test]
fn test_local_queue_capacity() {
    assert!(LOCAL_QUEUE_CAPACITY - 1 <= u8::MAX as usize);
}
