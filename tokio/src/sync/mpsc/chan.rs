use crate::loom::cell::UnsafeCell;
use crate::loom::future::AtomicWaker;
use crate::loom::sync::atomic::AtomicUsize;
use crate::loom::sync::Arc;
use crate::runtime::park::CachedParkThread;
use crate::sync::mpsc::error::TryRecvError;
use crate::sync::mpsc::{bounded, list, unbounded};
use crate::sync::notify::Notify;
use crate::util::cacheline::CachePadded;

use std::fmt;
use std::panic;
use std::process;
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release};
use std::task::Poll::{Pending, Ready};
use std::task::{ready, Context, Poll};

/// # 通用 mpsc 核心
///
/// `chan` 把容量控制和消息链表组合起来，供有界与无界通道共享：
///
/// - `list` 负责 FIFO 消息存储与关闭哨兵。
/// - `Semaphore` 抽象负责容量/待处理消息计数。
/// - `rx_waker` 是唯一接收端的唤醒点，发送、关闭和 permit 释放都会经过它。
///
/// 通道发送端。
pub(crate) struct Tx<T, S> {
    inner: Arc<Chan<T, S>>,
}

impl<T, S: fmt::Debug> fmt::Debug for Tx<T, S> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Tx").field("inner", &self.inner).finish()
    }
}

/// 通道接收端。
pub(crate) struct Rx<T, S: Semaphore> {
    inner: Arc<Chan<T, S>>,
}

impl<T, S: Semaphore + fmt::Debug> fmt::Debug for Rx<T, S> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Rx").field("inner", &self.inner).finish()
    }
}

pub(crate) trait Semaphore {
    /// 是否没有待接收消息，也没有已预约但尚未使用的 permit。
    fn is_idle(&self) -> bool;

    /// 向通道归还一个容量或计数单位。
    fn add_permit(&self);

    /// 批量接收后向通道归还多个容量或计数单位。
    fn add_permits(&self, n: usize);

    /// 关闭由接收端驱动的容量或计数状态。
    fn close(&self);

    /// 接收端是否已经关闭通道。
    fn is_closed(&self) -> bool;
}

pub(super) struct Chan<T, S> {
    /// 无锁链表的发送半部，用于追加消息槽位。
    tx: CachePadded<list::Tx<T>>,

    /// 接收端 waker。发送端写入值后通过它唤醒唯一接收端。
    rx_waker: CachePadded<AtomicWaker>,

    /// 通知所有等待接收端关闭的发送任务。
    notify_rx_closed: Notify,

    /// 协调通道容量或消息计数。
    ///
    /// # 实现说明
    ///
    /// - 有界通道中，permit 数量就是剩余缓冲容量。
    /// - 无界通道中，高位记录待接收消息数，最低位记录接收端关闭。
    semaphore: S,

    /// 当前存活的强发送端数量。
    ///
    /// 计数降为 `0` 时，发送半部关闭并向链表写入关闭标记。
    tx_count: AtomicUsize,

    /// 当前存活的弱发送端数量。
    tx_weak_count: AtomicUsize,

    /// 仅由 `Rx` 访问的接收端私有字段。
    ///
    /// # Safety
    ///
    /// `mpsc` 只有一个接收端，因此 `Rx` 持有这些字段的独占逻辑访问权。`UnsafeCell`
    /// 只用于在共享的 `Arc<Chan<_, _>>` 内保存这些接收端私有状态。
    rx_fields: UnsafeCell<RxFields<T>>,
}

impl<T, S> fmt::Debug for Chan<T, S>
where
    S: fmt::Debug,
{
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Chan")
            .field("tx", &*self.tx)
            .field("semaphore", &self.semaphore)
            .field("rx_waker", &*self.rx_waker)
            .field("tx_count", &self.tx_count)
            .field("rx_fields", &"...")
            .finish()
    }
}

/// 仅由 `Rx` 访问的字段集合。
struct RxFields<T> {
    /// 链表接收半部，仅由 `Receiver` 类型访问。
    list: list::Rx<T>,

    /// `Rx::close` 是否已经被调用。
    rx_closed: bool,
}

impl<T> fmt::Debug for RxFields<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("RxFields")
            .field("list", &self.list)
            .field("rx_closed", &self.rx_closed)
            .finish()
    }
}

// Safety: `T: Send` 允许值跨线程移动。`S` 由目标 trait 约束：移动通道需要
// `Send`，共享引用需要 `Sync`；接收端私有字段受“唯一接收端”不变量保护。
unsafe impl<T: Send, S: Send> Send for Chan<T, S> {}
// Safety: 共享访问只能触达原子字段、`Notify`、链表发送半部和 `S: Sync`；
// 可变接收状态只能通过唯一 `Rx` 触达。
unsafe impl<T: Send, S: Sync> Sync for Chan<T, S> {}
impl<T, S> panic::RefUnwindSafe for Chan<T, S> {}
impl<T, S> panic::UnwindSafe for Chan<T, S> {}

pub(crate) fn channel<T, S: Semaphore>(semaphore: S) -> (Tx<T, S>, Rx<T, S>) {
    let (tx, rx) = list::channel();

    let chan = Arc::new(Chan {
        notify_rx_closed: Notify::new(),
        tx: CachePadded::new(tx),
        semaphore,
        rx_waker: CachePadded::new(AtomicWaker::new()),
        tx_count: AtomicUsize::new(1),
        tx_weak_count: AtomicUsize::new(0),
        rx_fields: UnsafeCell::new(RxFields {
            list: rx,
            rx_closed: false,
        }),
    });

    (Tx::new(chan.clone()), Rx::new(chan))
}

    // ===== `Tx` 实现 =====

impl<T, S> Tx<T, S> {
    fn new(chan: Arc<Chan<T, S>>) -> Tx<T, S> {
        Tx { inner: chan }
    }

    pub(super) fn strong_count(&self) -> usize {
        self.inner.tx_count.load(Acquire)
    }

    pub(super) fn weak_count(&self) -> usize {
        self.inner.tx_weak_count.load(Relaxed)
    }

    pub(super) fn downgrade(&self) -> Arc<Chan<T, S>> {
        self.inner.increment_weak_count();

        self.inner.clone()
    }

    /// 尝试把弱发送端升级为强发送端。
    ///
    /// # 实现说明
    ///
    /// 弱发送端会与最后一个强发送端的 `drop` 竞争。这里的 compare-exchange 只会在
    /// `tx_count` 非零时递增计数，因此已经关闭的通道不会被重新打开。
    pub(super) fn upgrade(chan: Arc<Chan<T, S>>) -> Option<Self> {
        let mut tx_count = chan.tx_count.load(Acquire);

        loop {
            if tx_count == 0 {
                // 通道已关闭，不能再从弱发送端恢复强发送端。
                return None;
            }

            match chan
                .tx_count
                .compare_exchange_weak(tx_count, tx_count + 1, AcqRel, Acquire)
            {
                Ok(_) => return Some(Tx { inner: chan }),
                Err(prev_count) => tx_count = prev_count,
            }
        }
    }

    pub(super) fn semaphore(&self) -> &S {
        &self.inner.semaphore
    }

    /// 发送消息并唤醒接收端。
    pub(crate) fn send(&self, value: T) {
        self.inner.send(value);
    }

    /// 唤醒接收半部。
    pub(crate) fn wake_rx(&self) {
        self.inner.rx_waker.wake();
    }

    /// 判断两个发送端是否属于同一个通道。
    pub(crate) fn same_channel(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}

impl<T, S: Semaphore> Tx<T, S> {
    pub(crate) fn is_closed(&self) -> bool {
        self.inner.semaphore.is_closed()
    }

    pub(crate) async fn closed(&self) {
        // # 关闭竞态
        //
        // 先注册通知、再检查关闭位，可以覆盖接收端刚好在两步之间关闭的情况，避免发送端
        // 永久等待一个已经发生过的关闭事件。
        let notified = self.inner.notify_rx_closed.notified();

        if self.inner.semaphore.is_closed() {
            return;
        }
        notified.await;
    }
}

impl<T, S> Clone for Tx<T, S> {
    fn clone(&self) -> Tx<T, S> {
        // 调用方持有 `self` 的强引用，因此计数不可能并发降到 `0`；这里使用
        // `Relaxed` 只做引用计数递增即可。
        self.inner.tx_count.fetch_add(1, Relaxed);

        Tx {
            inner: self.inner.clone(),
        }
    }
}

impl<T, S> Drop for Tx<T, S> {
    fn drop(&mut self) {
        if self.inner.tx_count.fetch_sub(1, AcqRel) != 1 {
            return;
        }

        // # 发送端关闭
        //
        // 最后一个强发送端关闭链表，并在链表尾部写入合成的 `Closed` 标记。接收端因此
        // 仍然按 FIFO 顺序先读完已发送消息，再观察到 `None`。
        self.inner.tx.close();

        // 唤醒接收端，使其能观察到消息或关闭标记。
        self.wake_rx();
    }
}

// ===== `Rx` 实现 =====

impl<T, S: Semaphore> Rx<T, S> {
    fn new(chan: Arc<Chan<T, S>>) -> Rx<T, S> {
        Rx { inner: chan }
    }

    pub(crate) fn close(&mut self) {
        self.inner.rx_fields.with_mut(|rx_fields_ptr| {
            let rx_fields = unsafe { &mut *rx_fields_ptr };

            if rx_fields.rx_closed {
                return;
            }

            rx_fields.rx_closed = true;
        });

        // # 接收端关闭
        //
        // 关闭容量结构会让新的发送/预约失败；通知等待关闭的发送端后，接收端仍可以继续
        // drain 已经缓冲或已经预约的消息。
        self.inner.semaphore.close();
        self.inner.notify_rx_closed.notify_waiters();
    }

    pub(crate) fn is_closed(&self) -> bool {
        // # 关闭状态
        //
        // 有两种内部状态都表示通道已关闭：
        //
        // - 接收端调用 `close`：内部 semaphore 被关闭，新的发送/预约会失败。
        // - 所有发送端都被丢弃：semaphore 仍可能是打开的，但链表尾部会包含发送端写入的
        //   `Closed` 标记；这里用强发送端计数快速识别这条路径。
        self.inner.semaphore.is_closed() || self.inner.tx_count.load(Acquire) == 0
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.inner.rx_fields.with(|rx_fields_ptr| {
            let rx_fields = unsafe { &*rx_fields_ptr };
            rx_fields.list.is_empty(&self.inner.tx)
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.inner.rx_fields.with(|rx_fields_ptr| {
            let rx_fields = unsafe { &*rx_fields_ptr };
            rx_fields.list.len(&self.inner.tx)
        })
    }

    /// 接收下一个值。
    ///
    /// # 状态机
    ///
    /// 1. 先乐观读取链表，命中消息就归还一个 permit 并返回。
    /// 2. 如果读到发送端关闭标记，说明所有已发送消息已经可见，返回 `None`。
    /// 3. 如果暂时为空，注册接收端 waker 后再次检查，覆盖发送与注册之间的竞态。
    /// 4. 接收端主动关闭且容量/计数已归零时，完成 drain 并返回 `None`。
    pub(crate) fn recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        use super::block::Read;

        ready!(crate::trace::trace_leaf(cx));

        // 记录协作式调度预算，避免接收循环长期占用执行权。
        let coop = ready!(crate::task::coop::poll_proceed(cx));

        self.inner.rx_fields.with_mut(|rx_fields_ptr| {
            let rx_fields = unsafe { &mut *rx_fields_ptr };

            macro_rules! try_recv {
                () => {
                    match rx_fields.list.pop(&self.inner.tx) {
                        Some(Read::Value(value)) => {
                            self.inner.semaphore.add_permit();
                            coop.made_progress();
                            return Ready(Some(value));
                        }
                        Some(Read::Closed) => {
                            // 所有发送端丢弃时，通道才会写入 `Closed` 标记。发送端
                            // drop 的释放语义保证：如果接收端已经看见关闭标记，那么关闭前
                            // 已发送的消息也已经可见。
                            debug_assert!(self.inner.semaphore.is_idle());
                            coop.made_progress();
                            return Ready(None);
                        }
                        None => {} // 继续注册 waker 并再次检查。
                    }
                };
            }

            try_recv!();

            self.inner.rx_waker.register_by_ref(cx.waker());

            // 值可能在第一次读取失败和 waker 注册之间被写入；注册后必须再次检查，避免
            // 丢失唤醒。
            try_recv!();

            if rx_fields.rx_closed && self.inner.semaphore.is_idle() {
                coop.made_progress();
                Ready(None)
            } else {
                Pending
            }
        })
    }

    /// 最多接收 `limit` 个值并追加到 `buffer`。
    ///
    /// - `limit > 0`：尽量接收不超过 `limit` 个值。
    /// - `limit == 0`：立即返回 `Ready(0)`。
    ///
    /// # 批量接收
    ///
    /// 与 `recv` 使用同一套状态机，但会先累计本轮成功读取的数量，再一次性归还 permit。
    /// 这样可以减少 semaphore 唤醒和原子操作数量。
    pub(crate) fn recv_many(
        &mut self,
        cx: &mut Context<'_>,
        buffer: &mut Vec<T>,
        limit: usize,
    ) -> Poll<usize> {
        use super::block::Read;

        ready!(crate::trace::trace_leaf(cx));

        // 记录协作式调度预算，避免批量接收长期占用执行权。
        let coop = ready!(crate::task::coop::poll_proceed(cx));

        if limit == 0 {
            coop.made_progress();
            return Ready(0usize);
        }

        let mut remaining = limit;
        let initial_length = buffer.len();

        self.inner.rx_fields.with_mut(|rx_fields_ptr| {
            let rx_fields = unsafe { &mut *rx_fields_ptr };
            macro_rules! try_recv {
                () => {
                    while remaining > 0 {
                        match rx_fields.list.pop(&self.inner.tx) {
                            Some(Read::Value(value)) => {
                                remaining -= 1;
                                buffer.push(value);
                            }

                            Some(Read::Closed) => {
                                let number_added = buffer.len() - initial_length;
                                if number_added > 0 {
                                    self.inner.semaphore.add_permits(number_added);
                                }
                                // 所有发送端丢弃时，通道才会写入 `Closed` 标记。发送端
                                // drop 的释放语义保证：如果接收端已经看见关闭标记，那么关闭前
                                // 已发送的消息也已经可见。
                                debug_assert!(self.inner.semaphore.is_idle());
                                coop.made_progress();
                                return Ready(number_added);
                            }

                            None => {
                                break; // 继续注册 waker 并再次检查。
                            }
                        }
                    }
                    let number_added = buffer.len() - initial_length;
                    if number_added > 0 {
                        self.inner.semaphore.add_permits(number_added);
                        coop.made_progress();
                        return Ready(number_added);
                    }
                };
            }

            try_recv!();

            self.inner.rx_waker.register_by_ref(cx.waker());

            // 值可能在第一次读取失败和 waker 注册之间被写入；注册后必须再次检查，避免
            // 丢失唤醒。
            try_recv!();

            if rx_fields.rx_closed && self.inner.semaphore.is_idle() {
                debug_assert_eq!(buffer.len(), initial_length);
                coop.made_progress();
                Ready(0usize)
            } else {
                Pending
            }
        })
    }

    /// 尝试同步接收下一个值。
    ///
    /// # Busy 处理
    ///
    /// `list::try_pop` 的 `Busy` 表示 FIFO 队首槽位已经被发送端认领，但值还未写完。
    /// 同步 `try_recv` 不能返回乱序值，因此会临时使用 `CachedParkThread` 等待该发送完成。
    pub(crate) fn try_recv(&mut self) -> Result<T, TryRecvError> {
        use super::list::TryPopResult;

        self.inner.rx_fields.with_mut(|rx_fields_ptr| {
            let rx_fields = unsafe { &mut *rx_fields_ptr };

            macro_rules! try_recv {
                () => {
                    match rx_fields.list.try_pop(&self.inner.tx) {
                        TryPopResult::Ok(value) => {
                            self.inner.semaphore.add_permit();
                            return Ok(value);
                        }
                        TryPopResult::Closed => return Err(TryRecvError::Disconnected),
                        // 如果接收端已经调用 `close()`，空队列应报告 `Disconnected`。
                        TryPopResult::Empty
                            if rx_fields.rx_closed && self.inner.semaphore.is_idle() =>
                        {
                            return Err(TryRecvError::Disconnected)
                        }
                        TryPopResult::Empty => return Err(TryRecvError::Empty),
                        TryPopResult::Busy => {} // fall through
                    }
                };
            }

            try_recv!();

            // 如果之前的 `poll_recv` 已经设置了 waker，先唤醒它，再把当前同步等待使用的
            // `CachedParkThread` waker 放入 `AtomicWaker`。
            //
            // 这不是 `poll_recv` 的伪唤醒：`Busy` 只会在队列中确实存在被认领但尚未写完的
            // 消息时出现。
            self.inner.rx_waker.wake();

            // 阻塞当前线程，直到队首那个尚未写完的发送完成。
            let mut park = CachedParkThread::new();
            let waker = park.waker().unwrap();
            loop {
                self.inner.rx_waker.register_by_ref(&waker);
                // 队首发送可能已经完成，注册后再次检查消息。
                try_recv!();
                park.park();
            }
        })
    }

    pub(super) fn semaphore(&self) -> &S {
        &self.inner.semaphore
    }

    pub(super) fn sender_strong_count(&self) -> usize {
        self.inner.tx_count.load(Acquire)
    }

    pub(super) fn sender_weak_count(&self) -> usize {
        self.inner.tx_weak_count.load(Relaxed)
    }
}

impl<T, S: Semaphore> Drop for Rx<T, S> {
    fn drop(&mut self) {
        use super::block::Read::Value;

        self.close();

        self.inner.rx_fields.with_mut(|rx_fields_ptr| {
            let rx_fields = unsafe { &mut *rx_fields_ptr };
            struct Guard<'a, T, S: Semaphore> {
                list: &'a mut list::Rx<T>,
                tx: &'a list::Tx<T>,
                sem: &'a S,
            }

            impl<'a, T, S: Semaphore> Guard<'a, T, S> {
                fn drain(&mut self) {
                    // 丢弃缓冲值，并把对应容量或计数归还给通道。
                    while let Some(Value(_)) = self.list.pop(self.tx) {
                        self.sem.add_permit();
                    }
                }
            }

            impl<'a, T, S: Semaphore> Drop for Guard<'a, T, S> {
                fn drop(&mut self) {
                    self.drain();
                }
            }

            let mut guard = Guard {
                list: &mut rx_fields.list,
                tx: &self.inner.tx,
                sem: &self.inner.semaphore,
            };

            guard.drain();
        });
    }
}

// ===== `Chan` 实现 =====

impl<T, S> Chan<T, S> {
    fn send(&self, value: T) {
        // 把值写入无锁链表。
        self.tx.push(value);

        // 槽位就绪后唤醒唯一接收端。
        self.rx_waker.wake();
    }

    pub(super) fn decrement_weak_count(&self) {
        self.tx_weak_count.fetch_sub(1, Relaxed);
    }

    pub(super) fn increment_weak_count(&self) {
        self.tx_weak_count.fetch_add(1, Relaxed);
    }

    pub(super) fn strong_count(&self) -> usize {
        self.tx_count.load(Acquire)
    }

    pub(super) fn weak_count(&self) -> usize {
        self.tx_weak_count.load(Relaxed)
    }
}

impl<T, S> Drop for Chan<T, S> {
    fn drop(&mut self) {
        use super::block::Read::Value;

        // Safety: `Chan` 是 `rx_fields` 的唯一所有者；进入 `Chan::drop` 说明其它发送端和
        // 接收端句柄都已释放，因此这是最后一次访问这些接收端私有字段。
        self.rx_fields.with_mut(|rx_fields_ptr| {
            let rx_fields = unsafe { &mut *rx_fields_ptr };

            while let Some(Value(_)) = rx_fields.list.pop(&self.tx) {}
            unsafe { rx_fields.list.free_blocks() };
        });
    }
}

// ===== 有界通道的 `Semaphore` 实现 =====

impl Semaphore for bounded::Semaphore {
    fn add_permit(&self) {
        // 有界通道：接收一个消息就释放一个缓冲槽位。
        self.semaphore.release(1);
    }

    fn add_permits(&self, n: usize) {
        self.semaphore.release(n)
    }

    fn is_idle(&self) -> bool {
        // 所有容量都回到 semaphore，说明没有缓冲消息也没有未使用的 permit。
        self.semaphore.available_permits() == self.bound
    }

    fn close(&self) {
        self.semaphore.close();
    }

    fn is_closed(&self) -> bool {
        self.semaphore.is_closed()
    }
}

// ===== 无界通道的 `Semaphore` 实现 =====

impl Semaphore for unbounded::Semaphore {
    fn add_permit(&self) {
        // 无界通道：高位记录待接收消息数，最低位记录关闭状态；消费一个消息减 `2`。
        let prev = self.0.fetch_sub(2, Release);

        if prev >> 1 == 0 {
            // 计数下溢表示内部不变量被破坏，无法安全恢复。
            process::abort();
        }
    }

    fn add_permits(&self, n: usize) {
        let prev = self.0.fetch_sub(n << 1, Release);

        if (prev >> 1) < n {
            // 批量归还时计数下溢表示内部不变量被破坏，无法安全恢复。
            process::abort();
        }
    }

    fn is_idle(&self) -> bool {
        self.0.load(Acquire) >> 1 == 0
    }

    fn close(&self) {
        self.0.fetch_or(1, Release);
    }

    fn is_closed(&self) -> bool {
        self.0.load(Acquire) & 1 == 1
    }
}
