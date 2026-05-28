// ScheduledIo — Tokio I/O 资源就绪状态管理器
//
// 每个向 I/O 驱动器（epoll/kqueue/IOCP）注册的 I/O 资源（TcpStream、UdpSocket 等）
// 都在驱动器的资源 slab 中对应一个 ScheduledIo 实例。
//
// 核心职责：
//   1. 以原子方式存储资源的就绪状态（readable / writable / closed 等位标志）
//   2. 维护等待特定就绪事件的任务 Waker 链表
//   3. 当 I/O 驱动器收到内核事件时，更新就绪状态并批量唤醒等待任务
//   4. 通过 tick 机制防止"虚假就绪"——即任务消费了旧事件后，
//      不会被同一轮次的重复通知再次唤醒

use crate::io::interest::Interest;
use crate::io::ready::Ready;
use crate::loom::sync::atomic::AtomicUsize;
use crate::loom::sync::Mutex;
use crate::runtime::io::{Direction, ReadyEvent, Tick};
use crate::util::bit;
use crate::util::linked_list::{self, LinkedList};
use crate::util::WakeList;

use std::cell::UnsafeCell;
use std::future::Future;
use std::marker::PhantomPinned;
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::atomic::Ordering::{AcqRel, Acquire};
use std::task::{Context, Poll, Waker};

/// 存储在 I/O 驱动器资源 slab 中的就绪状态管理器。
///
/// 每个向 mio（底层 epoll/kqueue/IOCP）注册的 I/O 资源都对应一个此实例。
/// 它负责：
///   - 原子地记录资源当前的就绪位（readable/writable/closed）
///   - 维护等待就绪事件的任务 Waker 列表
///   - 在驱动器收到内核事件时唤醒相关任务
///
/// # 缓存行对齐（Cache Padding）
///
/// 此结构体被填充到与目标平台缓存行大小对齐，以避免"伪共享"（false sharing）。
/// 伪共享发生在两个不相关的数据恰好位于同一缓存行时，一个核心写入会导致
/// 另一个核心的缓存行失效，造成不必要的缓存同步开销。
///
/// 对齐规则来自 crossbeam-utils/src/cache_padded.rs：
///
/// Intel Sandy Bridge 起，空间预取器每次拉取两条 64 字节缓存行（共 128 字节），
/// 因此 x86_64 / aarch64 / powerpc64 需要对齐到 128 字节。
// Sources:
// - https://www.intel.com/content/dam/www/public/us/en/documents/manuals/64-ia-32-architectures-optimization-manual.pdf
// - https://github.com/facebook/folly/blob/1b5288e6eea6df074758f877c849b6e73bbb9fbb/folly/lang/Align.h#L107
//
// ARM big.LITTLE 架构的"大核"缓存行为 128 字节。
//
// Sources:
// - https://www.mono-project.com/news/2016/09/12/arm64-icache/
//
// powerpc64 缓存行为 128 字节。
//
// Sources:
// - https://github.com/golang/go/blob/3dd58676054223962cd915bb0934d1f9f489d4d2/src/internal/cpu/cpu_ppc64x.go#L9
#[cfg_attr(
    any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "powerpc64",
    ),
    repr(align(128))
)]
// arm, mips, mips64, sparc, and hexagon have 32-byte cache line size.
//
// Sources:
// - https://github.com/golang/go/blob/3dd58676054223962cd915bb0934d1f9f489d4d2/src/internal/cpu/cpu_arm.go#L7
// - https://github.com/golang/go/blob/3dd58676054223962cd915bb0934d1f9f489d4d2/src/internal/cpu/cpu_mips.go#L7
// - https://github.com/golang/go/blob/3dd58676054223962cd915bb0934d1f9f489d4d2/src/internal/cpu/cpu_mipsle.go#L7
// - https://github.com/golang/go/blob/3dd58676054223962cd915bb0934d1f9f489d4d2/src/internal/cpu/cpu_mips64x.go#L9
// - https://github.com/torvalds/linux/blob/3516bd729358a2a9b090c1905bd2a3fa926e24c6/arch/sparc/include/asm/cache.h#L17
// - https://github.com/torvalds/linux/blob/3516bd729358a2a9b090c1905bd2a3fa926e24c6/arch/hexagon/include/asm/cache.h#L12
#[cfg_attr(
    any(
        target_arch = "arm",
        target_arch = "mips",
        target_arch = "mips64",
        target_arch = "sparc",
        target_arch = "hexagon",
    ),
    repr(align(32))
)]
// m68k has 16-byte cache line size.
//
// Sources:
// - https://github.com/torvalds/linux/blob/3516bd729358a2a9b090c1905bd2a3fa926e24c6/arch/m68k/include/asm/cache.h#L9
#[cfg_attr(target_arch = "m68k", repr(align(16)))]
// s390x has 256-byte cache line size.
//
// Sources:
// - https://github.com/golang/go/blob/3dd58676054223962cd915bb0934d1f9f489d4d2/src/internal/cpu/cpu_s390x.go#L7
// - https://github.com/torvalds/linux/blob/3516bd729358a2a9b090c1905bd2a3fa926e24c6/arch/s390/include/asm/cache.h#L13
#[cfg_attr(target_arch = "s390x", repr(align(256)))]
// x86, riscv, wasm, and sparc64 have 64-byte cache line size.
//
// Sources:
// - https://github.com/golang/go/blob/dda2991c2ea0c5914714469c4defc2562a907230/src/internal/cpu/cpu_x86.go#L9
// - https://github.com/golang/go/blob/3dd58676054223962cd915bb0934d1f9f489d4d2/src/internal/cpu/cpu_wasm.go#L7
// - https://github.com/torvalds/linux/blob/3516bd729358a2a9b090c1905bd2a3fa926e24c6/arch/sparc/include/asm/cache.h#L19
// - https://github.com/torvalds/linux/blob/3516bd729358a2a9b090c1905bd2a3fa926e24c6/arch/riscv/include/asm/cache.h#L10
//
// All others are assumed to have 64-byte cache line size.
#[cfg_attr(
    not(any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "powerpc64",
        target_arch = "arm",
        target_arch = "mips",
        target_arch = "mips64",
        target_arch = "sparc",
        target_arch = "hexagon",
        target_arch = "m68k",
        target_arch = "s390x",
    )),
    repr(align(64))
)]
#[derive(Debug)]
pub(crate) struct ScheduledIo {
    /// 侵入式链表指针，用于将此 ScheduledIo 节点链入驱动器的资源链表。
    ///
    /// 使用 UnsafeCell 包裹是因为链表指针的修改需要绕过 Rust 的借用检查器——
    /// 侵入式链表的节点同时被链表和节点所有者持有引用，无法用安全 Rust 表达。
    pub(super) linked_list_pointers: UnsafeCell<linked_list::Pointers<Self>>,

    /// 将资源就绪状态和 I/O 驱动器最新 tick 打包存储在一个原子整数中。
    ///
    /// 位域布局（从低位到高位）：
    ///
    /// ```text
    /// | shutdown (1 bit) | driver tick (15 bits) | readiness (16 bits) |
    /// |------------------+-----------------------+---------------------|
    /// | bit 31           | bits 16..30           | bits 0..15          |
    /// ```
    ///
    /// - readiness（低 16 位）：各就绪标志位的集合，对应 `Ready` 类型中的位定义
    ///   （READABLE、WRITABLE、READ_CLOSED、WRITE_CLOSED 等）。
    /// - tick（中间 15 位）：驱动器事件轮次计数器，每次 `set_readiness(Tick::Set, ...)`
    ///   调用时自增（模 MAX_TICK 回绕）。任务在消费就绪事件后，通过 `clear_readiness`
    ///   传入当时的 tick 值来清除就绪位；若此时 tick 已变化，说明有新事件到来，
    ///   清除操作会被忽略，从而防止漏掉新事件（即"虚假清除"）。
    /// - shutdown（最高 1 位）：驱动器关闭标志，一旦置 1 永不清零。
    ///
    /// 使用单个原子整数而非多个字段，是为了保证 readiness 和 tick 的读写原子性，
    /// 避免任务读到"半更新"状态。
    readiness: AtomicUsize,

    /// 等待就绪事件的任务 Waker 集合，受互斥锁保护。
    ///
    /// 包含两类等待者：
    ///   1. `reader`/`writer`：专用于 `AsyncRead`/`AsyncWrite` trait 的快速路径 Waker 槽位
    ///   2. `list`：通用等待链表，供 `readiness().await` 使用，支持同时等待多种事件
    waiters: Mutex<Waiters>,
}

/// 等待链表的类型别名：以 `Waiter` 为节点、`Waiter` 本身为目标类型的侵入式双向链表。
type WaitList = LinkedList<Waiter, <Waiter as linked_list::Link>::Target>;

/// 受互斥锁保护的等待者集合。
///
/// 设计上将等待者分为两类，以优化常见的 `AsyncRead`/`AsyncWrite` 路径：
///   - `reader`/`writer`：每个方向只有一个 Waker 槽位，避免链表操作开销。
///     适用于同一时刻只有一个任务在等待读或写的场景（最常见情况）。
///   - `list`：通用侵入式链表，支持多个任务同时等待、或等待自定义 `Interest` 组合。
///     由 `readiness().await` 使用。
///
/// 并发安全性：所有字段的访问都必须持有外层 `Mutex` 锁。
/// `wake()` 方法在锁外调用 `Waker::wake()`，以避免在持锁时触发任务调度
/// 导致的潜在死锁（被唤醒的任务可能立即尝试获取同一把锁）。
#[derive(Debug, Default)]
struct Waiters {
    /// 通用等待链表，存储所有通过 `readiness().await` 注册的等待者。
    /// 链表节点直接内嵌在 `Waiter` 结构体中（侵入式），避免额外堆分配。
    list: WaitList,

    /// 专用于 `AsyncRead` trait 实现的 Waker 槽位。
    /// 由 `poll_readiness(Direction::Read, ...)` 写入，由 `wake()` 消费。
    reader: Option<Waker>,

    /// 专用于 `AsyncWrite` trait 实现的 Waker 槽位。
    /// 由 `poll_readiness(Direction::Write, ...)` 写入，由 `wake()` 消费。
    writer: Option<Waker>,
}

/// 链表中的单个等待节点，代表一个正在等待特定 I/O 就绪事件的任务。
///
/// 此结构体是侵入式链表的节点，其内存由 `Readiness` future 的 `waiter` 字段
/// 通过 `UnsafeCell` 持有，生命周期与 future 绑定。
///
/// # 固定性（Pinning）
///
/// `Waiter` 必须是 `!Unpin` 的（通过 `PhantomPinned` 实现），因为一旦节点
/// 被插入侵入式链表，其内存地址就不能再移动——链表的前后节点持有指向它的裸指针。
#[derive(Debug)]
struct Waiter {
    /// 侵入式链表的前后指针，由链表实现管理。
    /// 节点未插入链表时，这两个指针为 null。
    pointers: linked_list::Pointers<Waiter>,

    /// 等待此事件的任务的 Waker。
    /// - 初始为 `None`，在第一次 `poll` 时设置。
    /// - 被 `wake()` 取走（`take()`）并调用，之后变回 `None`。
    /// - 若任务被取消（`Readiness` future 被 drop），此字段随之释放。
    waker: Option<Waker>,

    /// 此等待者感兴趣的就绪事件集合（如 READABLE、WRITABLE 等）。
    /// 一旦设置后永不改变，因此在持锁和不持锁时都可以安全读取。
    interest: Interest,

    /// 标记此等待者是否已被 `wake()` 标记为就绪。
    /// 由 `wake()` 在持锁时置为 `true`，由 `Readiness::poll` 在持锁时读取。
    /// 这是 `wake()` 与 `poll` 之间的同步信号：避免 Waker 被唤醒后
    /// 再次 poll 时因 `waker` 已被 `take()` 而误判为未就绪。
    is_ready: bool,

    /// 零大小标记字段，使 `Waiter` 实现 `!Unpin`。
    /// 这是必要的，因为节点一旦插入侵入式链表就不能移动。
    _p: PhantomPinned,
}

generate_addr_of_methods! {
    impl<> Waiter {
        /// 返回 `pointers` 字段的裸指针，供侵入式链表实现使用。
        /// 这是 `linked_list::Link` trait 所要求的地址计算方法。
        unsafe fn addr_of_pointers(self: NonNull<Self>) -> NonNull<linked_list::Pointers<Waiter>> {
            &self.pointers
        }
    }
}

/// `readiness()` 方法返回的 Future，实现异步等待 I/O 就绪。
///
/// 此 Future 内嵌了一个 `Waiter` 节点（通过 `UnsafeCell`），在需要等待时
/// 将该节点插入 `ScheduledIo::waiters.list`，在就绪或被 drop 时从链表移除。
///
/// # 生命周期
///
/// `'a` 绑定到 `ScheduledIo` 的引用，确保 Future 不会比其等待的 I/O 资源活得更长。
///
/// # 固定性
///
/// 此 Future 是 `!Unpin` 的（因为内嵌的 `Waiter` 是 `!Unpin`），
/// 必须通过 `Pin<&mut Readiness>` 来 poll。
struct Readiness<'a> {
    /// 被等待的 I/O 资源的就绪状态管理器。
    scheduled_io: &'a ScheduledIo,

    /// 当前 Future 的状态机状态。
    state: State,

    /// 内嵌的等待节点，在 `State::Waiting` 阶段被插入 `waiters.list`。
    /// 使用 `UnsafeCell` 是因为需要在 `Pin<&mut Self>` 的约束下获取内部可变性。
    waiter: UnsafeCell<Waiter>,
}

/// `Readiness` Future 的状态机。
///
/// 状态转换：
/// ```text
///   Init ──(就绪)──→ Done
///     │
///     └──(未就绪，插入链表)──→ Waiting ──(被唤醒)──→ Done
/// ```
enum State {
    /// 初始状态：尚未检查就绪状态，也未插入等待链表。
    Init,
    /// 等待状态：已将 `waiter` 节点插入 `waiters.list`，正在等待被 `wake()` 唤醒。
    Waiting,
    /// 完成状态：已就绪（或驱动器已关闭），下次 poll 将返回 `Poll::Ready`。
    Done,
}

// `ScheduledIo::readiness`（`AtomicUsize`）的位域布局：
//
// | shutdown | driver tick | readiness |
// |----------+-------------+-----------|
// |   1 bit  |   15 bits   |  16 bits  |
//
// 三个位域从低位到高位依次排列，使用 `bit::Pack` 工具类型进行打包/解包操作。

/// 就绪状态位域：占用最低 16 位，存储 `Ready` 标志集合。
const READINESS: bit::Pack = bit::Pack::least_significant(16);

/// tick 位域：紧接 READINESS 之后的 15 位，存储驱动器事件轮次计数器。
/// 15 位可表示 0..=32767，回绕后重新从 0 开始（模 32768）。
const TICK: bit::Pack = READINESS.then(15);

/// shutdown 位域：最高 1 位，驱动器关闭标志。置 1 后永不清零。
const SHUTDOWN: bit::Pack = TICK.then(1);

// ===== impl ScheduledIo =====

impl Default for ScheduledIo {
    /// 创建一个初始状态的 `ScheduledIo`：就绪位全为 0，tick 为 0，无等待者。
    fn default() -> ScheduledIo {
        ScheduledIo {
            linked_list_pointers: UnsafeCell::new(linked_list::Pointers::new()),
            readiness: AtomicUsize::new(0),
            waiters: Mutex::new(Waiters::default()),
        }
    }
}

impl ScheduledIo {
    /// 返回此 `ScheduledIo` 对应的 mio Token。
    ///
    /// Token 由此结构体的内存地址编码而来（通过 `expose_provenance`），
    /// 用于在 mio 事件循环中将内核事件映射回对应的 `ScheduledIo` 实例。
    /// 这是一种"指针即 Token"的设计，避免了额外的 HashMap 查找开销。
    pub(crate) fn token(&self) -> mio::Token {
        mio::Token(super::EXPOSE_IO.expose_provenance(self))
    }

    /// 当 I/O 驱动器关闭时调用，将此 `ScheduledIo` 强制置为永久关闭状态。
    ///
    /// 操作步骤：
    ///   1. 原子地将 SHUTDOWN 位置 1（使用 `fetch_or` + AcqRel 内存序）
    ///   2. 唤醒所有等待者（传入 `Ready::ALL`，使所有 interest 都被满足）
    ///
    /// 关闭后，任何 `poll_readiness` 或 `readiness().await` 调用都会立即返回，
    /// 调用者需检查 `ReadyEvent::is_shutdown` 字段来感知关闭状态。
    pub(super) fn shutdown(&self) {
        let mask = SHUTDOWN.pack(1, 0);
        self.readiness.fetch_or(mask, AcqRel);
        self.wake(Ready::ALL);
    }

    /// 通过给定的闭包更新此 `ScheduledIo` 的就绪状态，返回更新前的就绪值。
    ///
    /// 此方法是 I/O 驱动器收到内核事件时的核心更新入口。
    ///
    /// # 参数
    /// - `tick_op`：tick 操作类型：
    ///   - `Tick::Set`：驱动器设置新事件，tick 自增（模 MAX_TICK 回绕）
    ///   - `Tick::Clear(t)`：任务消费事件后清除就绪位，仅当当前 tick == t 时才执行
    /// - `f`：接收当前 `Ready` 值，返回新 `Ready` 值的闭包
    ///
    /// # Tick 机制详解
    ///
    /// Tick 用于解决以下竞态问题：
    ///
    /// ```text
    /// 时序：
    ///   1. 驱动器设置 readable（tick=5）
    ///   2. 任务 A 读取到 readable，开始处理
    ///   3. 驱动器再次设置 readable（tick=6）← 新事件！
    ///   4. 任务 A 处理完毕，调用 clear_readiness(tick=5)
    ///      → 因为当前 tick=6 ≠ 5，清除被忽略 ✓
    ///      → 任务 A 下次 poll 时仍能看到新事件
    /// ```
    ///
    /// 若没有 tick 机制，步骤 4 会错误地清除步骤 3 设置的新事件，导致事件丢失。
    ///
    /// # 并发安全性
    ///
    /// 使用 `fetch_update`（AcqRel + Acquire）实现无锁 CAS 循环，
    /// 保证多线程并发更新时的原子性和内存可见性。
    pub(super) fn set_readiness(&self, tick_op: Tick, f: impl Fn(Ready) -> Ready) {
        let _ = self.readiness.fetch_update(AcqRel, Acquire, |curr| {
            // 驱动器已关闭时，只允许清除就绪位，不允许设置新事件。
            debug_assert!(SHUTDOWN.unpack(curr) == 0 || matches!(tick_op, Tick::Clear(_)));

            const MAX_TICK: usize = TICK.max_value() + 1;
            let tick = TICK.unpack(curr);

            let new_tick = match tick_op {
                // 用旧 tick 尝试清除就绪位，但当前 tick 已更新，说明有新事件到来，
                // 返回 None 放弃此次 CAS，保留新事件的就绪状态。
                Tick::Clear(t) if tick as u8 != t => return None,
                // tick 匹配，执行清除，tick 值保持不变。
                Tick::Clear(t) => t as usize,
                // 驱动器设置新事件，tick 自增（模 MAX_TICK 回绕，防止溢出）。
                Tick::Set => tick.wrapping_add(1) % MAX_TICK,
            };
            let ready = Ready::from_usize(READINESS.unpack(curr));
            // 将新 tick 和新就绪状态打包写回原子整数。
            Some(TICK.pack(new_tick, f(ready).as_usize()))
        });
    }

    /// 唤醒所有等待 `ready` 中任意就绪事件的任务。
    ///
    /// 此方法由 I/O 驱动器在调用 `set_readiness` 后调用，也在 `shutdown` 和
    /// `Drop` 时调用（传入 `Ready::ALL` 唤醒所有等待者）。
    ///
    /// # 锁外唤醒设计
    ///
    /// 唤醒任务（`Waker::wake()`）**必须**在释放锁之后执行，原因：
    ///   - 被唤醒的任务可能立即被调度执行，并尝试获取同一把 `waiters` 锁
    ///   - 若在持锁时唤醒，会导致死锁
    ///
    /// 因此，此方法使用栈上的 `WakeList`（固定容量数组）批量收集 Waker，
    /// 释放锁后再统一调用 `wake_all()`。
    ///
    /// # 分批唤醒
    ///
    /// 若等待者数量超过 `WakeList` 容量（32 个），则：
    ///   1. 填满 WakeList 后释放锁
    ///   2. 调用 `wake_all()` 唤醒这批任务
    ///   3. 重新获取锁，继续处理剩余等待者
    ///
    /// 这避免了在持锁期间调用 `wake()`，同时也避免了堆分配。
    pub(super) fn wake(&self, ready: Ready) {
        let mut wakers = WakeList::new();

        let mut waiters = self.waiters.lock();

        // 检查 AsyncRead 专用槽位：若有读就绪事件，取出并加入唤醒列表。
        if ready.is_readable() {
            if let Some(waker) = waiters.reader.take() {
                wakers.push(waker);
            }
        }

        // 检查 AsyncWrite 专用槽位：若有写就绪事件，取出并加入唤醒列表。
        if ready.is_writable() {
            if let Some(waker) = waiters.writer.take() {
                wakers.push(waker);
            }
        }

        // 遍历通用等待链表，找出所有 interest 被 ready 满足的等待者。
        'outer: loop {
            // `drain_filter` 从链表中移除满足条件的节点，并返回迭代器。
            let mut iter = waiters.list.drain_filter(|w| ready.satisfies(w.interest));

            while wakers.can_push() {
                match iter.next() {
                    Some(waiter) => {
                        // Safety: `drain_filter` 在持有 waiters 锁时从链表中摘出节点，
                        // 摘出的节点不再被链表访问，此处可独占修改其 waker/is_ready。
                        let waiter = unsafe { &mut *waiter.as_ptr() };

                        if let Some(waker) = waiter.waker.take() {
                            // 标记此等待者已就绪，供 `Readiness::poll` 在
                            // `State::Waiting` 分支中检测（持锁读取 `is_ready`）。
                            waiter.is_ready = true;
                            wakers.push(waker);
                        }
                    }
                    None => {
                        // 所有等待者都已处理完毕，退出外层循环。
                        break 'outer;
                    }
                }
            }

            // WakeList 已满，先释放锁再唤醒，避免持锁时调用 wake()。
            drop(waiters);

            wakers.wake_all();

            // 重新获取锁，继续处理剩余等待者。
            waiters = self.waiters.lock();
        }

        // 释放锁后，唤醒最后一批收集到的 Waker。
        drop(waiters);

        wakers.wake_all();
    }

    /// 读取当前就绪状态，返回与 `interest` 相交的 `ReadyEvent`。
    ///
    /// 此方法是非阻塞的快照读取，不注册任何 Waker。
    /// 主要供驱动器内部在处理事件前检查当前状态使用。
    pub(super) fn ready_event(&self, interest: Interest) -> ReadyEvent {
        let curr = self.readiness.load(Acquire);

        ReadyEvent {
            tick: TICK.unpack(curr) as u8,
            ready: interest.mask() & Ready::from_usize(READINESS.unpack(curr)),
            is_shutdown: SHUTDOWN.unpack(curr) != 0,
        }
    }

    /// 以同步 poll 方式检查指定方向（读/写）的就绪状态。
    ///
    /// 此方法专为 `AsyncRead` 和 `AsyncWrite` trait 的 `poll_read`/`poll_write`
    /// 方法设计——这些方法无法使用 `async fn`，只能通过 `poll` 接口实现。
    /// 它使用 `waiters.reader`/`waiters.writer` 专用槽位，而非通用链表。
    ///
    /// # 并发安全性（检查-注册-再检查 模式）
    ///
    /// 为避免以下竞态：
    /// ```text
    ///   1. 任务读取 readiness，发现未就绪
    ///   2. 驱动器设置 readiness（此时任务尚未注册 Waker）
    ///   3. 任务注册 Waker（但驱动器已经错过了唤醒时机）
    ///   → 任务永远不会被唤醒！
    /// ```
    ///
    /// 此方法采用"检查-注册-再检查"模式：
    ///   1. 无锁读取 readiness（快速路径）
    ///   2. 若未就绪，获取锁并注册 Waker
    ///   3. 持锁时再次读取 readiness（消除上述竞态窗口）
    ///   4. 若仍未就绪，返回 `Poll::Pending`
    ///
    /// 步骤 3 保证：若驱动器在步骤 1 和步骤 2 之间设置了就绪状态，
    /// 步骤 3 一定能读到，从而正确返回 `Poll::Ready`。
    pub(super) fn poll_readiness(
        &self,
        cx: &mut Context<'_>,
        direction: Direction,
    ) -> Poll<ReadyEvent> {
        // 步骤 1：无锁快速路径——若已就绪或已关闭，直接返回。
        let curr = self.readiness.load(Acquire);

        let ready = direction.mask() & Ready::from_usize(READINESS.unpack(curr));
        let is_shutdown = SHUTDOWN.unpack(curr) != 0;

        if ready.is_empty() && !is_shutdown {
            // 步骤 2：未就绪，获取锁并注册 Waker。
            let mut waiters = self.waiters.lock();
            let waker = match direction {
                Direction::Read => &mut waiters.reader,
                Direction::Write => &mut waiters.writer,
            };

            // 若已有相同任务的 Waker，使用 clone_from 原地更新（避免不必要的克隆）。
            // 若没有，则克隆当前任务的 Waker 并存储。
            match waker {
                Some(waker) => waker.clone_from(cx.waker()),
                None => *waker = Some(cx.waker().clone()),
            }

            // 步骤 3：持锁时再次读取 readiness，消除竞态窗口。
            // 若驱动器在步骤 1 和步骤 2 之间设置了就绪状态，此处能读到。
            let curr = self.readiness.load(Acquire);
            let ready = direction.mask() & Ready::from_usize(READINESS.unpack(curr));
            let is_shutdown = SHUTDOWN.unpack(curr) != 0;
            if is_shutdown {
                // 驱动器已关闭，返回整个方向的掩码作为就绪集合。
                Poll::Ready(ReadyEvent {
                    tick: TICK.unpack(curr) as u8,
                    ready: direction.mask(),
                    is_shutdown,
                })
            } else if ready.is_empty() {
                // 步骤 4：仍未就绪，Waker 已注册，等待驱动器唤醒。
                Poll::Pending
            } else {
                // 在注册 Waker 的过程中就绪了，直接返回。
                Poll::Ready(ReadyEvent {
                    tick: TICK.unpack(curr) as u8,
                    ready,
                    is_shutdown,
                })
            }
        } else {
            // 快速路径：已就绪或已关闭，无需注册 Waker。
            Poll::Ready(ReadyEvent {
                tick: TICK.unpack(curr) as u8,
                ready,
                is_shutdown,
            })
        }
    }

    /// 消费（清除）指定事件对应的就绪位。
    ///
    /// 任务在成功处理一次 I/O 操作后（如 `read()` 返回 `WouldBlock`），
    /// 应调用此方法清除对应的就绪位，以便下次 I/O 操作前重新等待驱动器通知。
    ///
    /// # 注意：closed 状态不会被清除
    ///
    /// `READ_CLOSED` 和 `WRITE_CLOSED` 是终态，一旦设置就不应被清除，
    /// 因为连接关闭是不可逆的。
    ///
    /// # Tick 保护
    ///
    /// 通过传入 `event.tick`（即读取就绪状态时的 tick 值），
    /// 若驱动器在此期间设置了新事件（tick 已变化），清除操作会被忽略，
    /// 确保新事件不会被漏掉。
    pub(crate) fn clear_readiness(&self, event: ReadyEvent) {
        // 构造需要清除的掩码，排除 closed 状态（closed 是终态，不可清除）。
        let mask_no_closed = event.ready - Ready::READ_CLOSED - Ready::WRITE_CLOSED;
        self.set_readiness(Tick::Clear(event.tick), |curr| curr - mask_no_closed);
    }

    /// 清除 `reader` 和 `writer` 专用 Waker 槽位。
    ///
    /// 当 I/O 资源被注销或重置时调用，防止已失效的 Waker 被错误唤醒。
    pub(crate) fn clear_wakers(&self) {
        let mut waiters = self.waiters.lock();
        waiters.reader.take();
        waiters.writer.take();
    }
}

impl Drop for ScheduledIo {
    /// 当 `ScheduledIo` 被销毁时，唤醒所有等待者。
    ///
    /// 这确保了当 I/O 资源被注销时，所有正在等待的任务都能被唤醒，
    /// 而不是永远挂起。被唤醒的任务应检查 `ReadyEvent::is_shutdown` 或
    /// 尝试 I/O 操作时收到错误，从而感知资源已销毁。
    fn drop(&mut self) {
        self.wake(Ready::ALL);
    }
}

/// # 安全性
///
/// `ScheduledIo` 可以安全地跨线程发送（`Send`）和共享（`Sync`）：
///   - `readiness` 字段是原子类型，天然线程安全
///   - `waiters` 字段受 `Mutex` 保护
///   - `linked_list_pointers` 字段通过 `UnsafeCell` 提供内部可变性，
///     其访问受到外层 slab 的同步机制保护
unsafe impl Send for ScheduledIo {}
unsafe impl Sync for ScheduledIo {}

impl ScheduledIo {
    /// 异步等待此 I/O 资源满足指定的 `interest`，返回就绪事件。
    ///
    /// 与 `poll_readiness` 不同，此方法使用通用等待链表（而非专用读/写槽位），
    /// 支持同时等待多种 interest 组合，也支持多个任务并发等待同一资源。
    ///
    /// 返回的 `ReadyEvent` 包含：
    ///   - `ready`：与 `interest` 相交的就绪位集合（可能为空，若驱动器已关闭）
    ///   - `tick`：当前 tick 值，用于后续 `clear_readiness` 调用
    ///   - `is_shutdown`：驱动器是否已关闭
    pub(crate) async fn readiness(&self, interest: Interest) -> ReadyEvent {
        self.readiness_fut(interest).await
    }

    /// 创建 `Readiness` Future 的辅助方法。
    ///
    /// 单独提取为一个函数，是为了避免借用检查器误认为 `UnsafeCell` 的借用
    /// 跨越了 `await` 边界（这在 Rust 的借用检查规则下是不允许的）。
    /// 将 Future 的构造与 `.await` 分离，使借用检查器能正确分析生命周期。
    fn readiness_fut(&self, interest: Interest) -> Readiness<'_> {
        Readiness {
            scheduled_io: self,
            state: State::Init,
            waiter: UnsafeCell::new(Waiter {
                pointers: linked_list::Pointers::new(),
                waker: None,
                is_ready: false,
                interest,
                _p: PhantomPinned,
            }),
        }
    }
}

/// `Waiter` 实现侵入式链表节点接口。
///
/// `linked_list::Link` trait 要求提供三个方法，用于链表的插入、删除和遍历：
///   - `as_raw`：将 Handle（`NonNull<Waiter>`）转换为裸指针
///   - `from_raw`：将裸指针转换回 Handle
///   - `pointers`：返回节点内嵌的链表指针字段的地址
///
/// 由于 `Waiter` 的 Handle 类型就是 `NonNull<Waiter>` 本身（而非 `Box<Waiter>`
/// 等拥有所有权的类型），这三个方法都是简单的指针传递，不涉及内存分配。
unsafe impl linked_list::Link for Waiter {
    type Handle = NonNull<Waiter>;
    type Target = Waiter;

    /// 将 Handle 转换为裸指针（此处 Handle 本身就是裸指针，直接解引用）。
    fn as_raw(handle: &NonNull<Waiter>) -> NonNull<Waiter> {
        *handle
    }

    /// 将裸指针转换回 Handle（直接返回，无需额外操作）。
    unsafe fn from_raw(ptr: NonNull<Waiter>) -> NonNull<Waiter> {
        ptr
    }

    /// 返回节点内嵌的 `pointers` 字段的地址，供链表实现读写前后指针。
    unsafe fn pointers(target: NonNull<Waiter>) -> NonNull<linked_list::Pointers<Waiter>> {
        unsafe { Waiter::addr_of_pointers(target) }
    }
}

// ===== impl Readiness =====

impl Future for Readiness<'_> {
    type Output = ReadyEvent;

    /// `Readiness` Future 的核心 poll 实现，驱动三态状态机。
    ///
    /// # 状态机流转
    ///
    /// ```text
    /// Init ──(乐观检查就绪)──→ Done（直接返回 Ready）
    ///   │
    ///   └──(未就绪)──→ 获取锁 ──(持锁检查就绪)──→ Done（返回 Ready）
    ///                    │
    ///                    └──(仍未就绪)──→ 注册 Waker，插入链表 ──→ Waiting（返回 Pending）
    ///
    /// Waiting ──(持锁检查 is_ready)──→ Done（继续循环，进入 Done 分支）
    ///              │
    ///              └──(未就绪)──→ 更新 Waker ──→ Waiting（返回 Pending）
    ///
    /// Done ──→ 读取最新 readiness ──→ 返回 Ready
    /// ```
    ///
    /// # 内存序选择
    ///
    /// `State::Init` 分支使用 `SeqCst`（全序）而非 `Acquire`，
    /// 是为了与 `wake()` 中的 `Mutex` 释放操作建立全局顺序，
    /// 防止在无锁快速路径上错过驱动器刚设置的就绪状态。
    /// `State::Done` 分支使用 `Acquire` 即可，因为此时已通过锁同步过。
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        use std::sync::atomic::Ordering::SeqCst;

        // 安全地从 Pin<&mut Self> 中提取字段引用。
        // Safety: `Self` 是 `!Unpin` 的（因为内嵌的 `Waiter` 含 `PhantomPinned`），
        // 使用 `get_unchecked_mut` 是安全的，因为我们不会移动 self 的内容。
        //
        // 虽然可以用 `pin_project!` 宏消除此 unsafe 块，但由于此函数中
        // 已有其他 unsafe 块，引入宏反而会增加代码复杂度，故直接使用 unsafe。
        let (scheduled_io, state, waiter) = {
            let me = unsafe { self.get_unchecked_mut() };
            (me.scheduled_io, &mut me.state, &me.waiter)
        };

        loop {
            match *state {
                State::Init => {
                    // ── 乐观快速路径：无锁检查当前就绪状态 ──
                    // 使用 SeqCst 确保与其他线程的原子操作建立全局顺序，
                    // 防止在注册 Waker 前错过驱动器已设置的就绪状态。
                    let curr = scheduled_io.readiness.load(SeqCst);
                    let is_shutdown = SHUTDOWN.unpack(curr) != 0;

                    // Safety: `waiter.interest` 在初始化后永不改变，
                    // 因此无需持锁即可安全读取。
                    let interest = unsafe { (*waiter.get()).interest };
                    let ready = Ready::from_usize(READINESS.unpack(curr)).intersection(interest);

                    if !ready.is_empty() || is_shutdown {
                        // 乐观检查命中：资源已就绪或驱动器已关闭，直接返回。
                        let tick = TICK.unpack(curr) as u8;
                        *state = State::Done;
                        return Poll::Ready(ReadyEvent {
                            tick,
                            ready,
                            is_shutdown,
                        });
                    }

                    // ── 慢速路径：获取锁并再次检查（消除竞态窗口）──
                    // 在获取锁之前，驱动器可能已经设置了就绪状态并调用了 wake()。
                    // 若我们先注册 Waker 再检查，可能会错过这次通知。
                    // 因此：先获取锁，再检查，再注册 Waker，保证原子性。
                    let mut waiters = scheduled_io.waiters.lock();

                    // 持锁后再次读取，确保看到最新状态。
                    let curr = scheduled_io.readiness.load(SeqCst);
                    let mut ready = Ready::from_usize(READINESS.unpack(curr));
                    let is_shutdown = SHUTDOWN.unpack(curr) != 0;

                    if is_shutdown {
                        // 驱动器已关闭，将所有位视为就绪，确保等待者能被唤醒。
                        ready = Ready::ALL;
                    }

                    let ready = ready.intersection(interest);

                    if !ready.is_empty() || is_shutdown {
                        // 持锁检查命中：在获取锁的过程中就绪了，直接返回。
                        let tick = TICK.unpack(curr) as u8;
                        *state = State::Done;
                        return Poll::Ready(ReadyEvent {
                            tick,
                            ready,
                            is_shutdown,
                        });
                    }

                    // ── 注册 Waker 并插入等待链表 ──
                    // 持锁后确认未就绪，现在安全地注册 Waker 并插入链表。
                    // Safety: 此时 `waiter` 尚未插入链表，我们对其有独占访问权。
                    // Mutex 保证此修改对其他获取同一锁的线程可见。
                    let waker = unsafe { &mut (*waiter.get()).waker };
                    let old = waker.replace(cx.waker().clone());
                    debug_assert!(old.is_none(), "waker should be None at the first poll");

                    // 将 waiter 节点插入链表头部。
                    // Safety: `UnsafeCell::get()` 返回的指针永不为 null。
                    waiters
                        .list
                        .push_front(unsafe { NonNull::new_unchecked(waiter.get()) });
                    *state = State::Waiting;
                    // 注意：此处不返回 Pending，而是继续循环进入 Waiting 分支。
                    // 这是为了处理极端情况：在插入链表后、返回 Pending 前，
                    // 驱动器可能已经调用了 wake() 并设置了 is_ready。
                    // 但实际上，由于我们仍持有锁，wake() 无法并发执行，
                    // 所以此处直接 fall-through 到 Waiting 分支是安全的。
                }
                State::Waiting => {
                    // ── 等待状态：检查是否已被唤醒 ──
                    // 此状态意味着 `waiter` 节点已在链表中，受 `waiters` 锁保护。
                    // 必须持锁才能安全访问 `waiter` 的字段（`is_ready`、`waker`）。

                    let waiters = scheduled_io.waiters.lock();

                    // Safety: 持锁后，我们对 `waiter` 有独占访问权。
                    // `ScheduledIo::wake()` 也需要持同一把锁才能访问 `waiter`，
                    // 因此不存在并发访问。
                    let w = unsafe { &mut *waiter.get() };

                    if w.is_ready {
                        // `wake()` 已将 `is_ready` 置为 true，说明我们的 Waker
                        // 已被调用，任务被重新调度到此处。转入 Done 状态。
                        *state = State::Done;
                    } else {
                        // 虚假唤醒（spurious wakeup）或任务被取消后重新 poll：
                        // 更新 Waker（任务可能已迁移到不同的执行器线程），
                        // 继续等待。
                        w.waker.as_mut().unwrap().clone_from(cx.waker());
                        return Poll::Pending;
                    }

                    // 显式 drop 锁，清晰标示临界区的结束边界。
                    // 持锁是访问 `waiter` 字段的前提，显式 drop 有助于
                    // 代码审查者理解临界区范围。
                    drop(waiters);
                    // 注意：此处不返回，继续循环进入 Done 分支读取最终就绪状态。
                }
                State::Done => {
                    // ── 完成状态：读取最终就绪状态并返回 ──
                    // 此时 `waiter` 已从链表中移除（由 `wake()` 的 `drain_filter` 完成），
                    // 不再被其他线程访问，无需持锁。
                    let curr = scheduled_io.readiness.load(Acquire);
                    let is_shutdown = SHUTDOWN.unpack(curr) != 0;

                    // 返回的 tick 可能比唤醒我们的事件更新（驱动器可能在唤醒后
                    // 又设置了新事件）。这是允许的，因为 Future 尚未返回 Ready，
                    // 调用者还没有机会消费旧事件，所以返回更新的 tick 是安全的。
                    let tick = TICK.unpack(curr) as u8;

                    // Safety: 无需持锁，原因：
                    //   1. `State::Done` 意味着 `waiter` 已不在链表中，
                    //      不存在并发访问（`wake()` 只在持锁时访问链表节点）。
                    //   2. `waiter.interest` 永不改变，读取无副作用，
                    //      无需通过锁同步。
                    let interest = unsafe { (*waiter.get()).interest };
                    // 就绪状态可能在我们被唤醒后又被清除（例如另一个任务调用了
                    // `clear_readiness`），此时返回空的 ready 集合是允许的——
                    // 调用者（`AsyncRead`/`AsyncWrite` 实现）会重新 poll，
                    // 进入新一轮等待。
                    let ready = Ready::from_usize(READINESS.unpack(curr)).intersection(interest);

                    return Poll::Ready(ReadyEvent {
                        tick,
                        ready,
                        is_shutdown,
                    });
                }
            }
        }
    }
}

impl Drop for Readiness<'_> {
    /// 当 `Readiness` Future 被 drop 时，从等待链表中移除 `waiter` 节点。
    ///
    /// 这处理了 Future 被取消（cancel）的情况：
    ///   - 若 Future 在 `State::Waiting` 时被 drop，`waiter` 节点仍在链表中，
    ///     必须将其移除，否则链表会持有悬空指针（`waiter` 的内存已释放）。
    ///   - 若 Future 在 `State::Init` 或 `State::Done` 时被 drop，
    ///     `waiter` 不在链表中，`remove` 操作是幂等的（安全的空操作）。
    ///
    /// # 并发安全性
    ///
    /// 必须持锁才能安全地从链表中移除节点，因为 `wake()` 也在持锁时
    /// 遍历和修改链表。
    fn drop(&mut self) {
        let mut waiters = self.scheduled_io.waiters.lock();

        // Safety: `waiter` 只会被存储在 `waiters.list` 中（或不在任何链表中），
        // 持锁后可以安全地调用 `remove`。
        // 若节点不在链表中，`remove` 是幂等的。
        unsafe {
            waiters
                .list
                .remove(NonNull::new_unchecked(self.waiter.get()))
        };
    }
}

/// # 安全性
///
/// `Readiness` 可以安全地跨线程发送（`Send`）和共享（`Sync`）：
///   - 内部的 `ScheduledIo` 引用是 `Send + Sync` 的
///   - `waiter` 字段通过 `UnsafeCell` 提供内部可变性，
///     其并发访问受 `ScheduledIo::waiters` 互斥锁保护
///   - 状态机的推进（`poll`）是单线程的（由执行器保证），
///     但 `wake()` 可能从其他线程调用，通过锁协调
unsafe impl Send for Readiness<'_> {}
unsafe impl Sync for Readiness<'_> {}
