// # 任务核心数据结构模块
//
// 本文件定义 Tokio 任务在堆上的真实内存形态。运行时中的 `RawTask`、`Task`、
// `Notified`、`JoinHandle` 等句柄最终都只是从不同角度持有同一块 `Cell<T, S>`
// 内存，并通过 `Header` 指针、引用计数和状态位来协调访问。
//
// ## 核心职责
//
// 1. 描述任务内存布局：`Header`、`Core`、`Trailer` 在同一个 `Cell` 中顺序存放。
// 2. 支持类型擦除：调度器大量持有 `Header` 指针，通过 `Vtable` 找回具体操作。
// 3. 支持并发访问：`State` 位域和若干 `UnsafeCell` 字段共同实现访问协议。
//
// # 安全性说明
//
// 本模块中的函数对 task 模块私有。很多函数虽然没有标成 `unsafe fn`，但只有在
// 调用者已经满足任务状态机的访问协议时才是安全的。典型例子是访问 `stage`：
// 只有持有 `RUNNING` 状态位，或者任务已经 `COMPLETE` 且 JoinHandle 拥有输出时，
// 才允许读写 Future 或输出结果。
//
// 因此，调用本文件中的函数前，需要同时理解：
// - `state.rs` 中的任务状态位和引用计数协议；
// - `mod.rs` 模块文档中的字段访问规则；
// - `raw.rs` 中 `Vtable` 记录的字段偏移量。

// 本模块允许大量 unsafe 操作，因为这是底层任务管理的核心。
// TODO: 在 MSRV 升级到 1.81.0 后替换为 `#[expect(unsafe_op_in_unsafe_fn)]`
#![allow(unsafe_op_in_unsafe_fn)]

use crate::future::Future;
use crate::loom::cell::UnsafeCell;
use crate::runtime::context;
use crate::runtime::task::raw::{self, Vtable};
use crate::runtime::task::state::State;
use crate::runtime::task::{Id, Schedule, TaskHarnessScheduleHooks};
use crate::util::linked_list;

use std::num::NonZeroU64;
#[cfg(tokio_unstable)]
use std::panic::Location;
use std::pin::Pin;
use std::ptr::NonNull;
use std::task::{Context, Poll, Waker};

/// 任务单元（Cell）：一个 Tokio 任务在堆上的完整存储单元。
///
/// `Cell<T, S>` 是任务对象真正被 `Box` 分配出来的类型：
///
/// - `T` 是用户提交的 `Future` 类型。
/// - `S` 是调度器句柄类型，实现 `Schedule`，用于把任务重新放回运行队列。
///
/// 任务创建后通常会被类型擦除为 `RawTask`。类型擦除后的句柄只保存指向
/// `Header` 的指针，而不是保存 `Cell<T, S>` 的完整类型。后续需要 poll、
/// 释放内存、读取输出等操作时，再通过 `Header::vtable` 中的函数指针恢复
/// 对应的泛型实现。
///
/// ## 内存布局
///
/// ```text
/// [Header][padding][Core<T, S>][padding][Trailer]
/// ```
///
/// 关键约束：`Header` 必须是第一个字段，因为任务结构体会同时被
/// `*mut Cell<T, S>` 和 `*mut Header` 引用（两者指向同一地址）。
/// `RawTask::new` 会把 `Box<Cell<T, S>>` 转成裸指针后直接 cast 为
/// `*mut Header`。如果 `Header` 不是第一个字段，这个转换会立刻变成未定义行为。
///
/// 另一个重要约束：本结构体的布局必须和 `raw.rs` 中计算偏移量的 const fn 保持
/// 完全一致。`Header::get_trailer`、`Header::get_scheduler`、`Header::get_id_ptr`
/// 等函数都依赖这些偏移量从 `Header` 指针反推出其它字段地址。
///
/// ## 对齐策略
///
/// - `x86_64`/`aarch64`/`powerpc64`：128 字节。
/// - `arm`/`mips`/`sparc`/`hexagon`：32 字节。
/// - `m68k`：16 字节。
/// - `s390x`：256 字节。
/// - 其他架构：64 字节。
///
/// 这些规则来自 `crossbeam-utils::CachePadded` 的做法。这里保留按架构区分的
/// `repr(align(N))`，是为了让相邻任务对象尽量不要落在同一缓存行中，降低多线程调度时
/// 因写 `Header::state`、队列指针等热字段产生的伪共享。
#[cfg_attr(
    any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "powerpc64",
    ),
    repr(align(128))
)]
// x86_64: Intel Sandy Bridge 之后的空间预取器会一次拉取成对的 64 字节缓存行，
// 因此这里按 128 字节对齐；aarch64 的 big.LITTLE 大核和 powerpc64 也可能有
// 128 字节缓存行。
//
// 资料来源：
// - https://www.intel.com/content/dam/www/public/us/en/documents/manuals/64-ia-32-architectures-optimization-manual.pdf
// - https://github.com/facebook/folly/blob/1b5288e6eea6df074758f877c849b6e73bbb9fbb/folly/lang/Align.h#L107
// - https://www.mono-project.com/news/2016/09/12/arm64-icache/
// - https://github.com/golang/go/blob/3dd58676054223962cd915bb0934d1f9f489d4d2/src/internal/cpu/cpu_ppc64x.go#L9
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
// arm、mips、mips64、sparc、hexagon 使用 32 字节缓存行大小。
//
// 资料来源：
// - https://github.com/golang/go/blob/3dd58676054223962cd915bb0934d1f9f489d4d2/src/internal/cpu/cpu_arm.go#L7
// - https://github.com/golang/go/blob/3dd58676054223962cd915bb0934d1f9f489d4d2/src/internal/cpu/cpu_mips.go#L7
// - https://github.com/golang/go/blob/3dd58676054223962cd915bb0934d1f9f489d4d2/src/internal/cpu/cpu_mipsle.go#L7
// - https://github.com/golang/go/blob/3dd58676054223962cd915bb0934d1f9f489d4d2/src/internal/cpu/cpu_mips64x.go#L9
// - https://github.com/torvalds/linux/blob/3516bd729358a2a9b090c1905bd2a3fa926e24c6/arch/sparc/include/asm/cache.h#L17
// - https://github.com/torvalds/linux/blob/3516bd729358a2a9b090c1905bd2a3fa926e24c6/arch/hexagon/include/asm/cache.h#L12
#[cfg_attr(target_arch = "m68k", repr(align(16)))]
// m68k 使用 16 字节缓存行大小。
//
// 资料来源：
// - https://github.com/torvalds/linux/blob/3516bd729358a2a9b090c1905bd2a3fa926e24c6/arch/m68k/include/asm/cache.h#L9
#[cfg_attr(target_arch = "s390x", repr(align(256)))]
// s390x 使用 256 字节缓存行大小。
//
// 资料来源：
// - https://github.com/golang/go/blob/3dd58676054223962cd915bb0934d1f9f489d4d2/src/internal/cpu/cpu_s390x.go#L7
// - https://github.com/torvalds/linux/blob/3516bd729358a2a9b090c1905bd2a3fa926e24c6/arch/s390/include/asm/cache.h#L13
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
// x86、riscv、wasm、sparc64 通常使用 64 字节缓存行。未特别列出的架构也按
// 64 字节处理。
//
// 资料来源：
// - https://github.com/golang/go/blob/dda2991c2ea0c5914714469c4defc2562a907230/src/internal/cpu/cpu_x86.go#L9
// - https://github.com/golang/go/blob/3dd58676054223962cd915bb0934d1f9f489d4d2/src/internal/cpu/cpu_wasm.go#L7
// - https://github.com/torvalds/linux/blob/3516bd729358a2a9b090c1905bd2a3fa926e24c6/arch/sparc/include/asm/cache.h#L19
// - https://github.com/torvalds/linux/blob/3516bd729358a2a9b090c1905bd2a3fa926e24c6/arch/riscv/include/asm/cache.h#L10
#[repr(C)]
pub(super) struct Cell<T: Future, S> {
    /// 热数据：任务状态、队列指针、vtable 等频繁访问的数据。
    ///
    /// `header` 放在第一个字段还有两个实际效果：
    ///
    /// 1. `Cell<T, S>` 指针可以零偏移 cast 成 `Header` 指针。
    /// 2. 调度器只需要持有 `Header` 指针即可执行大部分通用操作。
    ///
    /// 这里的字段会在唤醒、入队、出队、poll、完成、drop 引用等热路径上频繁读取。
    pub(super) header: Header,

    /// 核心数据：调度器引用、任务 ID、Future 或输出结果。
    ///
    /// `Core` 保存与具体 `T`、`S` 类型相关的内容。调度器热路径通常只处理
    /// `Header`，真正进入 poll 或读取输出时才通过 vtable 恢复到 `Core<T, S>`。
    pub(super) core: Core<T, S>,

    /// 冷数据：链表指针、join waker、hooks 等低频访问的数据。
    ///
    /// 这些字段一般只在任务注册到 OwnedTasks、JoinHandle 注册 waker、任务完成或
    /// 调度器关闭时访问。把它们放在 `Core` 之后，可以减少热路径把冷字段带入缓存的
    /// 概率。
    pub(super) trailer: Trailer,
}

/// `Future` 执行阶段的包装器。
///
/// `Stage<T>` 会在多个逻辑所有者之间转换：
///
/// - 任务运行时持有 `Running(T)` 并 poll `Future`。
/// - `Future` 完成后，运行时写入 `Finished(Result<T::Output>)`。
/// - `JoinHandle` 读取输出后，状态变成 `Consumed`。
///
/// 这些转换需要在只持有共享引用 `&Core` 的情况下发生，因此内部使用 `UnsafeCell`。
/// `UnsafeCell` 本身不提供同步；真正的互斥来自 `State` 中的 `RUNNING`、`COMPLETE`、
/// `JOIN_INTEREST` 和 `JOIN_WAKER` 等状态位。也就是说，调用者必须先通过状态机拿到
/// 对 `stage` 的访问权，才可以调用 `with_mut`。
pub(super) struct CoreStage<T: Future> {
    stage: UnsafeCell<Stage<T>>,
}

/// 任务核心（Core）：与具体 Future 和调度器类型绑定的数据。
///
/// `Core<T, S>` 是任务真正执行时必须访问的部分。它包含：
///
/// - 调度器句柄 `S`，用于唤醒后重新入队、完成后释放任务。
/// - 任务 ID，用于 `JoinError`、task id 上下文和调试输出。
/// - 可选的 spawn 源码位置，用于 unstable 的任务元数据。
/// - `stage`，即 `Future` 本体或 `Future` 的输出。
///
/// 任务在调度队列中通常被保存为类型擦除的 `Header` 指针。只有通过 vtable 中的
/// `poll::<T, S>`、`try_read_output::<T, S>` 等函数进入具体实现后，才会把指针还原成
/// `Cell<T, S>` 并访问这个 `Core`。
///
/// ## 内存布局
///
/// ```text
/// [scheduler: S][task_id: Id][spawned_at (unstable)][stage: CoreStage<T>]
/// ```
///
/// scheduler 是第一个字段，因此其偏移量与 Core 本身相同（用于 vtable 中的
/// scheduler_offset）。修改本结构体的字段顺序时，必须同步检查 `raw.rs` 中的偏移量
/// 计算和 debug 断言。
#[repr(C)]
pub(super) struct Core<T: Future, S> {
    /// 驱动此 Future 的调度器。
    ///
    /// `S` 实现 `Schedule`，是任务回到运行时的桥：
    ///
    /// - waker 被唤醒时，最终调用 `Schedule::schedule` 或 `yield_now` 重新入队。
    /// - 任务完成时，调用 `Schedule::release` 从 `OwnedTasks` 中释放任务。
    /// - `poll` 发生未处理 panic 时，调用 `Schedule::unhandled_panic` 通知调度器。
    ///
    /// 这个字段必须是 `Core` 的第一个字段，因为 `Header::get_scheduler` 依赖
    /// `scheduler_offset` 直接从 `Header` 指针定位它。
    pub(super) scheduler: S,

    /// 任务 ID。
    ///
    /// 该 ID 用于：
    ///
    /// - 填充 `JoinError`，让取消或 panic 可以关联到具体任务。
    /// - `tokio::task::id()` / `try_id()` 读取当前正在 `poll` 或 drop 的任务。
    /// - `JoinHandle::id()` 和调试输出。
    ///
    /// `Core::poll` 和 `Core::set_stage` 会通过 `TaskIdGuard` 临时把它写入运行时上下文。
    pub(super) task_id: Id,

    /// 任务 spawn 时的源码位置。
    ///
    /// 仅在 `tokio_unstable` 下存在，用于构造传给任务运行时 hooks 的 `TaskMeta`。
    /// 它是 `&'static Location<'static>`，因此任务生命周期内只需要复制引用，不涉及
    /// 额外所有权管理。
    #[cfg(tokio_unstable)]
    pub(super) spawned_at: &'static Location<'static>,

    /// `Future` 或输出结果。
    ///
    /// 这是任务的数据载荷，具体内容由 `Stage<T>` 表示：
    ///
    /// - `Running(T)`：`Future` 尚未完成。
    /// - `Finished(Result<T::Output>)`：`Future` 已完成或 panic/取消结果已写入。
    /// - `Consumed`：`Future` 或输出已经被丢弃/取走。
    ///
    /// 访问该字段时必须遵守 `State` 协议。正常 `poll` 和取消通过 `RUNNING` 位获得互斥；
    /// 任务完成后，输出的读取权转移给 `JoinHandle`。
    pub(super) stage: CoreStage<T>,
}

/// 任务头部（Header）：类型擦除后仍然可见的热数据。
///
/// `Header` 是 Tokio 任务系统的“公共前缀”。绝大多数句柄只需要保存一个
/// `NonNull<Header>`：
///
/// - `RawTask` 直接包装 `Header` 指针。
/// - waker 可以通过 `Header` 指针唤醒任务。
/// - 调度队列可以通过 `Header::queue_next` 串起任务。
/// - 需要进入具体类型逻辑时，再通过 `Header::vtable` 调用对应函数。
///
/// 因为 `Header` 处在热路径上，它必须尽量小。文件底部的 `header_lte_cache_line`
/// 测试会限制其大小，避免无意中把冷数据塞进热缓存行。
///
/// 对外公开（crate 级别），因为调度器池也需要访问。
#[repr(C)]
pub(crate) struct Header {
    /// 任务状态。
    ///
    /// `State` 内部是一个原子整数，同时编码：
    ///
    /// - 生命周期位：`RUNNING`、`COMPLETE`。
    /// - 调度位：`NOTIFIED`。
    /// - `JoinHandle` 相关位：`JOIN_INTEREST`、`JOIN_WAKER`。
    /// - 取消位：`CANCELLED`。
    /// - 引用计数。
    ///
    /// 本文件中所有 `UnsafeCell` 字段的安全访问最终都依赖这些状态位建立互斥或共享读
    /// 协议。
    pub(super) state: State,

    /// 注入队列中的 next 指针。
    ///
    /// 多线程调度器会把已通知任务放入注入队列或本地队列。`queue_next` 是无锁单链表
    /// 的 next 指针。字段使用 `UnsafeCell`，因为队列操作通常只持有 `Header` 的共享
    /// 引用。
    ///
    /// 访问权限由 `Notified` 引用保证：同一时刻最多只有一个 `Notified` 存在，因此持有
    /// `Notified` 的线程对这个字段拥有独占访问权。
    pub(super) queue_next: UnsafeCell<Option<NonNull<Header>>>,

    /// 虚函数表指针。
    ///
    /// 每一种 `(T: Future, S: Schedule)` 组合都有一个静态 `Vtable`。它保存类型擦除后
    /// 仍需执行的操作：
    ///
    /// - `poll` 具体 `Future`。
    /// - 调用具体调度器重新入队。
    /// - 读取具体输出类型。
    /// - 释放 `Cell<T, S>`。
    /// - 从 `Header` 指针定位 `Trailer`、`scheduler`、`task_id` 等字段。
    ///
    /// 这个指针在任务创建时确定，之后不会变化。
    pub(super) vtable: &'static Vtable,

    /// 此任务所属的 OwnedTasks 或 LocalOwnedTasks 的 ID。
    ///
    /// `OwnedTasks` / `LocalOwnedTasks` 用这个 ID 判断一个任务是否属于当前所有者。
    /// 任务一旦绑定到某个列表，即使之后从列表中移除，也不会清除此 ID；同一个任务也
    /// 不允许再绑定到另一个列表。
    ///
    /// 这样设计是为了允许无锁读取：如果移除任务时把 ID 清空，那么读取方就必须与移除方
    /// 同步；保持 ID 不变则可以让读取方在并发移除时仍然得到稳定结果。
    ///
    /// `owner_id` 只在绑定阶段写入一次，之后逻辑上不可变。使用 `UnsafeCell` 是为了在
    /// 只持有 `&Header` 的情况下完成初始化写入。
    pub(super) owner_id: UnsafeCell<Option<NonZeroU64>>,

    /// tracing 追踪 ID。
    ///
    /// 仅在 `tokio_unstable + tracing` 下启用。该 ID 来自被 instrument 的 Future，
    /// 用于把 Tokio 任务和 tracing span/事件关联起来。和 vtable 一样，它在任务创建时
    /// 确定，之后只读。
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    pub(super) tracing_id: Option<tracing::Id>,
}

// Safety: `Header` 内部含有多个 `UnsafeCell`，编译器无法自动推导 `Send`/`Sync`。
//
// Tokio 通过任务状态机保证这些字段的访问互斥：
//
// - `queue_next` 由唯一的 `Notified` 访问。
// - `owner_id` 只初始化一次，之后只读。
// - 其它共享字段要么是原子，要么是创建后不可变。
unsafe impl Send for Header {}
unsafe impl Sync for Header {}

/// 任务尾部（Trailer）：存放低频访问的附加数据。
///
/// `Trailer` 被放在 `Cell` 的最后，和 `Header` 分离。这样做的目的不是功能要求，
/// 而是缓存友好：任务调度和唤醒的热路径通常只需要 `Header`，不希望把链表指针、
/// join waker、hooks 等冷字段一起拉入缓存。
///
/// `Trailer` 的地址不能通过固定类型直接获得，因为调度器多数时候只有 `Header` 指针。
/// 因此 `Vtable` 中保存了 `trailer_offset`，`Header::get_trailer` 会根据偏移量从
/// `Header` 指针计算出 `Trailer` 地址。
pub(super) struct Trailer {
    /// 在 `OwnedTasks` 链表中的前后指针。
    ///
    /// 每个被运行时拥有的任务都会挂在 `OwnedTasks` 或 `LocalOwnedTasks` 链表里。
    /// 该字段由任务所有权句柄 `Task<S>` 对应的逻辑访问；只要任务仍在列表中，运行时就
    /// 持有一个引用计数，防止任务内存被提前释放。
    pub(super) owned: linked_list::Pointers<Header>,

    /// `JoinHandle` 等待任务完成时注册的 `Waker`。
    ///
    /// 当 `JoinHandle` 被 `poll` 且任务尚未完成时，它会把当前 waker 存到这里。任务完成时，
    /// `Harness::complete` 会根据状态位判断是否可以读取这个 waker 并调用 `wake_by_ref`。
    ///
    /// 这个字段的访问规则比较特殊，由 `JOIN_WAKER` 位控制：
    ///
    /// - `JOIN_WAKER=0`：`JoinHandle` 拥有独占写权限。
    /// - `JOIN_WAKER=1`：`JoinHandle` 可共享读，用于 `will_wake` 优化。
    /// - `JOIN_WAKER=1 && COMPLETE=1`：完成任务的线程也可共享读并唤醒 `JoinHandle`。
    /// - `JOIN_INTEREST=0 && COMPLETE=1`：运行时拥有独占权限，可清理 waker。
    ///
    /// 更完整的协议见 `task/mod.rs` 的模块注释。
    pub(super) waker: UnsafeCell<Option<Waker>>,

    /// 任务生命周期 hooks。
    ///
    /// 当前主要用于任务终止回调，例如 unstable hooks 中的 `task_terminate_callback`。
    /// hooks 由调度器在任务创建时提供，任务完成后由 `Harness::complete` 调用。
    #[cfg_attr(not(tokio_unstable), allow(dead_code))]
    pub(super) hooks: TaskHarnessScheduleHooks,
}

generate_addr_of_methods! {
    impl<> Trailer {
        pub(super) unsafe fn addr_of_owned(self: NonNull<Self>) -> NonNull<linked_list::Pointers<Header>> {
            &self.owned
        }
    }
}

    /// `Future` 的执行阶段。
///
/// `Stage<T>` 是 `Core` 中最关键的数据状态机，描述 `stage` 字段当前存放的内容。
/// 它和 `State` 位域不是重复关系：
///
/// - `State` 控制并发访问权、引用计数和生命周期位。
/// - `Stage` 保存真正的数据：`Future` 本体、`Future` 输出，或空状态。
///
/// 常见状态流转：
///
/// 1. 创建任务：`Running(future)`。
/// 2. `poll` 返回 `Pending`：仍保持 `Running(future)`。
/// 3. `poll` 返回 `Ready(output)`：先 drop `Future`，再写入 `Finished(Ok(output))`。
/// 4. `poll` panic：drop `Future`，并写入 `Finished(Err(JoinError::panic(...)))`。
/// 5. 任务被取消：drop `Future`，并写入 `Finished(Err(JoinError::cancelled(...)))`。
/// 6. `JoinHandle` 读取输出或无人关心输出：变成 `Consumed`。
///
/// 注意：`COMPLETE` 状态位表示任务生命周期已经完成，不等于 `Stage::Consumed`。
    /// 完成后如果 `JoinHandle` 仍然存活，输出会先保存在 `Finished` 中，直到 `JoinHandle`
/// 调用 `take_output`。
#[repr(C)] // https://github.com/rust-lang/miri/issues/3780
pub(super) enum Stage<T: Future> {
    /// `Future` 正在运行或等待下一次 `poll`。
    ///
    /// 只有成功设置 `RUNNING` 位的线程可以可变访问其中的 `T`。`Future` 被 pin 的条件由
    /// `Cell` 堆分配保证：任务创建后不会移动整个 `Cell`，因此内部 Future 地址稳定。
    Running(T),

    /// `Future` 已完成，输出结果已存储。
    ///
    /// `Result<T::Output>` 中的 `Ok` 表示正常返回，`Err(JoinError)` 表示任务 panic 或被
    /// 取消。该输出通常由 `JoinHandle` 在任务 `COMPLETE` 后读取；如果 `JoinHandle` 已经
    /// 丢弃，则完成任务的线程会直接 drop 输出并转为 `Consumed`。
    Finished(super::Result<T::Output>),

    /// `Future` 或输出已被消费。
    ///
    /// 这是一个空占位状态，表示 `stage` 中不再保存用户 Future 或输出值。进入该状态的
    /// 场景包括：`Future` 完成后立即 drop 原 `Future`、`JoinHandle` 取走输出、
    /// `JoinHandle` 已丢弃而运行时清理输出、取消任务时 drop `Future`。
    Consumed,
}

impl<T: Future, S: Schedule> Cell<T, S> {
    /// 在堆上分配新的任务单元，包含 `Header`、`Core` 和 `Trailer`。
    pub(super) fn new(
        future: T,
        scheduler: S,
        state: State,
        task_id: Id,
        #[cfg(tokio_unstable)] spawned_at: &'static Location<'static>,
    ) -> Box<Cell<T, S>> {
        // 将 `new_header` 分离为非泛型函数，减少 LLVM 代码生成量。
        fn new_header(
            state: State,
            vtable: &'static Vtable,
            #[cfg(all(tokio_unstable, feature = "tracing"))] tracing_id: Option<tracing::Id>,
        ) -> Header {
            Header {
                state,
                queue_next: UnsafeCell::new(None),
                vtable,
                owner_id: UnsafeCell::new(None),
                #[cfg(all(tokio_unstable, feature = "tracing"))]
                tracing_id,
            }
        }

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let tracing_id = future.id();
        let vtable = raw::vtable::<T, S>();
        let result = Box::new(Cell {
            trailer: Trailer::new(scheduler.hooks()),
            header: new_header(
                state,
                vtable,
                #[cfg(all(tokio_unstable, feature = "tracing"))]
                tracing_id,
            ),
            core: Core {
                scheduler,
                stage: CoreStage {
                    stage: UnsafeCell::new(Stage::Running(future)),
                },
                task_id,
                #[cfg(tokio_unstable)]
                spawned_at,
            },
        });

        // debug 模式下验证各字段的内存偏移量与 vtable 中记录的一致。
        #[cfg(debug_assertions)]
        {
            unsafe fn check<S>(
                header: &Header,
                trailer: &Trailer,
                scheduler: &S,
                task_id: &Id,
                #[cfg(tokio_unstable)] spawn_location: &&'static Location<'static>,
            ) {
                let trailer_addr = trailer as *const Trailer as usize;
                let trailer_ptr = unsafe { Header::get_trailer(NonNull::from(header)) };
                assert_eq!(trailer_addr, trailer_ptr.as_ptr() as usize);

                let scheduler_addr = scheduler as *const S as usize;
                let scheduler_ptr = unsafe { Header::get_scheduler::<S>(NonNull::from(header)) };
                assert_eq!(scheduler_addr, scheduler_ptr.as_ptr() as usize);

                let id_addr = task_id as *const Id as usize;
                let id_ptr = unsafe { Header::get_id_ptr(NonNull::from(header)) };
                assert_eq!(id_addr, id_ptr.as_ptr() as usize);

                #[cfg(tokio_unstable)]
                {
                    let spawn_location_addr =
                        spawn_location as *const &'static Location<'static> as usize;
                    let spawn_location_ptr =
                        unsafe { Header::get_spawn_location_ptr(NonNull::from(header)) };
                    assert_eq!(spawn_location_addr, spawn_location_ptr.as_ptr() as usize);
                }
            }
            unsafe {
                check(
                    &result.header,
                    &result.trailer,
                    &result.core.scheduler,
                    &result.core.task_id,
                    #[cfg(tokio_unstable)]
                    &result.core.spawned_at,
                );
            }
        }

        result
    }
}

impl<T: Future> CoreStage<T> {
    /// 以可变方式访问 `Stage` 字段（通过 `UnsafeCell` 内部可变性）。
    pub(super) fn with_mut<R>(&self, f: impl FnOnce(*mut Stage<T>) -> R) -> R {
        self.stage.with_mut(f)
    }
}

/// 任务 ID 上下文守卫。
///
/// Tokio 暴露了读取当前任务 ID 的 API。为了让这些 API 在 `Future` 的 `poll`、
/// `Future` 的 drop、输出的 drop 等阶段都能返回正确 ID，运行时会在进入相关代码前创建
/// `TaskIdGuard`：
///
/// - 构造时把当前线程/运行时上下文中的 task id 设置为当前任务。
/// - drop 时恢复之前的父任务 ID。
///
/// 保存父任务 ID 是为了支持嵌套场景，例如某个任务 `poll` 过程中同步触发另一个任务的
/// drop，内层守卫结束后必须恢复外层任务 ID。
pub(crate) struct TaskIdGuard {
    /// 进入当前任务上下文之前的任务 ID。
    ///
    /// `None` 表示进入前不在任何任务上下文中；`Some(id)` 表示当前任务是在另一个任务
    /// 的执行/析构路径中嵌套进入的。
    parent_task_id: Option<Id>,
}

impl TaskIdGuard {
    fn enter(id: Id) -> Self {
        TaskIdGuard {
            parent_task_id: context::set_current_task_id(Some(id)),
        }
    }
}

impl Drop for TaskIdGuard {
    fn drop(&mut self) {
        context::set_current_task_id(self.parent_task_id);
    }
}

impl<T: Future, S: Schedule> Core<T, S> {
    /// 驱动 `Future` 执行一步（`poll`）。
    ///
    /// # Safety
    ///
    /// 调用者必须保证对 `stage` 字段的互斥访问（通过 `RUNNING` 位实现）。
    /// `self` 必须已被 pin（通过堆分配保证）。
    pub(super) fn poll(&self, mut cx: Context<'_>) -> Poll<T::Output> {
        let res = {
            self.stage.stage.with_mut(|ptr| {
                // Safety: 调用者保证对 `stage` 的互斥访问。
                let future = match unsafe { &mut *ptr } {
                    Stage::Running(future) => future,
                    _ => unreachable!("unexpected stage"),
                };

                // Safety: 调用者保证 `Future` 已被 pin（堆分配）。
                let future = unsafe { Pin::new_unchecked(future) };

                // 设置当前任务 ID 上下文（用于 `tokio::task::id()` 等 API）。
                let _guard = TaskIdGuard::enter(self.task_id);
                future.poll(&mut cx)
            })
        };

        if res.is_ready() {
            // `Future` 完成后立即 drop，释放 `Future` 占用的内存。
            self.drop_future_or_output();
        }

        res
    }

    /// Drop `Future` 或输出结果（将 `stage` 设置为 `Consumed`）。
    ///
    /// # Safety
    ///
    /// 调用者必须保证对 `stage` 字段的互斥访问。
    pub(super) fn drop_future_or_output(&self) {
        unsafe {
            self.set_stage(Stage::Consumed);
        }
    }

    /// 存储任务输出结果（`Future` 完成后调用）。
    ///
    /// # Safety
    ///
    /// 调用者必须保证对 `stage` 字段的互斥访问。
    pub(super) fn store_output(&self, output: super::Result<T::Output>) {
        unsafe {
            self.set_stage(Stage::Finished(output));
        }
    }

    /// 取走任务输出结果（`JoinHandle` `poll` 时调用，只能调用一次）。
    ///
    /// # Safety
    ///
    /// 调用者必须保证对 `stage` 字段的互斥访问。
    pub(super) fn take_output(&self) -> super::Result<T::Output> {
        use std::mem;

        self.stage.stage.with_mut(|ptr| {
            match mem::replace(unsafe { &mut *ptr }, Stage::Consumed) {
                Stage::Finished(output) => output,
                _ => panic!("JoinHandle polled after completion"),
            }
        })
    }

    /// 设置执行阶段（内部辅助函数）。
    unsafe fn set_stage(&self, stage: Stage<T>) {
        let _guard = TaskIdGuard::enter(self.task_id);
        self.stage.stage.with_mut(|ptr| *ptr = stage);
    }
}

impl Header {
    /// 设置注入队列的 `next` 指针。
    pub(super) unsafe fn set_next(&self, next: Option<NonNull<Header>>) {
        self.queue_next.with_mut(|ptr| *ptr = next);
    }

    /// 设置 `owner_id`。
    ///
    /// 任务绑定到 `OwnedTasks` 时调用，只能设置一次。
    ///
    /// # Safety
    ///
    /// 调用者必须保证独占访问，且 `owner` 是包含此任务的 `OwnedTasks` 或
    /// `LocalOwnedTasks` 的 ID；该字段此前必须尚未初始化。
    pub(super) unsafe fn set_owner_id(&self, owner: NonZeroU64) {
        self.owner_id.with_mut(|ptr| *ptr = Some(owner));
    }

    /// 读取 `owner_id`。
    ///
    /// 无需同步，因为写入时已保证独占访问。
    pub(super) fn get_owner_id(&self) -> Option<NonZeroU64> {
        unsafe { self.owner_id.with(|ptr| *ptr) }
    }

    /// 从 `Header` 指针计算 `Trailer` 的指针（通过 vtable 中的偏移量）。
    ///
    /// # Safety
    ///
    /// 提供的裸指针必须指向有效的任务 `Header`。
    pub(super) unsafe fn get_trailer(me: NonNull<Header>) -> NonNull<Trailer> {
        let offset = me.as_ref().vtable.trailer_offset;
        let trailer = me.as_ptr().cast::<u8>().add(offset).cast::<Trailer>();
        NonNull::new_unchecked(trailer)
    }

    /// 从 `Header` 指针计算调度器（`scheduler`）的指针（通过 vtable 中的偏移量）。
    ///
    /// # Safety
    ///
    /// 提供的裸指针必须指向有效的任务 `Header`，且泛型类型 `S`
    /// 必须与任务实际的调度器类型匹配。
    pub(super) unsafe fn get_scheduler<S>(me: NonNull<Header>) -> NonNull<S> {
        let offset = me.as_ref().vtable.scheduler_offset;
        let scheduler = me.as_ptr().cast::<u8>().add(offset).cast::<S>();
        NonNull::new_unchecked(scheduler)
    }

    /// 从 `Header` 指针计算任务 ID 的指针（通过 vtable 中的偏移量）。
    ///
    /// # Safety
    ///
    /// 提供的裸指针必须指向有效的任务 `Header`。
    pub(super) unsafe fn get_id_ptr(me: NonNull<Header>) -> NonNull<Id> {
        let offset = me.as_ref().vtable.id_offset;
        let id = me.as_ptr().cast::<u8>().add(offset).cast::<Id>();
        NonNull::new_unchecked(id)
    }

    /// 从 `Header` 指针读取任务 ID 值。
    ///
    /// # Safety
    ///
    /// 提供的裸指针必须指向有效的任务 `Header`。
    pub(super) unsafe fn get_id(me: NonNull<Header>) -> Id {
        let ptr = Header::get_id_ptr(me).as_ptr();
        *ptr
    }

    /// 从 `Header` 指针计算 spawn 位置的指针（通过 vtable 中的偏移量）。
    ///
    /// # Safety
    ///
    /// 提供的裸指针必须指向有效的任务 `Header`。
    #[cfg(tokio_unstable)]
    pub(super) unsafe fn get_spawn_location_ptr(
        me: NonNull<Header>,
    ) -> NonNull<&'static Location<'static>> {
        let offset = me.as_ref().vtable.spawn_location_offset;
        let spawned_at = me
            .as_ptr()
            .cast::<u8>()
            .add(offset)
            .cast::<&'static Location<'static>>();
        NonNull::new_unchecked(spawned_at)
    }

    /// 从 `Header` 指针读取 spawn 位置值。
    ///
    /// # Safety
    ///
    /// 提供的裸指针必须指向有效的任务 `Header`。
    #[cfg(tokio_unstable)]
    pub(super) unsafe fn get_spawn_location(me: NonNull<Header>) -> &'static Location<'static> {
        let ptr = Header::get_spawn_location_ptr(me).as_ptr();
        *ptr
    }

    /// 从 `Header` 指针读取 tracing ID。
    ///
    /// # Safety
    ///
    /// 提供的裸指针必须指向有效的任务 `Header`。
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    pub(super) unsafe fn get_tracing_id(me: &NonNull<Header>) -> Option<&tracing::Id> {
        me.as_ref().tracing_id.as_ref()
    }
}

impl Trailer {
    fn new(hooks: TaskHarnessScheduleHooks) -> Self {
        Trailer {
            waker: UnsafeCell::new(None),
            owned: linked_list::Pointers::new(),
            hooks,
        }
    }

    /// 设置 join waker（`JoinHandle` 注册等待回调时调用）。
    ///
    /// # Safety
    ///
    /// 调用者必须遵守 `JOIN_WAKER` 位的访问控制规则（见 `task/mod.rs`）。
    pub(super) unsafe fn set_waker(&self, waker: Option<Waker>) {
        self.waker.with_mut(|ptr| {
            *ptr = waker;
        });
    }

    /// 检查存储的 waker 是否与给定 waker 等价。
    ///
    /// 用于避免不必要的 waker 更新。
    ///
    /// # Safety
    ///
    /// 调用者必须遵守 `JOIN_WAKER` 位的访问控制规则。
    pub(super) unsafe fn will_wake(&self, waker: &Waker) -> bool {
        self.waker
            .with(|ptr| (*ptr).as_ref().unwrap().will_wake(waker))
    }

    /// 唤醒 JoinHandle（任务完成时调用，通知等待的 JoinHandle）
    pub(super) fn wake_join(&self) {
        self.waker.with(|ptr| match unsafe { &*ptr } {
            Some(waker) => waker.wake_by_ref(),
            None => panic!("waker missing"),
        });
    }
}

#[test]
#[cfg(not(loom))]
fn header_lte_cache_line() {
    // `Header` 大小不应超过 8 个指针宽度（约一个缓存行），以保证热数据的缓存效率。
    assert!(std::mem::size_of::<Header>() <= 8 * std::mem::size_of::<*const ()>());
}
