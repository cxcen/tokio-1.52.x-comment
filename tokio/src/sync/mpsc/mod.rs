#![cfg_attr(not(feature = "sync"), allow(dead_code, unreachable_pub))]

//! 多生产者、单消费者队列，用于在异步任务之间传递值。
//!
//! 本模块提供两种通道：
//!
//! - 有界通道：最多缓存指定数量的消息。缓冲区满时，继续发送会等待接收端消费消息，
//!   因而提供背压。
//! - 无界通道：不等待容量，`send` 会立即完成；因此 [`UnboundedSender`] 可以在同步和
//!   异步代码中使用。
//!
//! 与 `std` 的 `mpsc` 通道类似，构造函数会返回独立的发送端和接收端：
//!
//! - 有界通道使用 [`Sender`] 和 [`Receiver`]。
//! - 无界通道使用 [`UnboundedSender`] 和 [`UnboundedReceiver`]。
//!
//! 当没有可读消息时，当前任务会在新值发送后被唤醒。该通道也适用于单生产者、单消费者
//! 场景；如果只需要发送一个消息，应使用 [oneshot] 通道。
//!
//! # 断开连接
//!
//! 当所有 [`Sender`] 都被丢弃后，通道不再允许发送新值。这是流的终止事件：所有发送端
//! 丢弃且剩余缓冲值被接收完毕后，`Receiver::recv` 返回 `None`，
//! `Receiver::poll_recv` 返回 `Poll::Ready(None)`。
//!
//! 如果 [`Receiver`] 被丢弃，通道中的消息再也不能被读取。此后所有发送都会失败，尚未
//! 读取的消息会从通道中 drain 并被丢弃。
//!
//! # 干净关闭
//!
//! 直接丢弃 [`Receiver`] 可能留下未处理消息。需要干净关闭时，接收端应先调用 `close`
//! 阻止后续发送，再持续接收直到通道完成，最后再丢弃接收端。
//!
//! # 同步与异步代码通信
//!
//! 在同步代码和异步代码之间通信时，需要区分两种情况：
//!
//! - **有界通道**：两端都应使用 Tokio 的有界 `mpsc` 通道。同步代码中不要调用异步
//!   [`send`][bounded-send] 或 [`recv`][bounded-recv]，而应使用
//!   [`blocking_send`][blocking-send] 或 [`blocking_recv`][blocking-recv]。
//! - **无界通道**：应根据接收端所在环境选择通道。async 到 sync 可使用
//!   [标准库无界通道][std-unbounded] 或 [crossbeam][crossbeam-unbounded]；sync 到
//!   async 可使用 Tokio 的无界 `mpsc` 通道。
//!
//! 这些原则虽然以 `mpsc` 为例，也适用于其他通道：任何未标记为 async 的通道方法都可以
//! 在 runtime 外部调用。例如，在 runtime 外部通过 [oneshot] 通道发送消息是允许的。
//!
//! # 多 runtime
//!
//! `mpsc` 通道与 runtime 无关，可以在不同 Tokio runtime 之间移动，也可以在非 Tokio
//! runtime 中使用。
//!
//! 在 Tokio runtime 中使用时，它会参与
//! [协作式调度](crate::task::coop#cooperative-scheduling)，避免任务长时间占用执行权。
//! 该特性不适用于非 Tokio runtime。
//!
//! 例外是以 `_timeout` 结尾的方法：它们需要访问 Tokio timer，因此不是 runtime 无关的。
//! 具体用法见各个 `*_timeout` 方法的文档。
//!
//! # 分配行为
//!
//! <div class="warning">本节描述的是当前实现细节，后续 Tokio 版本可能调整。</div>
//!
//! `mpsc` 通道把元素存储在块中，块之间组成链表。发送端在链表前端所在的块中追加元素，
//! 接收端从链表后端弹出元素。一个块在 64 位目标上容纳 32 条消息，在 32 位目标上容纳
//! 16 条消息；这个数量与通道容量和消息大小无关。每个块还保存 4 个指针宽度的簿记值，
//! 因此在 64 位机器上，每条消息约有 1 字节额外开销。
//!
//! 当一个块中的所有值都已接收，它会变为空块。空块通常会被释放；如果通道第一个块
//! 没有后继块，则该空块会作为下一个块复用。
//!
//! # 实现说明
//!
//! - 有界通道通过 `batch_semaphore` 的 permit 表示剩余容量；发送方必须先取得
//!   permit，接收方消费消息后再归还 permit，从而形成背压。
//! - 无界通道复用同一套链表队列，但不等待容量；它用一个原子计数记录待接收消息数，
//!   并把最低位作为关闭标记。
//! - 所有 mpsc 变体都把消息存入块链表。发送方用递增的全局位置认领槽位，接收方按
//!   FIFO 顺序读取并负责回收或复用空块。
//! - 关闭有两条路径：最后一个发送方会写入合成的关闭标记，接收方主动关闭则会关闭
//!   容量控制结构并继续 drain 已缓冲的消息。
//!
//! [`Sender`]: crate::sync::mpsc::Sender
//! [`Receiver`]: crate::sync::mpsc::Receiver
//! [bounded-send]: crate::sync::mpsc::Sender::send()
//! [bounded-recv]: crate::sync::mpsc::Receiver::recv()
//! [blocking-send]: crate::sync::mpsc::Sender::blocking_send()
//! [blocking-recv]: crate::sync::mpsc::Receiver::blocking_recv()
//! [`UnboundedSender`]: crate::sync::mpsc::UnboundedSender
//! [`UnboundedReceiver`]: crate::sync::mpsc::UnboundedReceiver
//! [oneshot]: crate::sync::oneshot
//! [`Handle::block_on`]: crate::runtime::Handle::block_on()
//! [std-unbounded]: std::sync::mpsc::channel
//! [crossbeam-unbounded]: https://docs.rs/crossbeam/*/crossbeam/channel/fn.unbounded.html
//! [`send_timeout`]: crate::sync::mpsc::Sender::send_timeout

pub(super) mod block;

mod bounded;
pub use self::bounded::{
    channel, OwnedPermit, Permit, PermitIterator, Receiver, Sender, WeakSender,
};

mod chan;

pub(super) mod list;

mod unbounded;
pub use self::unbounded::{
    unbounded_channel, UnboundedReceiver, UnboundedSender, WeakUnboundedSender,
};

pub mod error;

/// 一个块可容纳的值数量。
///
/// 该值必须是 `2` 的幂，并且必须小于 `usize` 的位数。
///
/// # 实现说明
///
/// `BLOCK_CAP` 同时决定块内槽位数量和 `ready_slots` 位图布局。`loom` 使用更小的
/// 值以压缩状态空间，让并发交错更容易被模型检查覆盖。
#[cfg(all(target_pointer_width = "64", not(loom)))]
pub(crate) const BLOCK_CAP: usize = 32;

#[cfg(all(not(target_pointer_width = "64"), not(loom)))]
pub(crate) const BLOCK_CAP: usize = 16;

#[cfg(loom)]
pub(crate) const BLOCK_CAP: usize = 2;
