use futures_sink::Sink;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::{fmt, mem};
use tokio::sync::mpsc::OwnedPermit;
use tokio::sync::mpsc::Sender;

use super::ReusableBoxFuture;

/// `PollSender` 在底层 channel 已关闭时返回的错误。
#[derive(Debug)]
pub struct PollSendError<T>(Option<T>);

impl<T> PollSendError<T> {
    /// 取出错误中存放的值（若有）。
    ///
    /// 如果该错误是在调用 `start_send`/`send_item` 时产生的，那么这里会是调用方
    /// 当时试图发送的那个值；其他情况下返回 `None`。
    pub fn into_inner(self) -> Option<T> {
        self.0
    }
}

impl<T> fmt::Display for PollSendError<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(fmt, "channel closed")
    }
}

impl<T: fmt::Debug> std::error::Error for PollSendError<T> {}

// `PollSender` 的内部状态机。
//
// 状态转移大致为：`Idle` --(开始预留)--> `Acquiring` --(拿到许可)--> `ReadyToSend`
// --(发送完成)--> `Idle`。任意状态都可能因关闭而进入 `Closed`（终态）。
#[derive(Debug)]
enum State<T> {
    // 空闲：持有一个可用于发起预留的 `Sender`，尚未开始预留槽位。
    Idle(Sender<T>),
    // 正在通过获取 future 预留 channel 的一个发送槽位。
    Acquiring,
    // 已拿到许可（`OwnedPermit`），可以立即无阻塞地发送一个元素。
    ReadyToSend(OwnedPermit<T>),
    // 已关闭，终态。可能是调用方主动关闭，也可能是底层 channel 关闭所致。
    Closed,
}

/// 对 [`mpsc::Sender`] 的包装，使其可以在 `poll` 上下文中使用。
///
/// 它把 `Sender` 的 `async` 风格预留/发送流程拆成 `poll_reserve` + `send_item`
/// 两步，从而实现 [`Sink`] trait。内部用一个可复用的获取 future（见
/// [`PollSenderFuture`]）承载预留过程，避免每次预留都重新分配。
///
/// [`mpsc::Sender`]: tokio::sync::mpsc::Sender
/// [`Sink`]: futures_sink::Sink
#[derive(Debug)]
pub struct PollSender<T> {
    sender: Option<Sender<T>>,
    state: State<T>,
    acquire: PollSenderFuture<T>,
}

// 构造一个“从底层 channel 预留发送许可”的 future，用来确保发送时 channel 有容量。
//
// 关键点：无论 `Some` 还是 `None` 分支都复用同一个 `async fn`，这样传给
// `ReusableBoxFuture` 的 future 始终是同一个底层类型，从而具有相同的大小和对齐，
// 保证 `ReusableBoxFuture::set` 能原地复用分配而不重新分配。`None` 分支实际上永远
// 不会被轮询到（仅用于占位、丢弃在途 future），因此命中即 `unreachable!`。
async fn make_acquire_future<T>(
    data: Option<Sender<T>>,
) -> Result<OwnedPermit<T>, PollSendError<T>> {
    match data {
        Some(sender) => sender
            .reserve_owned()
            .await
            .map_err(|_| PollSendError(None)),
        None => unreachable!("this future should not be pollable in this state"),
    }
}

type InnerFuture<'a, T> = ReusableBoxFuture<'a, Result<OwnedPermit<T>, PollSendError<T>>>;

#[derive(Debug)]
// TODO: 这里应当用 type_alias_impl_trait 替换，以消除 `'static` 以及所有 transmute。
struct PollSenderFuture<T>(InnerFuture<'static, T>);

impl<T> PollSenderFuture<T> {
    /// 创建一个不带 `Send` 约束的空 future。
    ///
    /// 用于 `clone` 等场景：此时 `T` 可能不满足 `Send`，无法走 `make_acquire_future`
    /// 路径（它经由 `Sender<T>` 传递性地要求 `T: Send`）。故仅放一个永不轮询的占位
    /// future，待真正发送前再由 `set` 替换为合法的获取 future。
    fn empty() -> Self {
        Self(ReusableBoxFuture::new(async { unreachable!() }))
    }
}

impl<T: Send> PollSenderFuture<T> {
    /// 创建一个空的获取 future。
    fn new() -> Self {
        let v = InnerFuture::new(make_acquire_future(None));
        // 安全性：`make_acquire_future(None)` 实际上不捕获任何非 `'static` 的引用，
        // 因此它本身就是 `'static` 的，这里把生命周期标注 transmute 成 `'static`
        // 不会引入悬垂引用。
        Self(unsafe { mem::transmute::<InnerFuture<'_, T>, InnerFuture<'static, T>>(v) })
    }

    /// 轮询内部 future。
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<OwnedPermit<T>, PollSendError<T>>> {
        self.0.poll(cx)
    }

    /// 替换内部 future。
    fn set(&mut self, sender: Option<Sender<T>>) {
        let inner: *mut InnerFuture<'static, T> = &mut self.0;
        let inner: *mut InnerFuture<'_, T> = inner.cast();
        // 安全性：`make_acquire_future(sender)` 这个 future 捕获了 `sender`，它在类型
        // `T` 失效后不得继续存在；这里的指针强转抹掉了编译器对该生命周期的检查。但
        // 这是安全的，因为内部 future 永远不会被移出 `PollSenderFuture<T>`，因此它的
        // 存活期不会超过所属的 `PollSenderFuture<T>`；而 `PollSenderFuture<T>` 带有
        // 类型参数 `T`，保证它本身不会在 `T` 失效后继续存在，故获取 future 也不会。
        let inner = unsafe { &mut *inner };
        inner.set(make_acquire_future(sender));
    }
}

impl<T: Send> PollSender<T> {
    /// 创建一个新的 `PollSender`。
    ///
    /// 内部会克隆一份 `sender`：一份存入 `self.sender` 作为“主发送端”（用于在
    /// 预留期间被丢弃后仍能补发/克隆），另一份放入 `Idle` 状态作为发起预留的句柄。
    pub fn new(sender: Sender<T>) -> Self {
        Self {
            sender: Some(sender.clone()),
            state: State::Idle(sender),
            acquire: PollSenderFuture::new(),
        }
    }

    // 取出当前状态并把状态位重置为 `Closed`，以便在 match 中按值消费旧状态后再写回
    // 新状态。若中途提前返回，则保持 `Closed`（安全的终态兜底）。
    fn take_state(&mut self) -> State<T> {
        mem::replace(&mut self.state, State::Closed)
    }

    /// 尝试让发送端准备好接收一个待发送的值（预留一个发送槽位）。
    ///
    /// 在每次调用 `send_item` 之前，本方法必须先被调用并返回 `Poll::Ready(Ok(()))`。
    ///
    /// 当底层 channel 准备好接收值（即成功为待发送元素预留到一个槽位）时返回
    /// `Poll::Ready`。若返回 `Poll::Pending`，当前任务会被登记（通过
    /// `cx.waker().wake_by_ref()`），在应当再次调用 `poll_reserve` 时收到唤醒。
    ///
    /// # 错误
    ///
    /// 若 channel 已关闭，返回错误。这是一个永久状态。
    pub fn poll_reserve(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), PollSendError<T>>> {
        loop {
            let (result, next_state) = match self.take_state() {
                State::Idle(sender) => {
                    // 开始尝试获取一个许可来为本次发送预留槽位，并立即循环回去做第一次轮询。
                    self.acquire.set(Some(sender));
                    (None, State::Acquiring)
                }
                State::Acquiring => match self.acquire.poll(cx) {
                    // channel 有容量，拿到许可。
                    Poll::Ready(Ok(permit)) => {
                        (Some(Poll::Ready(Ok(()))), State::ReadyToSend(permit))
                    }
                    // channel 已关闭。
                    Poll::Ready(Err(e)) => (Some(Poll::Ready(Err(e))), State::Closed),
                    // channel 暂时没有容量，需要等待。
                    Poll::Pending => (Some(Poll::Pending), State::Acquiring),
                },
                // 已关闭（主动关闭或底层 sender 关闭）。
                s @ State::Closed => (Some(Poll::Ready(Err(PollSendError(None)))), s),
                // 已经处于可发送状态。
                s @ State::ReadyToSend(_) => (Some(Poll::Ready(Ok(()))), s),
            };

            self.state = next_state;
            if let Some(result) = result {
                return result;
            }
        }
    }

    /// 向 channel 发送一个元素。
    ///
    /// 调用 `send_item` 之前，必须先调用 `poll_reserve` 并得到 `Poll::Ready(Ok(()))`
    /// 的成功返回值。
    ///
    /// # 错误
    ///
    /// 若 channel 已关闭，返回错误。这是一个永久状态。
    ///
    /// # Panics
    ///
    /// 若在调用 `send_item` 之前没有成功调用过 `poll_reserve`，本方法会 panic。
    #[track_caller]
    pub fn send_item(&mut self, value: T) -> Result<(), PollSendError<T>> {
        let (result, next_state) = match self.take_state() {
            State::Idle(_) | State::Acquiring => {
                panic!("`send_item` called without first calling `poll_reserve`")
            }
            // 我们持有发送许可，直接发送；`permit.send` 会把底层 `Sender` 归还给我们。
            State::ReadyToSend(permit) => (Ok(()), State::Idle(permit.send(value))),
            // 已关闭（主动关闭或底层 sender 关闭）。
            State::Closed => (Err(PollSendError(Some(value))), State::Closed),
        };

        // 处理延迟关闭：如果在 `poll_reserve` 和 `send_item` 之间调用过 `close`
        // （此时 `self.sender` 已被置 `None`），即便本次发送成功，也要把状态切到
        // `Closed`，不再回到 `Idle`。
        self.state = if self.sender.is_some() {
            next_state
        } else {
            State::Closed
        };
        result
    }

    /// 检查该发送端是否已关闭。
    ///
    /// 注意：这里关闭的是本 `PollSender`；它原本包装的底层 channel 可能仍然开着。
    pub fn is_closed(&self) -> bool {
        matches!(self.state, State::Closed) || self.sender.is_none()
    }

    /// 获取底层 channel 的 `Sender` 引用。
    ///
    /// 若 `PollSender` 已关闭，返回 `None`。底层 channel 可能仍然开着。
    pub fn get_ref(&self) -> Option<&Sender<T>> {
        self.sender.as_ref()
    }

    /// 关闭该发送端。
    ///
    /// 关闭后本发送端不能再发送任何消息，但底层 channel 会一直开着，直到所有发送端
    /// 都被丢弃，或 [`Receiver`] 主动关闭 channel 为止。
    ///
    /// 如果此前已经通过 `poll_reserve` 预留了一个槽位，仍可以最后调用一次
    /// `send_item` 来消费这个已预留的槽位；此后将无法再发送。若不打算再发送元素，
    /// 可调用 [`abort_send`] 把预留的槽位归还给底层 sender。
    ///
    /// [`abort_send`]: crate::sync::PollSender::abort_send
    /// [`Receiver`]: tokio::sync::mpsc::Receiver
    pub fn close(&mut self) {
        // 丢弃主发送端，正式把自己标记为已关闭。
        self.sender = None;

        // 如果当前处于空闲、已关闭、或尚未预留槽位的状态，可以立即切到 `Closed`。
        // 否则（已持有许可），保留现有许可，留给调用方决定是否完成这次发送。
        match self.state {
            State::Idle(_) => self.state = State::Closed,
            State::Acquiring => {
                self.acquire.set(None);
                self.state = State::Closed;
            }
            _ => {}
        }
    }

    /// 中止当前正在进行的发送（若有）。
    ///
    /// 若确实中止了一次发送，返回 `true`。如果在调用 `abort_send` 之前发送端已被
    /// 关闭，则中止后仍保持关闭状态；否则发送端恢复到可再次尝试发送的状态。
    pub fn abort_send(&mut self) -> bool {
        // 我们可能在某次 `poll_reserve` 成功之后又被关闭了。因此在真正中止发送时，
        // 通过检查 `self.sender` 是否为 `None` 来决定是切到关闭状态，还是重置回空闲。

        let (result, next_state) = match self.take_state() {
            // 当前正在预留一个发送槽位。
            State::Acquiring => {
                // 替换（丢弃）在途的获取 future，相当于放弃这次预留。
                self.acquire.set(None);

                // 如果尚未关闭，由于已经无法从刚刚丢弃的获取 future 里取回 sender，
                // 只能克隆一份我们存着的主 sender 来回到空闲状态。
                let state = match self.sender.clone() {
                    Some(sender) => State::Idle(sender),
                    None => State::Closed,
                };
                (true, state)
            }
            // 已经拿到许可。若尚未关闭，则通过 `permit.release()` 取回 sender。
            State::ReadyToSend(permit) => {
                let state = if self.sender.is_some() {
                    State::Idle(permit.release())
                } else {
                    State::Closed
                };
                (true, state)
            }
            s => (false, s),
        };

        self.state = next_state;
        result
    }
}

impl<T> Clone for PollSender<T> {
    /// 克隆该 `PollSender`。
    ///
    /// 得到的 `PollSender` 初始状态等同于刚刚调用 `PollSender::new`：即处于空闲、
    /// 没有在途预留。注意 `acquire` 用 [`empty`](PollSenderFuture::empty) 构造，
    /// 因为克隆不要求 `T: Send`。
    fn clone(&self) -> PollSender<T> {
        let (sender, state) = match self.sender.clone() {
            Some(sender) => (Some(sender.clone()), State::Idle(sender)),
            None => (None, State::Closed),
        };

        Self {
            sender,
            state,
            acquire: PollSenderFuture::empty(),
        }
    }
}

impl<T: Send> Sink<T> for PollSender<T> {
    type Error = PollSendError<T>;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Pin::into_inner(self).poll_reserve(cx)
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, item: T) -> Result<(), Self::Error> {
        Pin::into_inner(self).send_item(item)
    }

    fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Pin::into_inner(self).close();
        Poll::Ready(Ok(()))
    }
}
