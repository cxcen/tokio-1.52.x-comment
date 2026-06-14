#![cfg_attr(not(feature = "sync"), allow(unreachable_pub, dead_code))]
//! # 实现细节
//!
//! semaphore 使用 intrusive linked list 存储 waiter。一个原子计数器跟踪可用 permit 数量。
//! 如果 semaphore 不包含所需数量的 permit，尝试获取 permit 的任务会把自己的 waker 放在队列尾部。
//! 当新 permit 变为可用时（例如释放一次先前获取的 permit），它们会分配给队首任务；
//! 如果满足该任务请求的 permit 数，就唤醒该任务。
//!
//! 由于 waiter 从 linked list 后端入队、从前端出队，semaphore 是公平的。
//! 一次尝试获取大量 permit 的任务最终总会被唤醒，即使许多其他任务正在获取更少的 permit。
//! 这意味着在 Tokio 读写锁这类用例中，writer 不会被 reader 饿死。
//!
//! # 实现说明
//!
//! - `permits` 的高位保存可用许可数量，低位保留为 `CLOSED` 标志。
//! - `waiters` 锁保护等待队列、等待者 waker，以及关闭状态的同步视图。
//! - 等待者从队尾语义进入队列、从队首语义被满足，避免小额请求绕过前方的大额请求。
//! - 取消 `Acquire` future 时必须先从 intrusive list 脱链，再把已分配但未交付的许可重新发放。
use crate::loom::cell::UnsafeCell;
use crate::loom::sync::atomic::AtomicUsize;
use crate::loom::sync::{Mutex, MutexGuard};
use crate::util::linked_list::{self, LinkedList};
#[cfg(all(tokio_unstable, feature = "tracing"))]
use crate::util::trace;
use crate::util::WakeList;

use std::future::Future;
use std::marker::PhantomPinned;
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::atomic::Ordering::*;
use std::task::{ready, Context, Poll, Waker};
use std::{cmp, fmt};

/// 允许一次等待多个 permit 的异步计数 semaphore。
pub(crate) struct Semaphore {
    /// 等待者队列及其关闭标志。
    ///
    /// 持有该锁时才能访问 `Waiter::waker` 和 intrusive list 指针。
    waiters: Mutex<Waitlist>,

    /// semaphore 中当前可用 permit 数量。
    ///
    /// 低位用于 `CLOSED`，因此真实许可数需要右移 `PERMIT_SHIFT`。
    permits: AtomicUsize,
    #[cfg(all(tokio_unstable, feature = "tracing"))]
    resource_span: tracing::Span,
}

struct Waitlist {
    /// 等待 `Acquire` future 的 intrusive FIFO 队列。
    ///
    /// 新节点用 `push_front` 加入，发放许可时从 `last/pop_back` 处理最早的等待者。
    queue: LinkedList<Waiter, <Waiter as linked_list::Link>::Target>,
    /// 与 `Semaphore::CLOSED` 位配对的锁内关闭视图。
    closed: bool,
}

/// [`Semaphore::try_acquire`] 函数返回的错误。
///
/// [`Semaphore::try_acquire`]: crate::sync::Semaphore::try_acquire
#[derive(Debug, PartialEq, Eq)]
pub enum TryAcquireError {
    /// semaphore 已经[关闭][closed]，无法发放新 permit。
    ///
    /// [closed]: crate::sync::Semaphore::close
    Closed,

    /// semaphore 没有可用 permit。
    NoPermits,
}
/// [`Semaphore::acquire`] 函数返回的错误。
///
/// `acquire` 操作只有在 semaphore 已经[关闭][closed]时才会失败。
///
/// [closed]: crate::sync::Semaphore::close
/// [`Semaphore::acquire`]: crate::sync::Semaphore::acquire
#[derive(Debug)]
pub struct AcquireError(());

pub(crate) struct Acquire<'a> {
    /// 当前 future 嵌入的队列节点；入队后地址必须保持稳定。
    node: Waiter,
    semaphore: &'a Semaphore,
    /// 调用者最初请求的许可数，用于取消时计算已分配数量。
    num_permits: usize,
    /// `true` 表示 `node` 已经链接进 `waiters.queue`，Drop 时必须脱链。
    queued: bool,
}

/// 等待队列中的条目。
struct Waiter {
    /// waiter 的当前状态。
    ///
    /// 它要么是该 waiter 仍然需要的 permit 数量，要么是表示该 waiter 尚未入队的标志。
    ///
    /// 这里保存的是未左移的许可数；只有 `Semaphore::permits` 计数器会携带标志位。
    state: AtomicUsize,

    /// 用于通知等待 permit 的任务的 waker。
    ///
    /// # Safety
    ///
    /// 只有在等待队列已锁定时才能访问。
    waker: UnsafeCell<Option<Waker>>,

    /// Intrusive linked-list 指针。
    ///
    /// # Safety
    ///
    /// 只有在等待队列已锁定时才能访问。
    ///
    /// TODO：理想情况下，我们应能使用 loom 强制保证这里不会被并发访问。
    /// 但这里很难使用 `UnsafeCell`，因为 `Link` trait 要求_返回_指向 `Pointers` 的引用，
    /// 而 `UnsafeCell` 要求受检查的访问发生在闭包内部。应考虑把 `Pointers` 改成内部使用
    /// `UnsafeCell`。
    pointers: linked_list::Pointers<Waiter>,

    #[cfg(all(tokio_unstable, feature = "tracing"))]
    ctx: trace::AsyncOpTracingCtx,

    /// 不应为 `Unpin`。
    _p: PhantomPinned,
}

generate_addr_of_methods! {
    impl<> Waiter {
        unsafe fn addr_of_pointers(self: NonNull<Self>) -> NonNull<linked_list::Pointers<Waiter>> {
            &self.pointers
        }
    }
}

impl Semaphore {
    /// semaphore 可持有的最大 permit 数。
    ///
    /// 注意，这会在 permit 计数器中保留三个 flag bit，但实际上只使用其中一个。
    /// 不过先前 semaphore 实现使用三个 bit，因此会继续保留它们，避免未来需要添加更多 flag
    /// 时造成破坏性变化。
    pub(crate) const MAX_PERMITS: usize = usize::MAX >> 3;
    const CLOSED: usize = 1;
    // permit 数量中的最低有效 bit 保留为 flag，用于表示 semaphore 已关闭。
    // 因此使用 PERMIT_SHIFT 为该用途留出这个 bit。
    const PERMIT_SHIFT: usize = 1;

    /// 创建一个带初始 permit 数的新 semaphore。
    ///
    /// 32-bit 平台上的最大 permit 数为 `1<<29`。
    pub(crate) fn new(permits: usize) -> Self {
        assert!(
            permits <= Self::MAX_PERMITS,
            "a semaphore may not have more than MAX_PERMITS permits ({})",
            Self::MAX_PERMITS
        );

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let resource_span = {
            let resource_span = tracing::trace_span!(
                parent: None,
                "runtime.resource",
                concrete_type = "Semaphore",
                kind = "Sync",
                is_internal = true
            );

            resource_span.in_scope(|| {
                tracing::trace!(
                    target: "runtime::resource::state_update",
                    permits = permits,
                    permits.op = "override",
                )
            });
            resource_span
        };

        Self {
            permits: AtomicUsize::new(permits << Self::PERMIT_SHIFT),
            waiters: Mutex::new(Waitlist {
                queue: LinkedList::new(),
                closed: false,
            }),
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span,
        }
    }

    /// 创建一个带初始 permit 数的新 semaphore。
    ///
    /// 32-bit 平台上的最大 permit 数为 `1<<29`。
    #[cfg(not(all(loom, test)))]
    pub(crate) const fn const_new(permits: usize) -> Self {
        assert!(permits <= Self::MAX_PERMITS);

        Self {
            permits: AtomicUsize::new(permits << Self::PERMIT_SHIFT),
            waiters: Mutex::const_new(Waitlist {
                queue: LinkedList::new(),
                closed: false,
            }),
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: tracing::Span::none(),
        }
    }

    /// 创建一个带 0 个 permit 的新 closed semaphore。
    pub(crate) fn new_closed() -> Self {
        Self {
            permits: AtomicUsize::new(Self::CLOSED),
            waiters: Mutex::new(Waitlist {
                queue: LinkedList::new(),
                closed: true,
            }),
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: tracing::Span::none(),
        }
    }

    /// 创建一个带 0 个 permit 的新 closed semaphore。
    #[cfg(not(all(loom, test)))]
    pub(crate) const fn const_new_closed() -> Self {
        Self {
            permits: AtomicUsize::new(Self::CLOSED),
            waiters: Mutex::const_new(Waitlist {
                queue: LinkedList::new(),
                closed: true,
            }),
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            resource_span: tracing::Span::none(),
        }
    }

    /// 返回当前可用 permit 数。
    pub(crate) fn available_permits(&self) -> usize {
        self.permits.load(Acquire) >> Self::PERMIT_SHIFT
    }

    /// 向 semaphore 添加 `added` 个新 permit。
    ///
    /// permit 最大数量为 `usize::MAX >> 3`；如果超过该限制，该函数会 panic。
    pub(crate) fn release(&self, added: usize) {
        if added == 0 {
            return;
        }

        // 将 permit 分配给等待队列。
        self.add_permits_locked(added, self.waiters.lock());
    }

    /// 关闭 semaphore。
    /// 这会阻止 semaphore 发放新 permit，并通知所有 pending waiter。
    pub(crate) fn close(&self) {
        let mut waiters = self.waiters.lock();
        // 如果 semaphore 的 permit 计数器有足够 permit，让尚未入队的 waiter 立即获取所需的所有
        // permit，它不会触碰等待列表。因此，必须同时在 permit 计数器上设置一个 bit。
        // 但这必须在持锁时完成；否则，如果先设置 bit 再等待获取锁，就会进入不一致状态：
        // permit 计数器已关闭，但等待列表尚未关闭。
        self.permits.fetch_or(Self::CLOSED, Release);
        waiters.closed = true;
        while let Some(mut waiter) = waiters.queue.pop_back() {
            let waker = unsafe { waiter.as_mut().waker.with_mut(|waker| (*waker).take()) };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }

    /// 如果 semaphore 已关闭，则返回 true。
    pub(crate) fn is_closed(&self) -> bool {
        self.permits.load(Acquire) & Self::CLOSED == Self::CLOSED
    }

    pub(crate) fn try_acquire(&self, num_permits: usize) -> Result<(), TryAcquireError> {
        assert!(
            num_permits <= Self::MAX_PERMITS,
            "a semaphore may not have more than MAX_PERMITS permits ({})",
            Self::MAX_PERMITS
        );
        let num_permits = num_permits << Self::PERMIT_SHIFT;
        let mut curr = self.permits.load(Acquire);
        loop {
            // semaphore 是否已关闭？
            if curr & Self::CLOSED == Self::CLOSED {
                return Err(TryAcquireError::Closed);
            }

            // 剩余 permit 是否足够？
            if curr < num_permits {
                return Err(TryAcquireError::NoPermits);
            }

            let next = curr - num_permits;

            match self.permits.compare_exchange(curr, next, AcqRel, Acquire) {
                Ok(_) => {
                    // TODO：issue 解决后添加 instrument。
                    return Ok(());
                }
                Err(actual) => curr = actual,
            }
        }
    }

    pub(crate) fn acquire(&self, num_permits: usize) -> Acquire<'_> {
        Acquire::new(self, num_permits)
    }

    /// 从队列末端开始，把 `rem` 个 permit 释放给 semaphore 的等待列表。
    ///
    /// 如果 `rem` 超过等待列表所需的 permit 数，剩余部分会分配回 semaphore。
    fn add_permits_locked(&self, mut rem: usize, waiters: MutexGuard<'_, Waitlist>) {
        // # 发放顺序
        //
        // 这里始终查看队首等待者（`last`/`pop_back`）。如果队首还没拿到足够许可，
        // 后续等待者不能越过它，因此 `acquire_many` 不会被连续的小额 `acquire` 饿死。
        let mut wakers = WakeList::new();
        let mut lock = Some(waiters);
        let mut is_empty = false;
        while rem > 0 {
            let mut waiters = lock.take().unwrap_or_else(|| self.waiters.lock());
            'inner: while wakers.can_push() {
                // waiter 是否已经分配到足够 permit，可以被唤醒？
                match waiters.queue.last() {
                    Some(waiter) => {
                        if !waiter.assign_permits(&mut rem) {
                            break 'inner;
                        }
                    }
                    None => {
                        is_empty = true;
                        // 如果已经为队列中所有 waiter 分配 permit，但仍有剩余 permit，
                        // 则把剩余 permit 分配回 semaphore。
                        break 'inner;
                    }
                };
                let mut waiter = waiters.queue.pop_back().unwrap();
                if let Some(waker) =
                    unsafe { waiter.as_mut().waker.with_mut(|waker| (*waker).take()) }
                {
                    wakers.push(waker);
                }
            }

            if rem > 0 && is_empty {
                let permits = rem;
                assert!(
                    permits <= Self::MAX_PERMITS,
                    "cannot add more than MAX_PERMITS permits ({})",
                    Self::MAX_PERMITS
                );
                let prev = self.permits.fetch_add(rem << Self::PERMIT_SHIFT, Release);
                let prev = prev >> Self::PERMIT_SHIFT;
                assert!(
                    prev + permits <= Self::MAX_PERMITS,
                    "number of added permits ({}) would overflow MAX_PERMITS ({})",
                    rem,
                    Self::MAX_PERMITS
                );

                // 把剩余 permit 加回去。
                #[cfg(all(tokio_unstable, feature = "tracing"))]
                self.resource_span.in_scope(|| {
                    tracing::trace!(
                    target: "runtime::resource::state_update",
                    permits = rem,
                    permits.op = "add",
                    )
                });

                rem = 0;
            }

            // 先释放队列锁再唤醒任务，避免被唤醒的任务立即 re-poll 时阻塞在同一把锁上。
            drop(waiters);

            wakers.wake_all();
        }

        assert_eq!(rem, 0);
    }

    /// 最多减少 semaphore 的 `n` 个 permit。
    ///
    /// 如果 permit 不足，无法减少 `n` 个，则返回实际减少的 permit 数。
    pub(crate) fn forget_permits(&self, n: usize) -> usize {
        if n == 0 {
            return 0;
        }

        let mut curr_bits = self.permits.load(Acquire);
        loop {
            let curr = curr_bits >> Self::PERMIT_SHIFT;
            let new = curr.saturating_sub(n);
            match self.permits.compare_exchange_weak(
                curr_bits,
                (new << Self::PERMIT_SHIFT) | (curr_bits & Self::CLOSED),
                AcqRel,
                Acquire,
            ) {
                Ok(_) => return std::cmp::min(curr, n),
                Err(actual) => curr_bits = actual,
            };
        }
    }

    fn poll_acquire(
        &self,
        cx: &mut Context<'_>,
        num_permits: usize,
        node: Pin<&mut Waiter>,
        queued: bool,
    ) -> Poll<Result<(), AcquireError>> {
        let mut acquired = 0;

        let needed = if queued {
            node.state.load(Acquire) << Self::PERMIT_SHIFT
        } else {
            num_permits << Self::PERMIT_SHIFT
        };

        let mut lock = None;
        // 首先尝试从 semaphore 取得请求数量的 permit。
        let mut curr = self.permits.load(Acquire);
        let mut waiters = loop {
            // semaphore 是否已关闭？
            if curr & Self::CLOSED > 0 {
                return Poll::Ready(Err(AcquireError::closed()));
            }

            let mut remaining = 0;
            let total = curr
                .checked_add(acquired)
                .expect("number of permits must not overflow");
            let (next, acq) = if total >= needed {
                let next = curr - (needed - acquired);
                (next, needed >> Self::PERMIT_SHIFT)
            } else {
                remaining = (needed - acquired) - curr;
                (0, curr >> Self::PERMIT_SHIFT)
            };

            if remaining > 0 && lock.is_none() {
                // 没有 permit 可立即使用，所以这个 permit（可能）需要等待。
                // 继续前需要获取等待队列的锁。必须在设置 semaphore `permits` 计数器新值的 CAS
                // _之前_完成这件事。否则，如果先扣减 permit 再获取锁，等待锁期间新增的 permit
                // 可能被错过。
                lock = Some(self.waiters.lock());
            }

            match self.permits.compare_exchange(curr, next, AcqRel, Acquire) {
                Ok(_) => {
                    acquired += acq;
                    if remaining == 0 {
                        if !queued {
                            #[cfg(all(tokio_unstable, feature = "tracing"))]
                            self.resource_span.in_scope(|| {
                                tracing::trace!(
                                    target: "runtime::resource::state_update",
                                    permits = acquired,
                                    permits.op = "sub",
                                );
                                tracing::trace!(
                                    target: "runtime::resource::async_op::state_update",
                                    permits_obtained = acquired,
                                    permits.op = "add",
                                )
                            });

                            return Poll::Ready(Ok(()));
                        } else if lock.is_none() {
                            break self.waiters.lock();
                        }
                    }
                    break lock.expect("lock must be acquired before waiting");
                }
                Err(actual) => curr = actual,
            }
        };

        if waiters.closed {
            return Poll::Ready(Err(AcquireError::closed()));
        }

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        self.resource_span.in_scope(|| {
            tracing::trace!(
                target: "runtime::resource::state_update",
                permits = acquired,
                permits.op = "sub",
            )
        });

        if node.assign_permits(&mut acquired) {
            // `node` 已经凑齐许可；如果 CAS 多取了许可，把剩余部分继续按公平顺序发放。
            self.add_permits_locked(acquired, waiters);
            return Poll::Ready(Ok(()));
        }

        assert_eq!(acquired, 0);
        let mut old_waker = None;

        // 否则，注册 waker 并将节点入队。
        node.waker.with_mut(|waker| {
            // Safety: 等待列表已锁定，因此可以修改 waker。
            let waker = unsafe { &mut *waker };
            // 是否需要注册新的 waker？
            if waker
                .as_ref()
                .map_or(true, |waker| !waker.will_wake(cx.waker()))
            {
                old_waker = waker.replace(cx.waker().clone());
            }
        });

        // 如果 waiter 尚未在等待队列中，则将其入队。
        if !queued {
            let node = unsafe {
                // Safety: `Acquire` 被 pin 后，嵌入的 `Waiter` 地址在 future 完成或 drop 前稳定。
                let node = Pin::into_inner_unchecked(node) as *mut _;
                NonNull::new_unchecked(node)
            };

            // 入队到链表前端，发放许可时从链表后端处理，从而保持 FIFO。
            waiters.queue.push_front(node);
        }
        drop(waiters);
        drop(old_waker);

        Poll::Pending
    }
}

impl fmt::Debug for Semaphore {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Semaphore")
            .field("permits", &self.available_permits())
            .finish()
    }
}

impl Waiter {
    fn new(
        num_permits: usize,
        #[cfg(all(tokio_unstable, feature = "tracing"))] ctx: trace::AsyncOpTracingCtx,
    ) -> Self {
        Waiter {
            waker: UnsafeCell::new(None),
            state: AtomicUsize::new(num_permits),
            pointers: linked_list::Pointers::new(),
            #[cfg(all(tokio_unstable, feature = "tracing"))]
            ctx,
            _p: PhantomPinned,
        }
    }

    /// 向 waiter 分配 permit。
    ///
    /// 如果该 waiter 应从队列中移除，则返回 `true`。
    fn assign_permits(&self, n: &mut usize) -> bool {
        let mut curr = self.state.load(Acquire);
        loop {
            let assign = cmp::min(curr, *n);
            let next = curr - assign;
            match self.state.compare_exchange(curr, next, AcqRel, Acquire) {
                Ok(_) => {
                    *n -= assign;
                    #[cfg(all(tokio_unstable, feature = "tracing"))]
                    self.ctx.async_op_span.in_scope(|| {
                        tracing::trace!(
                            target: "runtime::resource::async_op::state_update",
                            permits_obtained = assign,
                            permits.op = "add",
                        );
                    });
                    return next == 0;
                }
                Err(actual) => curr = actual,
            }
        }
    }
}

impl Future for Acquire<'_> {
    type Output = Result<(), AcquireError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        ready!(crate::trace::trace_leaf(cx));

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let _resource_span = self.node.ctx.resource_span.clone().entered();
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let _async_op_span = self.node.ctx.async_op_span.clone().entered();
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let _async_op_poll_span = self.node.ctx.async_op_poll_span.clone().entered();

        let (node, semaphore, needed, queued) = self.project();

        // 首先确保当前任务有足够 budget 继续执行。
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        let coop = ready!(trace_poll_op!(
            "poll_acquire",
            crate::task::coop::poll_proceed(cx),
        ));

        #[cfg(not(all(tokio_unstable, feature = "tracing")))]
        let coop = ready!(crate::task::coop::poll_proceed(cx));

        let result = match semaphore.poll_acquire(cx, needed, node, *queued) {
            Poll::Pending => {
                *queued = true;
                Poll::Pending
            }
            Poll::Ready(r) => {
                coop.made_progress();
                r?;
                *queued = false;
                Poll::Ready(Ok(()))
            }
        };

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        return trace_poll_op!("poll_acquire", result);

        #[cfg(not(all(tokio_unstable, feature = "tracing")))]
        return result;
    }
}

impl<'a> Acquire<'a> {
    fn new(semaphore: &'a Semaphore, num_permits: usize) -> Self {
        #[cfg(any(not(tokio_unstable), not(feature = "tracing")))]
        return Self {
            node: Waiter::new(num_permits),
            semaphore,
            num_permits,
            queued: false,
        };

        #[cfg(all(tokio_unstable, feature = "tracing"))]
        return semaphore.resource_span.in_scope(|| {
            let async_op_span =
                tracing::trace_span!("runtime.resource.async_op", source = "Acquire::new");
            let async_op_poll_span = async_op_span.in_scope(|| {
                tracing::trace!(
                    target: "runtime::resource::async_op::state_update",
                    permits_requested = num_permits,
                    permits.op = "override",
                );

                tracing::trace!(
                    target: "runtime::resource::async_op::state_update",
                    permits_obtained = 0usize,
                    permits.op = "override",
                );

                tracing::trace_span!("runtime.resource.async_op.poll")
            });

            let ctx = trace::AsyncOpTracingCtx {
                async_op_span,
                async_op_poll_span,
                resource_span: semaphore.resource_span.clone(),
            };

            Self {
                node: Waiter::new(num_permits, ctx),
                semaphore,
                num_permits,
                queued: false,
            }
        });
    }

    fn project(self: Pin<&mut Self>) -> (Pin<&mut Waiter>, &Semaphore, usize, &mut bool) {
        fn is_unpin<T: Unpin>() {}
        unsafe {
            // Safety: 除 `node` 外的所有字段都是 `Unpin`。

            is_unpin::<&Semaphore>();
            is_unpin::<&mut bool>();
            is_unpin::<usize>();

            let this = self.get_unchecked_mut();
            (
                Pin::new_unchecked(&mut this.node),
                this.semaphore,
                this.num_permits,
                &mut this.queued,
            )
        }
    }
}

impl Drop for Acquire<'_> {
    fn drop(&mut self) {
        // 如果 future 已完成，等待列表中就没有节点，因此可以跳过获取锁。
        if !self.queued {
            return;
        }

        // 这里负责保证安全性。future 正在被 drop，因此必须确保 waiter 条目不再存储在 linked list 中。
        let mut waiters = self.semaphore.waiters.lock();

        // 从列表中移除条目。
        let node = NonNull::from(&mut self.node);
        // Safety: 已锁定等待列表。
        unsafe { waiters.queue.remove(node) };

        let acquired_permits = self.num_permits - self.node.state.load(Acquire);
        if acquired_permits > 0 {
            // 取消时已经分配给本 waiter 的许可不能丢失，必须回灌给后续等待者或计数器。
            self.semaphore.add_permits_locked(acquired_permits, waiters);
        }
    }
}

// Safety: `Acquire` future 不会自动是 `Sync`，因为它包含 `Waiter`，而 `Waiter`
// 又包含 `UnsafeCell`。不过，`UnsafeCell` 只会在 future 被可变借用时访问
//（在 `poll` 或 `drop` 中）。因此，future 跨线程不可变借用是安全的
//（虽然并不特别_有用_）。
unsafe impl Sync for Acquire<'_> {}

// ===== impl AcquireError ====

impl AcquireError {
    fn closed() -> AcquireError {
        AcquireError(())
    }
}

impl fmt::Display for AcquireError {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(fmt, "semaphore closed")
    }
}

impl std::error::Error for AcquireError {}

// ===== impl TryAcquireError =====

impl TryAcquireError {
    /// 如果错误由 closed semaphore 导致，则返回 `true`。
    #[allow(dead_code)] // 后续可能会使用。
    pub(crate) fn is_closed(&self) -> bool {
        matches!(self, TryAcquireError::Closed)
    }

    /// 如果错误是因为在没有可用 permit 的 semaphore 上调用 `try_acquire` 导致，则返回 `true`。
    #[allow(dead_code)] // 后续可能会使用。
    pub(crate) fn is_no_permits(&self) -> bool {
        matches!(self, TryAcquireError::NoPermits)
    }
}

impl fmt::Display for TryAcquireError {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TryAcquireError::Closed => write!(fmt, "semaphore closed"),
            TryAcquireError::NoPermits => write!(fmt, "no permits available"),
        }
    }
}

impl std::error::Error for TryAcquireError {}

/// # Safety
///
/// `Waiter` 被强制设为 !Unpin。
///
/// 链表只保存指向已 pin `Acquire::node` 的裸指针；节点入队、脱链和指针访问都受
/// `Semaphore::waiters` 锁保护。
unsafe impl linked_list::Link for Waiter {
    type Handle = NonNull<Waiter>;
    type Target = Waiter;

    fn as_raw(handle: &Self::Handle) -> NonNull<Waiter> {
        *handle
    }

    unsafe fn from_raw(ptr: NonNull<Waiter>) -> NonNull<Waiter> {
        ptr
    }

    unsafe fn pointers(target: NonNull<Waiter>) -> NonNull<linked_list::Pointers<Waiter>> {
        unsafe { Waiter::addr_of_pointers(target) }
    }
}
