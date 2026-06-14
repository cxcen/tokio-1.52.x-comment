#![cfg_attr(any(loom, not(feature = "sync")), allow(dead_code, unreachable_pub))]

use crate::loom::cell::UnsafeCell;
use crate::loom::hint;
use crate::loom::sync::atomic::AtomicUsize;

use std::fmt;
use std::panic::{resume_unwind, AssertUnwindSafe, RefUnwindSafe, UnwindSafe};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Release};
use std::task::Waker;

/// 用于任务唤醒的同步原语。
///
/// `AtomicWaker` 会协调并发 wake 与 consumer 对底层任务的潜在“唤醒”操作。
/// 当某个计算在另一个线程中完成、需要唤醒 consumer，而 consumer 正在迁移到新的逻辑任务时，
/// 这个原语尤其有用。
///
/// consumer 应在检查计算结果之前调用 `register`，producer 应在产生计算结果之后调用 `wake`
/// （这不同于常见的 `thread::park` 模式）。也允许在 `register` **之前**调用 `wake`，
/// 这种情况下该调用是 no-op。
///
/// 单个 `AtomicWaker` 可以被任意次数的 `register` 或 `wake` 调用复用。
pub(crate) struct AtomicWaker {
    /// `WAITING`、`REGISTERING`、`WAKING` 位组成的轻量状态锁。
    ///
    /// 成功从 `WAITING` CAS 到某个非空状态的线程，独占访问 `waker` cell。
    state: AtomicUsize,

    /// 当前注册的 `Waker`。
    ///
    /// 只能在 `state` 已经授予 `REGISTERING` 或 `WAKING` 独占权时访问。
    waker: UnsafeCell<Option<Waker>>,
}

impl RefUnwindSafe for AtomicWaker {}
impl UnwindSafe for AtomicWaker {}

// `AtomicWaker` 是一个 multi-consumer、single-producer 的转移 cell。该 cell
// 存储由 `register` 调用产生的 `Waker` 值，多个线程可以通过调用 `wake` 竞争取走该 waker。
//
// 如果已有 waker 被消费前，调用 `register` 产生了新的 `Waker` 实例，则已有 waker 会被覆盖。
//
// 虽然 `AtomicWaker` 是 single-producer，当前实现仍会保证内存安全。并发调用 `register`
// 时，只会有一个胜出者，其 waker 会被存入 cell；失败者的任务不会被唤醒。因此调用方应确保
// 对 `register` 调用添加同步。
//
// 实现使用单个 `AtomicUsize` 值协调对 `Waker` cell 的访问。其中有两个独立操作的 bit，
// 分别由 `REGISTERING` 和 `WAKING` 表示。
//
// producer 进入 critical section 时会设置 `REGISTERING` bit；consumer 进入 critical section
// 时会设置 `WAKING` bit。两个 bit 都未设置时，由 `WAITING` 表示。
//
// 线程根据要执行的操作，把状态从 `WAITING` 转换为 `REGISTERING` 或 `WAKING`，
// 从而取得 waker cell 的独占锁。该转换完成后，可以保证没有其他线程会访问 waker cell。
//
// # 注册
//
// 调用 `register` 时，会尝试把状态从 `WAITING` 转换为 `REGISTERING`。成功后，调用方取得
// waker cell 的锁。
//
// 如果取得锁，线程会把 waker cell 设置为参数提供的 waker。随后它尝试把状态从
// `REGISTERING` 转回 `WAITING`。
//
// 如果转换成功，注册过程完成，下一次 `wake` 调用会观察到该 waker。
//
// 如果转换失败，说明存在一个并发的 `wake` 调用；它因为注册线程持有锁而无法访问 waker cell。
// 为处理这种情况，注册线程会从 cell 中移除刚刚设置的 waker，并对它调用 `wake`。
// 这次 wake 代表另一个线程（设置了 `WAKING` bit 的线程）试图执行的唤醒。
// 随后状态会从 `REGISTERING | WAKING` 转回 `WAITING`。该转换必须成功，因为此时状态不可能
// 被其他线程转换。
//
// # 唤醒
//
// 调用 `wake` 时，会尝试把状态从 `WAITING` 转换为 `WAKING`。成功后，调用方取得 waker cell
// 的锁。
//
// 如果取得锁，线程会取得 waker cell 当前值的所有权，并对它调用 `wake`。随后状态转回
// `WAITING`。该转换必须成功，因为此时状态不可能被其他线程转换。
//
// 如果线程无法取得锁，`WAKING` bit 仍会被设置。这要么是当前线程设置了它，但先前状态已经包含
// `REGISTERING` bit，**要么**是另一个并发线程正处于 `WAKING` critical section。
// 无论哪种情况，都不需要采取进一步动作。
//
// 如果当前线程是唯一并发的 `wake` 调用，并且另一个线程正处于 `register` critical section，
// 当那个线程**退出** `register` critical section 时，它会观察到 `WAKING` bit，并自行处理 waker。
//
// 如果另一个线程正处于 `waker` critical section，则由它处理调用方任务的唤醒。
//
// # 一个可能的竞态（已安全处理）
//
// 设想以下情况：
//
// * 线程 A 取得 `wake` 锁并唤醒一个任务。
//
// * 在线程 A 释放 `wake` 锁之前，被唤醒的任务已被调度。
//
// * 线程 B 尝试唤醒该任务。理论上这应导致任务被唤醒，但由于线程 A 仍持有 wake 锁，
//   线程 B 无法完成该操作。
//
// 处理该情况的方式是要求 `AtomicWaker` 的用户在尝试观察导致任务被唤醒的应用状态变化之前，
// **先**调用 `register`。waker 也会在调用 wake 之前改变应用状态。
//
// 因此，该任务会执行以下两种行为之一：
//
// 1. 观察到线程 B 正在为其唤醒的应用状态变化。此时丢失线程 B 的 wake 是可以接受的。
//
// 2. 在尝试观察应用状态前调用 register。由于线程 A 仍持有 `wake` 锁，`register` 调用会导致
//    任务自唤醒，并再次被调度。
//
// # 中文实现摘要
//
// - `register` 是 producer：先用 Acquire CAS 进入 `REGISTERING`，写入新的 `Waker`，
//   再用 AcqRel 释放状态。
// - `wake` 是 consumer：用 AcqRel 设置 `WAKING`，如果拿到独占权就取出并唤醒 waker。
// - 当 `register` 释放状态时发现 `WAKING` bit，说明 wake 与注册重叠；注册线程会取出刚写入的
//   waker 并自行唤醒，避免丢失这次 wake。
// - `AtomicWaker` 只保证内存安全；多个并发 `register` 会竞争同一个槽位，
//   调用者仍需外部协议决定谁该注册。

/// 空闲状态。
const WAITING: usize = 0;

/// 正在向 `AtomicWaker` cell 注册新的 waker 值。
const REGISTERING: usize = 0b01;

/// 当前注册到 `AtomicWaker` cell 的任务正在被唤醒。
const WAKING: usize = 0b10;

impl AtomicWaker {
    /// 创建一个 `AtomicWaker`。
    pub(crate) fn new() -> AtomicWaker {
        AtomicWaker {
            state: AtomicUsize::new(WAITING),
            waker: UnsafeCell::new(None),
        }
    }

    /*
    /// 注册当前 waker，使其在调用 `wake` 时收到通知。
    pub(crate) fn register(&self, waker: Waker) {
        self.do_register(waker);
    }
    */

    /// 注册提供的 waker，使其在调用 `wake` 时收到通知。
    ///
    /// 新 waker 会取代先前通过 `register` 注册的任何 waker。根据 memory ordering 规则，
    /// 发生在一次 `register` 调用之后的任何 `wake` 调用，都会唤醒该 `register`
    /// 调用方的任务。
    ///
    /// 在多个其他线程并发调用 `wake` 的同时调用 `register` 是安全的。这会让 `register`
    /// 调用方的当前任务被唤醒一次。
    ///
    /// 该函数可以安全地并发调用，但通常不应这样做。并发 `register` 调用会尝试注册不同的待唤醒任务。
    /// 其中一个调用方会胜出并设置其任务，但不保证哪个调用方会成功。
    pub(crate) fn register_by_ref(&self, waker: &Waker) {
        self.do_register(waker);
    }

    fn do_register<W>(&self, waker: W)
    where
        W: WakerRef,
    {
        fn catch_unwind<F: FnOnce() -> R, R>(f: F) -> std::thread::Result<R> {
            std::panic::catch_unwind(AssertUnwindSafe(f))
        }

        match self
            .state
            .compare_exchange(WAITING, REGISTERING, Acquire, Acquire)
            .unwrap_or_else(|x| x)
        {
            WAITING => {
                unsafe {
                    // 进入 `REGISTERING` 后，本线程独占 `waker` cell；即使 `into_waker`
                    // panic，也必须在返回前恢复 `WAITING`，否则后续注册会永久认为 cell 被占用。
                    let new_waker_or_panic = catch_unwind(move || waker.into_waker());

                    // 把字段设置为包含新 waker；如果 `into_waker` panic，则保留旧值。
                    let mut maybe_panic = None;
                    let mut old_waker = None;
                    match new_waker_or_panic {
                        Ok(new_waker) => {
                            old_waker = self.waker.with_mut(|t| (*t).take());
                            self.waker.with_mut(|t| *t = Some(new_waker));
                        }
                        Err(panic) => maybe_panic = Some(panic),
                    }

                    // 释放锁。如果状态转换时包含 `WAKING` bit，说明有一次 wake 并发发生，
                    // 因此必须移除并唤醒该 waker。
                    //
                    // 先假设状态是 `REGISTERING`，因为这是刚刚设置的状态。
                    let res = self
                        .state
                        .compare_exchange(REGISTERING, WAITING, AcqRel, Acquire);

                    match res {
                        Ok(_) => {
                            // 如果放入该 waker 的是其他人，不应把它的 panic 交给当前调用方。
                            let _ = catch_unwind(move || {
                                drop(old_waker);
                            });
                        }
                        Err(actual) => {
                            // 只有在并发线程调用了 `wake` 时才能抵达该分支。此时 `actual`
                            // **必须**是 `REGISTERING | WAKING`。
                            debug_assert_eq!(actual, REGISTERING | WAKING);

                            // 取出 waker，等原子操作完成后唤醒它。
                            let mut waker = self.waker.with_mut(|t| (*t).take());

                            // 直接 swap 即可，因为当 state == `REGISTERING | WAKING` 时，
                            // 没有人能改变状态。
                            self.state.swap(WAITING, AcqRel);

                            // 如果 `into_waker` panic，则 waker 槽中的实际上是旧 waker。
                            if maybe_panic.is_some() {
                                old_waker = waker.take();
                            }

                            // 如果放入该 waker 的是其他人，不应把它的 panic 交给当前调用方。
                            if let Some(old_waker) = old_waker {
                                let _ = catch_unwind(move || {
                                    old_waker.wake();
                                });
                            }

                            // 原子 swap 已完成，现在唤醒 waker 并返回。
                            //
                            // 如果这里 panic，则会停留在已消费状态，并把 panic 返回给调用方。
                            if let Some(waker) = waker {
                                debug_assert!(maybe_panic.is_none());
                                waker.wake();
                            }
                        }
                    }

                    if let Some(panic) = maybe_panic {
                        // 如果 `into_waker` panic，把 panic 返回给调用方。
                        resume_unwind(panic);
                    }
                }
            }
            WAKING => {
                // `wake` 正在取出旧 waker。新注册的 waker 还没有进入 cell，
                // 因此由当前 `register` 调用直接唤醒它，维持“注册后若发生 wake 则会被唤醒”的语义。
                // 当前正在唤醒任务，也就是正在旧 waker 上调用 `wake`。
                // 因此这里在新 waker 上调用 wake。
                //
                // 如果这里 panic，则由其他人负责恢复 waker 状态。
                waker.wake();

                // 这等价于 spin lock，因此使用 spin hint。
                hint::spin_loop();
            }
            state => {
                // 这种情况下，一个并发线程正持有 "registering" 锁。由于竞争调用 `register`
                // 通常没有太多意义，这很可能表示调用方代码中有 bug。
                //
                // 这里只需要维持内存安全。丢弃这次 `register` 调用是可以接受的。
                debug_assert!(state == REGISTERING || state == REGISTERING | WAKING);
            }
        }
    }

    /// 唤醒最后一次调用 `register` 的任务。
    ///
    /// 如果尚未调用过 `register`，则什么也不做。
    pub(crate) fn wake(&self) {
        if let Some(waker) = self.take_waker() {
            // 如果 wake panic，说明已经消费了该 waker，这是一个合法结果。
            waker.wake();
        }
    }

    /// 尝试从 `AtomicWaker` 中取出 `Waker` 值，供调用方稍后唤醒任务。
    pub(crate) fn take_waker(&self) -> Option<Waker> {
        // 使用 AcqRel ordering，以便 acquire `waker` cell 的值，并与 `AtomicWaker`
        // 关联的内存建立 `release` ordering。
        match self.state.fetch_or(WAKING, AcqRel) {
            WAITING => {
                // SAFETY: 已取得 waking 锁。
                let waker = unsafe { self.waker.with_mut(|t| (*t).take()) };

                // Release 释放 `WAKING` 独占权；后续 Acquire/CAS 的注册者会看到 cell 已空。
                let old_state = self.state.swap(WAITING, Release);
                debug_assert!(old_state == WAKING);

                waker
            }
            state => {
                // 有并发线程正在更新关联的 waker。
                //
                // `WAKING` bit 已设置，无需再做其他事。是否存在并发注册线程都不重要。
                //
                debug_assert!(
                    state == REGISTERING || state == REGISTERING | WAKING || state == WAKING
                );
                None
            }
        }
    }
}

impl Default for AtomicWaker {
    fn default() -> Self {
        AtomicWaker::new()
    }
}

impl fmt::Debug for AtomicWaker {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(fmt, "AtomicWaker")
    }
}

// Safety: `waker` 的内部可变性由 `state` 原子状态机串行化；跨线程移动或共享时，
// 只有持有 `REGISTERING`/`WAKING` 状态的线程能访问 `UnsafeCell`。
unsafe impl Send for AtomicWaker {}

// Safety: 同上。并发调用最多竞争状态 bit，不会同时取得对 `waker` cell 的可变访问。
unsafe impl Sync for AtomicWaker {}

trait WakerRef {
    fn wake(self);
    fn into_waker(self) -> Waker;
}

impl WakerRef for Waker {
    fn wake(self) {
        self.wake();
    }

    fn into_waker(self) -> Waker {
        self
    }
}

impl WakerRef for &Waker {
    fn wake(self) {
        self.wake_by_ref();
    }

    fn into_waker(self) -> Waker {
        self.clone()
    }
}
