use std::alloc::Layout;
use std::fmt;
use std::future::{self, Future};
use std::mem::{self, ManuallyDrop};
use std::pin::Pin;
use std::ptr;
use std::task::{Context, Poll};

/// 一个可复用的 `Pin<Box<dyn Future<Output = T> + Send + 'a>>`。
///
/// 它把一个 future 装箱并 pin 在堆上。当你需要把箱内的 future 替换成另一个
/// future 时，**只要新旧两个 future 的内存布局（`Layout`，即大小与对齐）完全相同，
/// 就会原地复用同一块堆分配**，无需再次 `malloc`/`free`。这在需要反复重建同一个
/// `async fn` 所产生 future 的场景（如 [`PollSemaphore`]、[`PollSender`]）里能消
/// 除大量分配开销。
///
/// 注意：箱内存的是 trait object（`dyn Future`），所以替换 future 时 vtable 指针
/// 也会随之更新；复用的只是底层那块堆内存，而不是类型。
///
/// [`PollSemaphore`]: crate::sync::PollSemaphore
/// [`PollSender`]: crate::sync::PollSender
pub struct ReusableBoxFuture<'a, T> {
    boxed: Pin<Box<dyn Future<Output = T> + Send + 'a>>,
}

impl<'a, T> ReusableBoxFuture<'a, T> {
    /// 创建一个 `ReusableBoxFuture<T>`，内部存放传入的 future。
    ///
    /// 这会进行一次堆分配。
    pub fn new<F>(future: F) -> Self
    where
        F: Future<Output = T> + Send + 'a,
    {
        Self {
            boxed: Box::pin(future),
        }
    }

    /// 替换当前箱内存放的 future。
    ///
    /// 仅当新 future 的内存布局与当前 future **不同**时才会重新分配；布局相同时
    /// 原地复用已有堆内存。本方法总能成功：先尝试 [`try_set`] 原地复用，失败
    /// （布局不一致）时退化为重新分配一个新箱。
    ///
    /// [`try_set`]: Self::try_set
    pub fn set<F>(&mut self, future: F)
    where
        F: Future<Output = T> + Send + 'a,
    {
        if let Err(future) = self.try_set(future) {
            *self = Self::new(future);
        }
    }

    /// 替换当前箱内存放的 future，但保证绝不重新分配。
    ///
    /// 若新 future 与当前 future 的大小或对齐不同，无法原地复用，则把传入的
    /// future 原样通过 `Err` 返回给调用方，箱内内容保持不变。
    pub fn try_set<F>(&mut self, future: F) -> Result<(), F>
    where
        F: Future<Output = T> + Send + 'a,
    {
        // 这里把真正的逻辑放进一个不带 `T` 泛型参数的内部函数，是为了绕过类型检查器
        // 的限制：如果直接内联，调用 `pending()` 时编译器无法确认 `T: 'a` 这条约束；
        // 而通过内部函数，`F::Output: 'a` 可以经由 `F: 'a` 传递性地推出，从而合法地
        // 调用 `pending()`。
        #[inline(always)]
        fn real_try_set<'a, F>(
            this: &mut ReusableBoxFuture<'a, F::Output>,
            future: F,
        ) -> Result<(), F>
        where
            F: Future + Send + 'a,
        {
            // `future::Pending<T>` 是零大小类型（ZST），用它做占位永远不会分配。
            // 先把箱内的 future 换成这个占位 future，从而以值的形式取出旧的 `boxed`，
            // 再交给 `reuse_pin_box` 去尝试原地复用其底层堆分配。
            let boxed = mem::replace(&mut this.boxed, Box::pin(future::pending()));
            reuse_pin_box(boxed, future, |boxed| this.boxed = Pin::from(boxed))
        }

        real_try_set(self, future)
    }

    /// 获取箱内 future 的固定（pinned）可变引用。
    pub fn get_pin(&mut self) -> Pin<&mut (dyn Future<Output = T> + Send)> {
        self.boxed.as_mut()
    }

    /// 轮询（poll）箱内存放的 future。
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<T> {
        self.get_pin().poll(cx)
    }
}

impl<T> Future for ReusableBoxFuture<'_, T> {
    type Output = T;

    /// 轮询箱内存放的 future。
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        Pin::into_inner(self).get_pin().poll(cx)
    }
}

// 安全性：
//
// 对 `self.boxed` 唯一会调用的方法是 `poll`，而它要求 `&mut self`。因此即便箱内
// 的 future 本身不是 `Sync`，把 `ReusableBoxFuture` 标记为 `Sync` 也不会带来对
// future 的并发非法访问——任何访问 future 的操作都需要独占（`&mut`）引用，多个
// 线程无法同时持有它。
unsafe impl<T> Sync for ReusableBoxFuture<'_, T> {}

impl<T> fmt::Debug for ReusableBoxFuture<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReusableBoxFuture").finish()
    }
}

/// 尝试把 `boxed`（一个 `Pin<Box<T>>`）底层的堆分配复用来存放 `new_value: U`。
///
/// 当且仅当 `T` 的实际布局（`Layout::for_value`，对 `?Sized` 的 `T` 取的是运行时
/// 布局）与 `U` 的布局完全一致时才会复用：先就地析构旧的 `T`，再把 `U` 写入同一
/// 块内存，最后用 `callback` 把得到的 `Box<U>` 交回调用方。布局不一致时直接把
/// `new_value` 通过 `Err` 返回，原箱在调用前已被取走、此处不再持有。
///
/// 异常安全：旧值 `T` 的析构函数可能 panic。即便如此，我们仍要保证 `callback`
/// 被执行、新值被写入并重新装箱，否则那块堆内存就会泄漏且 `U` 永远不会被放进去。
/// 为此把“写入新值 + 重新装箱 + 调用 callback”这一段放进 [`CallOnDrop`] 守卫里，
/// 让它在析构 panic 展开时也能通过守卫的 `Drop` 跑完。
///
/// # 安全性
///
/// 内部多处 `unsafe` 的前置条件：
/// - `Pin::into_inner_unchecked`：从此刻起我们绝不再构造指向旧 `T` 的非 pin 引用，
///   并且一定会析构掉旧 `T`，因此解除 pin 契约是安全的。
/// - `raw.write(new_value)`：`raw` 指向的内存大小、对齐与 `U` 一致（已用 `Layout`
///   校验过），写入合法。
/// - `Box::from_raw(raw)`：`T` 与 `U` 布局相同；`raw` 来自同一分配器分配的 `Box`；
///   此时 `raw` 已指向一个有效的 `U`（刚写入），因此可安全重建为 `Box<U>`。
/// - `drop_in_place(raw)`：`raw` 指向一个已初始化、对齐正确的 `T`，且之后不再被使用。
fn reuse_pin_box<T: ?Sized, U, O, F>(boxed: Pin<Box<T>>, new_value: U, callback: F) -> Result<O, U>
where
    F: FnOnce(Box<U>) -> O,
{
    let layout = Layout::for_value::<T>(&*boxed);
    if layout != Layout::new::<U>() {
        return Err(new_value);
    }

    // 安全性：从现在开始，我们不会再构造指向旧 `T` 的非 pin 引用，并且一定会析构它，
    // 因此解除 `Pin` 的不可移动契约是安全的。
    let raw: *mut T = Box::into_raw(unsafe { Pin::into_inner_unchecked(boxed) });

    // 析构旧值时可能 panic；即便 panic，我们仍希望把 `callback` 跑完（写入新值、
    // 重新装箱），于是把这部分逻辑放进会在 drop 时执行的守卫类型里。
    let guard = CallOnDrop::new(|| {
        let raw: *mut U = raw.cast::<U>();
        unsafe { raw.write(new_value) };

        // 安全性：
        // - `T` 与 `U` 布局相同；
        // - `raw` 来自与本处使用同一分配器的 `Box`；
        // - `raw` 指向一个有效的 `U`（我们刚写入它）。
        let boxed = unsafe { Box::from_raw(raw) };

        callback(boxed)
    });

    // 析构旧值。
    unsafe { ptr::drop_in_place(raw) };

    // 旧值已正常析构，运行守卫中剩余的逻辑（写入新值并装箱）。
    Ok(guard.call())
}

/// 一个“在析构时调用闭包”的守卫。
///
/// 它有两条触发路径：要么通过 [`call`](Self::call) 主动消费并执行闭包并拿到返回值，
/// 要么在被 `drop`（例如展开 unwinding）时由 [`Drop`] 实现执行闭包。无论哪条路径，
/// 闭包都恰好被调用一次——闭包用 `ManuallyDrop` 包裹，由这两处之一负责 `take` 出来
/// 执行，从而避免重复析构。
struct CallOnDrop<O, F: FnOnce() -> O> {
    f: ManuallyDrop<F>,
}

impl<O, F: FnOnce() -> O> CallOnDrop<O, F> {
    fn new(f: F) -> Self {
        let f = ManuallyDrop::new(f);
        Self { f }
    }
    fn call(self) -> O {
        // 把 `self` 再包一层 `ManuallyDrop`，避免下面取出 `f` 后又触发本类型的
        // `Drop`（那会导致 `f` 被二次 `take`）。
        let mut this = ManuallyDrop::new(self);
        // 安全性：`f` 此前从未被 take 过，这里是唯一一次取出并消费它。
        let f = unsafe { ManuallyDrop::take(&mut this.f) };
        f()
    }
}

impl<O, F: FnOnce() -> O> Drop for CallOnDrop<O, F> {
    fn drop(&mut self) {
        // 安全性：只有未走 `call` 路径（即真正被 drop）时才会到这里，此时 `f`
        // 尚未被 take，取出并执行它恰好一次。
        let f = unsafe { ManuallyDrop::take(&mut self.f) };
        f();
    }
}
