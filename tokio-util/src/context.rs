//! 与 Tokio 运行时上下文相关的 future 工具。
//!
//! 许多 Tokio API（定时器 `sleep`、I/O 驱动注册等）在被 `poll` 时，会从**线程局部**的
//! 「运行时上下文」中查找当前的运行时 [`Handle`]。如果一个本应跑在 Tokio 上的 future 实际
//! 是被**另一个执行器/运行时**驱动的，那么这些 API 找不到上下文就会 panic。
//!
//! 本模块提供的封装允许把 Tokio 的运行时上下文「附着」到任意 future 上：每次 `poll`
//! 之前先进入该上下文，`poll` 返回后再退出。这样就能在不具备 Tokio 上下文的执行器里，
//! 安全地驱动依赖 Tokio 的库——典型场景是要在第三方 runtime 中复用某个基于 Tokio 的库。

use pin_project_lite::pin_project;
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::runtime::{Handle, Runtime};

pin_project! {
    /// `TokioContext` 让那些「必须运行在 Tokio 上下文中」的 future 得以在**非 Tokio**
    /// 运行时上被驱动。
    ///
    /// 它内部持有一个指向运行时的 [`Handle`]。`Handle` 可通过 [`Runtime::handle()`] 获得。
    /// 每次 `poll` 时它先调用 `handle.enter()` 进入该运行时上下文，于是被包裹的 future
    /// 在 `poll` 期间就能正常访问 Tokio 的定时器、I/O 驱动等设施；`poll` 一返回，进入守卫
    /// 随即析构、退出上下文。
    ///
    /// 注意：`TokioContext` 仅在它所关联的 `Runtime` **尚未被销毁**时才有效。你必须保证
    /// `Runtime` 的存活时间覆盖整个 future 的执行过程——`Handle` 只是个句柄，并不延长运行时
    /// 的生命周期；运行时一旦被 drop，进入其上下文会导致 panic。
    ///
    /// **警告：** 若把 `TokioContext` 与[当前线程][current thread]运行时搭配使用，那个运行时
    /// 必须正处于某次 `block_on` 调用之中，被包裹的 future 才能正常工作（当前线程运行时的
    /// 定时器/IO 驱动只在 `block_on` 期间被驱动）。因此推荐使用[多线程][multi thread]运行时，
    /// 哪怕你把它配置成只启动一个工作线程。
    ///
    /// # Examples
    ///
    /// 下面的例子创建了两个运行时，但只在其中一个上[启用计时器][enables time]。随后它借用
    /// 「开启了计时器」那个运行时的上下文，把一个 [`sleep`] future 放到「关闭了计时器」的
    /// 运行时上去执行——若没有 `TokioContext` 附着上下文，这个 `sleep` 会因为找不到计时器而 panic。
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::time::{sleep, Duration};
    /// use tokio_util::context::RuntimeExt;
    ///
    /// // This runtime has timers enabled.
    /// let rt = tokio::runtime::Builder::new_multi_thread()
    ///     .enable_all()
    ///     .build()
    ///     .unwrap();
    ///
    /// // This runtime has timers disabled.
    /// let rt2 = tokio::runtime::Builder::new_multi_thread()
    ///     .build()
    ///     .unwrap();
    ///
    /// // Wrap the sleep future in the context of rt.
    /// let fut = rt.wrap(async { sleep(Duration::from_millis(2)).await });
    ///
    /// // Execute the future on rt2.
    /// rt2.block_on(fut);
    /// # }
    /// ```
    ///
    /// [`Handle`]: struct@tokio::runtime::Handle
    /// [`Runtime::handle()`]: fn@tokio::runtime::Runtime::handle
    /// [`RuntimeExt`]: trait@crate::context::RuntimeExt
    /// [`new_static`]: fn@Self::new_static
    /// [`sleep`]: fn@tokio::time::sleep
    /// [current thread]: fn@tokio::runtime::Builder::new_current_thread
    /// [enables time]: fn@tokio::runtime::Builder::enable_time
    /// [multi thread]: fn@tokio::runtime::Builder::new_multi_thread
    pub struct TokioContext<F> {
        #[pin]
        inner: F,
        handle: Handle,
    }
}

impl<F> TokioContext<F> {
    /// 把给定的 future 与某个 `Handle` 背后运行时的上下文关联起来。
    ///
    /// 该构造函数要求 future 满足 `'static`，以此**放弃**对「运行时是否仍存活」的借用检查
    /// （没有生命周期把 future 与运行时绑定）。换言之，保证运行时存活的责任完全落在调用者
    /// 身上：若运行时已被 drop，后续 `poll` 进入其上下文会 panic。
    ///
    /// # Examples
    ///
    /// This is the same as the example above, but uses the `new` constructor
    /// rather than [`RuntimeExt::wrap`].
    ///
    /// 与上面的例子等价，只是改用 `new` 构造函数而非 [`RuntimeExt::wrap`]。
    ///
    /// [`RuntimeExt::wrap`]: fn@RuntimeExt::wrap
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::time::{sleep, Duration};
    /// use tokio_util::context::TokioContext;
    ///
    /// // This runtime has timers enabled.
    /// let rt = tokio::runtime::Builder::new_multi_thread()
    ///     .enable_all()
    ///     .build()
    ///     .unwrap();
    ///
    /// // This runtime has timers disabled.
    /// let rt2 = tokio::runtime::Builder::new_multi_thread()
    ///     .build()
    ///     .unwrap();
    ///
    /// let fut = TokioContext::new(
    ///     async { sleep(Duration::from_millis(2)).await },
    ///     rt.handle().clone(),
    /// );
    ///
    /// // Execute the future on rt2.
    /// rt2.block_on(fut);
    /// # }
    /// ```
    pub fn new(future: F, handle: Handle) -> TokioContext<F> {
        TokioContext {
            inner: future,
            handle,
        }
    }

    /// 获取该 `TokioContext` 内部所持 `Handle` 的引用。
    pub fn handle(&self) -> &Handle {
        &self.handle
    }

    /// 解除 Tokio 运行时与被包裹 future 之间的关联，取回原始 future。
    pub fn into_inner(self) -> F {
        self.inner
    }
}

impl<F: Future> Future for TokioContext<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let me = self.project();
        let handle = me.handle;
        let fut = me.inner;

        // 在 poll 内部 future 之前进入运行时上下文：`_enter` 守卫在本次 poll 的整个作用域内
        // 把当前线程标记为「处于该 Tokio 运行时上下文中」，使 future 内的 sleep / IO 注册等
        // 能找到运行时。守卫在函数返回时析构，自动退出上下文，因此上下文只在 poll 期间生效。
        let _enter = handle.enter();
        fut.poll(cx)
    }
}

/// 扩展 trait：为 `Runtime` 提供把 `Handle` 与 `Future` 一步打包的便捷方法。
pub trait RuntimeExt {
    /// 创建一个 [`TokioContext`]，包裹给定 future，使其在**当前这个运行时**的上下文中运行。
    ///
    /// # Examples
    ///
    /// 下面的例子创建了两个运行时，但只在其中一个上[启用计时器][enables time]。随后它借用
    /// 「开启了计时器」那个运行时的上下文，把一个 [`sleep`] future 放到「关闭了计时器」的
    /// 运行时上去执行。
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use tokio::time::{sleep, Duration};
    /// use tokio_util::context::RuntimeExt;
    ///
    /// // This runtime has timers enabled.
    /// let rt = tokio::runtime::Builder::new_multi_thread()
    ///     .enable_all()
    ///     .build()
    ///     .unwrap();
    ///
    /// // This runtime has timers disabled.
    /// let rt2 = tokio::runtime::Builder::new_multi_thread()
    ///     .build()
    ///     .unwrap();
    ///
    /// // Wrap the sleep future in the context of rt.
    /// let fut = rt.wrap(async { sleep(Duration::from_millis(2)).await });
    ///
    /// // Execute the future on rt2.
    /// rt2.block_on(fut);
    /// # }
    /// ```
    ///
    /// [`TokioContext`]: struct@crate::context::TokioContext
    /// [`sleep`]: fn@tokio::time::sleep
    /// [enables time]: fn@tokio::runtime::Builder::enable_time
    fn wrap<F: Future>(&self, fut: F) -> TokioContext<F>;
}

impl RuntimeExt for Runtime {
    fn wrap<F: Future>(&self, fut: F) -> TokioContext<F> {
        TokioContext {
            inner: fut,
            handle: self.handle().clone(),
        }
    }
}
