//! Runtime 状态快照。
//!
//! 见 [`Handle::dump`][crate::runtime::Handle::dump]。

use crate::task::Id;
use std::{fmt, future::Future, path::Path};

pub use crate::runtime::task::trace::{trace_with, Root, TraceMeta};

/// 一个 runtime 状态快照。
///
/// # 内容
///
/// 目前快照只暴露 task 列表。每个 task 保存的是 dump 发生时最近一次
/// poll 的 trace，而不是之后持续更新的实时视图。
///
/// 见 [`Handle::dump`][crate::runtime::Handle::dump]。
#[derive(Debug)]
pub struct Dump {
    tasks: Tasks,
}

/// task 快照集合。
///
/// `Tasks` 保持 dump 时收集到的顺序，并通过迭代器只读暴露给调用者。
///
/// 见 [`Handle::dump`][crate::runtime::Handle::dump]。
#[derive(Debug)]
pub struct Tasks {
    tasks: Vec<Task>,
}

/// 单个 task 的快照。
///
/// # 不变量
///
/// - `id` 只保证在本次 dump 采样时能区分 task。
/// - `trace` 是采样得到的执行轨迹，不持有 task 本体。
///
/// 见 [`Handle::dump`][crate::runtime::Handle::dump]。
#[derive(Debug)]
pub struct Task {
    id: Id,
    trace: Trace,
}

/// 表示一个不应被解引用的地址。
///
/// # 目的
///
/// 公开 API 返回 raw pointer 以贴近 backtrace 生态；内部用 `Address`
/// 包一层，只是为了明确 auto trait 行为。
#[derive(Copy, Clone, Debug)]
struct Address(*mut std::ffi::c_void);

// Safety: `Address` 只作为不透明地址值传递，Tokio 不会通过它解引用内存。
unsafe impl Send for Address {}
unsafe impl Sync for Address {}

/// 回溯 symbol。
///
/// 这个结构体提供访问 backtrace symbol 的方法，类似于
/// [`backtrace::BacktraceSymbol`]。
#[derive(Clone, Debug)]
pub struct BacktraceSymbol {
    name: Option<Box<[u8]>>,
    name_demangled: Option<Box<str>>,
    addr: Option<Address>,
    filename: Option<std::path::PathBuf>,
    lineno: Option<u32>,
    colno: Option<u32>,
}

impl BacktraceSymbol {
    /// 从 `backtrace` crate 的 symbol 拷贝出公开 API 需要的稳定字段。
    pub(crate) fn from_backtrace_symbol(sym: &backtrace::BacktraceSymbol) -> Self {
        let name = sym.name();
        Self {
            name: name.as_ref().map(|name| name.as_bytes().into()),
            name_demangled: name.map(|name| format!("{name}").into()),
            addr: sym.addr().map(Address),
            filename: sym.filename().map(From::from),
            lineno: sym.lineno(),
            colno: sym.colno(),
        }
    }

    /// 返回 symbol 的原始名称。
    pub fn name_raw(&self) -> Option<&[u8]> {
        self.name.as_deref()
    }

    /// 返回 symbol 的 demangle 后名称。
    pub fn name_demangled(&self) -> Option<&str> {
        self.name_demangled.as_deref()
    }

    /// 返回这个 symbol 的起始地址。
    pub fn addr(&self) -> Option<*mut std::ffi::c_void> {
        self.addr.map(|addr| addr.0)
    }

    /// 返回定义该函数的文件名。如果缺少 debuginfo，这很可能返回 `None`。
    pub fn filename(&self) -> Option<&Path> {
        self.filename.as_deref()
    }

    /// 返回该 symbol 当前执行位置的行号。
    ///
    /// 如果缺少 debuginfo，这很可能返回 `None`。
    pub fn lineno(&self) -> Option<u32> {
        self.lineno
    }

    /// 返回该 symbol 当前执行位置的列号。
    ///
    /// 如果缺少 debuginfo，这很可能返回 `None`。
    pub fn colno(&self) -> Option<u32> {
        self.colno
    }
}

/// 回溯 frame。
///
/// 这个结构体表示捕获到的 backtrace 中的一个栈帧，类似于
/// [`backtrace::BacktraceFrame`]。
#[derive(Clone, Debug)]
pub struct BacktraceFrame {
    ip: Address,
    symbol_address: Address,
    symbols: Box<[BacktraceSymbol]>,
}

impl BacktraceFrame {
    /// 将已解析的 `backtrace::BacktraceFrame` 转换为 Tokio 自己的快照类型。
    ///
    /// 这里会复制 frame 内的 symbol 数据，调用者随后不需要继续持有原始
    /// `backtrace` 对象。
    pub(crate) fn from_resolved_backtrace_frame(frame: &backtrace::BacktraceFrame) -> Self {
        Self {
            ip: Address(frame.ip()),
            symbol_address: Address(frame.symbol_address()),
            symbols: frame
                .symbols()
                .iter()
                .map(BacktraceSymbol::from_backtrace_symbol)
                .collect(),
        }
    }

    /// 返回该 frame 的 instruction pointer。
    ///
    /// 其精确定义见目标平台的 ABI 文档。
    pub fn ip(&self) -> *mut std::ffi::c_void {
        self.ip.0
    }

    /// 返回该函数 frame 的起始 symbol 地址。
    pub fn symbol_address(&self) -> *mut std::ffi::c_void {
        self.symbol_address.0
    }

    /// 返回该 backtrace frame 中 symbol 的迭代器。
    ///
    /// 由于内联，一个 frame 可能对应多个 [`BacktraceSymbol`] 项。列出的第一个
    /// symbol 是“最内层函数”，最后一个 symbol 是最外层函数（最后的调用者）。
    pub fn symbols(&self) -> impl Iterator<Item = &BacktraceSymbol> {
        self.symbols.iter()
    }
}

/// 捕获到的 backtrace。
///
/// 这个结构体提供对各个 backtrace frame 的访问，类似于 [`backtrace::Backtrace`]。
#[derive(Clone, Debug)]
pub struct Backtrace {
    frames: Box<[BacktraceFrame]>,
}

impl Backtrace {
    /// 返回该 backtrace 中的 frame，最内层 frame（在 task dump 中通常是叶子
    /// future 的 poll 函数）排在最前。
    pub fn frames(&self) -> impl Iterator<Item = &BacktraceFrame> {
        self.frames.iter()
    }
}

/// task 最近一次 poll 的执行 trace。
///
/// <div class="warning">
///
/// 无论是通过 [`Display`][std::fmt::Display] 实现，还是通过
/// [`resolve_backtraces`][Trace::resolve_backtraces] 解析 backtrace，都会解析
/// debuginfo。这可能是 CPU 开销较大的操作，并且耗时具有平台差异，通常可能超过
/// 100 毫秒，尤其是在当前进程的二进制文件较大时。某些平台可能会在内部缓存部分
/// debuginfo，因此连续调用 `resolve_backtraces` 可能比第一次更快，但所有保证都取决于平台。
///
/// 为避免阻塞 runtime，建议在 [`spawn_blocking()`][crate::task::spawn_blocking]
/// 中解析 backtrace，并配合某种并发限制机制，避免产生意料之外的性能影响。
/// </div>
///
/// 见 [`Handle::dump`][crate::runtime::Handle::dump]。
#[derive(Debug)]
pub struct Trace {
    inner: super::task::trace::Trace,
}

impl Trace {
    /// 解析并返回该 trace 中参与 poll 的 backtrace 列表。
    ///
    /// 这里包含的具体 backtrace 尚不稳定，未来可能改变。不过，对底层 Tokio future 的每次
    /// [`poll`] 调用通常都会对应一个 [`Backtrace`]。因此，如果使用了类似 [`join!`]
    /// 的结构，join 中的每个 future 都会有一个 backtrace。
    ///
    /// [`poll`]: std::future::Future::poll
    /// [`join!`]: macro@join
    pub fn resolve_backtraces(&self) -> Vec<Backtrace> {
        self.inner
            .backtraces()
            .iter()
            .map(|backtrace| {
                let mut backtrace = backtrace::Backtrace::from(backtrace.clone());
                backtrace.resolve();
                Backtrace {
                    frames: backtrace
                        .frames()
                        .iter()
                        .map(BacktraceFrame::from_resolved_backtrace_frame)
                        .collect(),
                }
            })
            .collect()
    }

    /// 以 tracing 模式运行函数 `f`，并返回函数结果和生成的 [`Trace`]。
    ///
    /// 通常会把某个 future 的 poll 函数作为 `f` 传入；返回的 backtrace 可以说明该 future
    /// 正在做什么。
    ///
    /// 如果想知道程序中*所有 task* 正在做什么，请改用 [`Handle::dump`]。关于 dump 的更多文档
    /// 也见 [`Handle::dump`]；不过与 [`Handle::dump`] 不同，本函数通常不会比直接调用 `f`
    /// 慢太多。
    ///
    /// 由于 tracing 的实现方式，Tokio 叶子 future 通常不会执行实际工作，而是执行等价于
    /// `yield_now` 的操作（返回 `Poll::Pending` 并安排当前 context 再次执行）。这意味着除非
    /// 最终在 `capture` 外部调用该 future，否则它可能不会继续推进。
    ///
    /// [`Handle::dump`]: crate::runtime::Handle::dump
    ///
    /// 示例用法：
    /// ```
    /// use std::future::Future;
    /// use std::task::Poll;
    /// use tokio::runtime::dump::Trace;
    ///
    /// # async fn test_fn() {
    /// // 某个 future
    /// let mut test_future = std::pin::pin!(async move { tokio::task::yield_now().await; 0 });
    ///
    /// // trace 一次，观察它正在做什么
    /// let (trace, res) = Trace::root(std::future::poll_fn(|cx| {
    ///     let (res, trace) = Trace::capture(|| test_future.as_mut().poll(cx));
    ///     Poll::Ready((trace, res))
    /// })).await;
    ///
    /// // 在 `capture` 外部 await，让它完成
    /// let output = match res {
    ///    Poll::Ready(output) => output,
    ///    Poll::Pending => test_future.await,
    /// };
    ///
    /// println!("{trace}");
    /// # }
    /// ```
    ///
    /// ### 嵌套调用
    ///
    /// 嵌套调用 `capture` 可能返回不完整的 trace，但不会产生其他不期望的行为（例如不会 panic）。
    pub fn capture<F, R>(f: F) -> (R, Trace)
    where
        F: FnOnce() -> R,
    {
        let (res, trace) = super::task::trace::Trace::capture(f);
        (res, Trace { inner: trace })
    }

    /// 为使用 [`Trace::capture`] 捕获的 stack trace 创建 root。root 之上的 stack frame
    /// 不会被捕获。
    ///
    /// 可以嵌套多个 [`Root`] future。捕获会在第一个 root 处停止。没有 [`Root`] 也可以，
    /// 但不保证捕获会在哪里停止。
    pub fn root<F>(f: F) -> Root<F>
    where
        F: Future,
    {
        crate::runtime::task::trace::Trace::root(f)
    }
}

impl Dump {
    /// 用采样得到的 task 列表构造 runtime dump。
    ///
    /// 调度器在收集完成后调用该函数；此处只负责包装数据，不再触碰 runtime
    /// 内部队列或 task 状态。
    pub(crate) fn new(tasks: Vec<Task>) -> Self {
        Self {
            tasks: Tasks { tasks },
        }
    }

    /// 此快照中的 task。
    pub fn tasks(&self) -> &Tasks {
        &self.tasks
    }
}

impl Tasks {
    /// 遍历 task。
    pub fn iter(&self) -> impl Iterator<Item = &Task> {
        self.tasks.iter()
    }
}

impl Task {
    /// 构造单个 task 的 dump 快照。
    ///
    /// `trace` 已经由调度器的 taskdump 路径捕获完成，`Task` 只负责把它
    /// 转换为公开的 `Trace` 包装类型。
    pub(crate) fn new(id: Id, trace: super::task::trace::Trace) -> Self {
        Self {
            id,
            trace: Trace { inner: trace },
        }
    }

    /// 返回一个 [task ID]，该 ID 相对于 dump 时已经 spawn 的其他 task 唯一标识此 task。
    ///
    /// **注意**：这是一个 [unstable API][unstable]。此类型的公开 API 可能在 1.x 版本中破坏兼容。
    /// 详情见 [unstable features 文档][unstable]。
    ///
    /// [task ID]: crate::task::Id
    /// [unstable]: crate#unstable-features
    #[cfg(tokio_unstable)]
    #[cfg_attr(docsrs, doc(cfg(tokio_unstable)))]
    pub fn id(&self) -> Id {
        self.id
    }

    /// 此 task 状态的 trace。
    pub fn trace(&self) -> &Trace {
        &self.trace
    }
}

impl fmt::Display for Trace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}
