#![allow(unreachable_pub)]
use crate::{
    runtime::{Handle, BOX_FUTURE_THRESHOLD},
    task::{JoinHandle, LocalSet},
    util::trace::SpawnMeta,
};
use std::{future::Future, io, mem};

/// 用于配置新任务属性的构造器。
///
/// **注意**：这是一个[不稳定 API][unstable]。
/// 该类型的公开 API 可能在 1.x 版本中发生破坏性变化，详情见[不稳定功能文档][unstable]。
///
/// 可链式调用方法来配置任务。
///
/// 目前只有一个配置选项：
///
/// - [`name`]：指定与任务关联的名称。
///
/// `Builder` 可以派生三类任务：
///
/// - [`spawn_local`]：执行非 [`Send`] future。
/// - [`spawn`]：在运行时上执行 [`Send`] future。
/// - [`spawn_blocking`]：在阻塞线程池中执行阻塞代码。
///
/// ## 示例
///
/// ```no_run
/// use tokio::net::{TcpListener, TcpStream};
///
/// use std::io;
///
/// async fn process(socket: TcpStream) {
///     // ...
/// # drop(socket);
/// }
///
/// #[tokio::main]
/// async fn main() -> io::Result<()> {
///     let listener = TcpListener::bind("127.0.0.1:8080").await?;
///
///     loop {
///         let (socket, _) = listener.accept().await?;
///
///         tokio::task::Builder::new()
///             .name("tcp connection handler")
///             .spawn(async move {
    ///                 // 并发处理每个 socket。
///                 process(socket).await
///             })?;
///     }
/// }
/// ```
/// [unstable]: crate#unstable-features
/// [`name`]: Builder::name
/// [`spawn_local`]: Builder::spawn_local
/// [`spawn`]: Builder::spawn
/// [`spawn_blocking`]: Builder::spawn_blocking
#[derive(Default, Debug)]
#[cfg_attr(docsrs, doc(cfg(all(tokio_unstable, feature = "tracing"))))]
pub struct Builder<'a> {
    name: Option<&'a str>,
}

impl<'a> Builder<'a> {
    /// 创建新的任务构造器。
    pub fn new() -> Self {
        Self::default()
    }

    /// 为即将派生的任务设置名称。
    pub fn name(&self, name: &'a str) -> Self {
        Self { name: Some(name) }
    }

    /// 使用此构造器的设置，在当前运行时上派生任务。
    ///
    /// # 何时 panic
    ///
    /// 如果在 Tokio 运行时之外调用此方法，则 panic。
    ///
    /// 更多细节见 [`task::spawn`](crate::task::spawn())。
    #[track_caller]
    pub fn spawn<Fut>(self, future: Fut) -> io::Result<JoinHandle<Fut::Output>>
    where
        Fut: Future + Send + 'static,
        Fut::Output: Send + 'static,
    {
        let fut_size = mem::size_of::<Fut>();
        Ok(if fut_size > BOX_FUTURE_THRESHOLD {
            super::spawn::spawn_inner(Box::pin(future), SpawnMeta::new(self.name, fut_size))
        } else {
            super::spawn::spawn_inner(future, SpawnMeta::new(self.name, fut_size))
        })
    }

    /// 使用此构造器的设置，在指定的[运行时句柄][runtime handle]上派生任务。
    ///
    /// 更多细节见 [`Handle::spawn`]。
    ///
    /// [runtime handle]: crate::runtime::Handle
    /// [`Handle::spawn`]: crate::runtime::Handle::spawn
    #[track_caller]
    pub fn spawn_on<Fut>(self, future: Fut, handle: &Handle) -> io::Result<JoinHandle<Fut::Output>>
    where
        Fut: Future + Send + 'static,
        Fut::Output: Send + 'static,
    {
        let fut_size = mem::size_of::<Fut>();
        Ok(if fut_size > BOX_FUTURE_THRESHOLD {
            handle.spawn_named(Box::pin(future), SpawnMeta::new(self.name, fut_size))
        } else {
            handle.spawn_named(future, SpawnMeta::new(self.name, fut_size))
        })
    }

    /// 使用此构造器的设置，在当前 [`LocalSet`] 或 [`LocalRuntime`] 上派生 `!Send` 任务。
    ///
    /// 被派生的 future 会在调用 `spawn_local` 的同一线程上运行。
    /// 该方法只能在[本地任务集][`LocalSet`]或 [`LocalRuntime`] 的上下文中调用。
    ///
    /// # 何时 panic
    ///
    /// 如果在[本地任务集][`LocalSet`]或 [`LocalRuntime`] 之外调用此函数，则 panic。
    ///
    /// 更多细节见 [`task::spawn_local`]。
    ///
    /// [`task::spawn_local`]: crate::task::spawn_local
    /// [`LocalSet`]: crate::task::LocalSet
    /// [`LocalRuntime`]: crate::runtime::LocalRuntime
    #[track_caller]
    pub fn spawn_local<Fut>(self, future: Fut) -> io::Result<JoinHandle<Fut::Output>>
    where
        Fut: Future + 'static,
        Fut::Output: 'static,
    {
        let fut_size = mem::size_of::<Fut>();
        Ok(if fut_size > BOX_FUTURE_THRESHOLD {
            super::local::spawn_local_inner(Box::pin(future), SpawnMeta::new(self.name, fut_size))
        } else {
            super::local::spawn_local_inner(future, SpawnMeta::new(self.name, fut_size))
        })
    }

    /// 使用此构造器的设置，在指定 [`LocalSet`] 上派生 `!Send` 任务。
    ///
    /// 更多细节见 [`LocalSet::spawn_local`]。
    ///
    /// [`LocalSet::spawn_local`]: crate::task::LocalSet::spawn_local
    /// [`LocalSet`]: crate::task::LocalSet
    #[track_caller]
    pub fn spawn_local_on<Fut>(
        self,
        future: Fut,
        local_set: &LocalSet,
    ) -> io::Result<JoinHandle<Fut::Output>>
    where
        Fut: Future + 'static,
        Fut::Output: 'static,
    {
        let fut_size = mem::size_of::<Fut>();
        Ok(if fut_size > BOX_FUTURE_THRESHOLD {
            local_set.spawn_named(Box::pin(future), SpawnMeta::new(self.name, fut_size))
        } else {
            local_set.spawn_named(future, SpawnMeta::new(self.name, fut_size))
        })
    }

    /// 在阻塞线程池上派生阻塞代码。
    ///
    /// # 何时 panic
    ///
    /// 如果在 Tokio 运行时之外调用此方法，则 panic。
    ///
    /// 更多细节见 [`task::spawn_blocking`](crate::task::spawn_blocking)。
    #[track_caller]
    pub fn spawn_blocking<Function, Output>(
        self,
        function: Function,
    ) -> io::Result<JoinHandle<Output>>
    where
        Function: FnOnce() -> Output + Send + 'static,
        Output: Send + 'static,
    {
        let handle = Handle::current();
        self.spawn_blocking_on(function, &handle)
    }

    /// 在指定[运行时句柄][runtime handle]的阻塞线程池上派生阻塞代码。
    ///
    /// 更多细节见 [`Handle::spawn_blocking`]。
    ///
    /// [runtime handle]: crate::runtime::Handle
    /// [`Handle::spawn_blocking`]: crate::runtime::Handle::spawn_blocking
    #[track_caller]
    pub fn spawn_blocking_on<Function, Output>(
        self,
        function: Function,
        handle: &Handle,
    ) -> io::Result<JoinHandle<Output>>
    where
        Function: FnOnce() -> Output + Send + 'static,
        Output: Send + 'static,
    {
        use crate::runtime::Mandatory;
        let fn_size = mem::size_of::<Function>();
        let (join_handle, spawn_result) = if fn_size > BOX_FUTURE_THRESHOLD {
            handle.inner.blocking_spawner().spawn_blocking_inner(
                Box::new(function),
                Mandatory::NonMandatory,
                SpawnMeta::new(self.name, fn_size),
                handle,
            )
        } else {
            handle.inner.blocking_spawner().spawn_blocking_inner(
                function,
                Mandatory::NonMandatory,
                SpawnMeta::new(self.name, fn_size),
                handle,
            )
        };

        spawn_result?;
        Ok(join_handle)
    }
}
