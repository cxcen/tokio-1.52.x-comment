use std::marker::PhantomData;

/// [`LocalRuntime`] 专属配置项。
///
/// # 当前状态
///
/// 当前还没有实际配置字段；这个类型预留给后续只能绑定在本地线程上的配置，
/// 例如 `!Send + !Sync` hook。
///
/// 使用 `LocalOptions::default()` 创建默认配置，并传给 [`Builder::build_local`]。
///
/// [`Builder::build_local`]: crate::runtime::Builder::build_local
/// [`LocalRuntime`]: crate::runtime::LocalRuntime
#[derive(Default, Debug)]
#[non_exhaustive]
pub struct LocalOptions {
    /// 让 `LocalOptions` 成为 `!Send + !Sync` 的 marker。
    ///
    /// 这样未来新增本地线程绑定配置时，不会已经对外承诺该类型可跨线程移动或共享。
    _phantom: PhantomData<*mut u8>,
}
