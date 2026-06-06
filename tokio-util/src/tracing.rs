// 内部辅助宏：把对 `tracing::trace!` 的调用包在 `#[cfg(feature = "tracing")]` 之后。
//
// 这样 crate 各处都能直接写 `trace!(...)` 记录日志，而当 `tracing` feature 未启用时，宏
// 展开为空、不产生任何代码也不引入对 `tracing` crate 的依赖。把 feature 判断收拢到这一处，
// 避免在每个调用点重复 `#[cfg(...)]`。
macro_rules! trace {
    ($($arg:tt)*) => {
        #[cfg(feature = "tracing")]
        tracing::trace!($($arg)*);
    };
}
