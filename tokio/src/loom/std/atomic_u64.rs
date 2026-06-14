//! atomic `u64` cell 的实现。在 64 位平台上，这是 `AtomicU64` 的 re-export。
//! 在 32 位平台上，它使用 `Mutex` 实现。

// `AtomicU64` 只能在 `target_has_atomic` 为 64 或更大的目标上使用。
// 一旦 `cfg_target_has_atomic` feature 稳定，就可以把它替换为
// `#[cfg(target_has_atomic = "64")]`.
// 参考：https://github.com/rust-lang/rust/tree/master/src/librustc_target
cfg_has_atomic_u64! {
    #[path = "atomic_u64_native.rs"]
    mod imp;
}

cfg_not_has_atomic_u64! {
    #[path = "atomic_u64_as_mutex.rs"]
    mod imp;
}

pub(crate) use imp::AtomicU64;
