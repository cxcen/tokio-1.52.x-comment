pub(crate) use std::sync::atomic::{AtomicU64, Ordering};

/// 将 `AtomicU64` 作为 `StaticAtomicU64` 的别名。
pub(crate) type StaticAtomicU64 = AtomicU64;
