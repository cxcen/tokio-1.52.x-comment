//! 该模块对 `loom` 与 `std::sync` 这两套同步原语做统一抽象，按是否在跑 loom 测试自动切换。
//!
//! loom 是一个并发模型检查器：在 `cfg(loom)` 测试下，它用自己的 `Arc`/`Mutex` 替身穷举
//! 各种线程交错与内存序，以发现数据竞争和原子操作错误。crate 内部统一从 `loom::sync`
//! 导入这些类型，就能在「普通构建用 `std::sync`、loom 测试用 `loom::sync`」之间无缝切换，
//! 而无需在每个使用点写 `cfg`。

pub(crate) mod sync {
    // loom 测试构建：使用 loom 提供的并发模型检查版本。
    #[cfg(all(test, loom))]
    pub(crate) use loom::sync::{Arc, Mutex, MutexGuard};
    // 普通构建（含非 loom 的测试）：使用标准库的真实实现。
    #[cfg(not(all(test, loom)))]
    pub(crate) use std::sync::{Arc, Mutex, MutexGuard};
}
