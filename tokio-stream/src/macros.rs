// 一组 `cfg_*!` 宏：把一批条目统一加上对应 feature 的 `#[cfg]` 门控，同时附带
// `#[cfg_attr(docsrs, doc(cfg(...)))]`，以便在 docs.rs 生成的文档里标注该条目
// 需要哪个 feature。这样可避免在每个条目上重复书写两行属性。

// 仅在启用 `fs` feature 时编译被包裹的条目。
macro_rules! cfg_fs {
    ($($item:item)*) => {
        $(
            #[cfg(feature = "fs")]
            #[cfg_attr(docsrs, doc(cfg(feature = "fs")))]
            $item
        )*
    }
}

// 仅在启用 `io-util` feature 时编译被包裹的条目。
macro_rules! cfg_io_util {
    ($($item:item)*) => {
        $(
            #[cfg(feature = "io-util")]
            #[cfg_attr(docsrs, doc(cfg(feature = "io-util")))]
            $item
        )*
    }
}

// 仅在启用 `net` feature 时编译被包裹的条目。
macro_rules! cfg_net {
    ($($item:item)*) => {
        $(
            #[cfg(feature = "net")]
            #[cfg_attr(docsrs, doc(cfg(feature = "net")))]
            $item
        )*
    }
}

// 仅在启用 `time` feature 时编译被包裹的条目。
macro_rules! cfg_time {
    ($($item:item)*) => {
        $(
            #[cfg(feature = "time")]
            #[cfg_attr(docsrs, doc(cfg(feature = "time")))]
            $item
        )*
    }
}

// 仅在启用 `sync` feature 时编译被包裹的条目。
macro_rules! cfg_sync {
    ($($item:item)*) => {
        $(
            #[cfg(feature = "sync")]
            #[cfg_attr(docsrs, doc(cfg(feature = "sync")))]
            $item
        )*
    }
}

// 仅在启用 `signal` feature 时编译被包裹的条目。
macro_rules! cfg_signal {
    ($($item:item)*) => {
        $(
            #[cfg(feature = "signal")]
            #[cfg_attr(docsrs, doc(cfg(feature = "signal")))]
            $item
        )*
    }
}
