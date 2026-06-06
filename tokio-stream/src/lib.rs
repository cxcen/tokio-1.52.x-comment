#![allow(
    clippy::cognitive_complexity,
    clippy::large_enum_variant,
    clippy::needless_doctest_main
)]
#![warn(
    missing_debug_implementations,
    missing_docs,
    rust_2018_idioms,
    unreachable_pub
)]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc(test(
    no_crate_inject,
    attr(deny(warnings, rust_2018_idioms), allow(dead_code, unused_variables))
))]

//! Tokio 的流（Stream）工具库。
//!
//! `Stream` 是一个**异步的值序列**，可以把它看作标准库 `Iterator` trait 的
//! 异步版本：区别在于取下一个值是一个需要 `await` 的异步操作，而非同步返回。
//!
//! 本 crate 提供了一组围绕 `Stream` 的辅助工具。关于流的更多示例与更深入的
//! 介绍，可参阅 tokio 官网上的 [streams
//! 教程](https://tokio.rs/tokio/tutorial/streams)。
//!
//! # 遍历一个 Stream
//!
//! 由于 `Stream` 与标准库的 `Iterator` 很相似，新用户可能会以为能用 `for in`
//! 语法去遍历 `Stream`，但很遗憾这是不行的（`for` 是同步循环）。取而代之，
//! 可以配合 [`StreamExt::next`](crate::StreamExt::next) 使用 `while let`
//! 循环：
//!
//! ```rust
//! use tokio_stream::{self as stream, StreamExt};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let mut stream = stream::iter(vec![0, 1, 2]);
//!
//! while let Some(value) = stream.next().await {
//!     println!("Got {}", value);
//! }
//! # }
//! ```
//!
//! # 从函数中返回 Stream
//!
//! 一种常见做法是把 channel 的发送端传入，由调用方持有接收端并将其当作流来
//! 消费。这要求**同时驱动**两端的 future（发送侧的任务和消费接收端的任务）
//! 才能持续推进。另一种更直接的方案是使用 [async-stream] crate，它提供带
//! `yield` 关键字的宏，让你能直接返回一个 `impl Stream`。
//!
//! [async-stream]: https://docs.rs/async-stream
//!
//! # 与 `AsyncRead`/`AsyncWrite` 互相转换
//!
//! 在处理通过网络传输的明文格式时，常常需要把 `Stream` 转换成
//! [`AsyncRead`]；反方向——把 [`AsyncRead`] 转换成 `Stream`——也是常见需求。
//! 启用 [`tokio-util`] 的 `io` feature 后，可使用其中的 [`StreamReader`] 与
//! [`ReaderStream`] 类型来完成这两种转换。
//!
//! [`tokio-util`]: https://docs.rs/tokio-util/latest/tokio_util/codec/index.html
//! [`tokio::io`]: https://docs.rs/tokio/latest/tokio/io/index.html
//! [`AsyncRead`]: https://docs.rs/tokio/latest/tokio/io/trait.AsyncRead.html
//! [`AsyncWrite`]: https://docs.rs/tokio/latest/tokio/io/trait.AsyncWrite.html
//! [`ReaderStream`]: https://docs.rs/tokio-util/latest/tokio_util/io/struct.ReaderStream.html
//! [`StreamReader`]: https://docs.rs/tokio-util/latest/tokio_util/io/struct.StreamReader.html

#[macro_use]
mod macros;

pub mod wrappers;

mod stream_ext;
pub use stream_ext::{collect::FromStream, StreamExt};
/// 由 [`StreamExt`] 中各方法所创建的 [`Stream`] 适配器类型集合。
///
/// 这些类型一般不需要直接命名（方法返回值即是它们），但在需要把适配器写进
/// 结构体字段或函数返回类型时可在此引用。
pub mod adapters {
    pub use crate::stream_ext::{
        Chain, Filter, FilterMap, Fuse, Map, MapWhile, Merge, Peekable, Skip, SkipWhile, Take,
        TakeWhile, Then,
    };
    cfg_time! {
        pub use crate::stream_ext::{ChunksTimeout, Timeout, TimeoutRepeating};
    }
}

cfg_time! {
    // 历史遗留的顶层重导出：`Timeout` 现已迁移到 `adapters` 模块，这里保留
    // 为已弃用且对文档隐藏的别名以维持向后兼容。`Elapsed`（超时错误类型）
    // 仍从顶层导出。
    #[deprecated = "Import those symbols from adapters instead"]
    #[doc(hidden)]
    pub use stream_ext::timeout::Timeout;
    pub use stream_ext::timeout::Elapsed;
}

mod empty;
pub use empty::{empty, Empty};

mod iter;
pub use iter::{iter, Iter};

mod once;
pub use once::{once, Once};

mod pending;
pub use pending::{pending, Pending};

mod stream_map;
pub use stream_map::StreamMap;

mod stream_close;
pub use stream_close::StreamNotifyClose;

// `Stream` trait 本身并非在本 crate 定义，而是从 `futures-core` 重导出，以
// 保证与整个生态（futures、tokio-util 等）使用同一个 trait 定义。`no_inline`
// 让文档把它显示为重导出而非就地展开。
#[doc(no_inline)]
pub use futures_core::Stream;
