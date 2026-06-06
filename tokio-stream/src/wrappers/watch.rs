use std::pin::Pin;
use tokio::sync::watch::Receiver;

use futures_core::Stream;
use tokio_util::sync::ReusableBoxFuture;

use std::fmt;
use std::task::{ready, Context, Poll};
use tokio::sync::watch::error::RecvError;

/// 将 [`tokio::sync::watch::Receiver`] 适配为 [`Stream`] 的包装器。
///
/// watch 通道保存「单个最新值」：发送端每次 `send` 都会覆盖当前值，接收端只关心
/// 最新状态而非完整历史。`WatchStream` 把这种「值变更通知」封装成 `Stream`。
///
/// # 初始值语义
///
/// 用 [`WatchStream::new`] 构造时，流被 poll 的**第一件事**就是产出通道的当前值——
/// 无论这个值是通道创建时的初始值，还是在构造 `WatchStream` 之前就已发送的值。换言之
/// `new` 不会漏掉「当前状态」。
///
/// 如果你只想要后续的**变更**、不想要这个初始快照，请改用
/// [`WatchStream::from_changes`]：它构造时就先等待一次 `changed()`，因此在第一次
/// 变更发生前不会产出任何值。
///
/// # 取值语义
///
/// 内部用 [`ReusableBoxFuture`] 缓存一个等待变更的 future，每次产出后用同一个
/// receiver 重建它以复用堆分配：
///
/// - 值发生变更：`borrow_and_update` 克隆并产出最新值，同时把该值标记为「已读」，
///   于是下次只会在再次变更后才唤醒。
/// - 所有发送端被 drop（[`RecvError`]）：产出 `None`，流结束。
///
/// 注意 watch 会「合并」变更：若两次 poll 之间值被改了多次，只会看到最后那个值，
/// 中间状态不保证逐个产出。
///
/// # Examples
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// use tokio_stream::{StreamExt, wrappers::WatchStream};
/// use tokio::sync::watch;
///
/// let (tx, rx) = watch::channel("hello");
/// let mut rx = WatchStream::new(rx);
///
/// assert_eq!(rx.next().await, Some("hello"));
///
/// tx.send("goodbye").unwrap();
/// assert_eq!(rx.next().await, Some("goodbye"));
/// # }
/// ```
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// use tokio_stream::{StreamExt, wrappers::WatchStream};
/// use tokio::sync::watch;
///
/// let (tx, rx) = watch::channel("hello");
/// let mut rx = WatchStream::new(rx);
///
/// // 这里忽略了 rx 本应产出的初始值 "hello"
///
/// tx.send("goodbye").unwrap();
/// assert_eq!(rx.next().await, Some("goodbye"));
/// # }
/// ```
///
/// Example with [`WatchStream<T>::from_changes`]:
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// use futures::future::FutureExt;
/// use tokio::sync::watch;
/// use tokio_stream::{StreamExt, wrappers::WatchStream};
///
/// let (tx, rx) = watch::channel("hello");
/// let mut rx = WatchStream::from_changes(rx);
///
/// // 此刻 rx 还没有任何可产出的值——验证一下：
/// assert!(rx.next().now_or_never().is_none());
///
/// tx.send("goodbye").unwrap();
/// assert_eq!(rx.next().await, Some("goodbye"));
/// # }
/// ```
///
/// [`tokio::sync::watch::Receiver`]: struct@tokio::sync::watch::Receiver
/// [`Stream`]: trait@crate::Stream
#[cfg_attr(docsrs, doc(cfg(feature = "sync")))]
pub struct WatchStream<T> {
    inner: ReusableBoxFuture<'static, (Result<(), RecvError>, Receiver<T>)>,
}

async fn make_future<T: Clone + Send + Sync>(
    mut rx: Receiver<T>,
) -> (Result<(), RecvError>, Receiver<T>) {
    let result = rx.changed().await;
    (result, rx)
}

impl<T: 'static + Clone + Send + Sync> WatchStream<T> {
    /// 创建一个 `WatchStream`，首次被 poll 时会立即产出通道当前值。
    pub fn new(rx: Receiver<T>) -> Self {
        Self {
            inner: ReusableBoxFuture::new(async move { (Ok(()), rx) }),
        }
    }

    /// 创建一个只产出后续**变更**的 `WatchStream`：构造时即跳过当前值，
    /// 在第一次 `send` 触发变更前不会产出任何东西。
    pub fn from_changes(rx: Receiver<T>) -> Self {
        Self {
            inner: ReusableBoxFuture::new(make_future(rx)),
        }
    }
}

impl<T: Clone + 'static + Send + Sync> Stream for WatchStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let (result, mut rx) = ready!(self.inner.poll(cx));
        match result {
            Ok(_) => {
                let received = (*rx.borrow_and_update()).clone();
                self.inner.set(make_future(rx));
                Poll::Ready(Some(received))
            }
            Err(_) => {
                self.inner.set(make_future(rx));
                Poll::Ready(None)
            }
        }
    }
}

impl<T> Unpin for WatchStream<T> {}

impl<T> fmt::Debug for WatchStream<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WatchStream").finish()
    }
}

impl<T: 'static + Clone + Send + Sync> From<Receiver<T>> for WatchStream<T> {
    fn from(recv: Receiver<T>) -> Self {
        Self::new(recv)
    }
}
