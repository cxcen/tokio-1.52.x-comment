use crate::Stream;

use std::borrow::Borrow;
use std::future::poll_fn;
use std::hash::Hash;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// 把多条流合并为一条，并用一个唯一的**键**为每条源流编号。
///
/// `StreamMap` 与 [`StreamExt::merge`] 类似，都会把多条源流合并成一条，按值
/// 到达的先后顺序产出。但 `StreamMap` 在使用方式上灵活得多。
///
/// `StreamMap` 能够：
///
/// * 合并任意数量的流；
/// * 追踪每个值来自哪条源流（通过键）；
/// * 在迭代过程中的任意时刻动态插入或移除被管理的流。
///
/// `StreamMap` 持有的每条源流都用一个键来索引。源流产出值时，该键会随值一起
/// 返回；这个键同样可用于在源流尚未结束前就把它从 `StreamMap` 中移除。
///
/// # `Unpin`
///
/// 由于 `StreamMap` 的 API 会在运行期**移动**所持有的流（例如插入、`swap_remove`
/// 移除），所以键和流都必须是 `Unpin`。若要把一个 `!Unpin` 的流放进
/// `StreamMap`，请先用 [`pin!`] 把它固定到栈上，或用 [`Box::pin`] 固定到堆上。
///
/// # 实现
///
/// `StreamMap` 底层由 `Vec<(K, V)>` 支撑。这一内部细节不保证在未来版本中保持
/// 不变，但它带来的运行时影响值得了解：插入、移除、轮询时都会**线性扫描**所有
/// 条目。因此 `StreamMap` 最适合管理“数量不多”的流。若需要合并大量流，更好的
/// 做法是用多个任务往一个共享的 [`mpsc`] channel 发送值。
///
/// # 注意
///
/// `StreamMap` 会在源流结束后**自动、静默地**将其移除，不会通知调用方。某些
/// 场景下调用方希望感知到流的关闭，此时可用 [`StreamNotifyClose`] 包裹源流：
/// 流关闭时它会产出一个 `None`。
///
/// [`StreamExt::merge`]: crate::StreamExt::merge
/// [`mpsc`]: https://docs.rs/tokio/1.0/tokio/sync/mpsc/index.html
/// [`pin!`]: https://docs.rs/tokio/1.0/tokio/macro.pin.html
/// [`Box::pin`]: std::boxed::Box::pin
/// [`StreamNotifyClose`]: crate::StreamNotifyClose
///
/// # 示例
///
/// 合并两条流，并在收到首个值后将它们移除：
///
/// ```
/// use tokio_stream::{StreamExt, StreamMap, Stream};
/// use tokio::sync::mpsc;
/// use std::pin::Pin;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (tx1, mut rx1) = mpsc::channel::<usize>(10);
/// let (tx2, mut rx2) = mpsc::channel::<usize>(10);
///
/// // 把这两个 channel 转换为 `Stream`。
/// let rx1 = Box::pin(async_stream::stream! {
///     while let Some(item) = rx1.recv().await {
///         yield item;
///     }
/// }) as Pin<Box<dyn Stream<Item = usize> + Send>>;
///
/// let rx2 = Box::pin(async_stream::stream! {
///     while let Some(item) = rx2.recv().await {
///         yield item;
///     }
/// }) as Pin<Box<dyn Stream<Item = usize> + Send>>;
///
/// tokio::spawn(async move {
///     tx1.send(1).await.unwrap();
///
///     // 这个值永远不会被接收到。这次 send 可能返回 `Err`，也可能不返回，
///     // 取决于对端是否先一步关闭。
///     let _ = tx1.send(2).await;
/// });
///
/// tokio::spawn(async move {
///     tx2.send(3).await.unwrap();
///     let _ = tx2.send(4).await;
/// });
///
/// let mut map = StreamMap::new();
///
/// // 插入两条流
/// map.insert("one", rx1);
/// map.insert("two", rx2);
///
/// // 读取两次
/// for _ in 0..2 {
///     let (key, val) = map.next().await.unwrap();
///
///     if key == "one" {
///         assert_eq!(val, 1);
///     } else {
///         assert_eq!(val, 3);
///     }
///
///     // 移除该流，以避免读取它的下一个值
///     map.remove(key);
/// }
/// # }
/// ```
///
/// 下面的示例模拟一个聊天系统的只读客户端：客户端通过命令加入/离开频道，
/// `StreamMap` 用来管理当前订阅的各个频道。
///
/// 为简单起见，消息直接用 `println!` 打印，但实际中它们可以通过 socket 发送
/// 给客户端。
///
/// ```no_run
/// use tokio_stream::{Stream, StreamExt, StreamMap};
///
/// enum Command {
///     Join(String),
///     Leave(String),
/// }
///
/// fn commands() -> impl Stream<Item = Command> {
///     // 通过解析 `stdin` 流式产生用户命令。
/// # tokio_stream::pending()
/// }
///
/// // 加入一个频道，返回该频道上接收到的消息流。
/// fn join(channel: &str) -> impl Stream<Item = String> + Unpin {
///     // 留给读者作为练习
/// # tokio_stream::pending()
/// }
///
/// #[tokio::main]
/// async fn main() {
///     let mut channels = StreamMap::new();
///
///     // 输入命令（加入 / 离开频道）。
///     let cmds = commands();
///     tokio::pin!(cmds);
///
///     loop {
///         tokio::select! {
///             Some(cmd) = cmds.next() => {
///                 match cmd {
///                     Command::Join(chan) => {
///                         // 加入该频道，并把它加入 `channels` stream map
///                         let msgs = join(&chan);
///                         channels.insert(chan, msgs);
///                     }
///                     Command::Leave(chan) => {
///                         channels.remove(&chan);
///                     }
///                 }
///             }
///             Some((chan, msg)) = channels.next() => {
///                 // 收到一条消息，连同它来自的频道一起打印到 stdout。
///                 println!("{}: {}", chan, msg);
///             }
///             // `commands` 流和 `channels` 流都已结束，再无事可做，退出循环。
///             else => break,
///         }
///     }
/// }
/// ```
///
/// 借助 `StreamNotifyClose` 在 `StreamMap` 中感知流的关闭：
///
/// ```
/// use tokio_stream::{StreamExt, StreamMap, StreamNotifyClose};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let mut map = StreamMap::new();
/// let stream = StreamNotifyClose::new(tokio_stream::iter(vec![0, 1]));
/// let stream2 = StreamNotifyClose::new(tokio_stream::iter(vec![0, 1]));
/// map.insert(0, stream);
/// map.insert(1, stream2);
/// while let Some((key, val)) = map.next().await {
///     match val {
///         Some(val) => println!("got {val:?} from stream {key:?}"),
///         None => println!("stream {key:?} closed"),
///     }
/// }
/// # }
/// ```

#[derive(Debug)]
pub struct StreamMap<K, V> {
    /// 存放在 map 中的各条流，以 `(键, 流)` 的形式线性存储。
    entries: Vec<(K, V)>,
}

impl<K, V> StreamMap<K, V> {
    /// 返回一个以任意顺序遍历所有键值对的迭代器。
    ///
    /// 迭代器元素类型为 `&'a (K, V)`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{StreamMap, pending};
    ///
    /// let mut map = StreamMap::new();
    ///
    /// map.insert("a", pending::<i32>());
    /// map.insert("b", pending());
    /// map.insert("c", pending());
    ///
    /// for (key, stream) in map.iter() {
    ///     println!("({}, {:?})", key, stream);
    /// }
    /// ```
    pub fn iter(&self) -> impl Iterator<Item = &(K, V)> {
        self.entries.iter()
    }

    /// 返回一个以任意顺序可变遍历所有键值对的迭代器。
    ///
    /// 迭代器元素类型为 `&'a mut (K, V)`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{StreamMap, pending};
    ///
    /// let mut map = StreamMap::new();
    ///
    /// map.insert("a", pending::<i32>());
    /// map.insert("b", pending());
    /// map.insert("c", pending());
    ///
    /// for (key, stream) in map.iter_mut() {
    ///     println!("({}, {:?})", key, stream);
    /// }
    /// ```
    pub fn iter_mut(&mut self) -> impl Iterator<Item = &mut (K, V)> {
        self.entries.iter_mut()
    }

    /// 创建一个空的 `StreamMap`。
    ///
    /// 初始容量为 `0`，因此在首次插入之前不会进行任何堆分配。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{StreamMap, Pending};
    ///
    /// let map: StreamMap<&str, Pending<()>> = StreamMap::new();
    /// ```
    pub fn new() -> StreamMap<K, V> {
        StreamMap { entries: vec![] }
    }

    /// 创建一个具有指定容量的空 `StreamMap`。
    ///
    /// 该 stream map 将至少能容纳 `capacity` 个元素而无需重新分配。若
    /// `capacity` 为 0，则不会进行堆分配。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{StreamMap, Pending};
    ///
    /// let map: StreamMap<&str, Pending<()>> = StreamMap::with_capacity(10);
    /// ```
    pub fn with_capacity(capacity: usize) -> StreamMap<K, V> {
        StreamMap {
            entries: Vec::with_capacity(capacity),
        }
    }

    /// 返回一个以任意顺序遍历所有键的迭代器。
    ///
    /// 迭代器元素类型为 `&'a K`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{StreamMap, pending};
    ///
    /// let mut map = StreamMap::new();
    ///
    /// map.insert("a", pending::<i32>());
    /// map.insert("b", pending());
    /// map.insert("c", pending());
    ///
    /// for key in map.keys() {
    ///     println!("{}", key);
    /// }
    /// ```
    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.iter().map(|(k, _)| k)
    }

    /// 返回一个以任意顺序遍历所有值（流）的迭代器。
    ///
    /// 迭代器元素类型为 `&'a V`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{StreamMap, pending};
    ///
    /// let mut map = StreamMap::new();
    ///
    /// map.insert("a", pending::<i32>());
    /// map.insert("b", pending());
    /// map.insert("c", pending());
    ///
    /// for stream in map.values() {
    ///     println!("{:?}", stream);
    /// }
    /// ```
    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.iter().map(|(_, v)| v)
    }

    /// 返回一个以任意顺序可变遍历所有值（流）的迭代器。
    ///
    /// 迭代器元素类型为 `&'a mut V`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{StreamMap, pending};
    ///
    /// let mut map = StreamMap::new();
    ///
    /// map.insert("a", pending::<i32>());
    /// map.insert("b", pending());
    /// map.insert("c", pending());
    ///
    /// for stream in map.values_mut() {
    ///     println!("{:?}", stream);
    /// }
    /// ```
    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut V> {
        self.iter_mut().map(|(_, v)| v)
    }

    /// 返回该 map 在不重新分配的前提下可容纳的流数量。
    ///
    /// 这是一个下界；`StreamMap` 实际可能容纳更多，但保证至少能容纳这么多。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{StreamMap, Pending};
    ///
    /// let map: StreamMap<i32, Pending<()>> = StreamMap::with_capacity(100);
    /// assert!(map.capacity() >= 100);
    /// ```
    pub fn capacity(&self) -> usize {
        self.entries.capacity()
    }

    /// 返回 map 中当前的流数量。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{StreamMap, pending};
    ///
    /// let mut a = StreamMap::new();
    /// assert_eq!(a.len(), 0);
    /// a.insert(1, pending::<i32>());
    /// assert_eq!(a.len(), 1);
    /// ```
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// 当 map 不含任何元素时返回 `true`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{StreamMap, pending};
    ///
    /// let mut a = StreamMap::new();
    /// assert!(a.is_empty());
    /// a.insert(1, pending::<i32>());
    /// assert!(!a.is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// 清空 map，移除所有“键-流”对。已分配的内存会被保留以供复用。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{StreamMap, pending};
    ///
    /// let mut a = StreamMap::new();
    /// a.insert(1, pending::<i32>());
    /// a.clear();
    /// assert!(a.is_empty());
    /// ```
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// 向 map 中插入一个“键-流”对。
    ///
    /// 如果该键此前不存在，返回 `None`。
    ///
    /// 如果该键此前已存在，新的 `stream` 会替换旧的流，并返回被替换掉的旧流。
    /// （内部实现是先 `remove` 同键的旧条目，再把新条目 push 到末尾。）
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{StreamMap, pending};
    ///
    /// let mut map = StreamMap::new();
    ///
    /// assert!(map.insert(37, pending::<i32>()).is_none());
    /// assert!(!map.is_empty());
    ///
    /// map.insert(37, pending());
    /// assert!(map.insert(37, pending()).is_some());
    /// ```
    pub fn insert(&mut self, k: K, stream: V) -> Option<V>
    where
        K: Hash + Eq,
    {
        let ret = self.remove(&k);
        self.entries.push((k, stream));

        ret
    }

    /// 从 map 中移除一个键；若该键此前存在，返回它对应的流。
    ///
    /// 传入的键可以是 map 键类型的任意借用形式，但该借用形式上的 `Hash` 与
    /// `Eq` 行为必须与键类型本身一致。
    ///
    /// 注意：内部用 `swap_remove` 移除，会把末尾条目交换到被删位置，因此
    /// **不保留**剩余条目的相对顺序（但顺序对 `StreamMap` 的语义并不重要）。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{StreamMap, pending};
    ///
    /// let mut map = StreamMap::new();
    /// map.insert(1, pending::<i32>());
    /// assert!(map.remove(&1).is_some());
    /// assert!(map.remove(&1).is_none());
    /// ```
    pub fn remove<Q>(&mut self, k: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        for i in 0..self.entries.len() {
            if self.entries[i].0.borrow() == k {
                return Some(self.entries.swap_remove(i).1);
            }
        }

        None
    }

    /// 当 map 中存在指定键对应的流时返回 `true`。
    ///
    /// 传入的键可以是 map 键类型的任意借用形式，但该借用形式上的 `Hash` 与
    /// `Eq` 行为必须与键类型本身一致。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_stream::{StreamMap, pending};
    ///
    /// let mut map = StreamMap::new();
    /// map.insert(1, pending::<i32>());
    /// assert_eq!(map.contains_key(&1), true);
    /// assert_eq!(map.contains_key(&2), false);
    /// ```
    pub fn contains_key<Q>(&self, k: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        for i in 0..self.entries.len() {
            if self.entries[i].0.borrow() == k {
                return true;
            }
        }

        false
    }
}

impl<K, V> StreamMap<K, V>
where
    K: Unpin,
    V: Stream + Unpin,
{
    /// 轮询下一个值，并返回它所在的 vec 条目下标。
    ///
    /// # 公平轮询与随机起点
    ///
    /// 为避免“总是优先轮询第一条流”导致的饥饿，本方法**每次都从一个随机下标
    /// 开始**（`thread_rng_n` 给出 `[0, len)` 内的随机起点），再环绕扫描全部
    /// 条目。这样能在多条流同时就绪时让它们获得大致公平的被选中机会。
    ///
    /// 扫描过程中对每条流的处理：
    /// - 产出值：立即返回该值及其下标；
    /// - 流结束（`Ready(None)`）：用 `swap_remove` 把它移除，并小心地调整游标
    ///   （见下方注释），使得被交换到当前位置、且本轮已经轮询过的那条流不会被
    ///   重复轮询；
    /// - `Pending`：游标环绕前移，继续看下一条。
    ///
    /// 若整轮扫描结束仍无任何流产出值：当 map 已空时返回 `Ready(None)`（整体
    /// 结束），否则返回 `Pending`。
    fn poll_next_entry(&mut self, cx: &mut Context<'_>) -> Poll<Option<(usize, V::Item)>> {
        let start = self::rand::thread_rng_n(self.entries.len() as u32) as usize;
        let mut idx = start;

        for _ in 0..self.entries.len() {
            let (_, stream) = &mut self.entries[idx];

            match Pin::new(stream).poll_next(cx) {
                Poll::Ready(Some(val)) => return Poll::Ready(Some((idx, val))),
                Poll::Ready(None) => {
                    // 移除该已结束的条目（swap_remove 会把末尾条目换到 idx）。
                    self.entries.swap_remove(idx);

                    // 若刚移除的就是末尾条目，idx 现在越界，需要把游标绕回 0。
                    if idx == self.entries.len() {
                        idx = 0;
                    } else if idx < start && start <= self.entries.len() {
                        // 被交换到当前 idx 的那条流位于本轮起点 start 之后，
                        // 本轮其实已经轮询过它，因此跳过它、前移游标，避免重复
                        // 轮询。
                        idx = idx.wrapping_add(1) % self.entries.len();
                    }
                }
                Poll::Pending => {
                    idx = idx.wrapping_add(1) % self.entries.len();
                }
            }
        }

        // 整轮无人产出：map 为空说明整体已结束，否则只是当前都未就绪。
        if self.entries.is_empty() {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }
}

impl<K, V> Default for StreamMap<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> StreamMap<K, V>
where
    K: Clone + Unpin,
    V: Stream + Unpin,
{
    /// 从该 [`StreamMap`] 一次性接收多个值，追加写入到给定的 `buffer`。
    ///
    /// 返回本次追加到 `buffer` 的元素个数。
    ///
    /// 注意：该方法**不保证**恰好接收 `limit` 个值。只要至少有一个值可用，它就
    /// 尽量取到 `limit` 个为止。仅当 `StreamMap` 为空（或 `limit` 为 0）时才
    /// 返回 0。
    ///
    /// # 取消安全性（Cancel safety）
    ///
    /// 该方法是取消安全的。如果把 `next_many` 用作 [`tokio::select!`] 的一个
    /// 分支而其它分支先完成（本分支被取消、其 future 被丢弃），可保证此时没有
    /// 任何底层流上的值被接收并丢失。
    ///
    /// [`tokio::select!`]: https://docs.rs/tokio/latest/tokio/macro.select.html
    pub async fn next_many(&mut self, buffer: &mut Vec<(K, V::Item)>, limit: usize) -> usize {
        poll_fn(|cx| self.poll_next_many(cx, buffer, limit)).await
    }

    /// `next_many` 的 poll 版本：从该 `StreamMap` 接收多个值并追加到 `buffer`。
    ///
    /// 返回值：
    /// * `Poll::Pending`：当前没有可用的值，但 `StreamMap` 非空（仍有流尚未
    ///   就绪）。
    /// * `Poll::Ready(count)`：成功接收并写入 `buffer` 的元素个数 `count`，
    ///   该值可能小于或等于 `limit`。
    /// * `Poll::Ready(0)`：`limit` 为 0，或 `StreamMap` 为空。
    ///
    /// 注意：该方法**不保证**恰好接收 `limit` 个值。只要至少有一个值可用，它就
    /// 尽量取到 `limit` 个为止。仅当 `StreamMap` 为空（或 `limit` 为 0）时才
    /// 返回 0。
    pub fn poll_next_many(
        &mut self,
        cx: &mut Context<'_>,
        buffer: &mut Vec<(K, V::Item)>,
        limit: usize,
    ) -> Poll<usize> {
        if limit == 0 || self.entries.is_empty() {
            return Poll::Ready(0);
        }

        let mut added = 0;

        // 与 `poll_next_entry` 一样采用随机起点 + 环绕扫描以保证公平。
        let start = self::rand::thread_rng_n(self.entries.len() as u32) as usize;
        let mut idx = start;

        while added < limit {
            // 标记本轮全量扫描中是否至少有一条流产出了值。
            let mut should_loop = false;

            for _ in 0..self.entries.len() {
                let (_, stream) = &mut self.entries[idx];

                match Pin::new(stream).poll_next(cx) {
                    Poll::Ready(Some(val)) => {
                        added += 1;

                        let key = self.entries[idx].0.clone();
                        buffer.push((key, val));

                        should_loop = true;

                        idx = idx.wrapping_add(1) % self.entries.len();
                    }
                    Poll::Ready(None) => {
                        // 移除已结束的条目（语义同 `poll_next_entry`）。
                        self.entries.swap_remove(idx);

                        // 若移除的是末尾条目，游标越界，需绕回 0。
                        if idx == self.entries.len() {
                            idx = 0;
                        } else if idx < start && start <= self.entries.len() {
                            // 被交换到当前位置的流本轮已轮询过，跳过它。
                            idx = idx.wrapping_add(1) % self.entries.len();
                        }
                    }
                    Poll::Pending => {
                        idx = idx.wrapping_add(1) % self.entries.len();
                    }
                }
            }

            // 本轮一个值都没取到，再扫也不会有进展，跳出循环。
            if !should_loop {
                break;
            }
        }

        // 取到了至少一个值就返回数量；否则按“是否已空”区分 Ready(0) 与 Pending。
        if added > 0 {
            Poll::Ready(added)
        } else if self.entries.is_empty() {
            Poll::Ready(0)
        } else {
            Poll::Pending
        }
    }
}

impl<K, V> Stream for StreamMap<K, V>
where
    K: Clone + Unpin,
    V: Stream + Unpin,
{
    type Item = (K, V::Item);

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // 委托给 `poll_next_entry` 取得 `(下标, 值)`，再克隆对应键，组装成
        // `(K, V::Item)` 返回。`ready!` 会在内部为 `Pending` 时提前返回。
        if let Some((idx, val)) = ready!(self.poll_next_entry(cx)) {
            let key = self.entries[idx].0.clone();
            Poll::Ready(Some((key, val)))
        } else {
            Poll::Ready(None)
        }
    }

    // 合并所有子流的大小提示：下界相加；上界仅在所有子流上界均为 Some 时相加，
    // 任一子流上界未知则整体上界为 None。
    fn size_hint(&self) -> (usize, Option<usize>) {
        let mut ret = (0, Some(0));

        for (_, stream) in &self.entries {
            let hint = stream.size_hint();

            ret.0 += hint.0;

            match (ret.1, hint.1) {
                (Some(a), Some(b)) => ret.1 = Some(a + b),
                (Some(_), None) => ret.1 = None,
                _ => {}
            }
        }

        ret
    }
}

impl<K, V> FromIterator<(K, V)> for StreamMap<K, V>
where
    K: Hash + Eq,
{
    // 注意：这里逐个调用 `insert`，因此**会按键去重**——迭代器中后出现的同键
    // 条目会覆盖先出现的。先用 size_hint 的下界预留容量以减少重分配。
    fn from_iter<T: IntoIterator<Item = (K, V)>>(iter: T) -> Self {
        let iterator = iter.into_iter();
        let (lower_bound, _) = iterator.size_hint();
        let mut stream_map = Self::with_capacity(lower_bound);

        for (key, value) in iterator {
            stream_map.insert(key, value);
        }

        stream_map
    }
}

impl<K, V> Extend<(K, V)> for StreamMap<K, V> {
    // 与 `FromIterator` 不同：`extend` 直接把条目追加到底层 `Vec`，**不做按键
    // 去重**，因此可能引入重复键。其约束也更宽松（无需 `K: Hash + Eq`）。
    fn extend<T>(&mut self, iter: T)
    where
        T: IntoIterator<Item = (K, V)>,
    {
        self.entries.extend(iter);
    }
}

// 供 `StreamMap` 内部使用的轻量随机数生成器，用于挑选公平轮询的随机起点。
// 独立实现是为了不引入额外依赖。
mod rand {
    use std::cell::Cell;

    mod loom {
        // 非 loom 构建：用 `RandomState`（HashMap 的随机哈希种子源）混合一个
        // 全局自增计数器，为每个线程的 RNG 生成各不相同的初始种子。
        #[cfg(not(loom))]
        pub(crate) mod rand {
            use std::collections::hash_map::RandomState;
            use std::hash::BuildHasher;
            use std::sync::atomic::AtomicU32;
            use std::sync::atomic::Ordering::Relaxed;

            static COUNTER: AtomicU32 = AtomicU32::new(1);

            pub(crate) fn seed() -> u64 {
                // 哈希一份“大致唯一”的数据来产生新的种子状态。
                RandomState::new().hash_one(COUNTER.fetch_add(1, Relaxed))
            }
        }

        // loom 构建：使用固定种子，以保证并发模型检查的可重现性（确定性）。
        #[cfg(loom)]
        pub(crate) mod rand {
            pub(crate) fn seed() -> u64 {
                1
            }
        }
    }

    /// 快速随机数生成器。
    ///
    /// 实现 `xorshift64+`：把两条 32 位 `xorshift` 序列相加。位移三元组
    /// `[17,7,16]` 取自 Marsaglia 的 `Xorshift` 论文中的计算方式：
    /// <https://www.jstatsoft.org/article/view/v008i14/xorshift.pdf>
    /// 该生成器通过了 TestU01 框架中的 SmallCrush 测试套件：
    /// <http://simul.iro.umontreal.ca/testu01/tu01.html>
    ///
    /// 内部以 `Cell` 持有状态，因此可在 `&self` 下推进序列（用于线程局部
    /// 存储，无需可变借用）。
    #[derive(Debug)]
    pub(crate) struct FastRand {
        one: Cell<u32>,
        two: Cell<u32>,
    }

    impl FastRand {
        /// 用给定种子初始化一个新的（线程局部用）快速随机数生成器。
        pub(crate) fn new(seed: u64) -> FastRand {
            let one = (seed >> 32) as u32;
            let mut two = seed as u32;

            if two == 0 {
                // xorshift 的状态字之一不能为 0，否则序列会退化，这里强制改为 1。
                two = 1;
            }

            FastRand {
                one: Cell::new(one),
                two: Cell::new(two),
            }
        }

        pub(crate) fn fastrand_n(&self, n: u32) -> u32 {
            // 效果类似 `fastrand() % n`，但更快：用 Lemire 的乘法-取高位法把
            // 随机值映射到 `[0, n)`，避免代价较高的取模。
            // 见 https://lemire.me/blog/2016/06/27/a-fast-alternative-to-the-modulo-reduction/
            let mul = (self.fastrand() as u64).wrapping_mul(n as u64);
            (mul >> 32) as u32
        }

        // 推进 xorshift64+ 序列一步并返回新的 32 位随机数。
        fn fastrand(&self) -> u32 {
            let mut s1 = self.one.get();
            let s0 = self.two.get();

            s1 ^= s1 << 17;
            s1 = s1 ^ s0 ^ s1 >> 7 ^ s0 >> 16;

            self.one.set(s0);
            self.two.set(s1);

            s0.wrapping_add(s1)
        }
    }

    // 供 `StreamMap` 使用：返回 `[0, n)` 范围内的随机数，RNG 为线程局部，
    // 首次访问当前线程时按 `loom::rand::seed()` 惰性初始化。
    pub(crate) fn thread_rng_n(n: u32) -> u32 {
        thread_local! {
            static THREAD_RNG: FastRand = FastRand::new(loom::rand::seed());
        }

        THREAD_RNG.with(|rng| rng.fastrand_n(n))
    }
}
