//! 延迟元素队列。
//!
//! 详见 [`DelayQueue`]。
//!
//! [`DelayQueue`]: struct@DelayQueue

use crate::time::wheel::{self, Wheel};

use tokio::time::{sleep_until, Duration, Instant, Sleep};

use core::ops::{Index, IndexMut};
use slab::Slab;
use std::cmp;
use std::collections::HashMap;
use std::convert::From;
use std::fmt;
use std::fmt::Debug;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{self, ready, Poll, Waker};

/// 延迟元素队列。
///
/// 元素一旦被插入 `DelayQueue`，就会在其指定的截止时刻到达后被取回（yield）。
///
/// # 用法
///
/// 通过 [`insert`] 或 [`insert_at`] 方法把元素插入 `DelayQueue`：插入时随元素
/// 一并给出截止时刻，方法会返回一个 [`Key`]。该键既可用于移除条目，也可用于
/// 更改其取回的截止时刻。
///
/// 配置好延迟后，`DelayQueue` 通过它的 [`Stream`] 实现来使用：调用
/// [`poll_expired`]。若有条目已到期则返回它；否则返回 `Poll::Pending`，表示当前
/// 任务会在截止时刻到达后被唤醒。
///
/// # `Stream` 实现
///
/// 条目通过 [`DelayQueue::poll_expired`] 取回。若无任何延迟到期，则不返回条目：
/// 此时返回 [`Poll::Pending`]，并登记当前任务，待下一个最近条目的延迟到期后将其
/// 唤醒。
///
/// 若队列为空（即 `is_empty()` 返回 `true`），则 `poll` 返回
/// `Poll::Ready(None)`，表示流已结束。但若*之后*又插入了新条目，`poll` 会重新
/// 开始返回条目或 `Poll::Pending`。
///
/// 条目按到期先后顺序返回：配置为更早到期者更早返回。对于配置为同一时刻到期的
/// 多个条目，不保证它们之间的相对顺序。另外注意，延迟会被取整到最接近的毫秒。
///
/// # 实现
///
/// [`DelayQueue`] 内部由一个独立的时间轮（timer wheel）支撑，与 Tokio 独立定时
/// 工具（如 [`sleep`]）内部所用的时间轮相似。因此它具备同样的性能与可扩展性。
///
/// 每个条目关联的状态存放在一个 [`slab`] 中。这样可以摊薄分配开销，并复用已到期
/// 条目所占用的内存。
///
/// 可用 [`capacity`] 查询容量，也可用 [`reserve`] 方法预先分配容量。
///
/// # 取消安全性
///
/// [`DelayQueue`] 对 [`StreamExt::next`] 的实现是取消安全（cancellation safe）
/// 的：在 `next` 的 future 上中途取消（例如 `tokio::select!` 落选分支）不会丢失
/// 任何已就绪或在途的条目。
///
/// # 用法
///
/// 用 [`DelayQueue`] 管理缓存条目的过期。
///
/// ```rust,no_run
/// use tokio_util::time::{DelayQueue, delay_queue};
///
/// use std::collections::HashMap;
/// use std::task::{ready, Context, Poll};
/// use std::time::Duration;
/// # type CacheKey = String;
/// # type Value = String;
///
/// struct Cache {
///     entries: HashMap<CacheKey, (Value, delay_queue::Key)>,
///     expirations: DelayQueue<CacheKey>,
/// }
///
/// const TTL_SECS: u64 = 30;
///
/// impl Cache {
///     fn insert(&mut self, key: CacheKey, value: Value) {
///         let delay = self.expirations
///             .insert(key.clone(), Duration::from_secs(TTL_SECS));
///
///         self.entries.insert(key, (value, delay));
///     }
///
///     fn get(&self, key: &CacheKey) -> Option<&Value> {
///         self.entries.get(key)
///             .map(|&(ref v, _)| v)
///     }
///
///     fn remove(&mut self, key: &CacheKey) {
///         if let Some((_, cache_key)) = self.entries.remove(key) {
///             self.expirations.remove(&cache_key);
///         }
///     }
///
///     fn poll_purge(&mut self, cx: &mut Context<'_>) -> Poll<()> {
///         while let Some(entry) = ready!(self.expirations.poll_expired(cx)) {
///             self.entries.remove(entry.get_ref());
///         }
///
///         Poll::Ready(())
///     }
/// }
/// ```
///
/// [`insert`]: method@Self::insert
/// [`insert_at`]: method@Self::insert_at
/// [`Key`]: struct@Key
/// [`Stream`]: https://docs.rs/futures/0.3.31/futures/stream/trait.Stream.html
/// [`StreamExt::next`]: https://docs.rs/tokio-stream/0.1.17/tokio_stream/trait.StreamExt.html#method.next
/// [`poll_expired`]: method@Self::poll_expired
/// [`Stream::poll_expired`]: method@Self::poll_expired
/// [`DelayQueue`]: struct@DelayQueue
/// [`sleep`]: fn@tokio::time::sleep
/// [`slab`]: slab
/// [`capacity`]: method@Self::capacity
/// [`reserve`]: method@Self::reserve
#[derive(Debug)]
pub struct DelayQueue<T> {
    /// 存放各条目所关联数据的 slab。`Key` 即 slab 中条目的索引。
    slab: SlabStorage<T>,

    /// 追踪队列中所有未过期延迟的时间轮（按截止时刻索引各 `Key`）。
    wheel: Wheel<Stack<T>>,

    /// 插入时即已过期的延迟。这类条目无法放进时间轮（时间轮只接受未来时刻），
    /// 故单独存于此栈，并在下一次轮询时优先取出。
    expired: Stack<T>,

    /// 一个 `Sleep`，其到期时刻对应队列中*最早*到期的那个条目。延迟到期即唤醒
    /// 轮询任务。为 `None` 表示当前没有需要等待的条目。
    delay: Option<Pin<Box<Sleep>>>,

    /// 时间轮轮询时使用的「当前时刻」游标（自 `start` 起的毫秒数）。
    wheel_now: u64,

    /// 定时器的起始时刻。队列内部所有毫秒刻度都相对这一时刻计量。
    start: Instant,

    /// 当可能需要重置定时器时被调用的 waker。
    ///
    /// 由于我们是在插入第一个条目时才惰性创建定时器，因此需要保存在此之前曾轮询过
    /// 我们的任务的 waker，以便届时把它唤醒（否则该任务可能永远不会被重新调度）。
    waker: Option<Waker>,
}

#[derive(Default)]
struct SlabStorage<T> {
    inner: Slab<Data<T>>,

    // 一次 `compact` 调用会重排 slab 内部条目的位置，从而改变某些 `Key`。但已经
    // 交给用户的键不能事后更改，所以这里用 `key_map` 记录这些重映射关系：
    // `key_map` 的键是当初交给用户的旧 `Key`，值是 `compact` 之后重映射得到的
    // 内部 `KeyInternal`。
    key_map: HashMap<Key, KeyInternal>,

    // 用于生成将要发放给用户的新键的递增索引。
    next_key_index: usize,

    // 是否调用过 `compact`。用于决定是否需要把键纳入 `key_map`（仅在 compact 之后
    // 才需要维护映射）。
    compact_called: bool,
}

impl<T> SlabStorage<T> {
    pub(crate) fn with_capacity(capacity: usize) -> SlabStorage<T> {
        SlabStorage {
            inner: Slab::with_capacity(capacity),
            key_map: HashMap::new(),
            next_key_index: 0,
            compact_called: false,
        }
    }

    // 向内部 slab 插入数据，必要时进行键重映射。
    pub(crate) fn insert(&mut self, val: Data<T>) -> Key {
        let mut key = KeyInternal::new(self.inner.insert(val));
        let key_contained = self.key_map.contains_key(&key.into());

        if key_contained {
            // 有可能发生这种情况：先前某次 `compact` 调用在 `self.inner` 中腾出了
            // 空位，使得本次 `self.inner.insert` 返回的 `key` 恰好等于 compact
            // 之前某次 `insert` 已经发放出去的某个键。若 `key` 已存在于
            // `self.key_map`，说明正撞上了这一情形。此时需要另造一个新的对外键
            // `key_to_give_out`，并在 `self.key_map` 中登记
            // `key_to_give_out` -> `key` 的映射。
            let key_to_give_out = self.create_new_key();
            assert!(!self.key_map.contains_key(&key_to_give_out.into()));
            self.key_map.insert(key_to_give_out.into(), key);
            key = key_to_give_out;
        } else if self.compact_called {
            // 在 `self.key_map` 中加入一条恒等映射，以便在某个已发放的键被重复
            // 移除时能够 panic 报错。
            self.key_map.insert(key.into(), key);
        }

        key.into()
    }

    // 在曾调用过 compact 的情况下，对键做重映射后再移除。
    //
    // 注意：compact 之后我们会为所有键加入恒等映射，因此 `key_map` 含有全部已发放
    // 键的信息。于是当 compact 被调用过、而我们试图移除一个先前已被移除的 `Key`
    // 时，便可借助「在 `key_map` 中找不到该键」来识别出非法键。这一点很关键：否则
    // 一个早已被移除的键，可能在内部恰好对应某个重映射后的键，从而被错误地从 slab
    // 中移除。
    //
    // 举例说明该问题：
    //
    // 假设 `key_map` 为 {1 -> 2, 2 -> 1}，我们调用 remove(1)。若随后再次 remove(1)，
    // 此时在 `key_map` 中已找不到 1。若由此推断「无需重映射」，就会错误地把 1 从
    // `self.slab.inner` 中移除——而内部索引 1 实际对应的是已发放出去的键 2。
    pub(crate) fn remove(&mut self, key: &Key) -> Data<T> {
        let remapped_key = if self.compact_called {
            match self.key_map.remove(key) {
                Some(key_internal) => key_internal,
                None => panic!("invalid key"),
            }
        } else {
            (*key).into()
        };

        self.inner.remove(remapped_key.index)
    }

    pub(crate) fn shrink_to_fit(&mut self) {
        self.inner.shrink_to_fit();
        self.key_map.shrink_to_fit();
    }

    pub(crate) fn compact(&mut self) {
        if !self.compact_called {
            // 首次 compact：先为 slab 中现存的每个条目建立恒等映射，使 `key_map`
            // 完整覆盖所有已发放的键。
            for (key, _) in self.inner.iter() {
                self.key_map.insert(Key::new(key), KeyInternal::new(key));
            }
        }

        // 让底层 slab 紧凑化，并在回调中记录「旧内部索引 from -> 新内部索引 to」
        // 的迁移关系（返回 true 表示允许移动该条目）。
        let mut remapping = HashMap::new();
        self.inner.compact(|_, from, to| {
            remapping.insert(from, to);
            true
        });

        // 此时 `key_map` 已为每个元素都含有映射，遍历它并按 slab 的迁移结果更新
        // 各内部键的目标索引。
        for internal_key in self.key_map.values_mut() {
            if let Some(new_internal_key) = remapping.get(&internal_key.index) {
                *internal_key = KeyInternal::new(*new_internal_key);
            }
        }

        // 若 `key_map` 的容量明显大于实际长度，则收缩以回收内存。
        if self.key_map.capacity() > 2 * self.key_map.len() {
            self.key_map.shrink_to_fit();
        }

        self.compact_called = true;
    }

    // 尝试把一个对外发放的 `Key` 重映射成其对应的内部键。
    fn remap_key(&self, key: &Key) -> Option<KeyInternal> {
        let key_map = &self.key_map;
        if self.compact_called {
            key_map.get(key).copied()
        } else {
            Some((*key).into())
        }
    }

    // 生成一个尚未被占用的新内部键索引（线性探测，回绕递增）。
    fn create_new_key(&mut self) -> KeyInternal {
        while self.key_map.contains_key(&Key::new(self.next_key_index)) {
            self.next_key_index = self.next_key_index.wrapping_add(1);
        }

        KeyInternal::new(self.next_key_index)
    }

    pub(crate) fn len(&self) -> usize {
        self.inner.len()
    }

    pub(crate) fn capacity(&self) -> usize {
        self.inner.capacity()
    }

    pub(crate) fn clear(&mut self) {
        self.inner.clear();
        self.key_map.clear();
        self.compact_called = false;
    }

    pub(crate) fn reserve(&mut self, additional: usize) {
        self.inner.reserve(additional);

        if self.compact_called {
            self.key_map.reserve(additional);
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub(crate) fn contains(&self, key: &Key) -> bool {
        let remapped_key = self.remap_key(key);

        match remapped_key {
            Some(internal_key) => self.inner.contains(internal_key.index),
            None => false,
        }
    }
}

impl<T> fmt::Debug for SlabStorage<T>
where
    T: fmt::Debug,
{
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        if fmt.alternate() {
            fmt.debug_map().entries(self.inner.iter()).finish()
        } else {
            fmt.debug_struct("Slab")
                .field("len", &self.len())
                .field("cap", &self.capacity())
                .finish()
        }
    }
}

impl<T> Index<Key> for SlabStorage<T> {
    type Output = Data<T>;

    fn index(&self, key: Key) -> &Self::Output {
        let remapped_key = self.remap_key(&key);

        match remapped_key {
            Some(internal_key) => &self.inner[internal_key.index],
            None => panic!("Invalid index {}", key.index),
        }
    }
}

impl<T> IndexMut<Key> for SlabStorage<T> {
    fn index_mut(&mut self, key: Key) -> &mut Data<T> {
        let remapped_key = self.remap_key(&key);

        match remapped_key {
            Some(internal_key) => &mut self.inner[internal_key.index],
            None => panic!("Invalid index {}", key.index),
        }
    }
}

/// `DelayQueue` 中已到期并被取出的条目。
///
/// 由 [`DelayQueue::poll_expired`] 返回，承载条目的数据、截止时刻及其键。
///
/// [`DelayQueue::poll_expired`]: method@DelayQueue::poll_expired
#[derive(Debug)]
pub struct Expired<T> {
    /// 队列中存储的数据。
    data: T,

    /// 到期时刻。
    deadline: Instant,

    /// 该条目关联的键。
    key: Key,
}

/// 指向 `DelayQueue` 中某个值的令牌（token）。
///
/// `Key` 实例由 [`DelayQueue::insert`] 返回。更多细节见 [`DelayQueue`] 文档。
///
/// 注意：键会被复用。当对应的值因 `poll_expired` 取出或 `remove` 移除而离开队列
/// 后，同一个键可能在后续插入中指向另一个不同的值，调用方不应再使用旧键。
///
/// [`DelayQueue`]: struct@DelayQueue
/// [`DelayQueue::insert`]: method@DelayQueue::insert
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Key {
    index: usize,
}

// `Key` 是对外发放给 `DelayQueue` 使用者的键；而在内部，我们使用 `KeyInternal`
// 作为键类型。把二者区分开，是为了让「因 `compact` 调用而在对外键与内部键之间做
// 映射」的逻辑更清晰、更不易混淆。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct KeyInternal {
    index: usize,
}

/// 时间轮单个槽所用的侵入式链表「栈」。
///
/// 它只保存链表头 `head`（一个 `Key`），真正的前驱/后继指针存放在 slab 中各
/// `Data` 节点的 `next`/`prev` 字段里。因此所有 push/pop/remove 操作都需要把 slab
/// （`store`）传入才能改写指针——这正是 `wheel::Stack` trait 把 `Store` 抽象出来
/// 的原因。`PhantomData<fn() -> T>` 仅用于占位泛型 `T`，对型变（variance）保持
/// 协变且不引入对 `T` 的所有权约束。
#[derive(Debug)]
struct Stack<T> {
    /// 栈（链表）头。
    head: Option<Key>,
    _p: PhantomData<fn() -> T>,
}

#[derive(Debug)]
struct Data<T> {
    /// 队列中存储、将于指定时刻返回的数据本体。
    inner: T,

    /// 该条目应被返回的时刻（自 `start` 起的毫秒数）。
    when: u64,

    /// 当条目被放入 `expired` 队列时置为 true。
    expired: bool,

    /// 侵入式链表中的后继条目。
    next: Option<Key>,

    /// 侵入式链表中的前驱条目。
    prev: Option<Key>,
}

/// 队列可容纳的最大条目数。
///
/// 取 `2^30 - 1`：与时间轮键的位宽相匹配，超过此值的插入会 panic。
const MAX_ENTRIES: usize = (1 << 30) - 1;

impl<T> DelayQueue<T> {
    /// 创建一个新的空 `DelayQueue`。
    ///
    /// 在插入条目之前，队列不会分配任何存储。
    ///
    /// # 示例
    ///
    /// ```rust
    /// # use tokio_util::time::DelayQueue;
    /// let delay_queue: DelayQueue<u32> = DelayQueue::new();
    /// ```
    pub fn new() -> DelayQueue<T> {
        DelayQueue::with_capacity(0)
    }

    /// 创建一个具有指定容量的新的空 `DelayQueue`。
    ///
    /// 队列将能在不重新分配的前提下容纳至少 `capacity` 个元素。若 `capacity` 为
    /// 0，则不会为存储分配内存。
    ///
    /// # 示例
    ///
    /// ```rust
    /// # use tokio_util::time::DelayQueue;
    /// # use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut delay_queue = DelayQueue::with_capacity(10);
    ///
    /// // 这些插入不会触发额外分配
    /// for i in 0..10 {
    ///     delay_queue.insert(i, Duration::from_secs(i));
    /// }
    ///
    /// // 这一次插入会让队列分配额外的存储
    /// delay_queue.insert(11, Duration::from_secs(11));
    /// # }
    /// ```
    pub fn with_capacity(capacity: usize) -> DelayQueue<T> {
        DelayQueue {
            wheel: Wheel::new(),
            slab: SlabStorage::with_capacity(capacity),
            expired: Stack::default(),
            delay: None,
            wheel_now: 0,
            start: Instant::now(),
            waker: None,
        }
    }

    /// 将 `value` 插入队列，使其在某个具体的时刻 `when` 到期。
    ///
    /// 本函数与 `insert` 等价，只是接受 `Instant` 而非 `Duration`。
    ///
    /// `value` 会被保存在队列中直到 `when` 到达；届时它会从 [`poll_expired`] 返回。
    /// 若 `when` 已经过去，则 `value` 会立即变为可轮询取出。
    ///
    /// 返回值代表这次插入，可作为参数传给 [`remove`] 与 [`reset`]。注意 [`Key`]
    /// 是一个令牌，一旦 `value` 离开队列（无论是 `when` 到达后调用 [`poll_expired`]
    /// 取出，还是调用 [`remove`] 移除）就会被复用。此后调用方务必不要再次使用返回的
    /// [`Key`]，因为它可能指向队列中另一个不同的条目。
    ///
    /// 更多细节见[类型][type]级文档。
    ///
    /// # Panics
    ///
    /// 若 `when` 距现在过于遥远（超出时间轮可表示的范围），本函数会 panic。
    ///
    /// # 示例
    ///
    /// 基本用法
    ///
    /// ```rust
    /// use tokio::time::{Duration, Instant};
    /// use tokio_util::time::DelayQueue;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut delay_queue = DelayQueue::new();
    /// let key = delay_queue.insert_at(
    ///     "foo", Instant::now() + Duration::from_secs(5));
    ///
    /// // Remove the entry
    /// let item = delay_queue.remove(&key);
    /// assert_eq!(*item.get_ref(), "foo");
    /// # }
    /// ```
    ///
    /// [`poll_expired`]: method@Self::poll_expired
    /// [`remove`]: method@Self::remove
    /// [`reset`]: method@Self::reset
    /// [`Key`]: struct@Key
    /// [type]: #
    #[track_caller]
    pub fn insert_at(&mut self, value: T, when: Instant) -> Key {
        assert!(self.slab.len() < MAX_ENTRIES, "max entries exceeded");

        // 归一化截止时刻：不允许把条目设为「在过去」到期。
        let when = self.normalize_deadline(when);

        // 把值存入 slab，并得到对应的键。
        let key = self.slab.insert(Data {
            inner: value,
            when,
            expired: false,
            next: None,
            prev: None,
        });

        self.insert_idx(when, key);

        // 若新条目比当前 `delay` 的截止时刻更早，则需要重置定时器，使其指向这个
        // 更近的到期点。
        let should_set_delay = if let Some(ref delay) = self.delay {
            let current_exp = self.normalize_deadline(delay.deadline());
            current_exp > when
        } else {
            true
        };

        if should_set_delay {
            // 唤醒在定时器创建之前曾轮询过我们的任务，使其重新轮询并感知到新条目。
            if let Some(waker) = self.waker.take() {
                waker.wake();
            }

            let delay_time = self.start + Duration::from_millis(when);
            if let Some(ref mut delay) = &mut self.delay {
                delay.as_mut().reset(delay_time);
            } else {
                self.delay = Some(Box::pin(sleep_until(delay_time)));
            }
        }

        key
    }

    /// 尝试取出延迟队列的下一个值：若该值尚不可用，则登记当前任务以便后续唤醒；
    /// 若队列已耗尽（无任何条目），则返回 `None`。
    pub fn poll_expired(&mut self, cx: &mut task::Context<'_>) -> Poll<Option<Expired<T>>> {
        // 始终保存最新的 waker。仅当已保存的 waker 与本次传入的 waker 不会唤醒
        // 同一任务时才克隆替换，避免不必要的克隆开销。
        if !self
            .waker
            .as_ref()
            .map(|w| w.will_wake(cx.waker()))
            .unwrap_or(false)
        {
            self.waker = Some(cx.waker().clone());
        }

        let item = ready!(self.poll_idx(cx));
        Poll::Ready(item.map(|key| {
            let data = self.slab.remove(&key);
            // 取出时该条目必定已脱离任何链表，故前后指针都应为空。
            debug_assert!(data.next.is_none());
            debug_assert!(data.prev.is_none());

            Expired {
                key,
                data: data.inner,
                deadline: self.start + Duration::from_millis(data.when),
            }
        }))
    }

    /// 将 `value` 插入队列，使其在 `timeout` 时长过去之后到期。
    ///
    /// 本函数与 `insert_at` 等价，只是接受 `Duration` 而非 `Instant`。
    ///
    /// `value` 会被保存在队列中，直到自调用 `insert` 起经过 `timeout` 时长；届时
    /// 它会从 [`poll_expired`] 返回。若 `timeout` 为零时长，则 `value` 会立即变为
    /// 可轮询取出。
    ///
    /// 返回值代表这次插入，可作为参数传给 [`remove`] 与 [`reset`]。注意 [`Key`]
    /// 是一个令牌，一旦 `value` 离开队列（无论是 `timeout` 过去后调用
    /// [`poll_expired`] 取出，还是调用 [`remove`] 移除）就会被复用。此后调用方
    /// 务必不要再次使用返回的 [`Key`]，因为它可能指向队列中另一个不同的条目。
    ///
    /// 更多细节见[类型][type]级文档。
    ///
    /// # Panics
    ///
    /// 若 `timeout` 大于当前 `Runtime` 中定时器所支持的最大时长，本函数会 panic。
    ///
    /// # 示例
    ///
    /// 基本用法
    ///
    /// ```rust
    /// use tokio_util::time::DelayQueue;
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut delay_queue = DelayQueue::new();
    /// let key = delay_queue.insert("foo", Duration::from_secs(5));
    ///
    /// // Remove the entry
    /// let item = delay_queue.remove(&key);
    /// assert_eq!(*item.get_ref(), "foo");
    /// # }
    /// ```
    ///
    /// [`poll_expired`]: method@Self::poll_expired
    /// [`remove`]: method@Self::remove
    /// [`reset`]: method@Self::reset
    /// [`Key`]: struct@Key
    /// [type]: #
    #[track_caller]
    pub fn insert(&mut self, value: T, timeout: Duration) -> Key {
        self.insert_at(value, Instant::now() + timeout)
    }

    /// 把 `key` 对应的截止时刻 `when` 登记到底层存储结构中：未过期的进时间轮，
    /// 已过期的进 `expired` 栈。
    #[track_caller]
    fn insert_idx(&mut self, when: u64, key: Key) {
        use self::wheel::{InsertError, Stack};

        // 把截止时刻登记到时间轮。
        match self.wheel.insert(when, key, &mut self.slab) {
            Ok(_) => {}
            Err((_, InsertError::Elapsed)) => {
                self.slab[key].expired = true;
                // 延迟已经过期，时间轮拒绝接收，改存入 `expired` 栈，待下次轮询
                // 优先取出。
                self.expired.push(key, &mut self.slab);
            }
            Err((_, err)) => panic!("invalid deadline; err={err:?}"),
        }
    }

    /// 返回 `key` 所关联条目的截止时刻。
    ///
    /// 由于队列以毫秒为粒度运作，返回的截止时刻可能与最初插入时给定的值不完全
    /// 相等（存在毫秒级取整）。
    ///
    /// # Panics
    ///
    /// 若 `key` 不在队列中，本函数会 panic。
    ///
    /// # 示例
    ///
    /// 基本用法
    ///
    /// ```rust
    /// use tokio_util::time::DelayQueue;
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut delay_queue = DelayQueue::new();
    ///
    /// let key1 = delay_queue.insert("foo", Duration::from_secs(5));
    /// let key2 = delay_queue.insert("bar", Duration::from_secs(10));
    ///
    /// assert!(delay_queue.deadline(&key1) < delay_queue.deadline(&key2));
    /// # }
    /// ```
    #[track_caller]
    pub fn deadline(&self, key: &Key) -> Instant {
        self.start + Duration::from_millis(self.slab[*key].when)
    }

    /// 根据条目的过期状态，从 `expired` 栈或时间轮中移除该键。
    ///
    /// 注意：这里只把键从「调度结构」（栈或轮）中摘除，并不从 slab 中删除其数据，
    /// 数据删除由调用方另行完成。
    ///
    /// # Panics
    ///
    /// 若该键既不在 `expired` 栈中也不在时间轮中，则 panic。
    #[track_caller]
    fn remove_key(&mut self, key: &Key) {
        use crate::time::wheel::Stack;

        // 对 `expired` 栈做特殊处理。
        if self.slab[*key].expired {
            self.expired.remove(key, &mut self.slab);
        } else {
            self.wheel.remove(key, &mut self.slab);
        }
    }

    /// 从队列中移除 `key` 所关联的条目。
    ///
    /// 必须确实存在一个与 `key` 关联的条目。函数返回被移除的条目，其中包含数据
    /// 本体以及延迟将会到期的那个 `Instant`。
    ///
    /// # Panics
    ///
    /// 若 `key` 不在队列中，本函数会 panic。
    ///
    /// # 示例
    ///
    /// 基本用法
    ///
    /// ```rust
    /// use tokio_util::time::DelayQueue;
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut delay_queue = DelayQueue::new();
    /// let key = delay_queue.insert("foo", Duration::from_secs(5));
    ///
    /// // Remove the entry
    /// let item = delay_queue.remove(&key);
    /// assert_eq!(*item.get_ref(), "foo");
    /// # }
    /// ```
    #[track_caller]
    pub fn remove(&mut self, key: &Key) -> Expired<T> {
        // 先记下移除前的最近到期时刻，移除后再比较，以判断是否需要重置定时器。
        let prev_deadline = self.next_deadline();

        self.remove_key(key);
        let data = self.slab.remove(key);

        let next_deadline = self.next_deadline();
        if prev_deadline != next_deadline {
            // 最近到期时刻发生变化，相应地调整 `delay`：
            match (next_deadline, &mut self.delay) {
                (None, _) => self.delay = None,
                (Some(deadline), Some(delay)) => delay.as_mut().reset(deadline),
                (Some(deadline), None) => self.delay = Some(Box::pin(sleep_until(deadline))),
            }
        }

        // 若移除后队列已空，唤醒可能正在等待的轮询任务，使其得以观察到流的结束。
        if self.slab.is_empty() {
            if let Some(waker) = self.waker.take() {
                waker.wake();
            }
        }

        Expired {
            key: Key::new(key.index),
            data: data.inner,
            deadline: self.start + Duration::from_millis(data.when),
        }
    }

    /// 尝试从队列中移除 `key` 所关联的条目。
    ///
    /// 若该条目存在，则移除它，并连同延迟将会到期的那个 `Instant` 一并返回。
    ///
    /// 若 `key` 不在队列中，则返回 `None`。
    ///
    /// # 示例
    ///
    /// 基本用法
    ///
    /// ```rust
    /// use tokio_util::time::DelayQueue;
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut delay_queue = DelayQueue::new();
    /// let key = delay_queue.insert("foo", Duration::from_secs(5));
    ///
    /// // The item is in the queue, `try_remove` returns `Some(Expired("foo"))`.
    /// let item = delay_queue.try_remove(&key);
    /// assert_eq!(item.unwrap().into_inner(), "foo");
    ///
    /// // The item is not in the queue anymore, `try_remove` returns `None`.
    /// let item = delay_queue.try_remove(&key);
    /// assert!(item.is_none());
    /// # }
    /// ```
    pub fn try_remove(&mut self, key: &Key) -> Option<Expired<T>> {
        if self.slab.contains(key) {
            Some(self.remove(key))
        } else {
            None
        }
    }

    /// 把 `key` 所关联条目的延迟重设为在 `when` 到期。
    ///
    /// 本函数与 `reset` 等价，只是接受 `Instant` 而非 `Duration`。
    ///
    /// 条目仍保留在队列中，只是延迟改为在 `when` 到期。若 `when` 已在过去，则该
    /// 条目会立即变为可供调用方取出。
    ///
    /// # Panics
    ///
    /// 若 `when` 距现在过于遥远，或 `key` 不在队列中，本函数会 panic。
    ///
    /// # 示例
    ///
    /// 基本用法
    ///
    /// ```rust
    /// use tokio::time::{Duration, Instant};
    /// use tokio_util::time::DelayQueue;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut delay_queue = DelayQueue::new();
    /// let key = delay_queue.insert("foo", Duration::from_secs(5));
    ///
    /// // "foo" is scheduled to be returned in 5 seconds
    ///
    /// delay_queue.reset_at(&key, Instant::now() + Duration::from_secs(10));
    ///
    /// // "foo" is now scheduled to be returned in 10 seconds
    /// # }
    /// ```
    #[track_caller]
    pub fn reset_at(&mut self, key: &Key, when: Instant) {
        // 先把条目从原调度位置摘除，再以新的截止时刻重新登记。slab 中的数据本体
        // 保持不动，键也保持不变。
        self.remove_key(key);

        // 归一化截止时刻：不允许设为「在过去」到期。
        let when = self.normalize_deadline(when);

        self.slab[*key].when = when;
        self.slab[*key].expired = false;

        self.insert_idx(when, *key);

        let next_deadline = self.next_deadline();
        if let (Some(ref mut delay), Some(deadline)) = (&mut self.delay, next_deadline) {
            // 重置定时器，使其在必要时唤醒我们（例如新截止时刻已经过期）。
            delay.as_mut().reset(deadline);
        }
    }

    /// 收缩 `DelayQueue` 内部用于存储分配的 slab 的容量。本函数不保证、且多数
    /// 情况下不会把 slab 容量收缩到「仍存活元素的数量」，因为元素不能被移动到
    /// 其他索引。要把容量收缩到 slab 的实际大小，请使用 [`compact`]。
    ///
    /// 即便容量无法缩减、或分配是原地收缩的，本函数也可能耗费 O(n) 时间。不过
    /// 重复调用是 O(1) 的。
    ///
    /// [`compact`]: method@Self::compact
    pub fn shrink_to_fit(&mut self) {
        self.slab.shrink_to_fit();
    }

    /// 收缩 `DelayQueue` 内部用于存储分配的 slab 的容量，使之等于其中实际包含的
    /// 元素数量。
    ///
    /// 本方法以 O(n) 时间运行。它会移动 slab 内的元素从而改变内部索引，因此
    /// 内部维护 `key_map` 来保证此前发放的 `Key` 仍然有效。
    ///
    /// # 示例
    ///
    /// 基本用法
    ///
    /// ```rust
    /// use tokio_util::time::DelayQueue;
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut delay_queue = DelayQueue::with_capacity(10);
    ///
    /// let key1 = delay_queue.insert(5, Duration::from_secs(5));
    /// let key2 = delay_queue.insert(10, Duration::from_secs(10));
    /// let key3 = delay_queue.insert(15, Duration::from_secs(15));
    ///
    /// delay_queue.remove(&key2);
    ///
    /// delay_queue.compact();
    /// assert_eq!(delay_queue.capacity(), 2);
    /// # }
    /// ```
    pub fn compact(&mut self) {
        self.slab.compact();
    }

    /// 获取 [`poll_expired`] 下一次将从队列取出的那个 [`Key`]，但既不取出它，也
    /// 不等待其截止时刻到达。
    ///
    /// 已经过期的多个条目可能以任意顺序返回，但本方法保证：其返回顺序与从
    /// `DelayQueue` 实际弹出条目时的顺序一致（即先看 `expired` 栈，再看时间轮）。
    ///
    /// # 示例
    ///
    /// 基本用法
    ///
    /// ```rust
    /// use tokio_util::time::DelayQueue;
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut delay_queue = DelayQueue::new();
    ///
    /// let key1 = delay_queue.insert("foo", Duration::from_secs(10));
    /// let key2 = delay_queue.insert("bar", Duration::from_secs(5));
    /// let key3 = delay_queue.insert("baz", Duration::from_secs(15));
    ///
    /// assert_eq!(delay_queue.peek().unwrap(), key2);
    /// # }
    /// ```
    ///
    /// [`Key`]: struct@Key
    /// [`poll_expired`]: method@Self::poll_expired
    pub fn peek(&self) -> Option<Key> {
        use self::wheel::Stack;

        // 已过期的条目优先于时间轮中的条目返回。
        self.expired.peek().or_else(|| self.wheel.peek())
    }

    /// 返回由时间轮决定的下一个轮询时刻。
    ///
    /// 注意：这里不包含 `expired` 栈中的截止时刻——那些条目已经过期、可立即取出，
    /// 无需定时器等待。
    fn next_deadline(&self) -> Option<Instant> {
        self.wheel
            .poll_at()
            .map(|poll_at| self.start + Duration::from_millis(poll_at))
    }

    /// 把 `key` 所关联条目的延迟重设为在 `timeout` 时长之后到期。
    ///
    /// 本函数与 `reset_at` 等价，只是接受 `Duration` 而非 `Instant`。
    ///
    /// 条目仍保留在队列中，只是延迟改为在 `timeout` 之后到期。若 `timeout` 为零，
    /// 则该条目会立即变为可供调用方取出。
    ///
    /// # Panics
    ///
    /// 若 `timeout` 大于所支持的最大时长，或 `key` 不在队列中，本函数会 panic。
    ///
    /// # 示例
    ///
    /// 基本用法
    ///
    /// ```rust
    /// use tokio_util::time::DelayQueue;
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut delay_queue = DelayQueue::new();
    /// let key = delay_queue.insert("foo", Duration::from_secs(5));
    ///
    /// // "foo" is scheduled to be returned in 5 seconds
    ///
    /// delay_queue.reset(&key, Duration::from_secs(10));
    ///
    /// // "foo"is now scheduled to be returned in 10 seconds
    /// # }
    /// ```
    #[track_caller]
    pub fn reset(&mut self, key: &Key, timeout: Duration) {
        self.reset_at(key, Instant::now() + timeout);
    }

    /// 清空队列，移除其中所有条目。
    ///
    /// 调用 `clear` 之后，[`poll_expired`] 将返回 `Ok(Ready(None))`。
    ///
    /// 注意：本方法不影响已分配的容量。
    ///
    /// [`poll_expired`]: method@Self::poll_expired
    ///
    /// # 示例
    ///
    /// ```rust
    /// use tokio_util::time::DelayQueue;
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut delay_queue = DelayQueue::new();
    ///
    /// delay_queue.insert("foo", Duration::from_secs(5));
    ///
    /// assert!(!delay_queue.is_empty());
    ///
    /// delay_queue.clear();
    ///
    /// assert!(delay_queue.is_empty());
    /// # }
    /// ```
    pub fn clear(&mut self) {
        self.slab.clear();
        self.expired = Stack::default();
        self.wheel = Wheel::new();
        self.delay = None;
    }

    /// 返回队列在不重新分配的前提下可容纳的元素数量。
    ///
    /// # 示例
    ///
    /// ```rust
    /// use tokio_util::time::DelayQueue;
    ///
    /// let delay_queue: DelayQueue<i32> = DelayQueue::with_capacity(10);
    /// assert_eq!(delay_queue.capacity(), 10);
    /// ```
    pub fn capacity(&self) -> usize {
        self.slab.capacity()
    }

    /// 返回当前队列中的元素数量。
    ///
    /// # 示例
    ///
    /// ```rust
    /// use tokio_util::time::DelayQueue;
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut delay_queue: DelayQueue<i32> = DelayQueue::with_capacity(10);
    /// assert_eq!(delay_queue.len(), 0);
    /// delay_queue.insert(3, Duration::from_secs(5));
    /// assert_eq!(delay_queue.len(), 1);
    /// # }
    /// ```
    pub fn len(&self) -> usize {
        self.slab.len()
    }

    /// 预留容量，使队列在不分配的前提下至少能再容纳 `additional` 个条目。
    ///
    /// 若队列已有足够容量容纳 `additional` 个更多的值，则 `reserve` 不做任何事。
    /// 若需要更多容量，则会分配一段新内存，并把所有现有值拷贝进去。因此当队列已经
    /// 很大时，调用 `reserve` 可能代价高昂。
    ///
    /// 为避免频繁重新分配，队列可能预留多于 `additional` 的额外空间。
    ///
    /// # Panics
    ///
    /// 若新容量超过队列可容纳的最大条目数，则 panic。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_util::time::DelayQueue;
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut delay_queue = DelayQueue::new();
    ///
    /// delay_queue.insert("hello", Duration::from_secs(10));
    /// delay_queue.reserve(10);
    ///
    /// assert!(delay_queue.capacity() >= 11);
    /// # }
    /// ```
    #[track_caller]
    pub fn reserve(&mut self, additional: usize) {
        assert!(
            self.slab.capacity() + additional <= MAX_ENTRIES,
            "max queue capacity exceeded"
        );
        self.slab.reserve(additional);
    }

    /// 当队列中没有任何条目时返回 `true`。
    ///
    /// 注意：即便所有条目都尚未到期（此时一次 `poll` 会返回 `Poll::Pending`），
    /// 只要队列里仍有条目，本函数就返回 `false`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio_util::time::DelayQueue;
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut delay_queue = DelayQueue::new();
    /// assert!(delay_queue.is_empty());
    ///
    /// delay_queue.insert("hello", Duration::from_secs(5));
    /// assert!(!delay_queue.is_empty());
    /// # }
    /// ```
    pub fn is_empty(&self) -> bool {
        self.slab.is_empty()
    }

    /// 轮询队列，返回下一个应当被取出的 slab 槽对应的键。
    ///
    /// 当某个键关联的截止时刻到达时，它就应被返回。返回顺序为：先把 `expired` 栈
    /// 中已过期的条目逐个取出，再驱动时间轮取出后续到期的条目。
    ///
    /// 内部流程：
    /// 1. 优先弹出 `expired` 栈中的条目（这些是插入时即已过期的）。
    /// 2. 否则进入循环：若 `delay` 尚未到期则轮询它（`Pending` 时挂起当前任务）；
    ///    到期后据其 deadline 更新 `wheel_now`，再驱动 `wheel.poll` 取出到期项，
    ///    并据时间轮的下一个到期点重建 `delay`。
    /// 3. 若时间轮给出了到期键则返回之；若已无后续 `delay`（队列耗尽）则返回
    ///    `Ready(None)`，表示流结束。
    fn poll_idx(&mut self, cx: &mut task::Context<'_>) -> Poll<Option<Key>> {
        use self::wheel::Stack;

        let expired = self.expired.pop(&mut self.slab);

        if expired.is_some() {
            return Poll::Ready(expired);
        }

        loop {
            if let Some(ref mut delay) = self.delay {
                if !delay.is_elapsed() {
                    ready!(Pin::new(&mut *delay).poll(cx));
                }

                let now = crate::time::ms(delay.deadline() - self.start, crate::time::Round::Down);

                self.wheel_now = now;
            }

            // 先驱动时间轮取出下一个到期值，再据此计算新的下一个到期点。
            let wheel_idx = self.wheel.poll(self.wheel_now, &mut self.slab);

            self.delay = self.next_deadline().map(|when| Box::pin(sleep_until(when)));

            if let Some(idx) = wheel_idx {
                return Poll::Ready(Some(idx));
            }

            if self.delay.is_none() {
                return Poll::Ready(None);
            }
        }
    }

    /// 把一个 `Instant` 截止时刻归一化为「自 `start` 起的毫秒数」。
    ///
    /// 规则：早于 `start` 的时刻折算为 0；否则按向上取整换算为毫秒。最后再与时间轮
    /// 当前已流逝时间取较大值，确保不会得到一个早于「当前」的截止时刻——这样
    /// `insert_idx` 才能正确地把已过期项分流到 `expired` 栈。
    fn normalize_deadline(&self, when: Instant) -> u64 {
        let when = if when < self.start {
            0
        } else {
            crate::time::ms(when - self.start, crate::time::Round::Up)
        };

        cmp::max(when, self.wheel.elapsed())
    }
}

// 我们从不把 `T` 放进 `Pin`，因此 `DelayQueue<T>` 对任意 `T` 都可以安全地实现
// `Unpin`（被 `Pin` 包裹的只有内部的 `Sleep`，且它本身被 `Box::pin` 固定）。
impl<T> Unpin for DelayQueue<T> {}

impl<T> Default for DelayQueue<T> {
    fn default() -> DelayQueue<T> {
        DelayQueue::new()
    }
}

impl<T> futures_core::Stream for DelayQueue<T> {
    // DelayQueue 的语义颇为特殊，使用者可能确实关心它是否达到容量上限，因此选择
    // 返回相应错误而非直接 panic。
    type Item = Expired<T>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<Option<Self::Item>> {
        // `DelayQueue` 实现了 `Unpin`，故可安全地从 `Pin` 中取出可变引用。
        DelayQueue::poll_expired(self.get_mut(), cx)
    }
}

// 为 `Stack<T>` 实现时间轮所需的栈语义。这是一个以 slab 为存储后端的侵入式单链表：
// `Stack` 自身仅持有链表头 `Key`，前驱/后继指针存在各 `Data` 节点中，所有操作都
// 通过 `store`（即 `SlabStorage`）间接读写这些指针。
impl<T> wheel::Stack for Stack<T> {
    type Owned = Key;
    type Borrowed = Key;
    type Store = SlabStorage<T>;

    fn is_empty(&self) -> bool {
        self.head.is_none()
    }

    fn push(&mut self, item: Self::Owned, store: &mut Self::Store) {
        // 确保该条目尚未位于任何栈中（前后指针都应为空），否则会破坏链表结构。
        debug_assert!(store[item].next.is_none());
        debug_assert!(store[item].prev.is_none());

        // 头插法：取出旧的头节点。
        let old = self.head.take();

        if let Some(idx) = old {
            store[idx].prev = Some(item);
        }

        store[item].next = old;
        self.head = Some(item);
    }

    fn pop(&mut self, store: &mut Self::Store) -> Option<Self::Owned> {
        if let Some(key) = self.head {
            // 弹出头节点，并把新的头节点的前驱置空、断开旧头节点的后继指针。
            self.head = store[key].next;

            if let Some(idx) = self.head {
                store[idx].prev = None;
            }

            store[key].next = None;
            debug_assert!(store[key].prev.is_none());

            Some(key)
        } else {
            None
        }
    }

    fn peek(&self) -> Option<Self::Owned> {
        self.head
    }

    #[track_caller]
    fn remove(&mut self, item: &Self::Borrowed, store: &mut Self::Store) {
        let key = *item;
        assert!(store.contains(item));

        // 调试期校验：确认该条目确实在本栈中。注意这会完整遍历整条链表，即使中途
        // 已找到目标也不提前结束，以便顺带断言它不会重复出现。
        debug_assert!({
            // 完整遍历整条链表（即便已找到目标也不提前结束）。
            let mut next = self.head;
            let mut contains = false;

            while let Some(idx) = next {
                let data = &store[idx];

                if idx == *item {
                    debug_assert!(!contains);
                    contains = true;
                }

                next = data.next;
            }

            contains
        });

        // 标准的双向链表摘除：把前驱的后继、后继的前驱互相接上；若被删的是头节点，
        // 则更新 `head`。最后清空被删节点自身的前后指针。
        if let Some(next) = store[key].next {
            store[next].prev = store[key].prev;
        }

        if let Some(prev) = store[key].prev {
            store[prev].next = store[key].next;
        } else {
            self.head = store[key].next;
        }

        store[key].next = None;
        store[key].prev = None;
    }

    fn when(item: &Self::Borrowed, store: &Self::Store) -> u64 {
        store[*item].when
    }
}

impl<T> Default for Stack<T> {
    fn default() -> Stack<T> {
        Stack {
            head: None,
            _p: PhantomData,
        }
    }
}

impl Key {
    pub(crate) fn new(index: usize) -> Key {
        Key { index }
    }
}

impl KeyInternal {
    pub(crate) fn new(index: usize) -> KeyInternal {
        KeyInternal { index }
    }
}

impl From<Key> for KeyInternal {
    fn from(item: Key) -> Self {
        KeyInternal::new(item.index)
    }
}

impl From<KeyInternal> for Key {
    fn from(item: KeyInternal) -> Self {
        Key::new(item.index)
    }
}

impl<T> Expired<T> {
    /// 返回对内部值的不可变引用。
    pub fn get_ref(&self) -> &T {
        &self.data
    }

    /// 返回对内部值的可变引用。
    pub fn get_mut(&mut self) -> &mut T {
        &mut self.data
    }

    /// 消耗 `self`，返回内部值。
    pub fn into_inner(self) -> T {
        self.data
    }

    /// 返回该过期项被设定的截止时刻。
    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    /// 返回该过期项所对应的键。
    pub fn key(&self) -> Key {
        self.key
    }
}
