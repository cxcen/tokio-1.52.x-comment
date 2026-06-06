use crate::Stream;

use core::future::Future;
use core::marker::{PhantomData, PhantomPinned};
use core::mem;
use core::pin::Pin;
use core::task::{ready, Context, Poll};
use pin_project_lite::pin_project;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet, LinkedList, VecDeque};
use std::hash::Hash;

// 在 `FromStream` 能解除密封（unseal）之前，不要把这个结构体导出。
pin_project! {
    /// [`collect`](super::StreamExt::collect) 方法返回的 Future。
    ///
    /// 把整个流的元素累积进一个集合 `C`，流耗尽后产出目标集合 `U`。
    /// 具体的累积逻辑由目标类型通过 `FromStream` / `FromStreamPriv` 提供。
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    #[derive(Debug)]
    pub struct Collect<T, U, C>
    {
        #[pin]
        stream: T,
        // 累积过程中的中间集合（其类型由目标类型的 `InternalCollection` 决定）。
        collection: C,
        // 仅用于在类型层面记住最终输出类型 `U`，不占运行时空间。
        _output: PhantomData<U>,
        // 内嵌被 pin 的 `PhantomPinned`，使本 Future `!Unpin`，以兼容 async
        // trait 方法返回的 Future。
        #[pin]
        _pin: PhantomPinned,
    }
}

/// 从 [`Stream`] 进行收集。
///
/// 该 trait 不应被直接使用。请改为调用
/// [`StreamExt::collect()`](super::StreamExt::collect)。
///
/// # 实现
///
/// 目前该 trait 不允许第三方实现。它被密封（sealed）以便将来做改动而不破坏
/// 兼容性。完全稳定化有待 Rust 语言能力的增强。
pub trait FromStream<T>: sealed::FromStreamPriv<T> {}

impl<T, U> Collect<T, U, U::InternalCollection>
where
    T: Stream,
    U: FromStream<T::Item>,
{
    pub(super) fn new(stream: T) -> Collect<T, U, U::InternalCollection> {
        // 借助流的长度提示预分配中间集合，减少累积过程中的扩容次数。
        let (lower, upper) = stream.size_hint();
        let collection = U::initialize(sealed::Internal, lower, upper);

        Collect {
            stream,
            collection,
            _output: PhantomData,
            _pin: PhantomPinned,
        }
    }
}

impl<T, U> Future for Collect<T, U, U::InternalCollection>
where
    T: Stream,
    U: FromStream<T::Item>,
{
    type Output = U;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<U> {
        use Poll::Ready;

        loop {
            let me = self.as_mut().project();

            let item = match ready!(me.stream.poll_next(cx)) {
                Some(item) => item,
                // 流耗尽：把中间集合定型（finalize）成目标类型并返回。
                None => {
                    return Ready(U::finalize(sealed::Internal, me.collection));
                }
            };

            // `extend` 返回 `false` 表示提前终止收集（例如 `Result` 收集遇到
            // `Err` 时短路）：此时立刻定型并返回，不再继续拉取流。
            if !U::extend(sealed::Internal, me.collection, item) {
                return Ready(U::finalize(sealed::Internal, me.collection));
            }
        }
    }
}

// ===== FromStream 的各类实现 =====

impl FromStream<()> for () {}

impl sealed::FromStreamPriv<()> for () {
    type InternalCollection = ();

    fn initialize(_: sealed::Internal, _lower: usize, _upper: Option<usize>) {}

    fn extend(_: sealed::Internal, _collection: &mut (), _item: ()) -> bool {
        true
    }

    fn finalize(_: sealed::Internal, _collection: &mut ()) {}
}

impl<T: AsRef<str>> FromStream<T> for String {}

impl<T: AsRef<str>> sealed::FromStreamPriv<T> for String {
    type InternalCollection = String;

    fn initialize(_: sealed::Internal, _lower: usize, _upper: Option<usize>) -> String {
        String::new()
    }

    fn extend(_: sealed::Internal, collection: &mut String, item: T) -> bool {
        collection.push_str(item.as_ref());
        true
    }

    fn finalize(_: sealed::Internal, collection: &mut String) -> String {
        mem::take(collection)
    }
}

impl<T> FromStream<T> for Vec<T> {}

impl<T> sealed::FromStreamPriv<T> for Vec<T> {
    type InternalCollection = Vec<T>;

    fn initialize(_: sealed::Internal, lower: usize, _upper: Option<usize>) -> Vec<T> {
        Vec::with_capacity(lower)
    }

    fn extend(_: sealed::Internal, collection: &mut Vec<T>, item: T) -> bool {
        collection.push(item);
        true
    }

    fn finalize(_: sealed::Internal, collection: &mut Vec<T>) -> Vec<T> {
        mem::take(collection)
    }
}

impl<T> FromStream<T> for VecDeque<T> {}

impl<T> sealed::FromStreamPriv<T> for VecDeque<T> {
    type InternalCollection = VecDeque<T>;

    fn initialize(_: sealed::Internal, lower: usize, _upper: Option<usize>) -> VecDeque<T> {
        VecDeque::with_capacity(lower)
    }

    fn extend(_: sealed::Internal, collection: &mut VecDeque<T>, item: T) -> bool {
        collection.push_back(item);
        true
    }

    fn finalize(_: sealed::Internal, collection: &mut VecDeque<T>) -> VecDeque<T> {
        mem::take(collection)
    }
}

impl<T> FromStream<T> for LinkedList<T> {}

impl<T> sealed::FromStreamPriv<T> for LinkedList<T> {
    type InternalCollection = LinkedList<T>;

    fn initialize(_: sealed::Internal, _lower: usize, _upper: Option<usize>) -> LinkedList<T> {
        LinkedList::new()
    }

    fn extend(_: sealed::Internal, collection: &mut LinkedList<T>, item: T) -> bool {
        collection.push_back(item);
        true
    }

    fn finalize(_: sealed::Internal, collection: &mut LinkedList<T>) -> LinkedList<T> {
        mem::take(collection)
    }
}

impl<T: Ord> FromStream<T> for BTreeSet<T> {}

impl<T: Ord> sealed::FromStreamPriv<T> for BTreeSet<T> {
    type InternalCollection = BTreeSet<T>;

    fn initialize(_: sealed::Internal, _lower: usize, _upper: Option<usize>) -> BTreeSet<T> {
        BTreeSet::new()
    }

    fn extend(_: sealed::Internal, collection: &mut BTreeSet<T>, item: T) -> bool {
        collection.insert(item);
        true
    }

    fn finalize(_: sealed::Internal, collection: &mut BTreeSet<T>) -> BTreeSet<T> {
        mem::take(collection)
    }
}

impl<K: Ord, V> FromStream<(K, V)> for BTreeMap<K, V> {}

impl<K: Ord, V> sealed::FromStreamPriv<(K, V)> for BTreeMap<K, V> {
    type InternalCollection = BTreeMap<K, V>;

    fn initialize(_: sealed::Internal, _lower: usize, _upper: Option<usize>) -> BTreeMap<K, V> {
        BTreeMap::new()
    }

    fn extend(_: sealed::Internal, collection: &mut BTreeMap<K, V>, (key, value): (K, V)) -> bool {
        collection.insert(key, value);
        true
    }

    fn finalize(_: sealed::Internal, collection: &mut BTreeMap<K, V>) -> BTreeMap<K, V> {
        mem::take(collection)
    }
}

impl<T: Eq + Hash> FromStream<T> for HashSet<T> {}

impl<T: Eq + Hash> sealed::FromStreamPriv<T> for HashSet<T> {
    type InternalCollection = HashSet<T>;

    fn initialize(_: sealed::Internal, lower: usize, _upper: Option<usize>) -> HashSet<T> {
        HashSet::with_capacity(lower)
    }

    fn extend(_: sealed::Internal, collection: &mut HashSet<T>, item: T) -> bool {
        collection.insert(item);
        true
    }

    fn finalize(_: sealed::Internal, collection: &mut HashSet<T>) -> HashSet<T> {
        mem::take(collection)
    }
}

impl<K: Eq + Hash, V> FromStream<(K, V)> for HashMap<K, V> {}

impl<K: Eq + Hash, V> sealed::FromStreamPriv<(K, V)> for HashMap<K, V> {
    type InternalCollection = HashMap<K, V>;

    fn initialize(_: sealed::Internal, lower: usize, _upper: Option<usize>) -> HashMap<K, V> {
        HashMap::with_capacity(lower)
    }

    fn extend(_: sealed::Internal, collection: &mut HashMap<K, V>, (key, value): (K, V)) -> bool {
        collection.insert(key, value);
        true
    }

    fn finalize(_: sealed::Internal, collection: &mut HashMap<K, V>) -> HashMap<K, V> {
        mem::take(collection)
    }
}

impl<T: Ord> FromStream<T> for BinaryHeap<T> {}

impl<T: Ord> sealed::FromStreamPriv<T> for BinaryHeap<T> {
    type InternalCollection = BinaryHeap<T>;

    fn initialize(_: sealed::Internal, lower: usize, _upper: Option<usize>) -> BinaryHeap<T> {
        BinaryHeap::with_capacity(lower)
    }

    fn extend(_: sealed::Internal, collection: &mut BinaryHeap<T>, item: T) -> bool {
        collection.push(item);
        true
    }

    fn finalize(_: sealed::Internal, collection: &mut BinaryHeap<T>) -> BinaryHeap<T> {
        mem::take(collection)
    }
}

impl<T> FromStream<T> for Box<[T]> {}

impl<T> sealed::FromStreamPriv<T> for Box<[T]> {
    type InternalCollection = Vec<T>;

    fn initialize(_: sealed::Internal, lower: usize, upper: Option<usize>) -> Vec<T> {
        <Vec<T> as sealed::FromStreamPriv<T>>::initialize(sealed::Internal, lower, upper)
    }

    fn extend(_: sealed::Internal, collection: &mut Vec<T>, item: T) -> bool {
        <Vec<T> as sealed::FromStreamPriv<T>>::extend(sealed::Internal, collection, item)
    }

    fn finalize(_: sealed::Internal, collection: &mut Vec<T>) -> Box<[T]> {
        <Vec<T> as sealed::FromStreamPriv<T>>::finalize(sealed::Internal, collection)
            .into_boxed_slice()
    }
}

impl<T, U, E> FromStream<Result<T, E>> for Result<U, E> where U: FromStream<T> {}

// 把 `Stream<Item = Result<T, E>>` 收集成 `Result<U, E>`：内部维护一个
// `Result<U::InternalCollection, E>`。遇到 `Ok` 就委托给内层集合 `extend`；
// 一旦遇到 `Err`，立即把中间状态替换为该错误并返回 `false`，触发上层 `Collect`
// 的短路，使整体结果变为第一个 `Err`（即「遇错即停」语义）。
impl<T, U, E> sealed::FromStreamPriv<Result<T, E>> for Result<U, E>
where
    U: FromStream<T>,
{
    type InternalCollection = Result<U::InternalCollection, E>;

    fn initialize(
        _: sealed::Internal,
        lower: usize,
        upper: Option<usize>,
    ) -> Result<U::InternalCollection, E> {
        Ok(U::initialize(sealed::Internal, lower, upper))
    }

    fn extend(
        _: sealed::Internal,
        collection: &mut Self::InternalCollection,
        item: Result<T, E>,
    ) -> bool {
        assert!(collection.is_ok());
        match item {
            Ok(item) => {
                let collection = collection.as_mut().ok().expect("invalid state");
                U::extend(sealed::Internal, collection, item)
            }
            Err(err) => {
                *collection = Err(err);
                false
            }
        }
    }

    fn finalize(_: sealed::Internal, collection: &mut Self::InternalCollection) -> Result<U, E> {
        if let Ok(collection) = collection.as_mut() {
            Ok(U::finalize(sealed::Internal, collection))
        } else {
            let res = mem::replace(collection, Ok(U::initialize(sealed::Internal, 0, Some(0))));

            Err(res.map(drop).unwrap_err())
        }
    }
}

pub(crate) mod sealed {
    #[doc(hidden)]
    pub trait FromStreamPriv<T> {
        /// 收集过程中使用的中间类型。
        ///
        /// 该类型的名称是内部实现细节，不可被外部依赖。
        type InternalCollection;

        /// 初始化中间集合（可借助 `lower`/`upper` 长度提示预分配容量）。
        fn initialize(
            internal: Internal,
            lower: usize,
            upper: Option<usize>,
        ) -> Self::InternalCollection;

        /// 用收到的元素扩充中间集合。
        ///
        /// 返回 `true` 表示继续接收后续元素；返回 `false` 表示提前结束收集
        /// （上层据此短路）。
        fn extend(internal: Internal, collection: &mut Self::InternalCollection, item: T) -> bool;

        /// 把中间集合定型为目标类型。
        fn finalize(internal: Internal, collection: &mut Self::InternalCollection) -> Self;
    }

    // 仅作为密封标记的零大小类型：要求只能在本 crate 内构造 `Internal`，
    // 从而阻止外部为 `FromStreamPriv` 提供实现。
    #[allow(missing_debug_implementations)]
    pub struct Internal;
}
