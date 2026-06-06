//! 该模块定义了 `IdleNotifiedSet`，也就是一组元素的集合。
//!
//! 每个元素通常对应一个任务，集合会跟踪哪些任务的 waker 已经被通知，
//! 哪些任务尚未被通知。
//!
//! 集合中的每个条目都持有一个用户指定的值。该值的类型由 `T` 参数指定，
//! 通常是 `JoinHandle` 或类似类型。

use std::marker::PhantomPinned;
use std::mem::ManuallyDrop;
use std::ptr::NonNull;
use std::task::{Context, Waker};

use crate::loom::cell::UnsafeCell;
use crate::loom::sync::{Arc, Mutex};
use crate::util::linked_list::{self, Link};
use crate::util::{waker_ref, Wake};

type LinkedList<T> =
    linked_list::LinkedList<ListEntry<T>, <ListEntry<T> as linked_list::Link>::Target>;

/// 集合的主句柄。
pub(crate) struct IdleNotifiedSet<T> {
    lists: Arc<Lists<T>>,
    length: usize,
}

/// 一个条目句柄，保证该条目存储在其 `IdleNotifiedSet` 的 idle 或 notified 链表中。
///
/// 该值会可变借用 `IdleNotifiedSet`，以防止条目被移动到 `Neither` 链表；
/// 只有 `IdleNotifiedSet` 才能执行这种移动。
///
/// 存储在其中一个链表中的主要含义是：`value` 字段尚未被消费。
///
/// 注意：当该对象存在时，唤醒其 waker 仍可将该条目从 idle 链表移动到 notified 链表。
pub(crate) struct EntryInOneOfTheLists<'a, T> {
    entry: Arc<ListEntry<T>>,
    set: &'a mut IdleNotifiedSet<T>,
}

type Lists<T> = Mutex<ListsInner<T>>;

/// 链表持有指向 `ListEntry` 条目的强引用，`ListEntry` 条目也持有回到 `Lists`
/// 对象的强引用。
///
/// 不过，`IdleNotifiedSet` 的析构函数会清空这两个链表，因此该对象销毁后不会留下引用循环。
struct ListsInner<T> {
    notified: LinkedList<T>,
    idle: LinkedList<T>,
    /// 当 `notified` 链表中的元素被唤醒时，如果该 waker 存在，就会通知并消费它。
    waker: Option<Waker>,
}

/// 该条目存储在共享 `Lists` 对象中的哪一个链表里？
///
/// 如果值为 `Idle`，则条目的 waker 可以把它移动到 notified 链表。否则，
/// 只有 `IdleNotifiedSet` 可以移动它。
///
/// 如果值为 `Neither`，则该条目仍可能位于某个第三方外部链表中，这会发生在 `drain` 中。
#[derive(Copy, Clone, Eq, PartialEq)]
enum List {
    Notified,
    Idle,
    Neither,
}

/// 链表中的条目。
///
/// # Safety
///
/// 只有持有 `parent` 中的互斥锁时，才能访问 `my_list` 字段。
///
/// 一个不变量是：`my_list` 的值必须对应 `parent` 中持有该条目的链表。一旦该字段变为
/// `Neither`，之后就绝不能再修改。
///
/// 如果 `my_list` 的值为 `Notified` 或 `Idle`，则只有持有互斥锁时才能访问
/// `pointers` 字段。如果 `my_list` 的值为 `Neither`，则 `IdleNotifiedSet`
/// 可以访问 `pointers` 字段，这会发生在 `drain` 内部。
///
/// `value` 字段由 `IdleNotifiedSet` 拥有，也只能由 `IdleNotifiedSet` 访问。
/// 将 `my_list` 设为 `Neither` 的操作会取得 `value` 的所有权，并且必须丢弃它，
/// 或者将它从该条目中移出，以防泄漏。
///
/// 由于两个链表会在 `IdleNotifiedSet` 的析构函数中被清空，因此该值不应泄漏。
struct ListEntry<T> {
    /// 该条目所在链表的链表指针。
    pointers: linked_list::Pointers<ListEntry<T>>,
    /// 指向共享 `Lists` 结构体的指针。
    parent: Arc<Lists<T>>,
    /// 存储在该条目中的值。
    value: UnsafeCell<ManuallyDrop<T>>,
    /// 用于记录该条目所在的链表。
    my_list: UnsafeCell<List>,
    /// `linked_list::Pointers` 字段要求该标记存在。
    _pin: PhantomPinned,
}

generate_addr_of_methods! {
    impl<T> ListEntry<T> {
        unsafe fn addr_of_pointers(self: NonNull<Self>) -> NonNull<linked_list::Pointers<ListEntry<T>>> {
            &self.pointers
        }
    }
}

// 对 `IdleNotifiedSet` 有可变访问权时，也可以可变访问其中的值。
unsafe impl<T: Send> Send for IdleNotifiedSet<T> {}
// 严格来说，当前 API 甚至不需要 `T: Sync`。这里仍然要求它，是为了以后支持添加
// 通过 `&self` 访问值的 API。
unsafe impl<T: Sync> Sync for IdleNotifiedSet<T> {}

// 这些 impl 控制何时可以安全地创建 `Waker`。由于 waker 不会以任何方式访问该值
// （包括在析构函数中），因此 `T` 不必是 `Send` 或 `Sync`。
unsafe impl<T> Send for ListEntry<T> {}
unsafe impl<T> Sync for ListEntry<T> {}

impl<T> IdleNotifiedSet<T> {
    /// 创建新的 `IdleNotifiedSet`。
    pub(crate) fn new() -> Self {
        let lists = Mutex::new(ListsInner {
            notified: LinkedList::new(),
            idle: LinkedList::new(),
            waker: None,
        });

        IdleNotifiedSet {
            lists: Arc::new(lists),
            length: 0,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.length
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.length == 0
    }

    /// 将给定值插入 `idle` 链表。
    pub(crate) fn insert_idle(&mut self, value: T) -> EntryInOneOfTheLists<'_, T> {
        self.length += 1;

        let entry = Arc::new(ListEntry {
            parent: self.lists.clone(),
            value: UnsafeCell::new(ManuallyDrop::new(value)),
            my_list: UnsafeCell::new(List::Idle),
            pointers: linked_list::Pointers::new(),
            _pin: PhantomPinned,
        });

        {
            let mut lock = self.lists.lock();
            lock.idle.push_front(entry.clone());
        }

        // SAFETY: 刚刚已经把该条目放入 idle 链表，因此它位于其中一个链表中。
        EntryInOneOfTheLists { entry, set: self }
    }

    /// 从 notified 链表中弹出一个条目以便轮询它。
    ///
    /// 该条目会被原子地移动到 idle 链表。
    pub(crate) fn pop_notified(&mut self, waker: &Waker) -> Option<EntryInOneOfTheLists<'_, T>> {
        // 不递减长度，因为该调用会把条目移动到 idle 链表，而不是移除它。
        if self.length == 0 {
            // 快路径。
            return None;
        }

        let mut lock = self.lists.lock();

        let should_update_waker = match lock.waker.as_mut() {
            Some(cur_waker) => !waker.will_wake(cur_waker),
            None => true,
        };
        if should_update_waker {
            lock.waker = Some(waker.clone());
        }

        // 弹出条目；如果为空则返回 `None`。
        let entry = lock.notified.pop_back()?;

        lock.idle.push_front(entry.clone());

        // SAFETY: 当前持有锁。
        entry.my_list.with_mut(|ptr| unsafe {
            *ptr = List::Idle;
        });

        drop(lock);

        // SAFETY: 刚刚已经把该条目放入 idle 链表，因此它位于其中一个链表中。
        Some(EntryInOneOfTheLists { entry, set: self })
    }

    /// 尝试从 notified 链表中弹出一个条目以便轮询它。
    ///
    /// 该条目会被原子地移动到 idle 链表。
    pub(crate) fn try_pop_notified(&mut self) -> Option<EntryInOneOfTheLists<'_, T>> {
        // 不递减长度，因为该调用会把条目移动到 idle 链表，而不是移除它。
        if self.length == 0 {
            // 快路径。
            return None;
        }

        let mut lock = self.lists.lock();

        // 弹出条目；如果为空则返回 `None`。
        let entry = lock.notified.pop_back()?;

        lock.idle.push_front(entry.clone());

        // SAFETY: 当前持有锁。
        entry.my_list.with_mut(|ptr| unsafe {
            *ptr = List::Idle;
        });

        drop(lock);

        // SAFETY: 刚刚已经把该条目放入 idle 链表，因此它位于其中一个链表中。
        Some(EntryInOneOfTheLists { entry, set: self })
    }

    /// 对该链表中的每个元素调用一个函数。
    pub(crate) fn for_each<F: FnMut(&mut T)>(&mut self, mut func: F) {
        fn get_ptrs<T>(list: &mut LinkedList<T>, ptrs: &mut Vec<*mut T>) {
            let mut node = list.last();

            while let Some(entry) = node {
                ptrs.push(entry.value.with_mut(|ptr| {
                    let ptr: *mut ManuallyDrop<T> = ptr;
                    let ptr: *mut T = ptr.cast();
                    ptr
                }));

                let prev = entry.pointers.get_prev();
                node = prev.map(|prev| unsafe { &*prev.as_ptr() });
            }
        }

        // 原子地获取每个条目的值的原始指针。
        //
        // 由于这里只锁定一次互斥锁，操作期间值不可能从 idle 链表移动到 notified 链表；
        // 否则某些值可能会被列出两次。
        let mut ptrs = Vec::with_capacity(self.len());
        {
            let mut lock = self.lists.lock();

            get_ptrs(&mut lock.idle, &mut ptrs);
            get_ptrs(&mut lock.notified, &mut ptrs);
        }
        debug_assert_eq!(ptrs.len(), ptrs.capacity());

        for ptr in ptrs {
            // SAFETY: 获取指针时，这些条目位于两个链表之一。这意味着它们的值当时有效，
            // 并且现在也必须仍然有效，因为当前就是拥有这些条目的 `IdleNotifiedSet`，
            // 只有它才能从两个链表中移除条目。
            //
            // 在该循环期间，条目可能会从一个链表移动到另一个链表，这是允许的。
            func(unsafe { &mut *ptr });
        }
    }

    /// 移除两个链表中的所有条目，并对每个元素应用一个函数。
    ///
    /// 即使闭包 panic，也会对所有元素调用它。如果它 panic 两次，就会形成 double panic，
    /// 并中止应用程序。
    pub(crate) fn drain<F: FnMut(T)>(&mut self, func: F) {
        if self.length == 0 {
            // 快路径。
            return;
        }
        self.length = 0;

        // `LinkedList` 不会在 panic 时清空，因此这里使用一个 bomb 来清理它。
        //
        // 该值有一个不变量：其 `all_entries` 链表中的任何条目都已将 `my_list`
        // 设为 `Neither`，并且其中的值尚未被丢弃。
        struct AllEntries<T, F: FnMut(T)> {
            all_entries: LinkedList<T>,
            func: F,
        }

        impl<T, F: FnMut(T)> AllEntries<T, F> {
            fn pop_next(&mut self) -> bool {
                if let Some(entry) = self.all_entries.pop_back() {
                    // SAFETY: 刚刚已经从链表中取出该值，因此可以销毁条目中的值。
                    entry
                        .value
                        .with_mut(|ptr| unsafe { (self.func)(ManuallyDrop::take(&mut *ptr)) });
                    true
                } else {
                    false
                }
            }
        }

        impl<T, F: FnMut(T)> Drop for AllEntries<T, F> {
            fn drop(&mut self) {
                while self.pop_next() {}
            }
        }

        let mut all_entries = AllEntries {
            all_entries: LinkedList::new(),
            func,
        };

        // 原子地将所有条目移动到 `AllEntries` 对象中的新链表。
        {
            let mut lock = self.lists.lock();
            unsafe {
                // SAFETY: 当前持有锁，并且 `all_entries` 是新的 `LinkedList`。
                move_to_new_list(&mut lock.idle, &mut all_entries.all_entries);
                move_to_new_list(&mut lock.notified, &mut all_entries.all_entries);
            }
        }

        // 持续销毁链表中的条目，直到它为空。
        //
        // 如果闭包 panic，`AllEntries` bomb 的析构函数会保证继续对剩余值运行析构逻辑。
        // 第二次 panic 会中止程序。
        while all_entries.pop_next() {}
    }
}

/// # Safety
///
/// 必须持有这些条目的互斥锁，并且目标链表必须允许将 `my_list` 设为 `Neither`。
unsafe fn move_to_new_list<T>(from: &mut LinkedList<T>, to: &mut LinkedList<T>) {
    while let Some(entry) = from.pop_back() {
        entry.my_list.with_mut(|ptr| {
            // SAFETY: 在持有互斥锁时访问指针。
            unsafe {
                *ptr = List::Neither;
            }
        });
        to.push_front(entry);
    }
}

impl<'a, T> EntryInOneOfTheLists<'a, T> {
    /// 从该条目所在的链表中移除它，并返回与该条目关联的值。
    ///
    /// 这会消费该值，因为它不再保证位于链表中。
    pub(crate) fn remove(self) -> T {
        self.set.length -= 1;

        {
            let mut lock = self.set.lists.lock();

            // SAFETY: 当前持有锁，因此不存在竞争；随后会移除该条目以维护不变量。
            let old_my_list = self.entry.my_list.with_mut(|ptr| unsafe {
                let old_my_list = *ptr;
                *ptr = List::Neither;
                old_my_list
            });

            let list = match old_my_list {
                List::Idle => &mut lock.idle,
                List::Notified => &mut lock.notified,
                // 位于其中一个链表中的条目必然位于其中一个链表中。
                List::Neither => unreachable!(),
            };

            unsafe {
                // SAFETY: 刚刚已经检查过该条目位于这个特定链表中。
                list.remove(ListEntry::as_raw(&self.entry)).unwrap();
            }
        }

        // 通过将 `my_list` 设为 `Neither`，我们取得了该值的所有权。这里将它返回给调用者。
        //
        // SAFETY: 当前拥有指向该条目所属 `IdleNotifiedSet` 的可变引用，
        // 因此可以使用它的权限访问该值。
        self.entry
            .value
            .with_mut(|ptr| unsafe { ManuallyDrop::take(&mut *ptr) })
    }

    /// 访问该条目中的值，并同时提供其 waker 的上下文。
    pub(crate) fn with_value_and_context<F, U>(&mut self, func: F) -> U
    where
        F: FnOnce(&mut T, &mut Context<'_>) -> U,
        T: 'static,
    {
        let waker = waker_ref(&self.entry);

        let mut context = Context::from_waker(&waker);

        // SAFETY: 当前拥有指向该条目所属 `IdleNotifiedSet` 的可变引用，
        // 因此可以使用它的权限访问该值。
        self.entry
            .value
            .with_mut(|ptr| unsafe { func(&mut *ptr, &mut context) })
    }
}

impl<T> Drop for IdleNotifiedSet<T> {
    fn drop(&mut self) {
        // 清空两个链表。
        self.drain(drop);

        #[cfg(debug_assertions)]
        if !std::thread::panicking() {
            let lock = self.lists.lock();
            assert!(lock.idle.is_empty());
            assert!(lock.notified.is_empty());
        }
    }
}

impl<T: 'static> Wake for ListEntry<T> {
    fn wake_by_ref(me: &Arc<Self>) {
        let mut lock = me.parent.lock();

        // SAFETY: 当前持有锁，并且会更新链表以维护不变量。
        let old_my_list = me.my_list.with_mut(|ptr| unsafe {
            let old_my_list = *ptr;
            if old_my_list == List::Idle {
                *ptr = List::Notified;
            }
            old_my_list
        });

        if old_my_list == List::Idle {
            // 将自身移动到 notified 链表。
            let me = unsafe {
                // SAFETY: 刚刚已经检查过自身位于这个特定链表中。
                lock.idle.remove(ListEntry::as_raw(me)).unwrap()
            };
            lock.notified.push_front(me);

            if let Some(waker) = lock.waker.take() {
                drop(lock);
                waker.wake();
            }
        }
    }

    fn wake(me: Arc<Self>) {
        Self::wake_by_ref(&me);
    }
}

/// # Safety
///
/// `ListEntry` 被强制设为 `!Unpin`。
unsafe impl<T> linked_list::Link for ListEntry<T> {
    type Handle = Arc<ListEntry<T>>;
    type Target = ListEntry<T>;

    fn as_raw(handle: &Self::Handle) -> NonNull<ListEntry<T>> {
        let ptr: *const ListEntry<T> = Arc::as_ptr(handle);
        // SAFETY: `Arc::as_ptr` 不会返回空指针。
        unsafe { NonNull::new_unchecked(ptr as *mut ListEntry<T>) }
    }

    unsafe fn from_raw(ptr: NonNull<ListEntry<T>>) -> Arc<ListEntry<T>> {
        unsafe { Arc::from_raw(ptr.as_ptr()) }
    }

    unsafe fn pointers(
        target: NonNull<ListEntry<T>>,
    ) -> NonNull<linked_list::Pointers<ListEntry<T>>> {
        unsafe { ListEntry::addr_of_pointers(target) }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use crate::runtime::Builder;
    use crate::task::JoinSet;

    // 在 miri 下运行的测试。
    //
    // https://github.com/tokio-rs/tokio/pull/5693
    #[test]
    fn join_set_test() {
        let rt = Builder::new_current_thread().build().unwrap();

        let mut set = JoinSet::new();
        set.spawn_on(futures::future::ready(()), rt.handle());

        rt.block_on(set.join_next()).unwrap().unwrap();
    }
}
