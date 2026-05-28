use super::{CancellationQueueEntry, Entry, EntryHandle};
use crate::loom::sync::{Arc, Mutex};
use crate::util::linked_list;

type EntryList = linked_list::LinkedList<CancellationQueueEntry, Entry>;

/// 取消队列共享状态。
///
/// `Sender` 可以从 timer drop 路径跨线程推入取消条目；`Receiver` 由拥有时间轮的
/// driver 线程批量取走并从时间轮摘除。
#[derive(Debug, Default)]
struct Inner {
    /// 使用 `Entry::cancel_pointers` 串起的 intrusive 链表。
    list: EntryList,
}

impl Drop for Inner {
    fn drop(&mut self) {
        // 只释放取消队列持有的句柄；时间轮生命周期由外层 shutdown 流程负责收口。
        while let Some(hdl) = self.list.pop_front() {
            drop(hdl)
        }
    }
}

impl Inner {
    /// ## 创建空取消队列状态
    fn new() -> Self {
        Self {
            list: EntryList::new(),
        }
    }

    /// ## 把已取消条目加入队列
    ///
    /// 取消队列使用独立的 `cancel_pointers`，因此条目仍在时间轮里时也可以排队等待摘除。
    ///
    /// ## Safety
    ///
    /// 调用方必须保证：
    ///
    /// - `hdl` 当前不在任何取消队列中。
    /// - `hdl` 当前不在 [`super::WakeQueue`] 中。
    unsafe fn push_front(&mut self, hdl: EntryHandle) {
        self.list.push_front(hdl);
    }

    /// ## 把队列状态转换为可消费迭代器
    ///
    /// 迭代器每次从链表头弹出一个条目，确保取出的条目同时从取消队列中 unlink。
    fn into_iter(self) -> impl Iterator<Item = EntryHandle> {
        struct Iter(Inner);

        impl Iterator for Iter {
            type Item = EntryHandle;

            fn next(&mut self) -> Option<Self::Item> {
                self.0.list.pop_front()
            }
        }

        Iter(self)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Sender {
    /// 多生产者共享的取消队列状态。
    inner: Arc<Mutex<Inner>>,
}

impl Sender {
    /// ## 发送一个取消请求
    ///
    /// 这个方法只负责入队，不直接修改时间轮。实际摘除发生在拥有时间轮的线程调用
    /// [`Receiver::recv_all`] 后。
    ///
    /// ## Safety
    ///
    /// 调用方必须保证 `hdl` 当前不在任何取消队列中。
    pub(crate) unsafe fn send(&self, hdl: EntryHandle) {
        unsafe {
            self.inner.lock().push_front(hdl);
        }
    }
}

#[derive(Debug)]
pub(crate) struct Receiver {
    /// 和所有 `Sender` 共享的取消队列状态。
    inner: Arc<Mutex<Inner>>,
}

impl Receiver {
    /// ## 批量接收所有取消请求
    ///
    /// 通过 `mem::take` 一次性换出当前队列，缩短锁持有时间。调用方随后可以在不持锁的
    /// 情况下逐个从时间轮移除条目。
    pub(crate) fn recv_all(&mut self) -> impl Iterator<Item = EntryHandle> {
        std::mem::take(&mut *self.inner.lock()).into_iter()
    }
}

/// ## 创建取消队列收发端
///
/// 返回的 [`Sender`] 会被复制到已注册条目中；[`Receiver`] 留在本地时间上下文里，
/// 由 driver turn 统一清空。
pub(crate) fn new() -> (Sender, Receiver) {
    let inner = Arc::new(Mutex::new(Inner::new()));
    (
        Sender {
            inner: inner.clone(),
        },
        Receiver { inner },
    )
}

#[cfg(test)]
mod tests;
