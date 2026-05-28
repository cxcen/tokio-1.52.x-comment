use super::{Entry, EntryHandle, WakeQueueEntry};
use crate::util::linked_list;

type EntryList = linked_list::LinkedList<WakeQueueEntry, Entry>;

/// 已到期、等待统一唤醒的条目队列。
///
/// 时间轮推进时不会立刻调用每个 waker，而是先把到期条目移到这里。这样 driver
/// 可以先完成时间轮内部状态调整，再集中唤醒任务，减少重入带来的状态交错。
#[derive(Debug)]
pub(crate) struct WakeQueue {
    /// 使用 `Entry::extra_pointers` 串起的 intrusive 链表。
    list: EntryList,
}

impl Drop for WakeQueue {
    fn drop(&mut self) {
        // 只释放队列持有的句柄，不主动唤醒；显式唤醒由 `wake_all` 完成。
        while let Some(hdl) = self.list.pop_front() {
            drop(hdl);
        }
    }
}

impl WakeQueue {
    /// ## 创建空唤醒队列
    ///
    /// 队列通常是一次 driver turn 内的临时结构，收集完到期条目后马上 `wake_all`。
    pub(crate) fn new() -> Self {
        Self {
            list: EntryList::new(),
        }
    }

    /// ## 判断是否没有待唤醒条目
    pub(crate) fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    /// ## 加入一个待唤醒条目
    ///
    /// 调用者通常已经确认 deadline 不晚于当前时间轮进度，或者正在 shutdown
    /// 需要把未取消条目统一唤醒。
    ///
    /// ## Safety
    ///
    /// 调用方必须保证 `hdl` 的 `Entry::extra_pointers` 当前未被任何队列或时间轮使用。
    pub(crate) unsafe fn push_front(&mut self, hdl: EntryHandle) {
        self.list.push_front(hdl);
    }

    /// ## 唤醒队列中的全部条目
    ///
    /// 消耗整个队列，逐个调用 `EntryHandle::wake`。被取消的条目会在 `wake`
    /// 内部被过滤掉，不会调用保存的 waker。
    pub(crate) fn wake_all(mut self) {
        while let Some(hdl) = self.list.pop_front() {
            hdl.wake();
        }
    }
}

#[cfg(test)]
mod tests;
