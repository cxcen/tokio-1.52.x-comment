use super::{Entry, EntryHandle, RegistrationQueueEntry};
use crate::util::linked_list;

type EntryList = linked_list::LinkedList<RegistrationQueueEntry, Entry>;

/// 等待注册到时间轮的条目队列。
///
/// timer 在本地 worker 上首次 poll 时会先进入这里。调度器稍后在 park driver
/// 之前把队列清空，并根据 deadline 决定直接唤醒还是插入 [`super::Wheel`]。
#[derive(Debug)]
pub(crate) struct RegistrationQueue {
    /// 使用 `Entry::extra_pointers` 串起的 intrusive 链表。
    list: EntryList,
}

impl Drop for RegistrationQueue {
    fn drop(&mut self) {
        // 只释放队列持有的句柄，不主动唤醒；正常 shutdown 会走显式唤醒路径。
        while let Some(hdl) = self.list.pop_front() {
            drop(hdl);
        }
    }
}

impl RegistrationQueue {
    /// ## 创建空注册队列
    ///
    /// 队列本身不持有锁；它只在 worker 的本地时间上下文中被独占访问。
    pub(crate) fn new() -> Self {
        Self {
            list: EntryList::new(),
        }
    }

    /// ## 把新 timer 放到注册队列头部
    ///
    /// 这一步还不把条目插入时间轮，只是暂存到本地队列，等待 driver 轮询前批量处理。
    ///
    /// ## Safety
    ///
    /// 调用方必须保证 `hdl` 的 `Entry::extra_pointers` 当前未被任何队列或时间轮使用。
    pub(crate) unsafe fn push_front(&mut self, hdl: EntryHandle) {
        self.list.push_front(hdl);
    }

    /// ## 弹出一个待注册条目
    ///
    /// `process_registration_queue` 会循环调用它，把条目转移到时间轮或唤醒队列。
    pub(crate) fn pop_front(&mut self) -> Option<EntryHandle> {
        self.list.pop_front()
    }
}

#[cfg(test)]
mod tests;
