//! 并发、无锁、FIFO 的块链表。
//!
//! # 实现说明
//!
//! 发送端通过递增的 `tail_position` 认领全局槽位，再定位到对应 `Block` 写入消息。
//! 接收端只有一个，它按 `index` 顺序读取，并负责把已经不再被发送端访问的空块释放或
//! 复用。链表只表达发送端关闭状态；接收端主动关闭由上层 `chan` 负责处理。

use crate::loom::sync::atomic::{AtomicPtr, AtomicUsize};
use crate::loom::thread;
use crate::sync::mpsc::block::{self, Block};

use std::fmt;
use std::ptr::NonNull;
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release};

/// 块链表发送句柄。
pub(crate) struct Tx<T> {
    /// 发送端当前看到的链表尾块。
    ///
    /// # 实现说明
    ///
    /// 该指针可以滞后于真正的最后一个块。发送端在遍历时顺手推进它，以减少后续发送的
    /// 遍历成本，但不会越过尚未进入最终状态的块。
    block_tail: AtomicPtr<Block<T>>,

    /// 下一个待认领槽位的全局位置。
    ///
    /// 该值同时决定目标块和块内偏移；发送端先递增它，再写入对应槽位。
    tail_position: AtomicUsize,
}

/// 块链表接收句柄。
pub(crate) struct Rx<T> {
    /// 当前正在读取的块。
    head: NonNull<Block<T>>,

    /// 下一个待处理槽位的全局索引。
    index: usize,

    /// 等待释放或复用的最早块。
    free_head: NonNull<Block<T>>,
}

/// `Rx::try_pop` 的结果。
pub(crate) enum TryPopResult<T> {
    /// 成功弹出一个值。
    Ok(T),
    /// 当前链表为空。
    ///
    /// `list.rs` 只跟踪发送端写入的关闭标记。如果通道是由 `Rx::close()` 主动关闭，
    /// 这里仍会返回 `Empty`，上层 `chan.rs` 需要结合 semaphore 状态判断关闭语义。
    Empty,
    /// 链表为空且发送半部已经关闭。
    ///
    /// 所有发送端丢弃后，接收端读到发送端关闭标记时返回。
    Closed,
    /// 链表非空，但 FIFO 队首值仍在写入中。
    Busy,
}

pub(crate) fn channel<T>() -> (Tx<T>, Rx<T>) {
    // 创建发送端和接收端共享的初始块。
    let initial_block = Block::new(0);
    let initial_block_ptr = Box::into_raw(initial_block);

    let tx = Tx {
        block_tail: AtomicPtr::new(initial_block_ptr),
        tail_position: AtomicUsize::new(0),
    };

    let head = NonNull::new(initial_block_ptr).unwrap();

    let rx = Rx {
        head,
        index: 0,
        free_head: head,
    };

    (tx, rx)
}

impl<T> Tx<T> {
    /// 向链表追加一个值。
    pub(crate) fn push(&self, value: T) {
        // 先为该值认领一个槽位。这里使用 `Acquire` 与 `reclaim_blocks` 中用于发布块回收
        // 进度的操作同步，避免发送端访问已经交给接收端回收的块。
        let slot_index = self.tail_position.fetch_add(1, Acquire);

        // 找到槽位所在块并写入值。
        let block = self.find_block(slot_index);

        unsafe {
            // Safety: `slot_index` 由当前发送端唯一认领，因此该槽位没有并发写入者。
            block.as_ref().write(slot_index, value);
        }
    }

    /// 关闭链表发送半部。
    ///
    /// 关闭流程与发送值类似：先认领最后一个槽位，再在该槽位所在块设置 `TX_CLOSED`
    /// 标记，而不是写入真实值。
    pub(crate) fn close(&self) {
        // 认领最后一个槽位，用它承载发送端关闭标记。
        let slot_index = self.tail_position.fetch_add(1, Acquire);

        let block = self.find_block(slot_index);

        unsafe { block.as_ref().tx_close() }
    }

    fn find_block(&self, slot_index: usize) -> NonNull<Block<T>> {
        // 包含 `slot_index` 的块起始索引。
        let start_index = block::start_index(slot_index);

        // `slot_index` 在目标块内的偏移。
        let offset = block::offset(slot_index);

        // 加载发送端当前看到的链表尾块。
        let mut block_ptr = self.block_tail.load(Acquire);

        let block = unsafe { &*block_ptr };

        // 计算当前尾块与目标块之间的距离。
        let distance = block.distance(start_index);

        // 判断本次查找是否应尝试推进 `block_tail`。
        //
        // 为降低竞争，并非每次发送都会推进 `block_tail`。
        //
        // 如果开启，遍历链表时会顺手尝试更新 `block_tail`。一旦 CAS 失败，说明其它发送端
        // 正在推进该指针，本线程会停止继续尝试。
        let mut try_updating_tail = distance > offset;

        // 沿块链表前进，直到找到 `start_index` 对应的块。
        loop {
            let block = unsafe { &(*block_ptr) };

            if block.is_at_index(start_index) {
                return unsafe { NonNull::new_unchecked(block_ptr) };
            }

            let next_block = block
                .load_next(Acquire)
                // 没有已分配的后继块时，尝试增长链表。
                .unwrap_or_else(|| block.grow());

            // 只有最终状态的块才能被 `block_tail` 越过；否则可能仍有发送端写入其中。
            try_updating_tail &= block.is_final();

            if try_updating_tail {
                // # 推进 `block_tail`
                //
                // `block_tail` 只能在遍历链表时推进，并且不能越过非最终状态的块。块进入
                // 最终状态时，前面是否还有未最终化块并不一定可知；沿遍历路径推进可以
                // 保证只越过已经确认最终化的块。
                //
                // 成功推进时使用 `Release`，使后续读取者能看到 `block_tail` 指向的内存。
                // 此处没有读取真实消息值，因此失败路径使用 `Relaxed` 即可。
                if self
                    .block_tail
                    .compare_exchange(block_ptr, next_block.as_ptr(), Release, Relaxed)
                    .is_ok()
                {
                    // 发布当前观察到的 `tail_position`，供接收端判断块回收时机。
                    let tail_position = self.tail_position.fetch_add(0, Release);

                    unsafe {
                        block.tx_release(tail_position);
                    }
                } else {
                    // 其它发送端也在推进 `block_tail`，本线程落后后停止继续尝试。
                    try_updating_tail = false;
                }
            }

            block_ptr = next_block.as_ptr();

            thread::yield_now();
        }
    }

    /// # Safety
    ///
    /// 调用方必须保证：
    ///
    /// - `block` 由 [`Box::into_raw`] 创建。
    /// - `block` 当前不属于任何链表。
    /// - `block` 是指向 [`Block<T>`] 的有效指针。
    pub(crate) unsafe fn reclaim_block(&self, mut block: NonNull<Block<T>>) {
        // 该块已经从链表中移除，所有权回到接收端。真正释放前，先尝试将它重置并接到
        // 链表尾部复用。
        //
        // Safety: 调用方保证该块有效，且当前不在任何链表中。
        unsafe {
            block.as_mut().reclaim();
        }

        let mut reused = false;

        // 尝试把块重新接到链表尾部；最多向后走三步，避免回收路径长时间自旋。
        let curr_ptr = self.block_tail.load(Acquire);

        // `block_tail` 始终指向某个块，不能为 null。
        debug_assert!(!curr_ptr.is_null());

        // Safety: 上面的断言说明 `curr_ptr` 非空。
        let mut curr = unsafe { NonNull::new_unchecked(curr_ptr) };

        // TODO: 这段逻辑可以与 `Block::grow` 的追加逻辑统一。
        for _ in 0..3 {
            match unsafe { curr.as_ref().try_push(&mut block, AcqRel, Acquire) } {
                Ok(()) => {
                    reused = true;
                    break;
                }
                Err(next) => {
                    curr = next;
                }
            }
        }

        if !reused {
            // Safety:
            //
            // 1. 调用方保证该块有效，且当前不在任何链表中。
            // 2. 该块由 `Box::into_raw` 创建。
            let _ = unsafe { Box::from_raw(block.as_ptr()) };
        }
    }
}

impl<T> fmt::Debug for Tx<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Tx")
            .field("block_tail", &self.block_tail.load(Relaxed))
            .field("tail_position", &self.tail_position.load(Relaxed))
            .finish()
    }
}

impl<T> Rx<T> {
    pub(crate) fn is_empty(&self, tx: &Tx<T>) -> bool {
        let block = unsafe { self.head.as_ref() };
        if block.has_value(self.index) {
            return false;
        }

        // 当前块此刻没有值，并不代表整个链表为空；还需要结合尾部位置计算长度。
        self.len(tx) == 0
    }

    // 如果 `slot_index` 是关闭时写入的合成消息，则一定返回 `true`。
    // 如果 `slot_index` 是已经完整发送的真实消息，则一定返回 `false`。
    //
    // 对于正在写入中的消息，可以返回 `true` 或 `false`；调用方只用它避免把关闭标记计入长度。
    fn is_maybe_closed(&self, tx: &Tx<T>, slot_index: usize) -> bool {
        let start_index = block::start_index(slot_index);

        let tail = tx.block_tail.load(Acquire);
        // Safety: 只有接收端会释放块；当前就在接收端路径中，因此该块不会在此刻被释放。
        let tail_ref = unsafe { &*tail };
        if tail_ref.is_at_index(start_index) {
            return !tail_ref.has_value(slot_index);
        }

        // 该函数主要检查最后一个槽位是否存在，大多数时候目标块就是 `block_tail`。但如果
        // 链表刚增长出一个空块，`block_tail` 可能指向更靠后的块；此时从 `head` 重新遍历。
        let mut block_ptr = Some(self.head);

        while let Some(block) = block_ptr {
            // Safety: 只有接收端会释放块；当前就在接收端路径中，因此该块不会在此刻被释放。
            let block_ref = unsafe { block.as_ref() };
            if block_ref.is_at_index(start_index) {
                return !block_ref.has_value(slot_index);
            }
            block_ptr = block_ref.load_next(Acquire);
        }
        true
    }

    pub(crate) fn len(&self, tx: &Tx<T>) -> usize {
        let tail_position = tx.tail_position.load(Acquire);
        let mut len = tail_position.wrapping_sub(self.index);
        debug_assert!(0 <= len as isize);
        if len == 0 {
            return 0;
        }
        // 队列中有槽位，但最后一个槽位可能是发送端关闭时写入的合成关闭标记，不应计入
        // 长度。这里用“ready 位未设置”作为近似判断来排除它。
        //
        // 普通消息也可能暂时未设置 ready 位，但这只会发生在另一个线程正在发送该消息时；
        // `len` 允许不统计正在写入中的消息。
        if self.is_maybe_closed(tx, tail_position.wrapping_sub(1)) {
            len -= 1;
        }
        len
    }

    /// 从队列中弹出下一个值。
    pub(crate) fn pop(&mut self, tx: &Tx<T>) -> Option<block::Read<T>> {
        // 如有必要，先把 `head` 推进到 `self.index` 所在块。
        if !self.try_advancing_head() {
            return None;
        }

        self.reclaim_blocks(tx);

        unsafe {
            let block = self.head.as_ref();

            let ret = block.read(self.index);

            if let Some(block::Read::Value(..)) = ret {
                self.index = self.index.wrapping_add(1);
            }

            ret
        }
    }

    /// 从队列中弹出下一个值，并在失败时区分队首忙碌还是队列为空。
    ///
    /// `Rx::pop` 可能在队列中已有完整消息时返回 `None`：如果 FIFO 队首消息仍在写入，
    /// 后面的完整消息也不能越过它被返回。`try_pop` 用 `Busy` 暴露这个状态。
    pub(crate) fn try_pop(&mut self, tx: &Tx<T>) -> TryPopResult<T> {
        let tail_position = tx.tail_position.load(Acquire);
        let result = self.pop(tx);

        match result {
            Some(block::Read::Value(t)) => TryPopResult::Ok(t),
            Some(block::Read::Closed) => TryPopResult::Closed,
            None if tail_position == self.index => TryPopResult::Empty,
            None => TryPopResult::Busy,
        }
    }

    /// 尝试把 `head` 推进到 `self.index` 所在的块。
    ///
    /// 成功时返回 `true`；如果还没有可加载的后继块，返回 `false`。
    fn try_advancing_head(&mut self) -> bool {
        let block_index = block::start_index(self.index);

        loop {
            let next_block = {
                let block = unsafe { self.head.as_ref() };

                if block.is_at_index(block_index) {
                    return true;
                }

                block.load_next(Acquire)
            };

            let next_block = match next_block {
                Some(next_block) => next_block,
                None => {
                    return false;
                }
            };

            self.head = next_block;

            thread::yield_now();
        }
    }

    fn reclaim_blocks(&mut self, tx: &Tx<T>) {
        while self.free_head != self.head {
            unsafe {
                // 取出即将释放或复用的块。
                let block = self.free_head;

                let observed_tail_position = block.as_ref().observed_tail_position();

                let required_index = match observed_tail_position {
                    Some(i) => i,
                    None => return,
                };

                if required_index > self.index {
                    return;
                }

                // `reclaim_blocks` 一定落后于接收流程；它访问的内存已经由接收路径完成
                // `Acquire`，因此这里用 `Relaxed` 读取后继指针即可。
                let next_block = block.as_ref().load_next(Relaxed);

                // 推进等待释放链表的头指针。
                self.free_head = next_block.unwrap();

                // 将空块尝试接回链表尾部，供发送端复用；失败时由 `reclaim_block` 释放。
                tx.reclaim_block(block);
            }

            thread::yield_now();
        }
    }

    /// 释放链表中仍然保留的所有块。
    ///
    /// # Safety
    ///
    /// 只能在整个链表即将销毁时调用一次；调用方必须保证没有发送端或接收端还会访问这些块。
    pub(super) unsafe fn free_blocks(&mut self) {
        debug_assert_ne!(self.free_head, NonNull::dangling());

        let mut cur = Some(self.free_head);

        #[cfg(debug_assertions)]
        {
            // 故意改成悬垂指针，让上方 debug 断言能捕获重复调用。
            self.free_head = NonNull::dangling();
            self.head = NonNull::dangling();
        }

        while let Some(block) = cur {
            cur = unsafe { block.as_ref() }.load_next(Relaxed);
            drop(unsafe { Box::from_raw(block.as_ptr()) });
        }
    }
}

impl<T> fmt::Debug for Rx<T> {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Rx")
            .field("head", &self.head)
            .field("index", &self.index)
            .field("free_head", &self.free_head)
            .finish()
    }
}
