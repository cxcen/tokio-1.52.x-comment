use crate::loom::cell::UnsafeCell;
use crate::loom::sync::atomic::{AtomicPtr, AtomicUsize};

use std::alloc::Layout;
use std::mem::MaybeUninit;
use std::ops;
use std::ptr::{self, NonNull};
use std::sync::atomic::Ordering::{self, AcqRel, Acquire, Release};

/// # mpsc 块节点
///
/// `Block` 是 mpsc 链表的固定容量节点，最多保存 `BLOCK_CAP` 条消息。发送端按全局
/// 槽位写入，接收端按相同顺序读取。每个槽位用 `ready_slots` 中的一位表示是否可读，
/// 另外两个高位表示发送端关闭和块已释放给接收端回收。
pub(crate) struct Block<T> {
    /// 块的索引、链表指针和就绪位等元数据。
    header: BlockHeader<T>,

    /// 块内连续存放的消息槽位。
    ///
    /// # 实现说明
    ///
    /// 连续数组能改善接收端顺序读取时的 cache 行为；槽位通过 `MaybeUninit` 手动初始化，
    /// 因而值也必须由接收端或回收路径手动读取和丢弃。
    values: Values<T>,
}

/// `Block<T>` 的元数据字段。
struct BlockHeader<T> {
    /// 本块第一个槽位在全局队列中的索引。
    ///
    /// 本块覆盖的范围是 `start_index .. start_index + BLOCK_CAP`。
    start_index: usize,

    /// 链表中的下一个块。
    next: AtomicPtr<Block<T>>,

    /// 槽位就绪位图，也承载 `RELEASED` 和 `TX_CLOSED` 标记。
    ready_slots: AtomicUsize,

    /// `block_tail` 越过本块后观察到的 `tail_position`。
    ///
    /// # 回收语义
    ///
    /// 发送端推进 `block_tail` 后写入这个位置，接收端只有在自己的读游标追上该位置后，
    /// 才能确认没有发送端仍会访问这个块。
    observed_tail_position: UnsafeCell<usize>,
}

pub(crate) enum Read<T> {
    /// 从槽位中读到了已经完整初始化的值。
    Value(T),
    /// 读到了发送端写入的合成关闭标记。
    Closed,
}

#[repr(transparent)]
struct Values<T>([UnsafeCell<MaybeUninit<T>>; BLOCK_CAP]);

use super::BLOCK_CAP;

/// 抹去槽位偏移，得到槽位所属块的起始索引。
const BLOCK_MASK: usize = !(BLOCK_CAP - 1);

/// 抹去块索引，得到槽位在块内的偏移。
const SLOT_MASK: usize = BLOCK_CAP - 1;

/// 表示本块已经经过发送端释放流程。
///
/// # 实现说明
///
/// `RELEASED` 不表示块内所有值都已读取；它只表示发送端不会再访问该块，接收端还必须
/// 结合 `observed_tail_position` 判断是否可以回收。
const RELEASED: usize = 1 << BLOCK_CAP;

/// 表示所有发送端都已经丢弃。
///
/// 该标记置位时，发送半部已经关闭。
const TX_CLOSED: usize = RELEASED << 1;

/// 覆盖所有槽位就绪位的掩码，不包含高位状态标记。
const READY_MASK: usize = RELEASED - 1;

/// 返回 `slot_index` 所属块的第一个槽位索引。
#[inline(always)]
pub(crate) fn start_index(slot_index: usize) -> usize {
    BLOCK_MASK & slot_index
}

/// 返回 `slot_index` 在所属块内的偏移。
#[inline(always)]
pub(crate) fn offset(slot_index: usize) -> usize {
    SLOT_MASK & slot_index
}

generate_addr_of_methods! {
    impl<T> Block<T> {
        unsafe fn addr_of_header(self: NonNull<Self>) -> NonNull<BlockHeader<T>> {
            &self.header
        }

        unsafe fn addr_of_values(self: NonNull<Self>) -> NonNull<Values<T>> {
            &self.values
        }
    }
}

impl<T> Block<T> {
    pub(crate) fn new(start_index: usize) -> Box<Block<T>> {
        unsafe {
            // 在堆上分配块。
            // Safety: `Block<T>` 至少包含 header，因此布局大小非零，可以直接分配。
            let block = std::alloc::alloc(Layout::new::<Block<T>>()) as *mut Block<T>;
            let block = match NonNull::new(block) {
                Some(block) => block,
                None => std::alloc::handle_alloc_error(Layout::new::<Block<T>>()),
            };

            // 初始化块头。
            Block::addr_of_header(block).as_ptr().write(BlockHeader {
                // 本块第一个槽位在通道中的绝对索引。
                start_index,

                // 链表中的下一个块指针，初始为空。
                next: AtomicPtr::new(ptr::null_mut()),

                ready_slots: AtomicUsize::new(0),

                observed_tail_position: UnsafeCell::new(0),
            });

            // 初始化槽位数组。
            Values::initialize(Block::addr_of_values(block));

            // 将裸指针转换回 `Box`。
            // Safety: 该裸指针由全局分配器按 `Block<T>` 布局分配，可以交给 `Box` 管理。
            Box::from_raw(block.as_ptr())
        }
    }

    /// 判断本块是否从给定索引开始。
    pub(crate) fn is_at_index(&self, index: usize) -> bool {
        debug_assert!(offset(index) == 0);
        self.header.start_index == index
    }

    /// 返回 `self` 与指定起始索引所在块之间相隔的块数。
    ///
    /// `other_index` 必须表示位于 `self` 之后的块。
    pub(crate) fn distance(&self, other_index: usize) -> usize {
        debug_assert!(offset(other_index) == 0);
        other_index.wrapping_sub(self.header.start_index) / BLOCK_CAP
    }

    /// 读取给定槽位中的值。
    ///
    /// 如果槽位尚未就绪，返回 `None`。
    ///
    /// # Safety
    ///
    /// 调用方必须保证：
    ///
    /// - 没有其它线程并发访问该槽位。
    pub(crate) unsafe fn read(&self, slot_index: usize) -> Option<Read<T>> {
        let offset = offset(slot_index);

        // `Acquire` 与 `write`、`tx_close`、`tx_release` 中的 `Release` 配对；观察到
        // ready 位就意味着槽位值或关闭标记已经可见。
        let ready_bits = self.header.ready_slots.load(Acquire);

        if !is_ready(ready_bits, offset) {
            if is_tx_closed(ready_bits) {
                return Some(Read::Closed);
            }

            return None;
        }

        // 读取槽位值。
        //
        // Safety:
        //
        // 1. 调用方保证没有其它线程并发访问该槽位。
        // 2. `UnsafeCell` 始终提供指向该槽位的有效指针。
        let value = self.values[offset].with(|ptr| unsafe { ptr::read(ptr) });

        // Safety: ready 位已经置位，说明该值已经初始化完成。
        Some(Read::Value(unsafe { value.assume_init() }))
    }

    /// 判断给定槽位是否在本块内且已经有值。
    ///
    /// 传入其它块的索引时始终返回 `false`。
    pub(crate) fn has_value(&self, slot_index: usize) -> bool {
        if slot_index < self.header.start_index {
            return false;
        }
        if slot_index >= self.header.start_index + super::BLOCK_CAP {
            return false;
        }

        let offset = offset(slot_index);
        let ready_bits = self.header.ready_slots.load(Acquire);
        is_ready(ready_bits, offset)
    }

    /// 向给定槽位写入值。
    ///
    /// # Safety
    ///
    /// 调用方必须保证：
    ///
    /// - 该槽位为空。
    /// - 没有其它线程并发访问该槽位。
    pub(crate) unsafe fn write(&self, slot_index: usize, value: T) {
        // 计算槽位在块内的偏移。
        let slot_offset = offset(slot_index);

        self.values[slot_offset].with_mut(|ptr| {
            // Safety: 调用方保证没有其它线程并发访问该槽位。
            unsafe {
                ptr::write(ptr, MaybeUninit::new(value));
            }
        });

        // # 发布槽位
        //
        // 设置 ready 位之后，接收端可以立即读取并最终回收块。因此发送端在这之后不能再
        // 访问该槽位中的值。
        self.set_ready(slot_offset);
    }

    /// 通知接收端：链表发送半部已经关闭。
    pub(crate) unsafe fn tx_close(&self) {
        // 关闭标记像 ready 槽位一样发布。接收端通过 `Acquire` 读取 `ready_slots` 后，
        // 能观察到最后一个发送端丢弃前已经完成的发送。
        self.header.ready_slots.fetch_or(TX_CLOSED, Release);
    }

    /// 把块重置为空白状态，以便在通道中复用。
    ///
    /// # Safety
    ///
    /// 调用方必须保证：
    ///
    /// - 所有槽位都为空。
    /// - 调用方持有指向该块的唯一指针。
    pub(crate) unsafe fn reclaim(&mut self) {
        self.header.start_index = 0;
        self.header.next = AtomicPtr::new(ptr::null_mut());
        self.header.ready_slots = AtomicUsize::new(0);
    }

    /// 把块释放给接收半部，用于释放或复用。
    ///
    /// 当发送半部确认不会再有发送端访问该块后调用此函数。
    ///
    /// # Safety
    ///
    /// 调用方必须保证：
    ///
    /// - 该块不会再被任何发送端访问。
    pub(crate) unsafe fn tx_release(&self, tail_position: usize) {
        // 记录观察到的 `tail_position`。目标位置更靠后的发送端一定不会再访问本块。
        self.header
            .observed_tail_position
            // Safety:
            //
            // 1. 调用方保证对该块的唯一访问权。
            // 2. `UnsafeCell` 始终提供有效指针。
            .with_mut(|ptr| unsafe { *ptr = tail_position });

        // 设置 `RELEASED` 位，通知接收端在读游标越过 `observed_tail_position` 后可以回收。
        self.header.ready_slots.fetch_or(RELEASED, Release);
    }

    /// 将槽位标记为可读。
    ///
    /// # 内存序
    ///
    /// `Release` 会在接收端用 `Acquire` 观察到该位之前发布槽位写入。
    fn set_ready(&self, slot: usize) {
        let mask = 1 << slot;
        self.header.ready_slots.fetch_or(mask, Release);
    }

    /// 所有槽位的 ready 位都置位时返回 `true`。
    ///
    /// 这表示块已进入最终状态，不会再被发送端写入。
    pub(crate) fn is_final(&self) -> bool {
        self.header.ready_slots.load(Acquire) & READY_MASK == READY_MASK
    }

    /// 如果本块已被发送端释放，返回当时观察到的 `tail_position`。
    pub(crate) fn observed_tail_position(&self) -> Option<usize> {
        if 0 == RELEASED & self.header.ready_slots.load(Acquire) {
            None
        } else {
            // 上方已经以 `Acquire` 观察到 `RELEASED`，因此发送端写入的
            // `observed_tail_position` 在这里可见。
            Some(
                self.header
                    .observed_tail_position
                    .with(|ptr| unsafe { *ptr }),
            )
        }
    }

    /// 按指定内存序加载下一个块指针。
    pub(crate) fn load_next(&self, ordering: Ordering) -> Option<NonNull<Block<T>>> {
        let ret = NonNull::new(self.header.next.load(ordering));

        debug_assert!(unsafe {
            ret.map_or(true, |block| {
                block.as_ref().header.start_index == self.header.start_index.wrapping_add(BLOCK_CAP)
            })
        });

        ret
    }

    /// 尝试把 `block` 作为当前块的后继块接入链表。
    ///
    /// 成功时返回 `Ok(())`；失败时返回已经存在的后继块指针。
    ///
    /// 调用方期望当前块的 `next` 指针为空。
    ///
    /// # 内存序
    ///
    /// 函数会对 `next` 执行 compare-and-swap，成功路径通常使用 `AcqRel`。
    ///
    /// # Safety
    ///
    /// 调用方必须保证：
    ///
    /// - `block` 从链表移除前不会被释放。
    pub(crate) unsafe fn try_push(
        &self,
        block: &mut NonNull<Block<T>>,
        success: Ordering,
        failure: Ordering,
    ) -> Result<(), NonNull<Block<T>>> {
        // Safety: 调用方保证 `block` 有效，且尚未从其它链表可达；因此在发布前更新
        // 起始索引是安全的。
        unsafe { block.as_mut() }.header.start_index =
            self.header.start_index.wrapping_add(BLOCK_CAP);

        let next_ptr = self
            .header
            .next
            .compare_exchange(ptr::null_mut(), block.as_ptr(), success, failure)
            .unwrap_or_else(|x| x);

        match NonNull::new(next_ptr) {
            Some(next_ptr) => Err(next_ptr),
            None => Ok(()),
        }
    }

    /// 通过分配并追加新块来增长 `Block` 链表。
    ///
    /// 返回链表中的下一个块；该块可能是本次调用分配的，也可能是其它线程抢先接入的。
    ///
    /// # 实现说明
    ///
    /// 调用时假设 `self.next` 为空。新块会先按下一个块的 `start_index` 初始化，再用
    /// `AcqRel` compare-and-swap 发布。成功时，新块对正在遍历链表的其它线程可见；
    /// 失败时，当前线程以 `Acquire` 获取已经存在的后继块并继续遍历。
    pub(crate) fn grow(&self) -> NonNull<Block<T>> {
        // 创建候选新块。先假设它会成为 `self` 后继；如果之后接入更靠后的节点，
        // `start_index` 会在 `try_push` 中调整。
        let new_block = Block::new(self.header.start_index + BLOCK_CAP);

        let mut new_block = unsafe { NonNull::new_unchecked(Box::into_raw(new_block)) };

        // 尝试存入新块。第一次 compare-and-swap 的逻辑略有不同，因此单独展开。
        //
        // 只有尝试修改 `self.next` 的 compare-and-swap 使用 `AcqRel`。
        //
        // 如果 compare-and-swap 失败，实际后继指针会被返回并由调用方访问，因此失败路径
        // 必须使用 `Acquire`。
        //
        // `Release` 保证其它线程以 `Acquire` 读取 `next` 时能看到新分配块的初始化内容。
        let next = NonNull::new(
            self.header
                .next
                .compare_exchange(ptr::null_mut(), new_block.as_ptr(), AcqRel, Acquire)
                .unwrap_or_else(|x| x),
        );

        let next = match next {
            Some(next) => next,
            None => {
                // compare-and-swap 成功，新分配块已经接入链表。
                return new_block;
            }
        };

        // 链表中已经存在后继块。直接丢弃新分配块并返回已发现后继块虽然可行，但会浪费
        // 分配；这里继续沿链表向后走，反复尝试把候选块接到某个空 `next` 上。
        //
        // 每次尝试前都会按目标位置更新 `new_block.start_index`。

        let mut curr = next;

        // TODO: 是否需要限制这里的遍历次数？
        loop {
            let actual = unsafe { curr.as_ref().try_push(&mut new_block, AcqRel, Acquire) };

            curr = match actual {
                Ok(()) => {
                    return next;
                }
                Err(curr) => curr,
            };

            crate::loom::thread::yield_now();
        }
    }
}

/// 指定槽位已有可消费值时返回 `true`。
fn is_ready(bits: usize, slot: usize) -> bool {
    let mask = 1 << slot;
    mask == mask & bits
}

/// 发送端关闭标记已置位时返回 `true`。
fn is_tx_closed(bits: usize) -> bool {
    TX_CLOSED == bits & TX_CLOSED
}

impl<T> Values<T> {
    /// 从指针位置初始化 `Values`。
    ///
    /// # Safety
    ///
    /// 裸指针必须可用于写入一个 `Values<T>`。
    unsafe fn initialize(_value: NonNull<Values<T>>) {
        // loom/fuzz 路径需要显式初始化每个 `UnsafeCell`。
        if_loom! {
            let p = _value.as_ptr() as *mut UnsafeCell<MaybeUninit<T>>;
            for i in 0..BLOCK_CAP {
                unsafe {
                    p.add(i).write(UnsafeCell::new(MaybeUninit::uninit()));
                }
            }
        }
    }
}

impl<T> ops::Index<usize> for Values<T> {
    type Output = UnsafeCell<MaybeUninit<T>>;

    fn index(&self, index: usize) -> &Self::Output {
        self.0.index(index)
    }
}

#[cfg(all(test, not(loom)))]
#[test]
fn assert_no_stack_overflow() {
    // https://github.com/tokio-rs/tokio/issues/5293

    struct Foo {
        _a: [u8; 2_000_000],
    }

    assert_eq!(
        Layout::new::<MaybeUninit<Block<Foo>>>(),
        Layout::new::<Block<Foo>>()
    );

    let _block = Block::<Foo>::new(0);
}
