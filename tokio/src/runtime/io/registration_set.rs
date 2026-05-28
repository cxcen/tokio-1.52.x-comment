// I/O 资源注册集合（RegistrationSet）
//
// 管理所有向 I/O 驱动器注册的 I/O 资源（ScheduledIo）的生命周期。
//
// # 核心职责
//
//   1. 分配（allocate）：为新注册的 I/O 资源创建 ScheduledIo，加入链表
//   2. 延迟释放（deregister）：Registration drop 时将 ScheduledIo 放入 pending_release，
//      由 I/O 驱动器在下次 turn 时统一释放（防止释放时 ScheduledIo 仍在 epoll 事件中）
//   3. 关闭（shutdown）：关闭所有注册，唤醒等待的任务
//
// # 延迟释放的必要性
//
// 当 Registration 被 drop 时，不能立即释放 ScheduledIo，因为：
//   - epoll 可能仍持有对该 fd 的引用
//   - I/O 驱动器可能正在处理该 fd 的事件
//   - 立即释放会导致 use-after-free
//
// 解决方案：将 ScheduledIo 放入 pending_release 列表，
// 由 I/O 驱动器在 turn 开始时（release_pending_registrations）统一释放。

use crate::loom::sync::atomic::AtomicUsize;
use crate::runtime::io::ScheduledIo;
use crate::util::linked_list::{self, LinkedList};

use std::io;
use std::ptr::NonNull;
use std::sync::atomic::Ordering::{Acquire, Release};
use std::sync::Arc;

/// 触发批量通知的阈值（积累 16 个待释放注册后通知驱动器）。
///
/// 阈值本身是经验值：暂存 16 个 `ScheduledIo` 成本很低，但可以避免每次 drop 都唤醒 driver。
const NOTIFY_AFTER: usize = 16;

/// I/O 资源注册集合（无锁部分）
pub(super) struct RegistrationSet {
    /// 待释放注册的数量（原子计数器，用于快速检查是否需要释放，无需持锁）
    num_pending_release: AtomicUsize,
}

/// 由 I/O 驱动器互斥锁保护的同步状态
pub(super) struct Synced {
    /// I/O 驱动器是否已关闭（关闭后不再接受新注册）
    is_shutdown: bool,

    /// 所有活跃注册的双向链表（通过 ScheduledIo 的 linked_list_pointers 字段串联）
    registrations: LinkedList<Arc<ScheduledIo>, ScheduledIo>,

    /// 待释放的注册列表（Registration drop 时放入，驱动器 turn 开始时统一释放）
    ///
    /// 延迟释放的原因：防止在 epoll 事件处理期间释放 ScheduledIo（use-after-free）
    // Registrations that are pending drop. When a `Registration` is dropped, it
    // stores its `ScheduledIo` in this list. The I/O driver is responsible for
    // dropping it. This ensures the `ScheduledIo` is not freed while it can
    // still be included in an I/O event.
    pending_release: Vec<Arc<ScheduledIo>>,
}

impl RegistrationSet {
    /// 创建新的注册集合，返回 (RegistrationSet, Synced) 对
    pub(super) fn new() -> (RegistrationSet, Synced) {
        let set = RegistrationSet {
            num_pending_release: AtomicUsize::new(0),
        };

        let synced = Synced {
            is_shutdown: false,
            registrations: LinkedList::new(),
            pending_release: Vec::with_capacity(NOTIFY_AFTER),
        };

        (set, synced)
    }

    pub(super) fn is_shutdown(&self, synced: &Synced) -> bool {
        synced.is_shutdown
    }

    /// 是否有待释放的注册（快速路径，无锁检查）
    pub(super) fn needs_release(&self) -> bool {
        self.num_pending_release.load(Acquire) != 0
    }

    /// 为新 I/O 资源分配 ScheduledIo 并加入注册链表。
    ///
    /// 若驱动器已关闭，返回错误（不再接受新注册）。
    pub(super) fn allocate(&self, synced: &mut Synced) -> io::Result<Arc<ScheduledIo>> {
        if synced.is_shutdown {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                crate::util::error::RUNTIME_SHUTTING_DOWN_ERROR,
            ));
        }

        let ret = Arc::new(ScheduledIo::default());

        // 链表持有一个 Arc 引用，确保 mio token 指向的 ScheduledIo 在注销前保持存活。
        synced.registrations.push_front(ret.clone());

        Ok(ret)
    }

    /// 将 ScheduledIo 放入待释放列表（Registration drop 时调用）。
    ///
    /// 若积累了 NOTIFY_AFTER 个待释放注册，返回 true，
    /// 调用者应唤醒 I/O 驱动器以尽快处理待释放列表。
    pub(super) fn deregister(&self, synced: &mut Synced, registration: &Arc<ScheduledIo>) -> bool {
        synced.pending_release.push(registration.clone());

        let len = synced.pending_release.len();
        self.num_pending_release.store(len, Release);

        len == NOTIFY_AFTER
    }

    /// 关闭所有注册：设置关闭标志，返回所有活跃的 ScheduledIo 列表。
    ///
    /// 调用者负责对每个 ScheduledIo 调用 shutdown()，唤醒等待的任务。
    /// 注意：shutdown() 必须在不持有锁的情况下调用（内部会获取锁）。
    pub(super) fn shutdown(&self, synced: &mut Synced) -> Vec<Arc<ScheduledIo>> {
        if synced.is_shutdown {
            return vec![];
        }

        synced.is_shutdown = true;
        synced.pending_release.clear();

        // 收集所有未注销 I/O 句柄可能较慢，但这是 shutdown 路径；正常情况下资源应已清理，
        // 即使这里慢一点也不优化关闭尾声。
        let mut ret = vec![];

        while let Some(io) = synced.registrations.pop_back() {
            ret.push(io);
        }

        ret
    }

    pub(super) fn release(&self, synced: &mut Synced) {
        let pending = std::mem::take(&mut synced.pending_release);

        for io in pending {
            // Safety: pending_release 中的节点来自 deregister，仍属于 registrations 链表。
            unsafe { self.remove(synced, &io) }
        }

        self.num_pending_release.store(0, Release);
    }

    // Safety: 调用者必须保证 `io` 当前属于此 RegistrationSet 的 registrations 链表。
    pub(super) unsafe fn remove(&self, synced: &mut Synced, io: &Arc<ScheduledIo>) {
        // SAFETY: Pointers into an Arc are never null.
        let io = unsafe { NonNull::new_unchecked(Arc::as_ptr(io).cast_mut()) };

        super::EXPOSE_IO.unexpose_provenance(io.as_ptr());
        // SAFETY: the caller guarantees that `io` is part of this list.
        let _ = unsafe { synced.registrations.remove(io) };
    }
}

// Safety: `Arc` 保证内部 `ScheduledIo` 地址在引用计数存活期间稳定，适合作为侵入式链表节点。
unsafe impl linked_list::Link for Arc<ScheduledIo> {
    type Handle = Arc<ScheduledIo>;
    type Target = ScheduledIo;

    fn as_raw(handle: &Self::Handle) -> NonNull<ScheduledIo> {
        // Safety: Arc::as_ptr never returns null.
        unsafe { NonNull::new_unchecked(Arc::as_ptr(handle) as *mut _) }
    }

    unsafe fn from_raw(ptr: NonNull<Self::Target>) -> Arc<ScheduledIo> {
        // Safety: 链表拥有一个 Arc 引用计数，from_raw 取回该引用的所有权。
        unsafe { Arc::from_raw(ptr.as_ptr() as *const _) }
    }

    unsafe fn pointers(
        target: NonNull<Self::Target>,
    ) -> NonNull<linked_list::Pointers<ScheduledIo>> {
        // Safety: `target.as_ref().linked_list_pointers` 是 `UnsafeCell`，其 `get`
        // 返回字段地址，不会为空。
        unsafe { NonNull::new_unchecked(target.as_ref().linked_list_pointers.get()) }
    }
}
