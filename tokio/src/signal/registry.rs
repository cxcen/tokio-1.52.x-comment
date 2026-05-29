use crate::signal::unix::{OsExtraData, OsStorage};
use crate::sync::watch;

use std::ops;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;

pub(crate) type EventId = usize;

/// 单个事件槽的共享状态。
///
/// `pending` 记录从 OS 处理器侧到达但尚未广播给监听器的通知；`tx` 是 watch channel 的发送端，
/// 每个公开监听器都通过 `subscribe` 得到自己的接收端。信号可能被合并，因此这里只保存“至少有一次
/// 事件待投递”的布尔状态，而不是精确计数。
#[derive(Debug)]
pub(crate) struct EventInfo {
    pending: AtomicBool,
    tx: watch::Sender<()>,
}

impl Default for EventInfo {
    fn default() -> Self {
        let (tx, _rx) = watch::channel(());

        Self {
            pending: AtomicBool::new(false),
            tx,
        }
    }
}

/// 按事件编号查找 `EventInfo` 的抽象接口。
pub(crate) trait Storage {
    /// 如果 `id` 对应平台支持的事件槽，则返回它的共享状态。
    fn event_info(&self, id: EventId) -> Option<&EventInfo>;

    /// 对存储中每个已定义的事件槽调用一次 `f`。
    fn for_each<'a, F>(&'a self, f: F)
    where
        F: FnMut(&'a EventInfo);
}

impl Storage for Vec<EventInfo> {
    fn event_info(&self, id: EventId) -> Option<&EventInfo> {
        self.get(id)
    }

    fn for_each<'a, F>(&'a self, f: F)
    where
        F: FnMut(&'a EventInfo),
    {
        self.iter().for_each(f);
    }
}

/// 管理事件通知并把它们分发给所有已注册监听器。
///
/// 底层存储由平台层提供：有的平台事件编号是连续的，可以直接用数组或切片；有的平台可能需要更稀疏的
/// 映射。`Registry` 只依赖 `Storage`，负责将“事件已到达”的记录合并并广播。
#[derive(Debug)]
pub(crate) struct Registry<S> {
    storage: S,
}

impl<S> Registry<S> {
    fn new(storage: S) -> Self {
        Self { storage }
    }
}

impl<S: Storage> Registry<S> {
    /// 为 `event_id` 注册新的监听器。
    ///
    /// 每个监听器获得独立的 watch receiver，因此一次广播会唤醒所有当前监听者。无效事件编号表示
    /// 调用方传入了平台层不支持的事件，直接 panic 以暴露内部错误。
    fn register_listener(&self, event_id: EventId) -> watch::Receiver<()> {
        self.storage
            .event_info(event_id)
            .unwrap_or_else(|| panic!("invalid event_id: {event_id}"))
            .tx
            .subscribe()
    }

    /// 记录 `event_id` 已经到达，但暂不向监听器广播。
    ///
    /// 该方法可由信号处理器或平台回调路径调用；它只设置 pending 位，真正的唤醒由后续 `broadcast`
    /// 统一完成，从而自然合并短时间内到达的多次同类事件。
    fn record_event(&self, event_id: EventId) {
        if let Some(event_info) = self.storage.event_info(event_id) {
            event_info.pending.store(true, Ordering::SeqCst);
        }
    }

    /// 将此前记录的所有 pending 事件广播给各自的监听器。
    ///
    /// 每个事件槽通过 `swap(false)` 原子地取走 pending 状态。若某个事件确实通知到了至少一个监听器，
    /// 返回 `true`；如果没有 pending 事件或监听器都已释放，则返回 `false`。
    fn broadcast(&self) -> bool {
        let mut did_notify = false;
        self.storage.for_each(|event_info| {
            // 检查上次广播之后是否至少收到过一次同类信号；多次到达会在这里合并成一次通知。
            if !event_info.pending.swap(false, Ordering::SeqCst) {
                return;
            }

            // 没有监听器时发送会失败；这种情况表示通知无人消费，可以直接忽略。
            if event_info.tx.send(()).is_ok() {
                did_notify = true;
            }
        });

        did_notify
    }
}

pub(crate) struct Globals {
    extra: OsExtraData,
    registry: Registry<OsStorage>,
}

impl ops::Deref for Globals {
    type Target = OsExtraData;

    fn deref(&self) -> &Self::Target {
        &self.extra
    }
}

impl Globals {
    /// 为 `event_id` 注册新的监听器。
    pub(crate) fn register_listener(&self, event_id: EventId) -> watch::Receiver<()> {
        self.registry.register_listener(event_id)
    }

    /// 记录 `event_id` 已经到达，但暂不向监听器广播。
    pub(crate) fn record_event(&self, event_id: EventId) {
        self.registry.record_event(event_id);
    }

    /// 将此前记录的所有 pending 事件广播给各自的监听器。
    ///
    /// 如果至少一个事件成功通知到监听器，则返回 `true`。
    pub(crate) fn broadcast(&self) -> bool {
        self.registry.broadcast()
    }

    #[cfg(unix)]
    pub(crate) fn storage(&self) -> &OsStorage {
        &self.registry.storage
    }
}

fn globals_init() -> Globals
where
    OsExtraData: 'static + Send + Sync + Default,
    OsStorage: 'static + Send + Sync + Default,
{
    Globals {
        extra: OsExtraData::default(),
        registry: Registry::new(OsStorage::default()),
    }
}

pub(crate) fn globals() -> &'static Globals
where
    OsExtraData: 'static + Send + Sync + Default,
    OsStorage: 'static + Send + Sync + Default,
{
    static GLOBALS: OnceLock<Globals> = OnceLock::new();

    GLOBALS.get_or_init(globals_init)
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use crate::runtime::{self, Runtime};
    use crate::sync::{oneshot, watch};

    use futures::future;

    #[test]
    fn smoke() {
        let rt = rt();
        rt.block_on(async move {
            let registry = Registry::new(vec![
                EventInfo::default(),
                EventInfo::default(),
                EventInfo::default(),
            ]);

            let first = registry.register_listener(0);
            let second = registry.register_listener(1);
            let third = registry.register_listener(2);

            let (fire, wait) = oneshot::channel();

            crate::spawn(async {
                wait.await.expect("wait failed");

                // 记录几次会被合并的事件。
                registry.record_event(0);
                registry.record_event(0);
                registry.record_event(1);
                registry.record_event(1);
                registry.broadcast();

                // 主动让出执行权，给上一轮广播的接收端机会完成变更观察。
                //
                // 这里多次 yield，是因为 block_on 任务每 61 个 tick 才会被轮询一次。
                for _ in 0..100 {
                    crate::task::yield_now().await;
                }

                // 再发送一轮后续信号，验证新一轮通知不会和上一轮混淆。
                registry.record_event(0);
                registry.broadcast();

                drop(registry);
            });

            let _ = fire.send(());
            let all = future::join3(collect(first), collect(second), collect(third));

            let (first_results, second_results, third_results) = all.await;
            assert_eq!(2, first_results.len());
            assert_eq!(1, second_results.len());
            assert_eq!(0, third_results.len());
        });
    }

    #[test]
    #[should_panic = "invalid event_id: 1"]
    fn register_panics_on_invalid_input() {
        let registry = Registry::new(vec![EventInfo::default()]);

        registry.register_listener(1);
    }

    #[test]
    fn record_invalid_event_does_nothing() {
        let registry = Registry::new(vec![EventInfo::default()]);
        registry.record_event(1302);
    }

    #[test]
    fn broadcast_returns_if_at_least_one_event_fired() {
        let registry = Registry::new(vec![EventInfo::default(), EventInfo::default()]);

        registry.record_event(0);
        assert!(!registry.broadcast());

        let first = registry.register_listener(0);
        let second = registry.register_listener(1);

        registry.record_event(0);
        assert!(registry.broadcast());

        drop(first);
        registry.record_event(0);
        assert!(!registry.broadcast());

        drop(second);
    }

    fn rt() -> Runtime {
        runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
    }

    async fn collect(mut rx: watch::Receiver<()>) -> Vec<()> {
        let mut ret = vec![];

        while let Ok(v) = rx.changed().await {
            ret.push(v);
        }

        ret
    }
}
