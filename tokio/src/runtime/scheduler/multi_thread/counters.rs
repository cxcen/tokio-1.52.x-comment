//! 多线程调度器内部调试计数器。
//!
//! 这些计数器**不是正式对外暴露的 runtime metrics**，
//! 而是 Tokio 内部在开启 `tokio_internal_mt_counters` 配置时，
//! 用来快速观察多线程调度行为的一组轻量统计。
//!
//! 设计上分成两套实现：
//!
//! - 开启 `tokio_internal_mt_counters`
//!   - 使用若干全局 `AtomicUsize`
//!   - 在进程结束或对应对象 drop 时打印汇总
//! - 未开启该配置
//!   - 所有接口都退化为空函数
//!   - 不给热路径引入任何额外成本

#[cfg(tokio_internal_mt_counters)]
mod imp {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering::Relaxed;

    /// 维护循环触发次数。
    static NUM_MAINTENANCE: AtomicUsize = AtomicUsize::new(0);
    /// 本地路径尝试通知休眠 worker 的次数。
    static NUM_NOTIFY_LOCAL: AtomicUsize = AtomicUsize::new(0);
    /// 本地路径真正执行 unpark 的次数。
    static NUM_UNPARKS_LOCAL: AtomicUsize = AtomicUsize::new(0);
    /// 进入 LIFO 调度快路径的次数。
    static NUM_LIFO_SCHEDULES: AtomicUsize = AtomicUsize::new(0);
    /// 因达到上限而临时禁用 LIFO 的次数。
    static NUM_LIFO_CAPPED: AtomicUsize = AtomicUsize::new(0);

    impl Drop for super::Counters {
        fn drop(&mut self) {
            // 这里选择在 Drop 时直接打印，是一种极简的内部观测手段：
            // - 不需要正式 metrics 管线
            // - 也不需要额外 API
            //
            // 代价是它更像“开发期临时仪表”，而不是稳定接口。
            let notifies_local = NUM_NOTIFY_LOCAL.load(Relaxed);
            let unparks_local = NUM_UNPARKS_LOCAL.load(Relaxed);
            let maintenance = NUM_MAINTENANCE.load(Relaxed);
            let lifo_scheds = NUM_LIFO_SCHEDULES.load(Relaxed);
            let lifo_capped = NUM_LIFO_CAPPED.load(Relaxed);

            println!("---");
            println!("notifies (local): {}", notifies_local);
            println!(" unparks (local): {}", unparks_local);
            println!("     maintenance: {}", maintenance);
            println!("  LIFO schedules: {}", lifo_scheds);
            println!("     LIFO capped: {}", lifo_capped);
        }
    }

    /// 记录一次“本地路径发起通知”的尝试。
    pub(crate) fn inc_num_inc_notify_local() {
        NUM_NOTIFY_LOCAL.fetch_add(1, Relaxed);
    }

    /// 记录一次真正成功的本地 unpark。
    pub(crate) fn inc_num_unparks_local() {
        NUM_UNPARKS_LOCAL.fetch_add(1, Relaxed);
    }

    /// 记录一次维护循环。
    pub(crate) fn inc_num_maintenance() {
        NUM_MAINTENANCE.fetch_add(1, Relaxed);
    }

    /// 记录一次通过 LIFO 槽继续执行任务。
    pub(crate) fn inc_lifo_schedules() {
        NUM_LIFO_SCHEDULES.fetch_add(1, Relaxed);
    }

    /// 记录一次 LIFO 被上限截断。
    pub(crate) fn inc_lifo_capped() {
        NUM_LIFO_CAPPED.fetch_add(1, Relaxed);
    }
}

#[cfg(not(tokio_internal_mt_counters))]
mod imp {
    // 关闭内部调试计数器时，所有接口都退化为空实现。
    pub(crate) fn inc_num_inc_notify_local() {}
    pub(crate) fn inc_num_unparks_local() {}
    pub(crate) fn inc_num_maintenance() {}
    pub(crate) fn inc_lifo_schedules() {}
    pub(crate) fn inc_lifo_capped() {}
}

#[derive(Debug)]
/// 内部调试计数器守卫类型。
///
/// 真正的数据存放在模块级全局原子里；
/// 这个类型本身主要用于在启用配置时承载 `Drop` 输出逻辑。
pub(crate) struct Counters;

pub(super) use imp::*;
