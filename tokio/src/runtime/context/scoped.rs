// 作用域线程局部存储（Scoped Thread-Local Storage）
//
// Scoped<T> 是一个轻量级的"作用域线程局部变量"：
//   - 存储一个裸指针（*const T），指向当前作用域内的值
//   - 通过 set 方法在闭包执行期间设置值，闭包返回后自动恢复
//   - 通过 with 方法访问当前值（若未设置则传入 None）
//
// # 与 thread_local! 的区别
//
// thread_local! 存储拥有所有权的值（每个线程一份），
// Scoped<T> 只存储借用指针（不拥有所有权），适合临时设置上下文。
//
// # 使用场景
//
// 用于存储调度器上下文（scheduler::Context），在任务执行期间设置，
// 任务执行完成后自动清除（通过 Reset guard）。
//
// # 安全性
//
// 调用者必须保证：
//   1. 传入 set 的引用在闭包执行期间保持有效
//   2. 不在 set 的闭包外部调用 with（指针可能已失效）

use std::cell::Cell;
use std::ptr;

/// 作用域线程局部存储（存储借用指针，不拥有所有权）
pub(super) struct Scoped<T> {
    /// 当前值的裸指针（null 表示未设置）
    pub(super) inner: Cell<*const T>,
}

impl<T> Scoped<T> {
    /// 创建空的 Scoped（const 初始化，用于线程局部变量）
    pub(super) const fn new() -> Scoped<T> {
        Scoped {
            inner: Cell::new(ptr::null()),
        }
    }

    /// 在闭包执行期间将 t 设置为当前值，闭包返回后自动恢复之前的值。
    ///
    /// 通过 Reset guard 实现 RAII 语义：即使闭包 panic 也能正确恢复。
    pub(super) fn set<F, R>(&self, t: &T, f: F) -> R
    where
        F: FnOnce() -> R,
    {
        /// RAII 守卫：drop 时恢复之前的指针值
        struct Reset<'a, T> {
            cell: &'a Cell<*const T>,
            prev: *const T,
        }

        impl<T> Drop for Reset<'_, T> {
            fn drop(&mut self) {
                self.cell.set(self.prev);
            }
        }

        // 保存之前的值，设置新值
        let prev = self.inner.get();
        self.inner.set(t as *const _);

        // _reset 在 f() 返回后 drop，自动恢复之前的值
        let _reset = Reset {
            cell: &self.inner,
            prev,
        };

        f()
    }

    /// 访问当前值（若未设置则传入 None）。
    ///
    /// # Safety
    ///
    /// 调用者必须确保当前指针（若非 null）仍然有效。
    /// 只应在 set 的闭包内部调用。
    pub(super) fn with<F, R>(&self, f: F) -> R
    where
        F: FnOnce(Option<&T>) -> R,
    {
        let val = self.inner.get();

        if val.is_null() {
            f(None)
        } else {
            // Safety: 调用者保证指针有效（在 set 的闭包内部）
            unsafe { f(Some(&*val)) }
        }
    }
}
