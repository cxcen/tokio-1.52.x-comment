// # `JoinError`：任务执行失败的错误类型
//
// `JoinHandle::await` 返回 `Result<T, JoinError>`，`JoinError` 有两种情况：
//
// 1. `Cancelled`：任务被取消（通过 `abort()` 或运行时关闭）。
// 2. `Panic`：任务 `poll` 时发生了 panic，捕获后包装为 `JoinError`。
//
// # 设计要点
//
// panic 的载体是 `Box<dyn Any + Send + 'static>`，通过 `SyncWrapper` 包装使其 `Sync`。
// 这允许 `JoinError` 在线程间传递（`Send + Sync`），即使 panic 值本身不是 `Sync`。
//
// # 任务 ID
//
// `JoinError` 携带任务 ID，用于调试（可以通过 `id()` 方法获取）。

use std::any::Any;
use std::fmt;
use std::io;

use super::Id;
use crate::util::SyncWrapper;

cfg_rt! {
    /// 任务执行失败的错误（取消或 panic）。
    ///
    /// 通过 `JoinHandle::await` 获取，有两种情况：
    ///
    /// - `is_cancelled()`：任务被取消（`abort()` 或运行时关闭）。
    /// - `is_panic()`：任务 `poll` 时发生了 panic。
    pub struct JoinError {
        /// 错误类型（取消或 panic）。
        repr: Repr,
        /// 发生错误的任务 ID（用于调试）。
        id: Id,
    }
}

/// `JoinError` 的内部表示。
enum Repr {
    /// 任务被取消。
    Cancelled,
    /// 任务 panic（`SyncWrapper` 使 `Box<dyn Any + Send>` 变为 `Sync`）。
    Panic(SyncWrapper<Box<dyn Any + Send + 'static>>),
}

impl JoinError {
    pub(crate) fn cancelled(id: Id) -> JoinError {
        JoinError {
            repr: Repr::Cancelled,
            id,
        }
    }

    pub(crate) fn panic(id: Id, err: Box<dyn Any + Send + 'static>) -> JoinError {
        JoinError {
            repr: Repr::Panic(SyncWrapper::new(err)),
            id,
        }
    }

    /// 如果错误由任务取消导致，则返回 `true`。
    ///
    /// 更多取消语义见[模块级文档]。
    ///
    /// [模块级文档]: crate::task#cancellation
    pub fn is_cancelled(&self) -> bool {
        matches!(&self.repr, Repr::Cancelled)
    }

    /// 如果错误由任务 panic 导致，则返回 `true`。
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(not(target_family = "wasm"))]
    /// # {
    /// use std::panic;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let err = tokio::spawn(async {
    ///         panic!("boom");
    ///     }).await.unwrap_err();
    ///
    ///     assert!(err.is_panic());
    /// }
    /// # }
    /// ```
    pub fn is_panic(&self) -> bool {
        matches!(&self.repr, Repr::Panic(_))
    }

    /// 消费此 join error，并返回任务 panic 时携带的对象。
    ///
    /// # Panics
    ///
    /// 如果底层任务不是因为 panic 而结束，`into_panic()` 会 panic。
    /// 调用者可以先用 `is_panic` 检查错误原因，或改用不会 panic 的 `try_into_panic`。
    ///
    /// # Examples
    ///
    /// ```should_panic,ignore-wasm
    /// use std::panic;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let err = tokio::spawn(async {
    ///         panic!("boom");
    ///     }).await.unwrap_err();
    ///
    ///     if err.is_panic() {
    ///         // 在主任务上恢复该 panic
    ///         panic::resume_unwind(err.into_panic());
    ///     }
    /// }
    /// ```
    #[track_caller]
    pub fn into_panic(self) -> Box<dyn Any + Send + 'static> {
        self.try_into_panic()
            .expect("`JoinError` reason is not a panic.")
    }

    /// 消费此 join error。
    ///
    /// 若任务因 panic 终止，则返回 panic 对象；否则返回 `self`。
    ///
    /// # Examples
    ///
    /// ```should_panic,ignore-wasm
    /// use std::panic;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let err = tokio::spawn(async {
    ///         panic!("boom");
    ///     }).await.unwrap_err();
    ///
    ///     if let Ok(reason) = err.try_into_panic() {
    ///         // 在主任务上恢复该 panic
    ///         panic::resume_unwind(reason);
    ///     }
    /// }
    /// ```
    pub fn try_into_panic(self) -> Result<Box<dyn Any + Send + 'static>, JoinError> {
        match self.repr {
            Repr::Panic(p) => Ok(p.into_inner()),
            _ => Err(self),
        }
    }

    /// 返回出错任务的 [task ID]。
    ///
    /// 该 ID 相对于其它当前已 spawn 的任务唯一。
    ///
    /// [task ID]: crate::task::Id
    pub fn id(&self) -> Id {
        self.id
    }
}

impl fmt::Display for JoinError {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.repr {
            Repr::Cancelled => write!(fmt, "task {} was cancelled", self.id),
            Repr::Panic(p) => match panic_payload_as_str(p) {
                Some(panic_str) => {
                    write!(
                        fmt,
                        "task {} panicked with message {:?}",
                        self.id, panic_str
                    )
                }
                None => {
                    write!(fmt, "task {} panicked", self.id)
                }
            },
        }
    }
}

impl fmt::Debug for JoinError {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.repr {
            Repr::Cancelled => write!(fmt, "JoinError::Cancelled({:?})", self.id),
            Repr::Panic(p) => match panic_payload_as_str(p) {
                Some(panic_str) => {
                    write!(fmt, "JoinError::Panic({:?}, {:?}, ...)", self.id, panic_str)
                }
                None => write!(fmt, "JoinError::Panic({:?}, ...)", self.id),
            },
        }
    }
}

impl std::error::Error for JoinError {}

impl From<JoinError> for io::Error {
    fn from(src: JoinError) -> io::Error {
        io::Error::new(
            io::ErrorKind::Other,
            match src.repr {
                Repr::Cancelled => "task was cancelled",
                Repr::Panic(_) => "task panicked",
            },
        )
    }
}

fn panic_payload_as_str(payload: &SyncWrapper<Box<dyn Any + Send>>) -> Option<&str> {
    // Panic payload 通常是 `String`（带格式化参数时）或 `&'static str`（字符串字面量时）。
    //
    // 非字符串 panic payload 只覆盖少数场景，这里不需要特殊展示。
    if let Some(s) = payload.downcast_ref_sync::<String>() {
        return Some(s);
    }

    if let Some(s) = payload.downcast_ref_sync::<&'static str>() {
        return Some(s);
    }

    None
}
