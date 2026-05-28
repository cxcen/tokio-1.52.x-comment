// Tokio runtime I/O driver 模块。
//
// 这一层把 mio 的事件轮询模型包装成 Tokio 内部的 readiness 模型：
//
// - `Driver` 独占持有 `mio::Poll`，在 runtime park 时阻塞等待内核事件。
// - `Handle` 持有 `mio::Registry`，供 `Registration` 注册/注销 I/O 资源。
// - `ScheduledIo` 保存每个资源的 readiness bits、tick 和等待者 waker。
// - `RegistrationSet` 追踪所有仍可能被 mio 事件引用的 `ScheduledIo`，并做延迟释放。
//
// mio 的 token 直接编码 `ScheduledIo` 指针；`EXPOSE_IO` 负责指针 provenance 的暴露和回收。
#![cfg_attr(
    not(all(feature = "rt", feature = "net", feature = "io-uring", tokio_unstable)),
    allow(dead_code)
)]
mod driver;
use driver::{Direction, Tick};
pub(crate) use driver::{Driver, Handle, ReadyEvent};

mod registration;
pub(crate) use registration::Registration;

mod registration_set;
use registration_set::RegistrationSet;

mod scheduled_io;
use scheduled_io::ScheduledIo;

mod metrics;
use metrics::IoDriverMetrics;

use crate::util::ptr_expose::PtrExposeDomain;

// 指针 token 的命名空间。注册到 mio 时暴露 `ScheduledIo` 地址，收到事件后再还原为指针。
static EXPOSE_IO: PtrExposeDomain<ScheduledIo> = PtrExposeDomain::new();
