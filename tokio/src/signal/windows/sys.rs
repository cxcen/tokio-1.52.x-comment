use std::io;
use std::sync::OnceLock;

use crate::signal::RxFuture;
use crate::sync::watch;

use windows_sys::core::BOOL;
use windows_sys::Win32::System::Console as console;

type EventInfo = watch::Sender<()>;

pub(super) fn ctrl_break() -> io::Result<RxFuture> {
    new(&registry().ctrl_break)
}

pub(super) fn ctrl_close() -> io::Result<RxFuture> {
    new(&registry().ctrl_close)
}

pub(super) fn ctrl_c() -> io::Result<RxFuture> {
    new(&registry().ctrl_c)
}

pub(super) fn ctrl_logoff() -> io::Result<RxFuture> {
    new(&registry().ctrl_logoff)
}

pub(super) fn ctrl_shutdown() -> io::Result<RxFuture> {
    new(&registry().ctrl_shutdown)
}

fn new(event_info: &EventInfo) -> io::Result<RxFuture> {
    global_init()?;
    let rx = event_info.subscribe();
    Ok(RxFuture::new(rx))
}

fn event_requires_infinite_sleep_in_handler(signum: u32) -> bool {
    // 对这些事件从 handler 返回会立即终止进程。异步系统需要把清理机会交给已唤醒的任务，因此最简单的
    // 策略是在成功通知监听器后让 handler 永不返回。
    //
    // 详见：
    // https://learn.microsoft.com/en-us/windows/console/handlerroutine#remarks
    matches!(
        signum,
        console::CTRL_CLOSE_EVENT | console::CTRL_LOGOFF_EVENT | console::CTRL_SHUTDOWN_EVENT
    )
}

#[derive(Debug, Default)]
struct Registry {
    ctrl_break: EventInfo,
    ctrl_close: EventInfo,
    ctrl_c: EventInfo,
    ctrl_logoff: EventInfo,
    ctrl_shutdown: EventInfo,
}

impl Registry {
    fn event_info(&self, signum: u32) -> Option<&EventInfo> {
        match signum {
            console::CTRL_BREAK_EVENT => Some(&self.ctrl_break),
            console::CTRL_CLOSE_EVENT => Some(&self.ctrl_close),
            console::CTRL_C_EVENT => Some(&self.ctrl_c),
            console::CTRL_LOGOFF_EVENT => Some(&self.ctrl_logoff),
            console::CTRL_SHUTDOWN_EVENT => Some(&self.ctrl_shutdown),
            _ => None,
        }
    }
}

fn registry() -> &'static Registry {
    static REGISTRY: OnceLock<Registry> = OnceLock::new();

    REGISTRY.get_or_init(Default::default)
}

fn global_init() -> io::Result<()> {
    static INIT: OnceLock<Result<(), Option<i32>>> = OnceLock::new();

    INIT.get_or_init(|| {
        // 安全性：传入的 `handler` 使用 Windows 要求的 `extern "system"` ABI，函数指针为静态函数，
        // 不捕获 Rust 引用；第二个参数非零表示向当前进程注册该 handler。
        let rc = unsafe { console::SetConsoleCtrlHandler(Some(handler), 1) };
        if rc == 0 {
            Err(io::Error::last_os_error().raw_os_error())
        } else {
            Ok(())
        }
    })
    .map_err(|e| {
        e.map_or_else(
            || io::Error::new(io::ErrorKind::Other, "registering signal handler failed"),
            io::Error::from_raw_os_error,
        )
    })
}

unsafe extern "system" fn handler(ty: u32) -> BOOL {
    // 未知控制信号类型不是 Tokio 管理的事件，返回 0 让系统继续调用后续 handler。
    let Some(event_info) = registry().event_info(ty) else {
        return 0;
    };

    // Windows 文档说明控制台 handler 总是在新线程中调用，因此这里没有 Unix signal handler 那类
    // async-signal-safety 限制，可以直接通过 watch channel 广播。
    match event_info.send(()) {
        Ok(_) if event_requires_infinite_sleep_in_handler(ty) => loop {
            std::thread::park();
        },
        Ok(_) => 1,
        // 没有监听器继续接收该通知时，返回 0 让 OS 继续调用下一个 handler，可能最终触发默认行为。
        Err(_) => 0,
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use crate::runtime::Runtime;

    use tokio_test::{assert_ok, assert_pending, assert_ready_ok, task};

    unsafe fn raise_event(signum: u32) {
        if event_requires_infinite_sleep_in_handler(signum) {
            // 这些事件会让 `handler` 进入无限循环，因此测试中必须放到单独线程运行。
            // 安全性：测试只传入 Windows 控制台事件常量，`handler` 的全局状态已通过监听器初始化。
            std::thread::spawn(move || unsafe { super::handler(signum) });
        } else {
            // 安全性：测试只传入 Windows 控制台事件常量，`handler` 的全局状态已通过监听器初始化。
            unsafe { super::handler(signum) };
        }
    }

    #[test]
    fn ctrl_c() {
        let rt = rt();
        let _enter = rt.enter();

        let mut ctrl_c = task::spawn(crate::signal::ctrl_c());

        assert_pending!(ctrl_c.poll());

        // Windows 没有像 Unix 发送信号那样方便的程序化事件发送方式，因此这里绕过真实 OS 集成，
        // 直接测试 Tokio 事件处理逻辑。
        // 安全性：`raise_event` 只在测试中模拟受支持的控制台事件。
        unsafe {
            raise_event(console::CTRL_C_EVENT);
        }

        assert_ready_ok!(ctrl_c.poll());
    }

    #[test]
    fn ctrl_break() {
        let rt = rt();

        rt.block_on(async {
            let mut ctrl_break = assert_ok!(crate::signal::windows::ctrl_break());

            // Windows 没有像 Unix 发送信号那样方便的程序化事件发送方式，因此这里绕过真实 OS 集成，
            // 直接测试 Tokio 事件处理逻辑。
            // 安全性：`raise_event` 只在测试中模拟受支持的控制台事件。
            unsafe {
                raise_event(console::CTRL_BREAK_EVENT);
            }

            ctrl_break.recv().await.unwrap();
        });
    }

    #[test]
    fn ctrl_close() {
        let rt = rt();

        rt.block_on(async {
            let mut ctrl_close = assert_ok!(crate::signal::windows::ctrl_close());

            // Windows 没有像 Unix 发送信号那样方便的程序化事件发送方式，因此这里绕过真实 OS 集成，
            // 直接测试 Tokio 事件处理逻辑。
            // 安全性：`raise_event` 只在测试中模拟受支持的控制台事件。
            unsafe {
                raise_event(console::CTRL_CLOSE_EVENT);
            }

            ctrl_close.recv().await.unwrap();
        });
    }

    #[test]
    fn ctrl_shutdown() {
        let rt = rt();

        rt.block_on(async {
            let mut ctrl_shutdown = assert_ok!(crate::signal::windows::ctrl_shutdown());

            // Windows 没有像 Unix 发送信号那样方便的程序化事件发送方式，因此这里绕过真实 OS 集成，
            // 直接测试 Tokio 事件处理逻辑。
            // 安全性：`raise_event` 只在测试中模拟受支持的控制台事件。
            unsafe {
                raise_event(console::CTRL_SHUTDOWN_EVENT);
            }

            ctrl_shutdown.recv().await.unwrap();
        });
    }

    #[test]
    fn ctrl_logoff() {
        let rt = rt();

        rt.block_on(async {
            let mut ctrl_logoff = assert_ok!(crate::signal::windows::ctrl_logoff());

            // Windows 没有像 Unix 发送信号那样方便的程序化事件发送方式，因此这里绕过真实 OS 集成，
            // 直接测试 Tokio 事件处理逻辑。
            // 安全性：`raise_event` 只在测试中模拟受支持的控制台事件。
            unsafe {
                raise_event(console::CTRL_LOGOFF_EVENT);
            }

            ctrl_logoff.recv().await.unwrap();
        });
    }

    fn rt() -> Runtime {
        crate::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
    }
}
