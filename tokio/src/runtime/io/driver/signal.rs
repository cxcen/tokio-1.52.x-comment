// Unix signal driver 与 I/O driver 的衔接层。
//
// signal 模块使用一对 UnixStream 作为自唤醒通道：信号到来时写端触发可读事件，
// I/O driver 收到 TOKEN_SIGNAL 后只记录 `signal_ready`，真正的信号消费由上层 signal
// driver 在下一个调度轮次完成。

use super::{Driver, Handle, TOKEN_SIGNAL};

use std::io;

impl Handle {
    /// 将 signal receiver 注册到 mio，并使用保留的 TOKEN_SIGNAL 标识这类事件。
    pub(crate) fn register_signal_receiver(
        &self,
        receiver: &mut mio::net::UnixStream,
    ) -> io::Result<()> {
        self.registry
            .register(receiver, TOKEN_SIGNAL, mio::Interest::READABLE)?;
        Ok(())
    }
}

impl Driver {
    /// 读取并清空本轮是否收到 signal token。
    ///
    /// 该标志是边沿通知：一旦上层消费，下一次只有新的 TOKEN_SIGNAL 事件才会再次置位。
    pub(crate) fn consume_signal_ready(&mut self) -> bool {
        let ret = self.signal_ready;
        self.signal_ready = false;
        ret
    }
}
