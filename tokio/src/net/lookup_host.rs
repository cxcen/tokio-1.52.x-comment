cfg_net! {
    use crate::net::addr::{self, ToSocketAddrs};

    use std::io;
    use std::net::SocketAddr;

    /// 执行一次主机名到 socket 地址的解析。
    ///
    /// 这个函数接受所有实现了 [`ToSocketAddrs`] 的输入。已经是具体 socket 地址的
    /// 输入会同步完成；字符串主机名会在需要时进入 blocking pool 调用系统解析器，
    /// 因而不会把可能阻塞的 DNS 查询压到异步 I/O 驱动线程上。
    ///
    /// 返回值是一个迭代器，而不是单个地址；一次解析可能得到 IPv4、IPv6 或多个
    /// 轮询地址，也可能因为系统解析结果为空而不产生任何元素。调用方通常应按顺序尝试
    /// 这些地址，并把连接失败、绑定失败或空迭代器作为上层协议决策的一部分处理。
    ///
    /// # 适用范围
    ///
    /// 这个 API 只覆盖 Tokio 网络类型所需的基础地址解析，不暴露缓存、查询类型、
    /// 自定义 resolver、超时或 DNSSEC 等策略。需要完整 DNS 控制面时，应使用专门的
    /// DNS 库，并把得到的 `SocketAddr` 传给 Tokio。
    ///
    /// # Examples
    ///
    /// 解析一个 DNS 条目：
    ///
    /// ```no_run
    /// use tokio::net;
    /// use std::io;
    ///
    /// #[tokio::main]
    /// async fn main() -> io::Result<()> {
    ///     for addr in net::lookup_host("localhost:3000").await? {
    ///         println!("socket address is {}", addr);
    ///     }
    ///
    ///     Ok(())
    /// }
    /// ```
    pub async fn lookup_host<T>(host: T) -> io::Result<impl Iterator<Item = SocketAddr>>
    where
        T: ToSocketAddrs
    {
        addr::to_socket_addrs(host).await
    }
}
