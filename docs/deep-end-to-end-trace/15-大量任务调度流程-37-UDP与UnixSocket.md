# 15 大量任务调度流程 — 37 UDP Socket 与 Unix Domain Socket

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 `UdpSocket`（无连接数据报）和 `UnixStream`/`UnixListener`（Unix 域套接字）的实现，对比与 TCP 的异同，以及 1000 任务场景下的典型用法。

---

## 1 UdpSocket：无连接数据报

### 1.1 数据结构

源码：`tokio/src/net/udp.rs:122`

```rust
pub struct UdpSocket {
    io: PollEvented<mio::net::UdpSocket>,
}
```

与 `TcpStream` 完全相同的结构——`PollEvented<mio::net::UdpSocket>`，通过 epoll 监听就绪事件。

### 1.2 UDP vs TCP 的关键区别

```mermaid
graph TD
    subgraph TCP["TCP（面向连接）"]
        T1["connect() 建立连接"]
        T2["read()/write() 流式传输"]
        T3["内核保证顺序和可靠性"]
        T4["一个 fd 对应一个连接"]
        T1 --> T2 --> T3 --> T4
    end

    subgraph UDP["UDP（无连接数据报）"]
        U1["bind() 绑定本地地址"]
        U2["send_to()/recv_from() 每次指定地址"]
        U3["无顺序保证，可能丢包"]
        U4["一个 fd 可以与多个地址通信"]
        U1 --> U2 --> U3 --> U4
    end
```

### 1.3 send_to / recv_from 流程

```mermaid
graph TD
    SendTo["udp.send_to(buf, addr).await"] --> TrySendTo["try_send_to(buf, addr)\n= sendto(fd, buf, len, 0, addr, addrlen)"]
    TrySendTo -->|"Ok(n)"| RetOk["返回 Ok(n)"]
    TrySendTo -->|"WouldBlock"| WaitWrite["poll_send_ready(cx)\n等待 WRITABLE 就绪"]
    WaitWrite -->|"Ready"| TrySendTo

    RecvFrom["udp.recv_from(&mut buf).await"] --> TryRecvFrom["try_recv_from(buf)\n= recvfrom(fd, buf, len, 0, addr, addrlen)"]
    TryRecvFrom -->|"Ok((n, addr))"| RetOk2["返回 Ok((n, addr))"]
    TryRecvFrom -->|"WouldBlock"| WaitRead["poll_recv_ready(cx)\n等待 READABLE 就绪"]
    WaitRead -->|"Ready"| TryRecvFrom
```

### 1.4 connected UDP：connect() 后的 send/recv

```rust
// 连接到特定地址后，可以使用 send/recv（无需每次指定地址）
let socket = UdpSocket::bind("0.0.0.0:0").await?;
socket.connect("8.8.8.8:53").await?;

socket.send(dns_query).await?;
let n = socket.recv(&mut buf).await?;
```

`connect()` 不建立真正的连接，只是在内核中记录默认的目标地址，后续 `send()` 使用该地址。

### 1.5 多播（Multicast）

```rust
let socket = UdpSocket::bind("0.0.0.0:5353").await?;
socket.join_multicast_v4(
    "224.0.0.251".parse()?,  // 多播组地址
    "0.0.0.0".parse()?,      // 本地接口
)?;

// 接收多播数据
let (n, addr) = socket.recv_from(&mut buf).await?;
```

---

## 2 Unix Domain Socket：进程间通信

### 2.1 UnixStream：面向连接的 Unix socket

源码：`tokio/src/net/unix/stream.rs:43`

```rust
pub struct UnixStream {
    io: PollEvented<mio::net::UnixStream>,
}
```

与 `TcpStream` 完全相同的结构，只是底层是 Unix domain socket（`AF_UNIX`）而非 TCP socket（`AF_INET`）。

**Unix socket 的优势**：
- 无网络协议栈开销（无 TCP/IP 头部）
- 支持传递文件描述符（`SCM_RIGHTS`）
- 支持传递进程凭证（`SCM_CREDENTIALS`）
- 延迟更低（约 1-2μs vs TCP 的 10-50μs）

### 2.2 UnixStream::pair()：创建连接的 socket 对

```rust
let (stream_a, stream_b) = UnixStream::pair()?;
// = socketpair(AF_UNIX, SOCK_STREAM|SOCK_NONBLOCK|SOCK_CLOEXEC, 0, fds)
```

`pair()` 创建两个已连接的 Unix socket，无需 bind/listen/accept，适用于父子进程通信。

### 2.3 UnixListener：Unix socket 服务器

```mermaid
graph TD
    Bind["UnixListener::bind('/tmp/app.sock')"] --> Socket["socket(AF_UNIX, SOCK_STREAM|SOCK_NONBLOCK|SOCK_CLOEXEC, 0)"]
    Socket --> Bind2["bind(fd, {AF_UNIX, '/tmp/app.sock'})"]
    Bind2 --> Listen["listen(fd, 1024)"]
    Listen --> EpollAdd["epoll_ctl(ADD, fd, EPOLLIN|EPOLLET)"]
    EpollAdd --> RetListener["返回 UnixListener"]
```

### 2.4 UnixDatagram：无连接 Unix socket

```rust
// 服务端
let server = UnixDatagram::bind("/tmp/server.sock")?;
let (n, addr) = server.recv_from(&mut buf).await?;

// 客户端
let client = UnixDatagram::unbound()?;
client.send_to(data, "/tmp/server.sock").await?;
```

---

## 3 数据结构对比

```mermaid
graph TD
    subgraph COMPARISON["各种 Socket 对比"]
        TCP["TcpStream\n  PollEvented(mio::TcpStream)\n  AF_INET, SOCK_STREAM\n  面向连接，可靠，有序"]
        UDP["UdpSocket\n  PollEvented(mio::UdpSocket)\n  AF_INET, SOCK_DGRAM\n  无连接，不可靠，无序"]
        UNIX_S["UnixStream\n  PollEvented(mio::UnixStream)\n  AF_UNIX, SOCK_STREAM\n  面向连接，可靠，有序\n  仅本机"]
        UNIX_D["UnixDatagram\n  PollEvented(mio::UnixDatagram)\n  AF_UNIX, SOCK_DGRAM\n  无连接，不可靠\n  仅本机"]
        TCP --> UDP --> UNIX_S --> UNIX_D
    end
```

| 特性 | TcpStream | UdpSocket | UnixStream | UnixDatagram |
|------|-----------|-----------|------------|--------------|
| 协议族 | AF_INET | AF_INET | AF_UNIX | AF_UNIX |
| 类型 | SOCK_STREAM | SOCK_DGRAM | SOCK_STREAM | SOCK_DGRAM |
| 连接 | 需要 | 可选 | 需要 | 不需要 |
| 可靠性 | ✅ | ❌ | ✅ | ❌ |
| 跨机器 | ✅ | ✅ | ❌ | ❌ |
| fd 传递 | ❌ | ❌ | ✅ | ✅ |
| 延迟 | 中 | 低 | 极低 | 极低 |

---

## 4 1000 任务场景：UDP 服务器

```rust
// UDP Echo Server：接收数据并原路返回
let socket = Arc::new(UdpSocket::bind("0.0.0.0:8080").await?);

for _ in 0..1000 {
    let socket = socket.clone();
    tokio::spawn(async move {
        let mut buf = vec![0u8; 1024];
        loop {
            let (n, addr) = socket.recv_from(&mut buf).await.unwrap();
            socket.send_to(&buf[..n], addr).await.unwrap();
        }
    });
}
```

**注意**：UDP socket 可以被多个任务共享（`Arc<UdpSocket>`），但同一时刻只有一个任务能成功 `recv_from`（内核只会将数据报交给一个接收者）。

### 4.1 UDP 的 epoll 行为

```
UDP socket 的 epoll 事件：
  EPOLLIN:  有数据报可读（recvfrom 不会 WouldBlock）
  EPOLLOUT: 发送缓冲区有空间（sendto 不会 WouldBlock）

与 TCP 的区别：
  TCP: EPOLLIN 表示有数据可读（可能是部分数据）
  UDP: EPOLLIN 表示有完整数据报可读（原子性）

  TCP: 可能需要多次 read() 才能读完一条消息
  UDP: 一次 recvfrom() 读取一个完整数据报
```

---

## 5 Unix socket 的文件描述符传递

Unix socket 的独特功能：通过 `SCM_RIGHTS` 辅助消息传递文件描述符。

```rust
// 发送端：传递 fd
use std::os::unix::io::AsRawFd;
use nix::sys::socket::{sendmsg, ControlMessage, MsgFlags};

let fds = [file.as_raw_fd()];
let cmsg = ControlMessage::ScmRights(&fds);
sendmsg(socket.as_raw_fd(), &iov, &[cmsg], MsgFlags::empty(), None)?;

// 接收端：接收 fd
// 接收到的 fd 是一个新的文件描述符，指向同一个文件
```

**应用场景**：
- 进程间传递已打开的文件
- 传递已建立的网络连接（零停机重启）
- 传递 epoll fd（共享事件循环）

---

## 6 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `UdpSocket` 结构体 | `net/udp.rs:122` |
| `UdpSocket::bind` | `net/udp.rs:150` |
| `UdpSocket::send_to` | `net/udp.rs:1185` |
| `UdpSocket::recv_from` | `net/udp.rs:1326` |
| `UdpSocket::try_send_to` | `net/udp.rs:1272` |
| `UdpSocket::try_recv_from` | `net/udp.rs:1442` |
| `UnixStream` 结构体 | `net/unix/stream.rs:43` |
| `UnixStream::connect` | `net/unix/stream.rs:72` |
| `UnixStream::pair` | `net/unix/stream.rs:885` |
| `UnixListener` | `net/unix/listener.rs` |
| `UnixDatagram` | `net/unix/datagram/` |
