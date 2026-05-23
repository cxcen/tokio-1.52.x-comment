# 15 大量任务调度流程 — 36 tokio::io 工具集

> 系列：Tokio 多线程调度器深度追踪（v1.52.x）
> 本篇深入分析 `tokio::io` 的核心工具：`BufReader`（缓冲读取）、`io::copy`（零拷贝数据转发）、`io::split`（读写分离）、`Lines`（按行读取），以及 1000 任务场景下的典型用法。

---

## 1 BufReader：减少系统调用次数

### 1.1 数据结构

源码：`tokio/src/io/util/buf_reader.rs:27-34`

```rust
pub struct BufReader<R> {
    inner: R,           // 底层 AsyncRead
    buf: Box<[u8]>,     // 内部缓冲区（默认 8 KB）
    pos: usize,         // 当前读取位置
    cap: usize,         // 缓冲区有效数据长度
    seek_state: SeekState,
}
```

### 1.2 poll_fill_buf：填充缓冲区

```mermaid
graph TD
    PFB["BufReader::poll_fill_buf(cx)"] --> CheckBuf{"pos < cap?\n(缓冲区有未读数据)"}
    CheckBuf -->|"是（快速路径）"| RetBuf["返回 &buf[pos..cap]\n无系统调用"]
    CheckBuf -->|"否（缓冲区空）"| ResetPos["pos = 0, cap = 0"]
    ResetPos --> PollInner["inner.poll_read(cx, &mut buf)\n从底层读取数据填充缓冲区"]
    PollInner -->|"Pending"| RetPending["返回 Poll::Pending"]
    PollInner -->|"Ready(n)"| UpdateCap["cap = n\n返回 &buf[0..n]"]
```

### 1.3 性能优势

```
不使用 BufReader（每次 read 一行）：
  1000 行 × 每行 50 字节 = 1000 次 read() 系统调用
  每次 read() 约 1μs → 总计 1ms

使用 BufReader（8KB 缓冲区）：
  1000 行 × 50 字节 = 50KB
  50KB / 8KB = 7 次 read() 系统调用
  7 × 1μs = 7μs → 减少 143 倍系统调用
```

---

## 2 io::copy：高效数据转发

### 2.1 CopyBuffer 结构

源码：`tokio/src/io/util/copy.rs:9-30`

```rust
pub(super) struct CopyBuffer {
    read_done: bool,
    need_flush: bool,
    pos: usize,
    cap: usize,
    amt: u64,
    buf: Box<[u8]>,  // 默认 8 KB
}
```

### 2.2 poll_copy：核心循环

```mermaid
graph TD
    PC["CopyBuffer::poll_copy(reader, writer, cx)"] --> Loop["loop"]
    Loop --> CheckReadDone{"read_done?"}
    CheckReadDone -->|"是"| CheckFlush{"need_flush?"}
    CheckFlush -->|"是"| Flush["writer.poll_flush(cx)"]
    Flush -->|"Ready"| RetAmt["返回 Poll::Ready(amt)"]
    Flush -->|"Pending"| RetPending["返回 Poll::Pending"]
    CheckFlush -->|"否"| RetAmt

    CheckReadDone -->|"否"| CheckBufFull{"cap < buf.len()?"}
    CheckBufFull -->|"是（缓冲区未满）"| PollRead["reader.poll_read(cx, &mut buf[cap..])\n读取数据到缓冲区"]
    PollRead -->|"Pending"| CheckWrite{"pos < cap?\n(有数据待写)"}
    PollRead -->|"Ready(0)"| SetReadDone["read_done = true"]
    PollRead -->|"Ready(n)"| UpdateCap["cap += n"]

    CheckBufFull -->|"否（缓冲区满）"| CheckWrite
    CheckWrite -->|"是"| PollWrite["writer.poll_write(cx, &buf[pos..cap])\n写入数据"]
    PollWrite -->|"Pending"| RetPending
    PollWrite -->|"Ready(n)"| UpdatePos["pos += n\namt += n\nneed_flush = true"]
    UpdatePos --> Loop
    CheckWrite -->|"否"| Loop
    SetReadDone --> Loop
    UpdateCap --> Loop
```

### 2.3 典型用法：TCP 代理

```rust
// 将 client 的数据转发到 server
let (mut client_read, mut client_write) = client.split();
let (mut server_read, mut server_write) = server.split();

tokio::try_join!(
    tokio::io::copy(&mut client_read, &mut server_write),
    tokio::io::copy(&mut server_read, &mut client_write),
)?;
```

---

## 3 io::split：读写分离

### 3.1 两种 split 方式

```mermaid
graph TD
    subgraph BORROW_SPLIT["借用 split（tokio::io::split）"]
        BS1["split(stream) → (ReadHalf, WriteHalf)"]
        BS2["内部: Arc(Mutex(stream))"]
        BS3["读写操作需要获取 Mutex 锁"]
        BS4["适用：需要在同一任务中读写"]
        BS1 --> BS2 --> BS3 --> BS4
    end

    subgraph OWNED_SPLIT["所有权 split（TcpStream::into_split）"]
        OS1["stream.into_split() → (OwnedReadHalf, OwnedWriteHalf)"]
        OS2["内部: Arc(TcpStream)（无 Mutex）"]
        OS3["读写操作直接访问 TcpStream\n（TcpStream 内部已有 ScheduledIo 同步）"]
        OS4["适用：读写在不同任务中并发执行"]
        OS1 --> OS2 --> OS3 --> OS4
    end
```

### 3.2 借用 split 的实现

源码：`tokio/src/io/split.rs:32-50`

```rust
pub fn split<T>(stream: T) -> (ReadHalf<T>, WriteHalf<T>)
where T: AsyncRead + AsyncWrite
{
    let inner = Arc::new(Inner {
        stream: Mutex::new(stream),  // 用 Mutex 保护共享访问
        is_write_vectored: stream.is_write_vectored(),
    });

    let rd = ReadHalf { inner: inner.clone() };
    let wr = WriteHalf { inner };
    (rd, wr)
}
```

**ReadHalf::poll_read 的实现**：

```rust
fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>)
    -> Poll<io::Result<()>>
{
    self.inner.with_lock(|stream| stream.poll_read(cx, buf))
    // with_lock = Mutex::lock() + 执行 + 释放锁
}
```

**为什么需要 Mutex？**

`ReadHalf` 和 `WriteHalf` 共享同一个 `stream`，若同时 poll，需要 Mutex 保证互斥访问。但实际上 `TcpStream` 的读写是独立的（不同的 fd 操作），这个 Mutex 是不必要的开销。

### 3.3 所有权 split（TcpStream::into_split）

`TcpStream::into_split` 返回 `OwnedReadHalf` 和 `OwnedWriteHalf`，内部共享 `Arc<TcpStream>`，无 Mutex：

```rust
// net/tcp/stream.rs
pub fn into_split(self) -> (OwnedReadHalf, OwnedWriteHalf) {
    split_owned(self)
}

// net/tcp/split_owned.rs
pub(crate) fn split_owned(stream: TcpStream) -> (OwnedReadHalf, OwnedWriteHalf) {
    let stream = Arc::new(stream);
    let rd = OwnedReadHalf { inner: Arc::clone(&stream) };
    let wr = OwnedWriteHalf { inner: stream, shutdown_on_drop: true };
    (rd, wr)
}
```

`OwnedReadHalf::poll_read` 直接调用 `TcpStream::poll_read_priv`，无锁。

---

## 4 Lines：按行读取

### 4.1 数据结构

源码：`tokio/src/io/util/lines.rs:23-31`

```rust
pub struct Lines<R> {
    reader: R,
    buf: String,
    bytes: Vec<u8>,
    read: usize,
}
```

### 4.2 next_line 流程

```mermaid
graph TD
    NL["Lines::next_line()"] --> PollReadLine["poll_read_line(cx, &mut buf)"]
    PollReadLine --> ReadUntil["read_until(cx, b'\\n', &mut bytes)"]
    ReadUntil --> PollFillBuf["reader.poll_fill_buf(cx)\n读取数据到内部缓冲区"]
    PollFillBuf -->|"Pending"| RetPending["返回 Poll::Pending"]
    PollFillBuf -->|"Ready(data)"| FindNewline{"data 中有 '\\n'?"}
    FindNewline -->|"是"| CopyToBytes["将 '\\n' 之前的数据复制到 bytes\nconsume(n)\n返回 Poll::Ready(n)"]
    FindNewline -->|"否"| CopyAll["将所有数据复制到 bytes\nconsume(data.len())\n继续 loop"]
    CopyToBytes --> DecodeUtf8["String::from_utf8(bytes)\n返回 Poll::Ready(Some(line))"]
```

### 4.3 典型用法：逐行处理 1000 行数据

```rust
use tokio::io::{AsyncBufReadExt, BufReader};

let stream = TcpStream::connect("server:8080").await?;
let reader = BufReader::new(stream);
let mut lines = reader.lines();

while let Some(line) = lines.next_line().await? {
    process_line(line);
}
```

---

## 5 AsyncReadExt / AsyncWriteExt：扩展方法

`AsyncReadExt` 和 `AsyncWriteExt` 是 trait，为所有实现 `AsyncRead`/`AsyncWrite` 的类型提供便捷方法：

```mermaid
graph TD
    subgraph READ_EXT["AsyncReadExt 方法"]
        RE1["read(&mut buf)\n读取任意数量字节"]
        RE2["read_exact(&mut buf)\n读取精确数量字节（循环直到填满）"]
        RE3["read_to_end(&mut buf)\n读取直到 EOF"]
        RE4["read_to_string(&mut s)\n读取直到 EOF，解码为 UTF-8"]
        RE5["read_buf(&mut buf)\n读取到 BufMut（零拷贝）"]
        RE1 --> RE2 --> RE3 --> RE4 --> RE5
    end

    subgraph WRITE_EXT["AsyncWriteExt 方法"]
        WE1["write(&buf)\n写入任意数量字节"]
        WE2["write_all(&buf)\n写入所有字节（循环直到完成）"]
        WE3["write_vectored(&bufs)\n向量写入"]
        WE4["flush()\n刷新缓冲区"]
        WE5["shutdown()\n关闭写端（发送 FIN）"]
        WE1 --> WE2 --> WE3 --> WE4 --> WE5
    end
```

### read_exact 的实现

```rust
// 循环读取直到 buf 填满
async fn read_exact<R: AsyncRead>(reader: &mut R, buf: &mut [u8]) -> io::Result<usize> {
    let mut read = 0;
    while read < buf.len() {
        let n = reader.read(&mut buf[read..]).await?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "failed to fill whole buffer",
            ));
        }
        read += n;
    }
    Ok(read)
}
```

---

## 6 copy_bidirectional：双向数据转发

源码：`tokio/src/io/util/copy_bidirectional.rs`

```rust
pub async fn copy_bidirectional<A, B>(a: &mut A, b: &mut B)
    -> io::Result<(u64, u64)>
where A: AsyncRead + AsyncWrite + Unpin,
      B: AsyncRead + AsyncWrite + Unpin,
{
    CopyBidirectional {
        a,
        b,
        a_to_b: CopyBuffer::new(DEFAULT_BUF_SIZE),
        b_to_a: CopyBuffer::new(DEFAULT_BUF_SIZE),
        a_to_b_count: 0,
        b_to_a_count: 0,
        a_to_b_state: TransferState::Running,
        b_to_a_state: TransferState::Running,
    }.await
}
```

**双向转发的 poll 逻辑**：

```mermaid
graph TD
    CBD["CopyBidirectional::poll(cx)"] --> PollAtoB["a_to_b.poll_copy(a, b, cx)\n从 a 读，写到 b"]
    PollAtoB --> PollBtoA["b_to_a.poll_copy(b, a, cx)\n从 b 读，写到 a"]
    PollBtoA --> CheckDone{"两个方向都完成?"}
    CheckDone -->|"是"| RetCounts["返回 (a_to_b_count, b_to_a_count)"]
    CheckDone -->|"否"| RetPending2["返回 Poll::Pending"]
```

---

## 7 1000 任务场景：io::copy 代理服务器

```rust
// 简单的 TCP 代理：将 client 流量转发到 backend
async fn proxy(client: TcpStream, backend_addr: SocketAddr) {
    let backend = TcpStream::connect(backend_addr).await.unwrap();

    let (mut cr, mut cw) = client.into_split();
    let (mut br, mut bw) = backend.into_split();

    tokio::try_join!(
        tokio::io::copy(&mut cr, &mut bw),  // client → backend
        tokio::io::copy(&mut br, &mut cw),  // backend → client
    ).unwrap();
}

// 1000 个并发代理连接
for _ in 0..1000 {
    let (client, _) = listener.accept().await.unwrap();
    tokio::spawn(proxy(client, backend_addr));
}
```

**每个代理连接的内存占用**：

```
OwnedReadHalf(client):  Arc<TcpStream> = 8 字节
OwnedWriteHalf(client): Arc<TcpStream> = 8 字节
OwnedReadHalf(backend): Arc<TcpStream> = 8 字节
OwnedWriteHalf(backend): Arc<TcpStream> = 8 字节
CopyBuffer × 2:         2 × 8KB = 16 KB
TcpStream × 2:          2 × 200 字节 = 400 字节

总计：约 16.4 KB/连接
1000 个连接：约 16.4 MB
```

---

## 8 源码位置索引

| 操作 | 源码位置 |
|------|----------|
| `BufReader` 结构体 | `io/util/buf_reader.rs:27-34` |
| `BufReader::poll_fill_buf` | `io/util/buf_reader.rs:123-139` |
| `BufReader::consume` | `io/util/buf_reader.rs:140-145` |
| `CopyBuffer` 结构体 | `io/util/copy.rs:9-30` |
| `CopyBuffer::poll_copy` | `io/util/copy.rs:75-220` |
| `io::copy` | `io/util/copy.rs:221-290` |
| `io::copy_bidirectional` | `io/util/copy_bidirectional.rs` |
| `split` (借用) | `io/split.rs:32-50` |
| `TcpStream::into_split` | `net/tcp/stream.rs:~400` |
| `Lines` 结构体 | `io/util/lines.rs:23-31` |
| `AsyncReadExt` | `io/util/async_read_ext.rs` |
| `AsyncWriteExt` | `io/util/async_write_ext.rs` |
| `DEFAULT_BUF_SIZE = 8192` | `io/util/mod.rs` |
