use crate::fs::OpenOptions;
use crate::runtime::driver::op::Op;

use std::io;
use std::io::ErrorKind;
use std::os::fd::OwnedFd;
use std::path::Path;

// 该读取策略参考 Rust 标准库 1.90.0 的 `read_to_end` 增长算法。
// 参考：https://doc.rust-lang.org/1.90.0/src/std/io/mod.rs.html#409
const PROBE_SIZE: usize = 32;
const PROBE_SIZE_U32: u32 = PROBE_SIZE as u32;

// 单次 io-uring 提交允许读取的最大字节数。
// 安全性：该值必须不大于 `u32::MAX`，否则后续转换为 `u32` 时不再安全。
// 当前限制为每次最多读取 64 MiB，避免一次提交占用过大的备用容量。
const MAX_READ_SIZE: usize = 64 * 1024 * 1024;

pub(crate) async fn read_uring(path: &Path) -> io::Result<Vec<u8>> {
    let file = OpenOptions::new().read(true).open(path).await?;

    // TODO：未来可以使用 io-uring 获取元数据，避免这里回退到阻塞元数据查询路径。
    let size_hint: Option<usize> = file.metadata().await.map(|m| m.len() as usize).ok();

    let fd: OwnedFd = file
        .try_into_std()
        .expect("unexpected in-flight operation detected")
        .into();

    let mut buf = Vec::new();

    if let Some(size_hint) = size_hint {
        buf.try_reserve(size_hint)?;
    }

    read_to_end_uring(fd, buf).await
}

async fn read_to_end_uring(mut fd: OwnedFd, mut buf: Vec<u8>) -> io::Result<Vec<u8>> {
    let mut offset = 0;
    let start_cap = buf.capacity();

    loop {
        if buf.len() == buf.capacity() && buf.capacity() == start_cap && buf.len() >= PROBE_SIZE {
            // 当前容量可能刚好等于文件大小。先把尾部一小段移入探测缓冲区，再读取同样
            // 大小的新数据：如果返回 EOF，就避免了一次不必要的扩容；如果不是 EOF，
            // 再把探测缓冲区插回主缓冲区，让主缓冲区按正常路径增长。
            let (r_fd, r_buf, is_eof) = small_probe_read(fd, buf, &mut offset).await?;

            if is_eof {
                return Ok(r_buf);
            }

            buf = r_buf;
            fd = r_fd;
        }

        // `buf` 已满，需要为下一次读取预留更多备用容量。
        if buf.len() == buf.capacity() {
            buf.try_reserve(PROBE_SIZE)?;
        }

        // 选择本轮要暴露给 io-uring 的备用容量，避免一次提交超过上限。
        let buf_len = usize::min(buf.spare_capacity_mut().len(), MAX_READ_SIZE);

        // `buf_len` 不会超过 `u32::MAX`，因为上方已经用 `MAX_READ_SIZE` 限制过。
        let read_len = u32::try_from(buf_len).expect("buf_len must always fit in u32");

        // 将数据直接读取到 `Vec` 的备用容量中，完成后由 io-uring 操作负责设置已填充长度。
        let (r_fd, r_buf, is_eof) = op_read(fd, buf, &mut offset, read_len).await?;

        if is_eof {
            return Ok(r_buf);
        }

        fd = r_fd;
        buf = r_buf;
    }
}

async fn small_probe_read(
    fd: OwnedFd,
    mut buf: Vec<u8>,
    offset: &mut u64,
) -> io::Result<(OwnedFd, Vec<u8>, bool)> {
    let read_len = PROBE_SIZE_U32;

    let mut temp_arr = [0; PROBE_SIZE];
    // 只有缓冲区长度至少为 `PROBE_SIZE` 时才会调用本函数。
    let back_bytes_len = buf.len() - PROBE_SIZE;

    temp_arr.copy_from_slice(&buf[back_bytes_len..]);

    // 临时缩短缓冲区长度，把尾部空间变成可重新填充的备用容量；原尾部字节已经复制到
    // `temp_arr`，后续会按原位置插回。
    buf.truncate(back_bytes_len);

    let (r_fd, mut r_buf, is_eof) = op_read(fd, buf, offset, read_len).await?;
    // 如果本次读取因为容量刚好匹配而返回 0，`try_reserve` 通常不会实际分配；如果读到
    // 新数据，它会确保插回探测字节时仍有足够容量。
    r_buf.try_reserve(PROBE_SIZE)?;
    r_buf.splice(back_bytes_len..back_bytes_len, temp_arr);

    Ok((r_fd, r_buf, is_eof))
}

// 执行一次指定长度的读取，并返回读取后的文件描述符和缓冲区。
//
// 返回值中的布尔值表示本次读取是否到达 EOF；遇到 `Interrupted` 时会保留所有权并重试。
async fn op_read(
    mut fd: OwnedFd,
    mut buf: Vec<u8>,
    offset: &mut u64,
    read_len: u32,
) -> io::Result<(OwnedFd, Vec<u8>, bool)> {
    loop {
        let (res, r_fd, r_buf) = Op::read_at(fd, buf, read_len as usize, *offset).await;

        match res {
            Err(e) if e.kind() == ErrorKind::Interrupted => {
                buf = r_buf;
                fd = r_fd;
            }
            Err(e) => return Err(e),
            Ok(size_read) => {
                *offset += size_read as u64;

                return Ok((r_fd, r_buf, size_read == 0));
            }
        }
    }
}
