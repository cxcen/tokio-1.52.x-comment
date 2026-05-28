use crate::io::{AsyncBufRead, AsyncRead, ReadBuf};

use pin_project_lite::pin_project;
use std::convert::TryFrom;
use std::pin::Pin;
use std::task::{ready, Context, Poll};
use std::{cmp, io};

pin_project! {
    /// [`take`](super::AsyncReadExt::take) 方法返回的限量读取适配器。
    ///
    /// 该适配器在内部维护剩余可读字节数；达到限制后，即使底层读取端仍有数据，
    /// 也会向调用方表现为 EOF。
    #[derive(Debug)]
    #[must_use = "streams do nothing unless you `.await` or poll them"]
    #[cfg_attr(docsrs, doc(cfg(feature = "io-util")))]
    pub struct Take<R> {
        #[pin]
        inner: R,
        // 末尾下划线用于避免和 `limit` 方法同名。
        limit_: u64,
    }
}

pub(super) fn take<R: AsyncRead>(inner: R, limit: u64) -> Take<R> {
    Take {
        inner,
        limit_: limit,
    }
}

impl<R: AsyncRead> Take<R> {
    /// 返回该实例在表现为 EOF 之前还允许读取的剩余字节数。
    ///
    /// # 注意
    ///
    /// 如果底层 [`AsyncRead`] 提前到达 EOF，则实际读取字节数可能少于这里返回的限制。
    pub fn limit(&self) -> u64 {
        self.limit_
    }

    /// 设置该实例在表现为 EOF 之前还允许读取的字节数。
    ///
    /// 这等价于用当前底层读取端重新构造一个 `Take`：之前已经读取多少字节、
    /// 旧限制是多少，都不会参与新限制的计算。
    pub fn set_limit(&mut self, limit: u64) {
        self.limit_ = limit;
    }

    /// 获取底层读取端的共享引用。
    pub fn get_ref(&self) -> &R {
        &self.inner
    }

    /// 获取底层读取端的可变引用。
    ///
    /// 修改底层读取端的内部 I/O 状态时需要谨慎：外部读取或 seek 可能让 `Take`
    /// 的剩余字节数与真实流位置不再匹配。
    pub fn get_mut(&mut self) -> &mut R {
        &mut self.inner
    }

    /// 获取底层读取端的固定可变引用。
    ///
    /// 修改底层读取端的内部 I/O 状态时需要谨慎：外部读取或 seek 可能让 `Take`
    /// 的剩余字节数与真实流位置不再匹配。
    pub fn get_pin_mut(self: Pin<&mut Self>) -> Pin<&mut R> {
        self.project().inner
    }

    /// 消费该 `Take`，返回被包装的读取端。
    pub fn into_inner(self) -> R {
        self.inner
    }
}

impl<R: AsyncRead> AsyncRead for Take<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<Result<(), io::Error>> {
        if self.limit_ == 0 {
            return Poll::Ready(Ok(()));
        }

        let me = self.project();
        let mut b = buf.take(usize::try_from(*me.limit_).unwrap_or(usize::MAX));

        let buf_ptr = b.filled().as_ptr();
        ready!(me.inner.poll_read(cx, &mut b))?;
        assert_eq!(b.filled().as_ptr(), buf_ptr);

        let n = b.filled().len();

        // `buf.take` 只更新临时 ReadBuf；这里把实际读取结果同步回原始 ReadBuf。
        unsafe {
            buf.assume_init(n);
        }
        buf.advance(n);
        *me.limit_ -= n as u64;
        Poll::Ready(Ok(()))
    }
}

impl<R: AsyncBufRead> AsyncBufRead for Take<R> {
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        let me = self.project();

        // 限制耗尽后直接返回 EOF，不再轮询底层读取端；底层读取端此时可能仍会阻塞。
        if *me.limit_ == 0 {
            return Poll::Ready(Ok(&[]));
        }

        let buf = ready!(me.inner.poll_fill_buf(cx)?);
        let cap = cmp::min(buf.len() as u64, *me.limit_) as usize;
        Poll::Ready(Ok(&buf[..cap]))
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        let me = self.project();
        // 消费量不能超过剩余额度，避免调用方传入过大值反向增加限制。
        let amt = cmp::min(amt as u64, *me.limit_) as usize;
        *me.limit_ -= amt as u64;
        me.inner.consume(amt);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assert_unpin() {
        crate::is_unpin::<Take<()>>();
    }
}
