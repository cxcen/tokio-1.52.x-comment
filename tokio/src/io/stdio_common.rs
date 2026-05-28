//! stdout 和 stderr 共享的内部工具。
use crate::io::AsyncWrite;
use std::pin::Pin;
use std::task::{Context, Poll};
/// # Windows
///
/// [`AsyncWrite`] 适配器：当缓冲区看起来是 UTF-8 文本时，找到最后一个完整字符边界，
/// 避免把不完整字符写给 Windows stdio；如果缓冲区不像 UTF-8，则只按
/// `DEFAULT_MAX_BUF_SIZE` 截断。
///
/// 因此，被包装的 writer 在文本路径下总能收到格式完整的 UTF-8 字节序列。
///
/// # 其它平台
///
/// 非 Windows 平台不需要该修正，数据会原样传给 `inner`。
#[derive(Debug)]
pub(crate) struct SplitByUtf8BoundaryIfWindows<W> {
    inner: W,
}

impl<W> SplitByUtf8BoundaryIfWindows<W> {
    pub(crate) fn new(inner: W) -> Self {
        Self { inner }
    }
}

// Unicode 标准规定一个码点最多使用 4 个字节。
const MAX_BYTES_PER_CHAR: usize = 4;

// 用于判断“看起来像文本”的采样倍数；值越大，误判二进制数据的概率越低。
const MAGIC_CONST: usize = 8;

impl<W> crate::io::AsyncWrite for SplitByUtf8BoundaryIfWindows<W>
where
    W: AsyncWrite + Unpin,
{
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        mut buf: &[u8],
    ) -> Poll<Result<usize, std::io::Error>> {
        // 用闭包统一调用内部 writer，避免多个分支重复写转发代码。
        let mut call_inner = move |buf| Pin::new(&mut self.inner).poll_write(cx, buf);

        // 1. 只有 Windows stdio 会受到非完整 UTF-8 片段影响；测试构建也进入该路径，
        //    方便覆盖下面的边界处理。`AsyncWrite` 允许实现自行缩短写入缓冲区，
        //    因此测试中的额外缩短不会破坏正确性。
        // 2. 缓冲区较小时不会被截断，文本/二进制性质不会因为本适配器发生变化，
        //    也不需要额外修正字符边界。
        if cfg!(not(any(target_os = "windows", test)))
            || buf.len() <= crate::io::blocking::DEFAULT_MAX_BUF_SIZE
        {
            return call_inner(buf);
        }

        buf = &buf[..crate::io::blocking::DEFAULT_MAX_BUF_SIZE];

        // 截断到默认上限后有两种情况：
        // - 如果输入是二进制数据，不应继续收缩，否则会造成额外性能损失。
        // - 如果输入是文本数据，必须去掉尾部不完整字符，避免 Windows stdio 收到非法 UTF-8。
        //
        // 因此下面的检测允许少量假阳性：只检查前 `MAX_BYTES_PER_CHAR * MAGIC_CONST` 字节。
        // 如果这段前缀是完整或仅尾部不完整的 UTF-8，就认为整段输入很可能是文本。

        let have_to_fix_up = match std::str::from_utf8(&buf[..MAX_BYTES_PER_CHAR * MAGIC_CONST]) {
            Ok(_) => true,
            Err(err) => {
                let incomplete_bytes = MAX_BYTES_PER_CHAR * MAGIC_CONST - err.valid_up_to();
                incomplete_bytes < MAX_BYTES_PER_CHAR
            }
        };

        if have_to_fix_up {
            // 尾部可能包含不完整字符，需要回退到上一个 UTF-8 字符边界。
            // UTF-8 中除首字节外的延续字节都以 0b10 开头，因此可以从尾部反向查找首字节。
            // 参考：https://en.wikipedia.org/wiki/UTF-8#Encoding
            let trailing_incomplete_char_size = buf
                .iter()
                .rev()
                .take(MAX_BYTES_PER_CHAR)
                .position(|byte| *byte < 0b1000_0000 || *byte >= 0b1100_0000)
                .unwrap_or(0)
                + 1;
            buf = &buf[..buf.len() - trailing_incomplete_char_size];
        }

        call_inner(buf)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
#[cfg(not(loom))]
mod tests {
    use crate::io::blocking::DEFAULT_MAX_BUF_SIZE;
    use crate::io::AsyncWriteExt;
    use std::io;
    use std::pin::Pin;
    use std::task::Context;
    use std::task::Poll;

    struct TextMockWriter;

    impl crate::io::AsyncWrite for TextMockWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<Result<usize, io::Error>> {
            assert!(buf.len() <= DEFAULT_MAX_BUF_SIZE);
            assert!(std::str::from_utf8(buf).is_ok());
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), io::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    struct LoggingMockWriter {
        write_history: Vec<usize>,
    }

    impl LoggingMockWriter {
        fn new() -> Self {
            LoggingMockWriter {
                write_history: Vec::new(),
            }
        }
    }

    impl crate::io::AsyncWrite for LoggingMockWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<Result<usize, io::Error>> {
            assert!(buf.len() <= DEFAULT_MAX_BUF_SIZE);
            self.write_history.push(buf.len());
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), io::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    #[test]
    #[cfg_attr(miri, ignore)] // 在 Miri 下耗时很长，跳过该压力路径。
    fn test_splitter() {
        let data = str::repeat("█", DEFAULT_MAX_BUF_SIZE);
        let mut wr = super::SplitByUtf8BoundaryIfWindows::new(TextMockWriter);
        let fut = async move {
            wr.write_all(data.as_bytes()).await.unwrap();
        };
        crate::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(fut);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // 在 Miri 下耗时很长，跳过该压力路径。
    fn test_pseudo_text() {
        // 写入一段以文本开头的二进制数据，验证这种边界情况下缓冲区不会被过度缩短。
        let checked_count = super::MAGIC_CONST * super::MAX_BYTES_PER_CHAR;
        let mut data: Vec<u8> = str::repeat("a", checked_count).into();
        data.extend(std::iter::repeat(0b1010_1010).take(DEFAULT_MAX_BUF_SIZE - checked_count + 1));
        let mut writer = LoggingMockWriter::new();
        let mut splitter = super::SplitByUtf8BoundaryIfWindows::new(&mut writer);
        crate::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(async {
                splitter.write_all(&data).await.unwrap();
            });
        // 最多允许两次写入：第一次被截断，第二次写完剩余数据。
        assert!(writer.write_history.len() <= 2);
        // 所有输入字节最终都必须被写出。
        assert_eq!(
            writer.write_history.iter().copied().sum::<usize>(),
            data.len()
        );
        // 第一次写入最多只能缩短 `MAX_BYTES_PER_CHAR + 1` 字节：
        // 一个字节来自超出 `DEFAULT_MAX_BUF_SIZE` 的边界，另外最多一个 UTF-8 码点来自字符边界修正。
        assert!(data.len() - writer.write_history[0] <= super::MAX_BYTES_PER_CHAR + 1);
    }
}
