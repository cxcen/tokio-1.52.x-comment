use std::io;
use std::mem::MaybeUninit;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt};

/// 从 `AsyncRead` 中读取数据，直接填充到一个 `Arc<[u8]>` 中。
///
/// 该函数会一次性分配长度为 `len` 的「未初始化」`Arc` 切片，然后直接读入这块
/// 内存，读满后再把它的类型从 `[MaybeUninit<u8>]` 重解释为 `[u8]`。相比先读到
/// `Vec` 再 `Arc::from(vec)` 的写法，这里避免了第二次分配与一次整块拷贝：从头
/// 到尾只有一块堆内存，最终直接作为 `Arc` 的载荷返回。
///
/// 语义要点：
/// - 必须**精确读满** `len` 个字节。若底层 reader 在读够之前返回 EOF
///   （即某次读取返回 0），函数返回 [`io::ErrorKind::UnexpectedEof`]
///   （错误信息 `"early eof"`）。
/// - 内部使用 `read_buf` 循环推进；每次只把已读到的部分从缓冲区前沿削掉，
///   直到剩余待填充区间为空。
/// - reader 在函数内被 `tokio::pin!` 固定，因此调用方传入按值的 `R` 即可，
///   无需自己满足 `Unpin`。
///
/// 这里没有直接用 `Arc::new_uninit_slice` 是因为该 API 需要较高的 MSRV；
/// 当前实现用 `MaybeUninit::uninit()` 逐元素 `collect` 出等价的未初始化切片，
/// 编译产物与之相同。
///
/// # Example
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
/// use tokio_util::io::read_exact_arc;
///
/// let read = tokio::io::repeat(42);
///
/// let arc = read_exact_arc(read, 4).await?;
///
/// assert_eq!(&arc[..], &[42; 4]);
/// # Ok(())
/// # }
/// ```
pub async fn read_exact_arc<R: AsyncRead>(read: R, len: usize) -> io::Result<Arc<[u8]>> {
    tokio::pin!(read);
    // TODO(MSRV 1.82): When bumping MSRV, switch to `Arc::new_uninit_slice(len)`. The following is
    // equivalent, and generates the same assembly, but works without requiring MSRV 1.82.
    let arc: Arc<[MaybeUninit<u8>]> = (0..len).map(|_| MaybeUninit::uninit()).collect();
    // TODO(MSRV future): Use `Arc::get_mut_unchecked` once it's stabilized.
    // 安全性：此刻我们是这个 `Arc` 的唯一所有者（刚刚创建、引用计数为 1，且未对外
    // 暴露任何克隆），因此可以安全地拿到一份独占的 `&mut [MaybeUninit<u8>]`。整个
    // 写入循环期间 `arc` 始终存活，保证这块内存有效；循环结束前不会再产生别名引用。
    let mut buf = unsafe { &mut *(Arc::as_ptr(&arc) as *mut [MaybeUninit<u8>]) };
    while !buf.is_empty() {
        if read.read_buf(&mut buf).await? == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "early eof"));
        }
    }
    // TODO(MSRV 1.82): When bumping MSRV, switch to `arc.assume_init()`. The following is
    // equivalent, and generates the same assembly, but works without requiring MSRV 1.82.
    // 安全性：这一步把载荷类型从 `[MaybeUninit<u8>]` 改写为 `[u8]`。上面的循环已经把
    // 全部 `len` 个字节写满并初始化，因此「假定已初始化」是成立的；内存布局完全一致，
    // 重解释指针类型不会改变所有权或对齐。
    Ok(unsafe { Arc::from_raw(Arc::into_raw(arc) as *const [u8]) })
}
