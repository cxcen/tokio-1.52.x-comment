use std::fmt;
use std::mem::MaybeUninit;

/// 对逐步填充并逐步初始化的字节缓冲区的包装。
///
/// 该类型维护两个游标，可把缓冲区划分为三个区域：
///
/// - 开头已经被逻辑填充的数据区域；
/// - 曾经初始化过、但尚未被逻辑填充的区域；
/// - 尾部可能尚未初始化的区域。
///
/// filled 区域始终保证是 initialized 区域的子集。
///
/// 缓冲区布局可以表示为：
///
/// ```not_rust
/// [             capacity              ]
/// [ filled |         unfilled         ]
/// [    initialized    | uninitialized ]
/// ```
///
/// 对标记为 uninitialized 的区域执行“反初始化”是未定义行为：该区域只是对
/// `ReadBuf` 来说未知是否已初始化；如果其中某些字节实际已经初始化，就必须保持初始化状态。
pub struct ReadBuf<'a> {
    buf: &'a mut [MaybeUninit<u8>],
    filled: usize,
    initialized: usize,
}

impl<'a> ReadBuf<'a> {
    /// 从已经完全初始化的缓冲区创建新的 `ReadBuf`。
    #[inline]
    pub fn new(buf: &'a mut [u8]) -> ReadBuf<'a> {
        let initialized = buf.len();
        let buf = unsafe { slice_to_uninit_mut(buf) };
        ReadBuf {
            buf,
            filled: 0,
            initialized,
        }
    }

    /// 从可能尚未初始化的缓冲区创建新的 `ReadBuf`。
    ///
    /// 内部游标会把整个缓冲区标记为未初始化。如果调用方知道其中一部分已经初始化，
    /// 应使用 `assume_init` 推进 initialized 游标。
    #[inline]
    pub fn uninit(buf: &'a mut [MaybeUninit<u8>]) -> ReadBuf<'a> {
        ReadBuf {
            buf,
            filled: 0,
            initialized: 0,
        }
    }

    /// 返回缓冲区总容量。
    #[inline]
    pub fn capacity(&self) -> usize {
        self.buf.len()
    }

    /// 返回 filled 区域的共享引用。
    #[inline]
    pub fn filled(&self) -> &[u8] {
        let slice = &self.buf[..self.filled];
        // 安全性：`filled` 只会推进到调用方已经写入字节的位置，因此该区域已经初始化。
        unsafe { slice_assume_init(slice) }
    }

    /// 返回 filled 区域的可变引用。
    #[inline]
    pub fn filled_mut(&mut self) -> &mut [u8] {
        let slice = &mut self.buf[..self.filled];
        // 安全性：`filled` 只会推进到调用方已经写入字节的位置，因此该区域已经初始化。
        unsafe { slice_assume_init_mut(slice) }
    }

    /// 基于最多前 `n` 个 unfilled 字节创建一个新的 `ReadBuf`。
    ///
    /// 子 `ReadBuf` 只覆盖当前未填充区域的一部分；调用方在子缓冲区上推进 filled 后，
    /// 仍需要按实际写入量推进外层缓冲区。
    #[inline]
    pub fn take(&mut self, n: usize) -> ReadBuf<'_> {
        let max = std::cmp::min(self.remaining(), n);
        // 安全性：这里不会把 `unfilled_mut` 中任何字节写成 `MaybeUninit::uninit`，
        // 因此不会破坏已经初始化的字节。
        unsafe { ReadBuf::uninit(&mut self.unfilled_mut()[..max]) }
    }

    /// 返回 initialized 区域的共享引用。
    ///
    /// 该区域包含 filled 区域，但还可能包含已经初始化、尚未逻辑填充的字节。
    #[inline]
    pub fn initialized(&self) -> &[u8] {
        let slice = &self.buf[..self.initialized];
        // 安全性：`initialized` 表示调用方曾经保证已经初始化过的前缀长度。
        unsafe { slice_assume_init(slice) }
    }

    /// 返回 initialized 区域的可变引用。
    ///
    /// 该区域包含 filled 区域，但还可能包含已经初始化、尚未逻辑填充的字节。
    #[inline]
    pub fn initialized_mut(&mut self) -> &mut [u8] {
        let slice = &mut self.buf[..self.initialized];
        // 安全性：`initialized` 表示调用方曾经保证已经初始化过的前缀长度。
        unsafe { slice_assume_init_mut(slice) }
    }

    /// 返回整个底层缓冲区的可变引用，但不保证它已经完全初始化。
    ///
    /// `0..self.filled().len()` 是 filled 区域；`0..self.initialized().len()`
    /// 是 initialized 区域，可以转换为 `&mut [u8]`。
    ///
    /// 调用方必须维护这些不变量。例如，如果调用方初始化了部分 uninitialized 区域，
    /// 必须用初始化字节数调用 [`assume_init`](Self::assume_init)。
    ///
    /// # 安全性
    ///
    /// 调用方不得反初始化任何已经初始化过的字节。
    /// 这也包括被 `ReadBuf` 标记为 uninitialized、但实际可能已经初始化的区域。
    #[inline]
    pub unsafe fn inner_mut(&mut self) -> &mut [MaybeUninit<u8>] {
        self.buf
    }

    /// 返回 unfilled 区域的可变引用，但不保证它已经完全初始化。
    ///
    /// # 安全性
    ///
    /// 调用方不得反初始化任何已经初始化过的字节。
    /// 这也包括被 `ReadBuf` 标记为 uninitialized、但实际可能已经初始化的区域。
    #[inline]
    pub unsafe fn unfilled_mut(&mut self) -> &mut [MaybeUninit<u8>] {
        &mut self.buf[self.filled..]
    }

    /// 返回 unfilled 区域的可变引用，并确保它已经完全初始化。
    ///
    /// 因为 `ReadBuf` 会记录 initialized 游标，第一次初始化后，后续调用通常只需返回已有切片。
    #[inline]
    pub fn initialize_unfilled(&mut self) -> &mut [u8] {
        self.initialize_unfilled_to(self.remaining())
    }

    /// 返回 unfilled 区域前 `n` 个字节的可变引用，并确保这些字节已经初始化。
    ///
    /// # 何时 panic
    ///
    /// 如果 `self.remaining()` 小于 `n`，则 panic。
    #[inline]
    #[track_caller]
    pub fn initialize_unfilled_to(&mut self, n: usize) -> &mut [u8] {
        assert!(self.remaining() >= n, "n overflows remaining");

        // 上面的断言保证这里不会越过容量边界。
        let end = self.filled + n;

        if self.initialized < end {
            unsafe {
                self.buf[self.initialized..end]
                    .as_mut_ptr()
                    .write_bytes(0, end - self.initialized);
            }
            self.initialized = end;
        }

        let slice = &mut self.buf[self.filled..end];
        // 安全性：上面已经确保切片末尾之前的字节都初始化成了某个值。
        unsafe { slice_assume_init_mut(slice) }
    }

    /// 返回缓冲区尾部尚未填充的字节数。
    #[inline]
    pub fn remaining(&self) -> usize {
        self.capacity() - self.filled
    }

    /// 清空 filled 区域。
    ///
    /// initialized 字节数不会改变，缓冲区内容也不会被修改；只是逻辑填充长度回到 0。
    #[inline]
    pub fn clear(&mut self) {
        self.filled = 0;
    }

    /// 推进缓冲区 filled 区域的长度。
    ///
    /// initialized 字节数不会改变。
    ///
    /// # 何时 panic
    ///
    /// 如果 filled 区域会超过 initialized 区域，则 panic。
    #[inline]
    #[track_caller]
    pub fn advance(&mut self, n: usize) {
        let new = self.filled.checked_add(n).expect("filled overflow");
        self.set_filled(new);
    }

    /// 设置缓冲区 filled 区域的长度。
    ///
    /// initialized 字节数不会改变。
    ///
    /// 除了增长 filled 区域，该方法也可以用于*缩小* filled 区域。
    /// 例如，某个 `AsyncRead` 实现可能在原地压缩数据后缩短逻辑填充长度。
    ///
    /// # 何时 panic
    ///
    /// 如果 filled 区域会超过 initialized 区域，则 panic。
    #[inline]
    #[track_caller]
    pub fn set_filled(&mut self, n: usize) {
        assert!(
            n <= self.initialized,
            "filled must not become larger than initialized"
        );
        self.filled = n;
    }

    /// 声明 unfilled 区域前 `n` 个字节已经初始化。
    ///
    /// `ReadBuf` 假设字节一旦初始化就不会反初始化。因此，当 `n` 没有超过当前已知
    /// initialized 前缀时，此方法不会改变状态。
    ///
    /// # 安全性
    ///
    /// 调用方必须保证 unfilled 区域前 `n` 个字节已经初始化。
    #[inline]
    pub unsafe fn assume_init(&mut self, n: usize) {
        let new = self.filled + n;
        if new > self.initialized {
            self.initialized = new;
        }
    }

    /// 向缓冲区追加数据，同时推进 filled 游标，并在必要时推进 initialized 游标。
    ///
    /// # 何时 panic
    ///
    /// 如果 `self.remaining()` 小于 `buf.len()`，则 panic。
    #[inline]
    #[track_caller]
    pub fn put_slice(&mut self, buf: &[u8]) {
        assert!(
            self.remaining() >= buf.len(),
            "buf.len() must fit in remaining(); buf.len() = {}, remaining() = {}",
            buf.len(),
            self.remaining()
        );

        let amt = buf.len();
        // 上面的剩余容量断言保证这里不会溢出。
        let end = self.filled + amt;

        // 安全性：上面已经断言目标剩余容量足以容纳 `buf.len()` 字节。
        unsafe {
            self.buf[self.filled..end]
                .as_mut_ptr()
                .cast::<u8>()
                .copy_from_nonoverlapping(buf.as_ptr(), amt);
        }

        if self.initialized < end {
            self.initialized = end;
        }
        self.filled = end;
    }
}

#[cfg(feature = "io-util")]
#[cfg_attr(docsrs, doc(cfg(feature = "io-util")))]
unsafe impl<'a> bytes::BufMut for ReadBuf<'a> {
    fn remaining_mut(&self) -> usize {
        self.remaining()
    }

    // 安全性：调用方保证至少 `cnt` 个未填充字节已经初始化。
    unsafe fn advance_mut(&mut self, cnt: usize) {
        unsafe {
            self.assume_init(cnt);
        }
        self.advance(cnt);
    }

    fn chunk_mut(&mut self) -> &mut bytes::buf::UninitSlice {
        // 安全性：`unfilled` 通过 `UninitSlice` 暴露；该接口保证不会反初始化内存，
        // 因而不会破坏 `ReadBuf` 维护的 initialized 前缀。
        let unfilled = unsafe { self.unfilled_mut() };
        let len = unfilled.len();
        let ptr = unfilled.as_mut_ptr() as *mut u8;

        // 安全性：指针来自长度为 `len` 的切片，因此在 `len` 字节范围内有效。
        unsafe { bytes::buf::UninitSlice::from_raw_parts_mut(ptr, len) }
    }
}

impl fmt::Debug for ReadBuf<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadBuf")
            .field("filled", &self.filled)
            .field("initialized", &self.initialized)
            .field("capacity", &self.capacity())
            .finish()
    }
}

/// # 安全性
///
/// 调用方必须保证 `slice` 已经完全初始化，并且不会通过返回切片写入未初始化字节。
unsafe fn slice_to_uninit_mut(slice: &mut [u8]) -> &mut [MaybeUninit<u8>] {
    // 安全性：`MaybeUninit<u8>` 与 `u8` 布局相同；调用方承诺不会向返回切片写入未初始化字节。
    unsafe { &mut *(slice as *mut [u8] as *mut [MaybeUninit<u8>]) }
}

/// # 安全性
///
/// 调用方必须保证 `slice` 已经完全初始化。
// TODO: `MaybeUninit::slice_assume_init` 稳定后可改用标准库 API。
unsafe fn slice_assume_init(slice: &[MaybeUninit<u8>]) -> &[u8] {
    // 安全性：`MaybeUninit<u8>` 与 `u8` 布局相同；调用方保证 `slice` 已经完全初始化。
    unsafe { &*(slice as *const [MaybeUninit<u8>] as *const [u8]) }
}

/// # 安全性
///
/// 调用方必须保证 `slice` 已经完全初始化。
// TODO: `MaybeUninit::slice_assume_init_mut` 稳定后可改用标准库 API。
unsafe fn slice_assume_init_mut(slice: &mut [MaybeUninit<u8>]) -> &mut [u8] {
    // 安全性：`MaybeUninit<u8>` 与 `u8` 布局相同；调用方保证 `slice` 已经完全初始化。
    unsafe { &mut *(slice as *mut [MaybeUninit<u8>] as *mut [u8]) }
}
