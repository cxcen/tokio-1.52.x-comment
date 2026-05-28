use crate::io::ReadBuf;
use std::mem::MaybeUninit;

/// 行为类似 `Vec<u8>` 的容器。
///
/// # 安全性
///
/// 实现者必须保证 `as_ref` 和 `as_mut` 返回的是同一个向量对象，并且不会在多次调用
/// 之间切换到底层不同的 `Vec<u8>`。否则保存的指针、长度和初始化边界会失效。
pub(crate) unsafe trait VecU8: AsRef<Vec<u8>> + AsMut<Vec<u8>> {}

unsafe impl VecU8 for Vec<u8> {}
unsafe impl VecU8 for &mut Vec<u8> {}

/// 包装 `Vec<u8>` 或 `&mut Vec<u8>`，并额外记录未使用容量中已经初始化的字节数。
///
/// 该结构用于在多次 `ReadBuf` 读取之间记住“备用容量里哪些字节曾经初始化过”，
/// 避免下一次读取前重复清零已经初始化的区域。
///
/// 安全不变量：向量分配中前 `num_initialized` 个字节在任何时候都必须已经初始化。
#[derive(Debug)]
pub(crate) struct VecWithInitialized<V> {
    vec: V,
    // 向量分配中已经初始化的字节数；始终位于 `vec.len()` 和 `vec.capacity()` 之间。
    num_initialized: usize,
    starting_capacity: usize,
}

impl VecWithInitialized<Vec<u8>> {
    #[cfg(feature = "io-util")]
    pub(crate) fn take(&mut self) -> Vec<u8> {
        self.num_initialized = 0;
        std::mem::take(&mut self.vec)
    }
}

impl<V> VecWithInitialized<V>
where
    V: VecU8,
{
    pub(crate) fn new(mut vec: V) -> Self {
        // 安全性：Vec 的不变量保证长度以内的字节都已经初始化。
        Self {
            num_initialized: vec.as_mut().len(),
            starting_capacity: vec.as_ref().capacity(),
            vec,
        }
    }

    pub(crate) fn reserve(&mut self, num_bytes: usize) {
        let vec = self.vec.as_mut();
        if vec.capacity() - vec.len() >= num_bytes {
            return;
        }
        // 安全性：`reserve` 不改变 Vec 长度；扩容后只能确认长度以内的字节已初始化。
        self.num_initialized = vec.len();
        vec.reserve(num_bytes);
    }

    #[cfg(feature = "io-util")]
    pub(crate) fn is_empty(&self) -> bool {
        self.vec.as_ref().is_empty()
    }

    pub(crate) fn get_read_buf<'a>(&'a mut self) -> ReadBuf<'a> {
        let num_initialized = self.num_initialized;

        // 安全性：Vec 的分配在 `cap` 范围内有效；`ReadBuf` 的不变量会进一步保证
        // 返回切片中的字节不会被反初始化。
        let vec = self.vec.as_mut();
        let len = vec.len();
        let cap = vec.capacity();
        let ptr = vec.as_mut_ptr().cast::<MaybeUninit<u8>>();
        let slice = unsafe { std::slice::from_raw_parts_mut::<'a, MaybeUninit<u8>>(ptr, cap) };

        // 安全性：VecWithInitialized 的不变量保证前 `num_initialized` 字节已经初始化。
        let mut read_buf = ReadBuf::uninit(slice);
        unsafe {
            read_buf.assume_init(num_initialized);
        }
        read_buf.set_filled(len);

        read_buf
    }

    pub(crate) fn apply_read_buf(&mut self, parts: ReadBufParts) {
        let vec = self.vec.as_mut();
        assert_eq!(vec.as_ptr(), parts.ptr);

        // 安全性：
        // 上面的指针检查确认 `ReadBufParts` 确实指向 `self.vec` 内部；
        // `ReadBuf` 的不变量保证 `self.vec` 的前 `parts.initialized` 字节已经初始化。
        // 同时 `ReadBuf` 保证 `parts.len <= parts.initialized`，
        // 因此前 `parts.len` 字节也已经初始化，可以作为 Vec 长度。
        //
        // 这依赖 `V` 只可能是 `Vec<u8>` 或 `&mut Vec<u8>`，
        // 因而 `self.vec.as_mut()` 返回的向量不会在多次调用之间切换对象。
        unsafe {
            self.num_initialized = parts.initialized;
            vec.set_len(parts.len);
        }
    }

    // 返回 true 时，调用方应先尝试读入小型局部缓冲区。
    // 这样可以在 Vec 已满且实际已经到达 EOF 时避免过度分配。
    pub(crate) fn try_small_read_first(&self, num_bytes: usize) -> bool {
        let vec = self.vec.as_ref();
        vec.capacity() - vec.len() < num_bytes
            && self.starting_capacity == vec.capacity()
            && self.starting_capacity >= num_bytes
    }
}

pub(crate) struct ReadBufParts {
    // 指针只用于确认 ReadBuf 确实来自对应的 VecWithInitialized。
    ptr: *const u8,
    len: usize,
    initialized: usize,
}

// 用该拆分结果释放对 `VecWithInitialized<V>` 的借用，之后才能把状态写回包装器。
pub(crate) fn into_read_buf_parts(rb: ReadBuf<'_>) -> ReadBufParts {
    ReadBufParts {
        ptr: rb.filled().as_ptr(),
        len: rb.filled().len(),
        initialized: rb.initialized().len(),
    }
}
