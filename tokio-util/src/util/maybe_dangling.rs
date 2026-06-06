use core::future::Future;
use core::mem::MaybeUninit;
use core::pin::Pin;
use core::task::{Context, Poll};

/// 一个包装类型，用来告诉编译器「其内容可能并非有效」。
///
/// 它主要在 `T` 内部含有引用时才有必要。出现引用时，编译器有时会假设该引用始终有效——
/// 在某些情况下，甚至在 `T` 的析构函数已经运行之后仍这样假设。例如：当一个引用被当作
/// 函数参数传入时，编译器会假设它在函数返回前一直有效，**即便该引用在函数执行过程中已被
/// 销毁**。当这个引用是某个自引用结构（self-referential struct）的一部分时，这个假设就
/// 可能是错的。把引用包进本类型，可以阻止编译器做出这种假设。
///
/// 换句话说，`MaybeDangling` 在类型系统层面切断了编译器对内部引用「noalias / 始终
/// dereferenceable」之类的乐观假定（这些假定会被下放为 LLVM 的 `noalias`/`dereferenceable`
/// 属性），从而避免自引用 future 等场景下因引用悬垂而产生未定义行为。
///
/// # Invariants（不变量）
///
/// 在析构函数运行之前，内部的 `MaybeUninit` 始终持有一个有效值。也就是说，对外它表现得
/// 与一个普通的、已初始化的 `T` 一样；用 `MaybeUninit` 只是为了借助其包装语义压制编译器的
/// 上述假设，并非真的允许内容未初始化。
//
// 参考资料
// 见 <https://users.rust-lang.org/t/unsafe-code-review-semi-owning-weak-rwlock-t-guard/95706>
//
// TODO: 一旦 RFC #3336 或类似方案落地，应改用官方提供的解决方案替换此实现。
// <https://github.com/rust-lang/rfcs/pull/3336>
#[repr(transparent)]
pub(crate) struct MaybeDangling<T>(MaybeUninit<T>);

impl<T> Drop for MaybeDangling<T> {
    fn drop(&mut self) {
        // 安全性：由不变量保证，`0`（内部 `MaybeUninit`）在析构运行前始终是初始化的，因此
        // 此处对其原位 drop 是合法的；该 drop 只会执行一次（析构函数语义保证）。
        unsafe { core::ptr::drop_in_place(self.0.as_mut_ptr()) };
    }
}

impl<T> MaybeDangling<T> {
    pub(crate) fn new(inner: T) -> Self {
        Self(MaybeUninit::new(inner))
    }
}

impl<F: Future> Future for MaybeDangling<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // 安全性：
        // * 由不变量保证 `0` 始终已初始化，故 `assume_init_mut` 取得 `&mut F` 合法；
        // * `map_unchecked_mut` 做 pin-projection——前提是我们绝不会把 `F` 移出原位（这里
        //   只借用、不移动），因此把 `MaybeDangling<F>` 的 pin 不变量安全地传递给内部 `F`。
        let fut = unsafe { self.map_unchecked_mut(|this| this.0.assume_init_mut()) };
        fut.poll(cx)
    }
}

// 验证 `MaybeDangling` 在被 drop 时确实会运行内部 `T` 的析构函数（不变量要求其内容在
// drop 前有效，drop 时必须正常释放）。
#[test]
fn maybedangling_runs_drop() {
    struct SetOnDrop<'a>(&'a mut bool);

    impl Drop for SetOnDrop<'_> {
        fn drop(&mut self) {
            *self.0 = true;
        }
    }

    let mut success = false;

    drop(MaybeDangling::new(SetOnDrop(&mut success)));
    assert!(success);
}
