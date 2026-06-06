//! 定义用于从结构体原始指针取得字段原始指针的宏。
//!
//! 该宏生成的方法会直接使用 `addr_of_mut!`，避免为了定位字段而创建中间引用；
//! 这对侵入式链表等依赖 pinning 和原始指针 provenance 的结构很重要。

macro_rules! generate_addr_of_methods {
    (
    impl<$($gen:ident)*> $struct_name:ty {$(
        $(#[$attrs:meta])*
        $vis:vis unsafe fn $fn_name:ident(self: NonNull<Self>) -> NonNull<$field_type:ty> {
            &self$(.$field_name:tt)+
        }
    )*}
    ) => {
        impl<$($gen)*> $struct_name {$(
            #[doc = "# Safety"]
            #[doc = ""]
            #[doc = "`me` 指针必须有效。"]
            $(#[$attrs])*
            $vis unsafe fn $fn_name(me: ::core::ptr::NonNull<Self>) -> ::core::ptr::NonNull<$field_type> {
                let me = me.as_ptr();
                // SAFETY: 调用者保证 `me` 有效。
                let field = unsafe { ::std::ptr::addr_of_mut!((*me) $(.$field_name)+ ) };
                // SAFETY: 字段指针绝不会为 null。
                unsafe { ::core::ptr::NonNull::new_unchecked(field) }
            }
        )*}
    };
}
