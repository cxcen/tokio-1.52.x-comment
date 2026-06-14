macro_rules! doc {
    ($join:item) => {
        /// 等待多个并发分支，并在 **所有** 分支完成后返回。
        ///
        /// `join!` 宏必须在 async 函数、闭包或代码块内部使用。
        ///
        /// `join!` 宏接受一组 async 表达式，并在同一个任务上并发求值。
        /// 每个 async 表达式都会求值得到一个 future，这些 future 会在当前任务上复用轮询。
        ///
        /// 当 async 表达式返回 `Result` 时，即使某个分支以 `Err` 完成，`join!`
        /// 也会等待 **所有** 分支完成。若希望遇到 `Err` 时提前返回，请使用
        /// [`try_join!`] 宏。
        ///
        /// [`try_join!`]: crate::try_join
        ///
        /// # 说明
        ///
        /// 提供的 future 会以内联方式存储，不需要分配 `Vec`。
        ///
        /// ## 运行时特征
        ///
        /// 所有 async 表达式都运行在当前任务上，因此这些表达式可以 **并发**
        /// 运行，但不会 **并行** 运行。这意味着所有表达式都运行在同一个线程上；
        /// 如果某个分支阻塞该线程，其它分支也无法继续推进。
        ///
        /// 如果需要并行性，请使用 [`tokio::spawn`] 生成每个 async 表达式，
        /// 再把 join handle 传给 `join!`。
        ///
        /// [`tokio::spawn`]: crate::spawn
        ///
        /// ## 公平性
        ///
        /// 默认情况下，`join!` 生成的 future 每次被唤醒时，都会轮换哪个内部 future
        /// 先被轮询。
        ///
        /// 可以在宏调用开头添加 `biased;` 来覆盖该行为。详见下面的示例。
        /// 这会让 `join!` 按 future 从上到下出现的顺序进行轮询。
        ///
        /// 如果 future 之间会交互，并且已知轮询顺序很重要，可以使用该模式。
        ///
        /// 但该模式有一个重要限制：调用者需要自行保证 future 的轮询顺序是公平的。
        /// 例如同时 join 一个 stream 和一个 shutdown future，而该 stream 每次 poll
        /// 都要处理大量消息、耗时很长，那么应把 shutdown future 放在 `join!` 列表前面，
        /// 确保它总能被轮询，不会因为 stream future 很久才返回 `Poll::Pending` 而延迟。
        ///
        /// # 示例
        ///
        /// 包含两个分支的基础 join：
        ///
        /// ```
        /// async fn do_stuff_async() {
        ///     // 异步工作。
        /// }
        ///
        /// async fn more_async_work() {
        ///     // 更多异步工作。
        /// }
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let (first, second) = tokio::join!(
        ///     do_stuff_async(),
        ///     more_async_work());
        ///
        /// // 使用这些值。
        /// # }
        /// ```
        ///
        /// 使用 `biased;` 模式控制轮询顺序：
        ///
        /// ```
        /// # #[cfg(not(target_family = "wasm"))]
        /// # {
        /// async fn do_stuff_async() {
        ///     // 异步工作。
        /// }
        ///
        /// async fn more_async_work() {
        ///     // 更多异步工作。
        /// }
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() {
        /// let (first, second) = tokio::join!(
        ///     biased;
        ///     do_stuff_async(),
        ///     more_async_work()
        /// );
        ///
        /// // 使用这些值。
        /// # }
        /// # }
        /// ```

        #[macro_export]
        #[cfg_attr(docsrs, doc(cfg(feature = "macros")))]
        $join
    };
}

#[cfg(doc)]
doc! {macro_rules! join {
    ($(biased;)? $($future:expr),*) => { unimplemented!() }
}}

#[cfg(not(doc))]
doc! {macro_rules! join {
    (@ {
        // 控制轮询输出 future 时从哪个内部 future 开始的 rotator 类型。
        rotator_select=$rotator_select:ty;

        // `join!` 宏中每个分支对应一个 `_`。归一化完成后不再使用它。
        ( $($count:tt)* )

        // 表达式 `0+1+1+ ... +1`，等于分支数量。
        ( $($total:tt)* )

        // 已归一化的 `join!` 分支。
        $( ( $($skip:tt)* ) $e:expr, )*

    }) => {{
        // SAFETY: 不能从 `futures` 中移出任何内容，这用于满足下面调用
        // `Pin::new_unchecked` 的要求。
        //
        // 这里不能使用 `pin!` 宏，因为 `futures` 是 tuple，而标准库没有提供
        // 对 tuple 字段进行 pin projection 的方法。
        let mut futures = ( $( $crate::macros::support::maybe_done($e), )* );

        // 该赋值确保 `poll_fn` 闭包只持有这些 future 的引用，而不是取得它们的所有权。
        // 这可以缓解下面链接中描述的问题：
        // <https://internals.rust-lang.org/t/surprising-soundness-trouble-around-pollfn/17484>
        let mut futures = &mut futures;

        // 每次轮询 `poll_fn` 创建的 future 时，如果没有使用 biased 模式，
        // 都会换一个 future 先被轮询。这样即使某个 future 消耗掉整个预算，
        // 传给 `join!` 的每个 future 也都有机会推进。
        let mut rotator = <$rotator_select as $crate::macros::support::RotatorSelect>::Rotator::<{$($total)*}>::default();

        $crate::macros::support::poll_fn(move |cx| {
            const COUNT: u32 = $($total)*;

            let mut is_pending = false;
            let mut to_run = COUNT;

            // 第一轮循环中要跳过的 future 数量。
            let mut skip = rotator.num_skip();

            // 该循环会运行两遍，前 `skip` 个 future 不会在第一遍中被轮询。
            loop {
            $(
                if skip == 0 {
                    if to_run == 0 {
                        // 每个 future 都已经被轮询过。
                        break;
                    }
                    to_run -= 1;

                    // 从 tuple 中取出该分支对应的 future。
                    let ( $($skip,)* fut, .. ) = &mut *futures;

                    // SAFETY: future 存储在上方栈帧中，并且不会被移动。
                    let mut fut = unsafe { $crate::macros::support::Pin::new_unchecked(fut) };

                    // 尝试轮询。
                    if $crate::macros::support::Future::poll(fut.as_mut(), cx).is_pending() {
                        is_pending = true;
                    }
                } else {
                    // 当前 future 被跳过，下一轮要跳过的 future 数量减一。
                    skip -= 1;
                }
            )*
            }

            if is_pending {
                $crate::macros::support::Poll::Pending
            } else {
                $crate::macros::support::Poll::Ready(($({
                    // 从 tuple 中取出该分支对应的 future。
                    let ( $($skip,)* fut, .. ) = &mut futures;

                    // SAFETY: future 存储在上方栈帧中，并且不会被移动。
                    let mut fut = unsafe { $crate::macros::support::Pin::new_unchecked(fut) };

                    fut.take_output().expect("expected completed future")
                },)*))
            }
        }).await
    }};

    // ## 归一化

    (@ { rotator_select=$rotator_select:ty; ( $($s:tt)* ) ( $($n:tt)* ) $($t:tt)* } $e:expr, $($r:tt)* ) => {
        $crate::join!(@{ rotator_select=$rotator_select; ($($s)* _) ($($n)* + 1) $($t)* ($($s)*) $e, } $($r)*)
    };

    // ## 入口
    ( biased; $($e:expr),+ $(,)?) => {
        $crate::join!(@{ rotator_select=$crate::macros::support::SelectBiased; () (0) } $($e,)*)
    };

    ( $($e:expr),+ $(,)?) => {
        $crate::join!(@{ rotator_select=$crate::macros::support::SelectNormal; () (0) } $($e,)*)
    };

    (biased;) => { async {}.await };

    () => { async {}.await }
}}

/// 用于选择应使用哪种 `Rotator` 的辅助 trait。
///
/// 通过该 trait 可以指定 const generic，同时避免因为宏卫生性与调用者的 const 名称冲突。
pub trait RotatorSelect {
    type Rotator<const COUNT: u32>: Default;
}

/// 标记类型，表示起始分支应在每次 poll 时轮换。
#[derive(Debug)]
pub struct SelectNormal;
/// 标记类型，表示每次 poll 都应从第一个声明的分支开始。
#[derive(Debug)]
pub struct SelectBiased;

impl RotatorSelect for SelectNormal {
    type Rotator<const COUNT: u32> = Rotator<COUNT>;
}

impl RotatorSelect for SelectBiased {
    type Rotator<const COUNT: u32> = BiasedRotator;
}

/// 每次调用 [`Self::num_skip`] 时轮换一位，直到 `COUNT - 1`。
#[derive(Default, Debug)]
pub struct Rotator<const COUNT: u32> {
    next: u32,
}

impl<const COUNT: u32> Rotator<COUNT> {
    /// 每次调用 [`Self::num_skip`] 时轮换一位，直到 `COUNT - 1`。
    #[inline]
    pub fn num_skip(&mut self) -> u32 {
        let num_skip = self.next;
        self.next += 1;
        if self.next == COUNT {
            self.next = 0;
        }
        num_skip
    }
}

/// [`Self::num_skip`] 始终返回 0。
#[derive(Default, Debug)]
pub struct BiasedRotator {}

impl BiasedRotator {
    /// 始终返回 0。
    #[inline]
    pub fn num_skip(&mut self) -> u32 {
        0
    }
}
