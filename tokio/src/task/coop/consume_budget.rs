/// 消耗一个协作式预算单位；如果任务的协作式预算已经耗尽，则把执行权交还给 Tokio 运行时。
///
/// 只有当整个协作式预算已经耗尽时，任务才会让出执行权。
/// 对于不使用 socket、semaphore 等 Tokio 资源的长时间计算，
/// 可以用此函数插入可选让出点，避免每次循环都无条件让出给运行时。
///
/// # 示例
///
/// 让一个可能遍历大量值并求和的函数参与协作式调度。
///
/// ```
/// async fn sum_iterator(input: &mut impl std::iter::Iterator<Item=i64>) -> i64 {
///     let mut sum: i64 = 0;
///     while let Some(i) = input.next() {
///         sum += i;
///         tokio::task::consume_budget().await
///     }
///     sum
/// }
/// ```
#[cfg_attr(docsrs, doc(cfg(feature = "rt")))]
pub async fn consume_budget() {
    let mut status = std::task::Poll::Pending;

    std::future::poll_fn(move |cx| {
        std::task::ready!(crate::trace::trace_leaf(cx));
        if status.is_ready() {
            return status;
        }
        status = crate::task::coop::poll_proceed(cx).map(|restore| {
            restore.made_progress();
        });
        status
    })
    .await
}
