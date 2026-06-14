use crate::runtime::tests::loom_oneshot as oneshot;
use crate::runtime::Builder;
use crate::task::LocalSet;

use std::task::Poll;

/// 唤醒 runtime 会尝试把 task 推入 runtime 内的通知队列；但这种队列中的 task
/// 通常持有对 runtime 本身的引用。这意味着如果在 runtime shutdown 时没有正确移除它们，
/// 就会造成内存泄漏。
///
/// 该测试验证在 `LocalSet` shutdown 期间唤醒某个对象时，shutdown 完成后不会有 task
/// 滞留在队列中。这通过 loom 的 leak finder 进行验证。
#[test]
fn wake_during_shutdown() {
    loom::model(|| {
        let rt = Builder::new_current_thread().build().unwrap();
        let ls = LocalSet::new();

        let (send, recv) = oneshot::channel();

        ls.spawn_local(async move {
            let mut send = Some(send);

            let () = std::future::poll_fn(|cx| {
                if let Some(send) = send.take() {
                    send.send(cx.waker().clone());
                }

                Poll::Pending
            })
            .await;
        });

        let handle = loom::thread::spawn(move || {
            let waker = recv.recv();
            waker.wake();
        });

        ls.block_on(&rt, crate::task::yield_now());

        drop(ls);
        handle.join().unwrap();
        drop(rt);
    });
}
