use crate::runtime::{self, Runtime};

use std::sync::Arc;
use std::time::Duration;

#[test]
fn blocking_shutdown() {
    loom::model(|| {
        let v = Arc::new(());

        let rt = mk_runtime(1);
        {
            let _enter = rt.enter();
            for _ in 0..2 {
                let v = v.clone();
                crate::task::spawn_blocking(move || {
                    assert!(1 < Arc::strong_count(&v));
                });
            }
        }

        drop(rt);
        assert_eq!(1, Arc::strong_count(&v));
    });
}

#[test]
fn spawn_mandatory_blocking_should_always_run() {
    use crate::runtime::tests::loom_oneshot;
    loom::model(|| {
        let rt = runtime::Builder::new_current_thread().build().unwrap();

        let (tx, rx) = loom_oneshot::channel();
        let _enter = rt.enter();
        runtime::spawn_blocking(|| {});
        runtime::spawn_mandatory_blocking(move || {
            let _ = tx.send(());
        })
        .unwrap();

        drop(rt);

        // 如果 `spawn_mandatory_blocking` 没有运行，这个调用会死锁。
        let () = rx.recv();
    });
}

#[test]
fn spawn_mandatory_blocking_should_run_even_when_shutting_down_from_other_thread() {
    use crate::runtime::tests::loom_oneshot;
    loom::model(|| {
        let rt = runtime::Builder::new_current_thread().build().unwrap();
        let handle = rt.handle().clone();

        // 在另一个线程中 drop runtime。
        {
            loom::thread::spawn(move || {
                drop(rt);
            });
        }

        let _enter = handle.enter();
        let (tx, rx) = loom_oneshot::channel();
        let handle = runtime::spawn_mandatory_blocking(move || {
            let _ = tx.send(());
        });

        // handle.is_some() 表示 `spawn_mandatory_blocking` 承诺会运行该 blocking task。
        if handle.is_some() {
            // 如果 `spawn_mandatory_blocking` 没有运行，这个调用会死锁。
            let () = rx.recv();
        }
    });
}

#[test]
fn spawn_blocking_when_paused() {
    loom::model(|| {
        let rt = crate::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let handle = rt.handle();
        let _enter = handle.enter();
        let a = crate::task::spawn_blocking(|| {});
        let b = crate::task::spawn_blocking(|| {});
        rt.block_on(crate::time::timeout(Duration::from_millis(1), async move {
            a.await.expect("blocking task should finish");
            b.await.expect("blocking task should finish");
        }))
        .expect("timeout should not trigger");
    });
}

#[test]
/// See <https://github.com/tokio-rs/tokio/pull/7922>
fn spawn_blocking_then_shutdown() {
    loom::model(|| {
        let rt = crate::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .thread_keep_alive(Duration::from_secs(7200)) // 不让线程自行退出。
            .build()
            .unwrap();
        let rt_hdl = rt.handle().clone();

        // 当前没有存活的 blocking 线程，因此 `spawn_blocking` 会创建新的 blocking 线程。
        let jh0 = rt_hdl.spawn_blocking(|| {});
        loom::future::block_on(jh0).unwrap();

        // 现在有一个 idle blocking 线程 park 在 condvar 上，因此下面的 `spawn_blocking`
        // 会减少 `num_idle_threads`，然后通知某个 idle 线程运行该 task。

        // 这会减少 `num_idle_threads`，然后通知某个 idle 线程运行该 task。
        let jh3 = rt_hdl.spawn_blocking(|| {});

        // 关闭 runtime，同时也会关闭 blocking pool。
        drop(rt);

        // loom 会模拟两个并发操作：
        //
        // 1. blocking 线程在 condvar 上被唤醒。
        // 2. 主线程等待 blocking 线程完成 task。
        //
        // 因此，如果 `num_idle_threads` 计数不正确，就会触发 `Inner::run` 函数中的断言。
        let _ = loom::future::block_on(jh3);
    });
}

fn mk_runtime(num_threads: usize) -> Runtime {
    runtime::Builder::new_multi_thread()
        .worker_threads(num_threads)
        .build()
        .unwrap()
}
