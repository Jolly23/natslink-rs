use super::*;
use crate::{Bytes, Publisher, PublisherOptions, PublisherPool, ReportInterval};
use std::future::pending;
use tokio::runtime::{Builder, Runtime};

fn runtime() -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

fn subscriber(mode: Workers, io: &Runtime, callbacks: &Runtime, callback: Handler) -> Subscriber {
    let mut options = SubscriberOptions::new(
        Options {
            url: "nats://127.0.0.1:1".into(),
            topic: "runtime.unit".into(),
            ..Default::default()
        },
        callback,
    );
    options.workers = mode;
    Subscriber::new_with_runtime(
        options,
        RuntimeOptions {
            io: Some(io.handle().clone()),
            callbacks: Some(callbacks.handle().clone()),
        },
    )
    .unwrap()
}

fn message() -> Message {
    Message {
        subject: "runtime.unit".into(),
        reply: None,
        payload: crate::Bytes::from_static(b"sample"),
        headers: None,
        status: None,
        description: None,
        length: 6,
    }
}

async fn received<T>(rx: &mut mpsc::UnboundedReceiver<T>) -> T {
    tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("task did not report completion")
        .expect("report channel closed")
}

#[test]
fn factory_and_future_use_callback_runtime_in_every_mode() {
    let io = runtime();
    let callbacks = runtime();
    for mode in [Workers::Pool(2), Workers::Sync, Workers::PerMessage] {
        let expected = callbacks.handle().id();
        let (send, mut receive) = mpsc::unbounded_channel();
        let sub = subscriber(
            mode,
            &io,
            &callbacks,
            Arc::new(move |_| {
                assert_eq!(tokio::runtime::Handle::current().id(), expected);
                let send = send.clone();
                Box::pin(async move {
                    assert_eq!(tokio::runtime::Handle::current().id(), expected);
                    tokio::task::yield_now().await;
                    assert_eq!(tokio::runtime::Handle::current().id(), expected);
                    send.send(()).unwrap();
                })
            }),
        );
        // Dispatch is exercised without a broker. The integration test below
        // covers the public Start path that registers these workers.
        if let Some(pool) = sub.inner.pool.clone() {
            let inner = sub.inner.clone();
            let join = inner
                .callbacks
                .handle()
                .spawn(async move { inner.worker(pool, 0).await });
            sub.inner.worker_handles.lock().unwrap().push(join);
        }
        callbacks.block_on(async {
            let inner = sub.inner.clone();
            io.spawn(async move { inner.dispatch(message()).await })
                .await
                .unwrap();
            received(&mut receive).await;
            sub.stop().await;
        });
    }
}

#[test]
fn aborting_sync_dispatch_cancels_cross_runtime_handler() {
    struct Dropped(mpsc::UnboundedSender<()>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }
    let io = runtime();
    let callbacks = runtime();
    let (started, mut did_start) = mpsc::unbounded_channel();
    let (dropped, mut did_drop) = mpsc::unbounded_channel();
    let sub = subscriber(
        Workers::Sync,
        &io,
        &callbacks,
        handler(move |_| {
            let started = started.clone();
            let dropped = dropped.clone();
            async move {
                let _guard = Dropped(dropped);
                started.send(()).unwrap();
                pending::<()>().await;
            }
        }),
    );
    callbacks.block_on(async {
        let inner = sub.inner.clone();
        let reader = io.spawn(async move { inner.dispatch(message()).await });
        received(&mut did_start).await;
        reader.abort();
        assert!(reader.await.unwrap_err().is_cancelled());
        received(&mut did_drop).await;
        sub.stop().await;
    });
}

#[test]
fn sync_factory_and_future_panics_reach_the_reader() {
    let io = runtime();
    let callbacks = runtime();
    for factory_panics in [true, false] {
        let sub = subscriber(
            Workers::Sync,
            &io,
            &callbacks,
            Arc::new(move |_| {
                assert!(!factory_panics, "factory panic");
                Box::pin(async { panic!("future panic") })
            }),
        );
        callbacks.block_on(async {
            let inner = sub.inner.clone();
            assert!(io
                .spawn(async move { inner.dispatch(message()).await })
                .await
                .unwrap_err()
                .is_panic());
            sub.stop().await;
        });
    }
}

#[test]
fn pool_stop_waits_for_cross_runtime_callback_even_if_waiter_is_cancelled() {
    let io = runtime();
    let callbacks = runtime();
    let (started, mut did_start) = mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let sub = subscriber(
        Workers::Pool(1),
        &io,
        &callbacks,
        handler({
            let release = release.clone();
            move |_| {
                let started = started.clone();
                let release = release.clone();
                async move {
                    started.send(()).unwrap();
                    release.notified().await;
                }
            }
        }),
    );
    let inner = sub.inner.clone();
    let pool = inner.pool.clone().unwrap();
    let worker = callbacks.spawn(async move { inner.worker(pool, 0).await });
    sub.inner.worker_handles.lock().unwrap().push(worker);
    callbacks.block_on(async {
        let inner = sub.inner.clone();
        io.spawn(async move { inner.dispatch(message()).await })
            .await
            .unwrap();
        received(&mut did_start).await;
        let first = callbacks.spawn({
            let sub = sub.clone();
            async move { sub.stop().await }
        });
        sub.inner.done.cancelled().await;
        first.abort();
        let _ = first.await;
        assert!(tokio::time::timeout(Duration::from_millis(20), sub.stop())
            .await
            .is_err());
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(2), sub.stop())
            .await
            .unwrap();
    });
}

#[test]
fn per_message_stop_does_not_wait_for_cross_runtime_callback() {
    let io = runtime();
    let callbacks = runtime();
    let (started, mut did_start) = mpsc::unbounded_channel();
    let (finished, mut did_finish) = mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let sub = subscriber(
        Workers::PerMessage,
        &io,
        &callbacks,
        handler({
            let release = release.clone();
            move |_| {
                let started = started.clone();
                let finished = finished.clone();
                let release = release.clone();
                async move {
                    started.send(()).unwrap();
                    release.notified().await;
                    finished.send(()).unwrap();
                }
            }
        }),
    );
    callbacks.block_on(async {
        let inner = sub.inner.clone();
        io.spawn(async move { inner.dispatch(message()).await })
            .await
            .unwrap();
        received(&mut did_start).await;
        tokio::time::timeout(Duration::from_secs(2), sub.stop())
            .await
            .unwrap();
        assert!(did_finish.try_recv().is_err());
        release.notify_one();
        received(&mut did_finish).await;
    });
}

#[test]
fn sync_stop_bounds_reader_wait_without_cancelling_callback() {
    let io = runtime();
    let callbacks = runtime();
    let (started, mut did_start) = mpsc::unbounded_channel();
    let (finished, mut did_finish) = mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let sub = subscriber(
        Workers::Sync,
        &io,
        &callbacks,
        handler({
            let release = release.clone();
            move |_| {
                let started = started.clone();
                let finished = finished.clone();
                let release = release.clone();
                async move {
                    started.send(()).unwrap();
                    release.notified().await;
                    finished.send(()).unwrap();
                }
            }
        }),
    );
    callbacks.block_on(async {
        let inner = sub.inner.clone();
        let reader = io.spawn(async move { inner.dispatch(message()).await });
        sub.inner.state.lock().await.endpoints[0].reader = Some(Reader {
            cancel: Arc::new(CancelFlag::default()),
            join: reader,
        });
        received(&mut did_start).await;
        // Cancellation is observed between callbacks, just as in the inline
        // reader. Stop waits its reader budget, then leaves that callback alive.
        tokio::time::timeout(STOP_GRACE + Duration::from_secs(2), sub.stop())
            .await
            .unwrap();
        assert!(did_finish.try_recv().is_err());
        release.notify_one();
        received(&mut did_finish).await;
    });
}

#[test]
fn mirrored_runtime_routes_keep_both_endpoint_copies_and_drain_on_stop() {
    let (Ok(a), Ok(b)) = (
        std::env::var("NATS_TEST_URL"),
        std::env::var("NATS_TEST_URL2"),
    ) else {
        return;
    };
    if a.is_empty() || b.is_empty() {
        return;
    }
    let io = runtime();
    let business = runtime();
    let caller = runtime();
    for single_member in [true, false] {
        let io_id = io.handle().id();
        let business_id = business.handle().id();
        let (send, mut got) = mpsc::unbounded_channel();
        let options = Options {
            url: a.clone(),
            topic: format!(
                "natslink.runtime.mirror.{}.{single_member}",
                std::process::id()
            ),
            report_interval: ReportInterval::Off,
            tweak: Some(Arc::new(move |options| {
                assert_eq!(tokio::runtime::Handle::current().id(), io_id);
                options
            })),
            ..Default::default()
        };
        let mut config = SubscriberOptions::new(
            options.clone(),
            Arc::new(move |msg| {
                assert_eq!(tokio::runtime::Handle::current().id(), business_id);
                let send = send.clone();
                Box::pin(async move {
                    assert_eq!(tokio::runtime::Handle::current().id(), business_id);
                    send.send(msg.payload[0]).unwrap();
                })
            }),
        );
        config.gate = Some(Arc::new(move || {
            assert_eq!(tokio::runtime::Handle::current().id(), io_id);
            true
        }));
        config.dedup = Some(Arc::new(DedupSet::new(32, Duration::ZERO)));
        let placement = RuntimeOptions {
            io: Some(io.handle().clone()),
            callbacks: Some(business.handle().clone()),
        };
        let sub = Subscriber::new_mirrored_with_runtime(
            vec![a.clone(), b.clone()],
            config,
            placement.clone(),
        )
        .unwrap();
        let options = PublisherOptions {
            options,
            queue_capacity: 1,
            ..Default::default()
        };
        let pool = if single_member {
            Publisher::new_mirrored_with_runtime(vec![a.clone(), b.clone()], options, placement)
        } else {
            PublisherPool::new_mirrored_with_runtime(
                vec![a.clone(), b.clone()],
                2,
                options,
                placement,
            )
        }
        .unwrap();
        caller.block_on(async {
            sub.start().await.unwrap();
            sub.wait_connected(Duration::from_secs(5)).await.unwrap();
            pool.start().await.unwrap();
            pool.wait_connected(Duration::from_secs(5)).await.unwrap();
            // Fence each subscriber connection, not just the first endpoint.
            for link in &sub.inner.links {
                let client = link.client().unwrap();
                let _ = tokio::time::timeout(
                    Duration::from_secs(2),
                    client.request("natslink.runtime.unanswered", Bytes::new()),
                )
                .await
                .unwrap();
            }
            for value in 0..32 {
                pool.publish(Bytes::copy_from_slice(&[value])).unwrap();
            }
            pool.stop().await;
            let mut received = Vec::new();
            for _ in 0..32 {
                received.push(
                    tokio::time::timeout(Duration::from_secs(2), got.recv())
                        .await
                        .unwrap()
                        .unwrap(),
                );
            }
            received.sort_unstable();
            assert_eq!(received, (0..32).collect::<Vec<u8>>());
            tokio::time::timeout(Duration::from_secs(2), async {
                while sub.stats().in_msgs != 64 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(sub.stats().deduped, 32);
            assert_eq!(sub.stats().dropped, 0);
            assert_eq!(pool.dropped(), 0);
            sub.stop().await;
        });
    }
}
