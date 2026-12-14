//! Runtime-placement regressions. Network cases require a disposable NATS_TEST_URL.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use natslink::{
    Bytes, Options, PublisherOptions, PublisherPool, ReportInterval, RuntimeOptions, Subscriber,
    SubscriberOptions, Workers,
};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::mpsc;

fn runtime() -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

async fn until(mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("lifecycle transition did not complete");
}

async fn fence(sub: &Subscriber) {
    // No-responder replies fence SUB processing on the same connection.
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        sub.client()
            .unwrap()
            .request("natslink.runtime.unanswered", Bytes::new()),
    )
    .await
    .unwrap();
}

async fn delivery(pool: &PublisherPool, got: &mut mpsc::UnboundedReceiver<u8>, value: u8) {
    pool.publish(Bytes::copy_from_slice(&[value])).unwrap();
    let actual = tokio::time::timeout(Duration::from_secs(2), got.recv())
        .await
        .expect("message did not reach the callback")
        .expect("callback channel closed");
    assert_eq!(actual, value);
}

#[test]
fn runtime_routes_survive_resume_heal_and_rebuild() {
    let Some(url) = std::env::var("NATS_TEST_URL")
        .ok()
        .filter(|url| !url.is_empty())
    else {
        return;
    };
    let io = runtime();
    let business = runtime();
    let other = runtime();
    for (index, mode) in [Workers::Pool(2), Workers::Sync, Workers::PerMessage]
        .into_iter()
        .enumerate()
    {
        let io_id = io.handle().id();
        let business_id = business.handle().id();
        let gates = Arc::new(AtomicU64::new(0));
        let dials = Arc::new(AtomicU64::new(0));
        let (send, mut got) = mpsc::unbounded_channel();
        // Construct outside every runtime, and keep an exhaustive Options
        // literal to protect source compatibility with existing consumers.
        let options = Options {
            url: url.clone(),
            topic: format!("natslink.runtime.{}.{index}", std::process::id()),
            name: String::new(),
            report_interval: ReportInterval::Off,
            tweak: Some(Arc::new({
                let dials = dials.clone();
                move |options| {
                    assert_eq!(tokio::runtime::Handle::current().id(), io_id);
                    dials.fetch_add(1, Ordering::Relaxed);
                    options
                }
            })),
        };
        let mut config = SubscriberOptions::new(
            options.clone(),
            Arc::new(move |msg| {
                assert_eq!(tokio::runtime::Handle::current().id(), business_id);
                let send = send.clone();
                Box::pin(async move {
                    assert_eq!(tokio::runtime::Handle::current().id(), business_id);
                    tokio::task::yield_now().await;
                    assert_eq!(tokio::runtime::Handle::current().id(), business_id);
                    send.send(msg.payload[0]).unwrap();
                })
            }),
        );
        config.workers = mode;
        config.gate = Some(Arc::new({
            let gates = gates.clone();
            move || {
                assert_eq!(tokio::runtime::Handle::current().id(), io_id);
                gates.fetch_add(1, Ordering::Relaxed);
                true
            }
        }));
        // Omitting callbacks deliberately tests capture from Start, not from
        // the later caller of Resume or the I/O runtime that runs initialization.
        let placement = RuntimeOptions {
            io: Some(io.handle().clone()),
            callbacks: None,
        };
        let sub = Subscriber::new_with_runtime(config, placement.clone()).unwrap();
        let pool = PublisherPool::new_with_runtime(
            2,
            PublisherOptions {
                options,
                ..Default::default()
            },
            placement,
        )
        .unwrap();
        business.block_on(async {
            // A pre-Start Resume must not bind the default callback runtime.
            other
                .spawn({
                    let sub = sub.clone();
                    async move { sub.resume().await.unwrap() }
                })
                .await
                .unwrap();
            sub.start().await.unwrap();
            sub.wait_connected(Duration::from_secs(5)).await.unwrap();
            pool.start().await.unwrap();
            pool.wait_connected(Duration::from_secs(5)).await.unwrap();
            fence(&sub).await;
            delivery(&pool, &mut got, 1).await;
        });
        other.block_on(async {
            sub.pause().await.unwrap();
            sub.resume().await.unwrap();
            fence(&sub).await;
            delivery(&pool, &mut got, 2).await;
            sub.pause().await.unwrap();
            sub.fail_next_subscribes_for_test(1);
            assert!(sub.resume().await.is_err());
            until(|| sub.stats().diverged == 0).await;
            fence(&sub).await;
            delivery(&pool, &mut got, 3).await;
            let before = sub.stats().rebuilds;
            // Close only this test's client, leaving the shared broker intact.
            sub.client().unwrap().drain().await.unwrap();
            until(|| sub.stats().rebuilds > before && sub.stats().connected).await;
            fence(&sub).await;
            delivery(&pool, &mut got, 4).await;
            pool.stop().await;
            sub.stop().await;
        });
        assert_eq!(gates.load(Ordering::Relaxed), 4);
        assert!(dials.load(Ordering::Relaxed) >= 4);
        assert_eq!(pool.dropped(), 0);
        assert_eq!(sub.stats().dropped, 0);
    }
}
