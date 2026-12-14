//! Verify queue-full admission and synchronous handler dispatch allocate nothing after initialization.
use natslink::{
    handler_sync, Bytes, DedupSet, Error, Message, Options, Publisher, PublisherOptions,
    ReportInterval, Subscriber, SubscriberOptions, Workers,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

thread_local! { static ALLOCATIONS: Cell<Option<usize>> = const { Cell::new(None) }; }
struct Counted;
unsafe impl GlobalAlloc for Counted {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCATIONS.try_with(|count| {
            if let Some(n) = count.get() {
                count.set(Some(n + 1));
            }
        });
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        System.dealloc(pointer, layout);
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let _ = ALLOCATIONS.try_with(|count| {
            if let Some(n) = count.get() {
                count.set(Some(n + 1));
            }
        });
        System.realloc(pointer, layout, size)
    }
}
#[global_allocator]
static ALLOCATOR: Counted = Counted;

#[tokio::test]
async fn rejecting_a_full_publish_queue_has_no_heap_allocation() {
    let stalled = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let publisher = Publisher::new(PublisherOptions {
        options: Options {
            url: format!("nats://{}", stalled.local_addr().unwrap()),
            topic: "events.allocation".into(),
            report_interval: ReportInterval::Off,
            ..Default::default()
        },
        queue_capacity: 1,
        max_payload: 0,
    })
    .unwrap();
    publisher.start().await.unwrap();
    publisher.publish(Bytes::from_static(b"occupied")).unwrap();
    // No await in the measured loop: the current-thread runtime cannot drain
    // the full command queue or charge unrelated tasks to this allocation count.
    for _ in 0..10 {
        assert!(matches!(
            publisher.publish(Bytes::new()),
            Err(Error::BufferFull(1))
        ));
    }
    ALLOCATIONS.with(|count| count.set(Some(0)));
    for _ in 0..1000 {
        assert!(matches!(
            publisher.publish(Bytes::new()),
            Err(Error::BufferFull(1))
        ));
    }
    let count = ALLOCATIONS.with(|count| count.replace(None).unwrap());
    assert_eq!(
        count, 0,
        "queue-full admission must not clone Client or allocate a subject"
    );
    publisher.stop().await;
}

#[tokio::test]
async fn sync_dedup_and_handler_sync_allocate_nothing_after_warmup() {
    let delivered = Arc::new(AtomicU64::new(0));
    let count_ref = Arc::clone(&delivered);
    let dedup = Arc::new(DedupSet::new(64, Duration::ZERO));
    let mut opts = SubscriberOptions::new_sync(
        Options {
            url: "nats://127.0.0.1:1".into(),
            topic: "events.sync_alloc".into(),
            report_interval: ReportInterval::Off,
            ..Default::default()
        },
        handler_sync(move |msg: Message| {
            count_ref.fetch_add(msg.payload.len() as u64, Ordering::Relaxed);
        }),
    );
    opts.workers = Workers::Sync;
    opts.dedup = Some(Arc::clone(&dedup));
    let sub = Subscriber::new(opts).unwrap();

    let subject = natslink::async_nats::Subject::from_static("events.sync_alloc");
    let sample = Bytes::from_static(b"steady-state-payload");
    // Pre-fill the ring so every eviction + insertion runs in steady state.
    for k in 0..64_u64 {
        let _ = dedup.seen(&k.to_le_bytes());
    }
    ALLOCATIONS.with(|count| count.set(Some(0)));
    for k in 64..1064_u64 {
        let seen = dedup.seen_key(k);
        assert!(!seen);
    }
    let dedup_allocs = ALLOCATIONS.with(|count| count.replace(None).unwrap());
    assert_eq!(
        dedup_allocs, 0,
        "steady-state DedupSet eviction/insertion must not allocate"
    );

    let sync_cb = handler_sync({
        let delivered = Arc::clone(&delivered);
        move |msg: Message| {
            delivered.fetch_add(msg.payload.len() as u64, Ordering::Relaxed);
        }
    });
    ALLOCATIONS.with(|count| count.set(Some(0)));
    for _ in 0..1000 {
        sync_cb(Message {
            subject: subject.clone(),
            reply: None,
            payload: sample.clone(),
            headers: None,
            status: None,
            description: None,
            length: sample.len(),
        });
    }
    let cb_allocs = ALLOCATIONS.with(|count| count.replace(None).unwrap());
    assert_eq!(
        cb_allocs, 0,
        "SyncHandler invocation must not box futures or allocate"
    );
    assert_eq!(
        delivered.load(Ordering::Relaxed),
        1000 * sample.len() as u64
    );
    sub.stop().await;
}
