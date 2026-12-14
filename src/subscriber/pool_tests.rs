use super::*;
use crate::Bytes;
use tokio::sync::{Barrier, Semaphore};

fn message(sequence: u64) -> Message {
    Message {
        subject: "pool.unit".into(),
        reply: None,
        payload: Bytes::copy_from_slice(&sequence.to_le_bytes()),
        headers: None,
        status: None,
        description: None,
        length: 8,
    }
}

fn subscriber(workers: usize, capacity: usize, callback: Handler) -> Subscriber {
    let mut options = SubscriberOptions::new(
        Options {
            url: "nats://127.0.0.1:1".into(),
            topic: "pool.unit".into(),
            ..Default::default()
        },
        callback,
    );
    options.workers = Workers::Pool(workers);
    options.queue_size = capacity;
    Subscriber::new(options).unwrap()
}

fn start_workers(sub: &Subscriber) {
    // Exercise queue dispatch without making network readiness part of the test.
    // Public Start, runtime placement and lifecycle recovery have separate tests.
    for id in 0..sub.inner.workers {
        let inner = sub.inner.clone();
        let pool = inner.pool.clone().unwrap();
        let worker = tokio::spawn(async move { inner.worker(pool, id).await });
        sub.inner.worker_handles.lock().unwrap().push(worker);
    }
}

async fn receive<T>(rx: &mut mpsc::UnboundedReceiver<T>) -> T {
    tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("worker failed to make progress")
        .expect("worker report channel closed")
}

#[tokio::test]
async fn idle_workers_wake_for_full_concurrent_bursts() {
    const WORKERS: usize = 8;
    let release = Arc::new(Semaphore::new(0));
    let active = Arc::new(AtomicUsize::new(0));
    let maximum = Arc::new(AtomicUsize::new(0));
    let (started, mut did_start) = mpsc::unbounded_channel();
    let (finished, mut did_finish) = mpsc::unbounded_channel();
    let sub = subscriber(
        WORKERS,
        WORKERS,
        handler({
            let release = release.clone();
            let active = active.clone();
            let maximum = maximum.clone();
            move |msg| {
                let release = release.clone();
                let active = active.clone();
                let maximum = maximum.clone();
                let started = started.clone();
                let finished = finished.clone();
                async move {
                    let sequence = u64::from_le_bytes(msg.payload[..8].try_into().unwrap());
                    let running = active.fetch_add(1, Ordering::SeqCst) + 1;
                    maximum.fetch_max(running, Ordering::SeqCst);
                    started.send(sequence).unwrap();
                    release.acquire().await.unwrap().forget();
                    active.fetch_sub(1, Ordering::SeqCst);
                    finished.send(sequence).unwrap();
                }
            }
        }),
    );
    start_workers(&sub);
    for round in 0..16 {
        // On this current-thread runtime every ready worker gets to register its
        // empty-queue wait before the next burst. No later send can rescue it.
        tokio::task::yield_now().await;
        for offset in 0..WORKERS {
            sub.inner
                .dispatch(message((round * WORKERS + offset) as u64))
                .await;
        }
        let mut received = Vec::new();
        for _ in 0..WORKERS {
            received.push(receive(&mut did_start).await);
        }
        received.sort_unstable();
        assert_eq!(
            received,
            ((round * WORKERS) as u64..((round + 1) * WORKERS) as u64).collect::<Vec<_>>()
        );
        assert_eq!(active.load(Ordering::SeqCst), WORKERS);
        assert_eq!(sub.stats().queue_len, 0);
        release.add_permits(WORKERS);
        for _ in 0..WORKERS {
            receive(&mut did_finish).await;
        }
    }
    assert_eq!(maximum.load(Ordering::SeqCst), WORKERS);
    assert_eq!(sub.stats().dropped, 0);
    sub.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_producers_do_not_strand_messages_at_empty_queue_transitions() {
    const WORKERS: usize = 8;
    const ROUNDS: usize = 128;
    let (received, mut did_receive) = mpsc::unbounded_channel();
    let sub = subscriber(
        WORKERS,
        WORKERS,
        handler(move |msg| {
            let received = received.clone();
            async move {
                received
                    .send(u64::from_le_bytes(msg.payload[..8].try_into().unwrap()))
                    .unwrap();
            }
        }),
    );
    start_workers(&sub);
    let begin = Arc::new(Barrier::new(3));
    let end = Arc::new(Barrier::new(3));
    let producers: Vec<_> = (0..2)
        .map(|producer| {
            let sub = sub.clone();
            let begin = begin.clone();
            let end = end.clone();
            tokio::spawn(async move {
                for round in 0..ROUNDS {
                    begin.wait().await;
                    for offset in 0..WORKERS / 2 {
                        let sequence = round * WORKERS + producer * (WORKERS / 2) + offset;
                        sub.inner.dispatch(message(sequence as u64)).await;
                    }
                    end.wait().await;
                }
            })
        })
        .collect();
    for round in 0..ROUNDS {
        tokio::task::yield_now().await;
        begin.wait().await;
        let mut received = Vec::new();
        for _ in 0..WORKERS {
            received.push(receive(&mut did_receive).await);
        }
        received.sort_unstable();
        assert_eq!(
            received,
            ((round * WORKERS) as u64..((round + 1) * WORKERS) as u64).collect::<Vec<_>>()
        );
        end.wait().await;
        assert_eq!(sub.stats().queue_len, 0);
    }
    for producer in producers {
        producer.await.unwrap();
    }
    assert_eq!(sub.stats().dropped, 0);
    sub.stop().await;
}

#[tokio::test]
async fn full_queue_keeps_capacity_and_stop_waits_without_draining_it() {
    const WORKERS: usize = 4;
    const CAPACITY: usize = 3;
    let release = Arc::new(Semaphore::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let (started, mut did_start) = mpsc::unbounded_channel();
    let sub = subscriber(
        WORKERS,
        CAPACITY,
        handler({
            let release = release.clone();
            let calls = calls.clone();
            move |_| {
                let release = release.clone();
                let calls = calls.clone();
                let started = started.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    started.send(()).unwrap();
                    release.acquire().await.unwrap().forget();
                }
            }
        }),
    );
    start_workers(&sub);
    for sequence in 0..WORKERS {
        sub.inner.dispatch(message(sequence as u64)).await;
        receive(&mut did_start).await;
    }
    for sequence in WORKERS..WORKERS + CAPACITY + 1 {
        sub.inner.dispatch(message(sequence as u64)).await;
    }
    assert_eq!(sub.stats().queue_cap, CAPACITY);
    assert_eq!(sub.stats().queue_len, CAPACITY);
    assert_eq!(sub.stats().dropped, 1);
    let first = tokio::spawn({
        let sub = sub.clone();
        async move { sub.stop().await }
    });
    sub.inner.done.cancelled().await;
    first.abort();
    let _ = first.await;
    assert!(tokio::time::timeout(Duration::from_millis(20), sub.stop())
        .await
        .is_err());
    release.add_permits(WORKERS);
    tokio::time::timeout(Duration::from_secs(2), sub.stop())
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), WORKERS);
    assert_eq!(sub.stats().queue_len, CAPACITY);
    assert_eq!(sub.stats().dropped, 1);
}

#[tokio::test]
async fn ready_callbacks_preserve_fifo_and_yield_before_draining_a_full_queue() {
    const MESSAGES: usize = 1024;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let (observed, mut did_observe) = mpsc::unbounded_channel();
    let sub = subscriber(
        1,
        MESSAGES,
        handler({
            let seen = seen.clone();
            let calls = calls.clone();
            move |msg| {
                let seen = seen.clone();
                let calls = calls.clone();
                let observed = observed.clone();
                async move {
                    let sequence = u64::from_le_bytes(msg.payload[..8].try_into().unwrap());
                    seen.lock().unwrap().push(sequence);
                    calls.fetch_add(1, Ordering::SeqCst);
                    if sequence == 0 {
                        tokio::spawn(async move {
                            observed.send(calls.load(Ordering::SeqCst)).unwrap();
                        });
                    }
                }
            }
        }),
    );
    for sequence in 0..MESSAGES {
        sub.inner.dispatch(message(sequence as u64)).await;
    }
    start_workers(&sub);
    let snapshot = receive(&mut did_observe).await;
    assert!(snapshot > 0 && snapshot < MESSAGES);
    tokio::time::timeout(Duration::from_secs(2), async {
        while calls.load(Ordering::SeqCst) != MESSAGES {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        (0..MESSAGES as u64).collect::<Vec<_>>()
    );
    assert_eq!(sub.stats().queue_len, 0);
    assert_eq!(sub.stats().dropped, 0);
    sub.stop().await;
}
