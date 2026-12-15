use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::real_test_broker::{RealBroker, unique_queue};
use crate::wire::{command, get, id_string, map};
use crate::worker_ack_batch::{FlushGuard, PendingAck};
use crate::worker_outcome::extract_pulled_batch;
use crate::worker_pool::{BatchTracker, PoolContext, WorkerPoolHandle};
use crate::worker_runtime::WorkerStats;
use crate::worker_state::WorkerSync;
use crate::{Connection, ConnectionOptions, Error, JobOptions, Queue, Worker, WorkerOptions};

fn make_blocking_worker(
    entered: Arc<(Mutex<bool>, Condvar)>,
    release: Arc<(Mutex<bool>, Condvar)>,
    calls: Arc<AtomicUsize>,
) -> Worker {
    Worker::new(
        "stuck-close",
        move |_job| {
            calls.fetch_add(1, Ordering::SeqCst);
            {
                let (lock, cv) = &*entered;
                *lock.lock().unwrap() = true;
                cv.notify_all();
            }
            let (lock, cv) = &*release;
            let mut guard = lock.lock().unwrap();
            while !*guard {
                guard = cv.wait(guard).unwrap();
            }
            Ok(Value::Nil)
        },
        WorkerOptions {
            connection: ConnectionOptions {
                command_timeout: Duration::from_millis(120),
                ..Default::default()
            },
            concurrency: 1,
            batch_size: 2,
            poll_timeout_ms: 10,
            heartbeat_interval: None,
            ..Default::default()
        },
    )
}

fn wait_flag(flag: &(Mutex<bool>, Condvar)) {
    let mut guard = flag.0.lock().unwrap();
    while !*guard {
        guard = flag.1.wait(guard).unwrap();
    }
}

fn set_flag(flag: &(Mutex<bool>, Condvar)) {
    *flag.0.lock().unwrap() = true;
    flag.1.notify_all();
}

#[test]
fn force_close_skips_unstarted_tasks_and_detaches_stuck_processor() {
    let entered = Arc::new((Mutex::new(false), Condvar::new()));
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let worker = make_blocking_worker(entered.clone(), release.clone(), calls.clone());

    worker.pool.ensure_started().expect("start pool");
    worker.pool.submit_streaming(vec![
        (
            vec![
                (Value::from("id"), Value::from("stuck-1")),
                (Value::from("name"), Value::from("stuck")),
            ],
            "t1".into(),
        ),
        (
            vec![
                (Value::from("id"), Value::from("queued-2")),
                (Value::from("name"), Value::from("queued")),
            ],
            "t2".into(),
        ),
    ]);
    wait_flag(&entered);

    let (tx, rx) = mpsc::channel();
    let w_close = worker.clone();
    let closer = thread::spawn(move || {
        let started = Instant::now();
        w_close.close();
        let _ = tx.send(started.elapsed());
    });
    let close_elapsed = rx.recv_timeout(Duration::from_millis(700));
    set_flag(&release);
    let _ = closer.join();
    drop(worker);

    let elapsed = close_elapsed.expect("Worker::close() must return within bounded drain timeout");
    assert!(
        elapsed < Duration::from_millis(700),
        "close took {elapsed:?}"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "unstarted queued task must NOT run after force-close"
    );
}

#[test]
fn worker_drop_detaches_stuck_processor_within_bounded_timeout() {
    let entered = Arc::new((Mutex::new(false), Condvar::new()));
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let worker = make_blocking_worker(entered.clone(), release.clone(), calls);

    worker.pool.ensure_started().expect("start pool");
    worker.pool.submit_streaming(vec![(
        vec![
            (Value::from("id"), Value::from("drop-stuck")),
            (Value::from("name"), Value::from("stuck")),
        ],
        "t-drop".into(),
    )]);
    wait_flag(&entered);

    let (tx, rx) = mpsc::channel();
    let dropper = thread::spawn(move || {
        let started = Instant::now();
        drop(worker);
        let _ = tx.send(started.elapsed());
    });
    let drop_elapsed = rx.recv_timeout(Duration::from_millis(700));
    set_flag(&release);
    let _ = dropper.join();

    let elapsed = drop_elapsed.expect("Worker::drop must return within bounded timeout");
    assert!(
        elapsed < Duration::from_millis(700),
        "drop took {elapsed:?}"
    );
}

#[test]
fn ack_batcher_unwind_resolves_drained_followers_without_deadlock() {
    let broker = RealBroker::start();
    let qname = unique_queue("ack-unwind");
    let conn_opts = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: broker.port,
        command_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let queue = Queue::new(qname.clone(), conn_opts.clone());
    for idx in 0..3 {
        queue
            .add(
                format!("unwind-{idx}"),
                Value::from(idx),
                JobOptions::default(),
            )
            .expect("enqueue real job");
    }

    let opts = WorkerOptions {
        connection: conn_opts,
        concurrency: 2,
        batch_size: 2,
        heartbeat_interval: None,
        ..Default::default()
    };
    let pool = WorkerPoolHandle::new(PoolContext {
        id: "w-unwind".into(),
        pull_connection: Connection::new(opts.connection.clone()),
        command_connection: Connection::new(opts.connection.clone()),
        processor: Arc::new(|_| Ok(Value::Nil)),
        options: opts,
        sync: Arc::new(WorkerSync::new()),
        stats: Arc::new(WorkerStats::new()),
    });
    pool.ensure_started().expect("start pool and flusher");
    let core = pool.core();
    let ctx = &core.ctx;

    // Pull 3 real active leased jobs from RealBroker and register their leases in ctx.sync.
    let pulled_resp = ctx
        .pull_connection
        .call(command(
            "PULLB",
            map([
                ("queue", Value::from(qname)),
                ("count", Value::from(3_u64)),
                ("owner", Value::from("w-unwind")),
                ("lockTtl", Value::from(30_000_u64)),
                ("timeout", Value::from(1_000_u64)),
            ]),
        ))
        .expect("real PULLB");
    let pulled = extract_pulled_batch(pulled_resp).expect("extract pulled batch");
    assert_eq!(pulled.len(), 3, "expected 3 real leased jobs from broker");
    let mut deliveries = ctx.sync.reserve_deliveries(pulled).into_iter();
    let d0 = deliveries.next().expect("d0");
    let d1 = deliveries.next().expect("d1");
    let d2 = deliveries.next().expect("d2");
    let d0_id = get(&d0.raw, "id").and_then(id_string).expect("d0 id");
    let d1_id = get(&d1.raw, "id").and_then(id_string).expect("d1 id");
    let d2_id = get(&d2.raw, "id").and_then(id_string).expect("d2 id");
    for _ in 0..3 {
        ctx.stats.enter_active().defuse();
    }
    assert_eq!(ctx.sync.snapshot_active_leases().len(), 3);

    let (t0, t1, t2) = (
        BatchTracker::new(1),
        BatchTracker::new(1),
        BatchTracker::new(1),
    );
    let drained = VecDeque::from([
        PendingAck {
            delivery_id: d0.delivery_id,
            id: d0_id,
            token: d0.token,
            result: Value::Nil,
            remove_on_complete: None,
            queued_at: Instant::now(),
            tracker: Some(t0.clone()),
        },
        PendingAck {
            delivery_id: d1.delivery_id,
            id: d1_id,
            token: d1.token,
            result: Value::Nil,
            remove_on_complete: None,
            queued_at: Instant::now(),
            tracker: Some(t1.clone()),
        },
    ]);

    // Hold FlushGuard while d2 is submitted; flusher must block until FlushGuard unwinds.
    let guard = FlushGuard::enter_for_unwind(&core.ack_batcher, ctx, drained);
    core.ack_batcher.add_producers(1);
    core.ack_batcher.submit_ack(
        ctx,
        PendingAck {
            delivery_id: d2.delivery_id,
            id: d2_id.clone(),
            token: d2.token,
            result: Value::from("recovered"),
            remove_on_complete: None,
            queued_at: Instant::now(),
            tracker: Some(t2.clone()),
        },
    );
    let (tx, rx) = mpsc::channel();
    let t2_wait = t2.clone();
    let waiter = thread::spawn(move || {
        let _ = tx.send(t2_wait.wait());
    });
    assert!(
        rx.recv_timeout(Duration::from_millis(30)).is_err(),
        "flusher must wait until FlushGuard releases flushing"
    );

    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _guard = guard;
        panic!("simulated flush_batch unwind");
    }));
    assert!(unwound.is_err(), "expected panic unwind");

    let follow_up = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("flusher must unblock and settle d2 on RealBroker after unwind");
    waiter.join().expect("waiter thread");

    assert!(matches!(t0.wait(), Err(Error::Connection(_))));
    assert!(matches!(t1.wait(), Err(Error::Connection(_))));
    assert!(
        follow_up.is_ok(),
        "post-unwind real ACK flush failed: {follow_up:?}"
    );
    assert!(ctx.sync.snapshot_active_leases().is_empty());
    assert!(!ctx.sync.has_in_flight_work());
    assert_eq!(ctx.stats.snapshot(), (0, 1, 0));
    assert_eq!(
        queue.get_state(&d2_id).expect("d2 state on RealBroker"),
        "completed"
    );

    pool.shutdown_and_join_timeout(Duration::from_secs(2));
    ctx.command_connection.close();
    ctx.pull_connection.close();
    queue.obliterate().expect("cleanup queue");
    queue.close();
}
