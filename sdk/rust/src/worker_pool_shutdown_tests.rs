use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::worker_ack_batch::AckBatcher;
use crate::worker_pool::PoolContext;
use crate::worker_runtime::WorkerStats;
use crate::worker_state::WorkerSync;
use crate::{Connection, ConnectionOptions, Worker, WorkerOptions};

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
    let opts = WorkerOptions {
        connection: ConnectionOptions::default(),
        concurrency: 2,
        batch_size: 2,
        heartbeat_interval: None,
        ..Default::default()
    };
    let ctx = Arc::new(PoolContext {
        id: "w-unwind".into(),
        pull_connection: Connection::new(opts.connection.clone()),
        command_connection: Connection::new(opts.connection.clone()),
        processor: Arc::new(|_| Ok(Value::Nil)),
        options: opts,
        sync: Arc::new(WorkerSync::new()),
        stats: Arc::new(WorkerStats::new()),
    });
    let batcher = Arc::new(AckBatcher::new());
    batcher.add_producers(2);
    let barrier = Arc::new(Barrier::new(2));
    let (tx, rx) = mpsc::channel();

    for i in 0..2 {
        let (b, c, bar, tx) = (batcher.clone(), ctx.clone(), barrier.clone(), tx.clone());
        thread::spawn(move || {
            bar.wait();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                b.settle_ack_with_flusher(
                    &c,
                    i + 1,
                    format!("j-{i}"),
                    format!("t-{i}"),
                    Value::Nil,
                    |_ctx, _batch| panic!("injected flush_batch panic"),
                )
            }));
            let _ = tx.send((i, outcome));
        });
    }

    let first = rx.recv_timeout(Duration::from_millis(400));
    let second = rx.recv_timeout(Duration::from_millis(400));
    ctx.command_connection.close();
    ctx.pull_connection.close();

    let (i1, r1) = first.expect("first waiter must not deadlock on flush panic");
    let (i2, r2) = second.expect("second waiter must not deadlock on flush panic");
    assert_ne!(i1, i2);
    assert!(matches!(r1, Ok(Err(_))), "waiter {i1} got {r1:?}");
    assert!(matches!(r2, Ok(Err(_))), "waiter {i2} got {r2:?}");
    assert!(ctx.sync.snapshot_active_leases().is_empty());

    // Subsequent flush on the same AckBatcher must still work after the panic.
    batcher.add_producers(1);
    let follow_up = batcher.settle_ack_with_flusher(
        &ctx,
        99,
        "j-after".into(),
        "t-after".into(),
        Value::Nil,
        |_ctx, batch| {
            for item in batch {
                item.waiter.resolve(Ok(()));
            }
        },
    );
    assert!(follow_up.is_ok(), "post-panic flush failed: {follow_up:?}");
}
