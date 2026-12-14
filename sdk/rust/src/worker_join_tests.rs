use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::real_test_broker::{RealBroker, RealTcpProxy, frame_cmd, unique_queue};
use crate::wire::{command, get, map};
use crate::worker::join_all;
use crate::worker_outcome::{
    dispatch_pulled_batch, extract_pulled_batch, is_transient_settlement_error,
};
use crate::worker_runtime::generate_worker_id;
use crate::{
    Connection, ConnectionOptions, Error, JobOptions, Queue, Result, Worker, WorkerOptions,
};

#[test]
fn join_all_waits_for_every_handle_after_the_first_error() {
    let completed = Arc::new(AtomicBool::new(false));
    let later = completed.clone();
    let handles = vec![
        thread::spawn(|| -> Result<()> { Err(Error::Connection("first failed".into())) }),
        thread::spawn(move || -> Result<()> {
            thread::sleep(Duration::from_millis(150));
            later.store(true, Ordering::Release);
            Ok(())
        }),
    ];
    let started = Instant::now();
    assert!(join_all(handles).is_err());
    assert!(completed.load(Ordering::Acquire));
    assert!(started.elapsed() >= Duration::from_millis(100));
}

#[test]
fn poisoned_connection_mutex_recovers_without_panicking() {
    let connection = Connection::new(ConnectionOptions::default());
    let cloned = connection.clone();
    let _ = thread::spawn(move || {
        let _guard = cloned.inner.lock().unwrap();
        panic!("simulate panic while holding connection mutex");
    })
    .join();
    assert!(!connection.is_connected());
    assert_eq!(connection.generation(), -1);
    connection.close();
}

#[test]
fn worker_ids_are_random_and_settlement_retry_classification_is_exact() {
    let a = generate_worker_id();
    let b = generate_worker_id();
    assert_ne!(a, b);
    assert!(a.starts_with("rust-"));
    assert!(is_transient_settlement_error(&Error::Connection(
        "r".into()
    )));
    assert!(is_transient_settlement_error(&Error::Timeout("d".into())));
    assert!(is_transient_settlement_error(&Error::Command(
        "PostgreSQL operation queue is saturated".into()
    )));
    assert!(is_transient_settlement_error(&Error::Command(
        "Write lock acquisition timed out".into()
    )));
    assert!(!is_transient_settlement_error(&Error::Command(
        "Invalid token".into()
    )));
    assert!(!is_transient_settlement_error(&Error::Auth("no".into())));
    assert!(!is_transient_settlement_error(&Error::Closed));
    assert!(!is_transient_settlement_error(&Error::Serialization(
        "bad".into()
    )));
}

#[test]
fn worker_heartbeat_guard_drop_wakes_immediately_on_closed_exit() {
    let worker = crate::Worker::new(
        "hb-drop-wakeup",
        |_| Ok(Value::Nil),
        crate::WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: 1,
                ..Default::default()
            },
            heartbeat_interval: Some(Duration::from_secs(10)),
            ..Default::default()
        },
    );
    let started = Instant::now();
    for _ in 0..50 {
        let guard = worker
            .start_worker_heartbeat()
            .expect("spawn heartbeat")
            .expect("heartbeat guard");
        drop(guard);
    }
    assert!(started.elapsed() < Duration::from_millis(500));

    worker.heartbeat_connection.close();
    let run_started = Instant::now();
    assert!(matches!(worker.run(), Err(Error::Closed)));
    assert!(run_started.elapsed() < Duration::from_millis(250));
}

#[test]
fn wait_until_or_flag_clamps_duration_max_without_spinning() {
    let sync = Arc::new(crate::worker_state::WorkerSync::new());
    let done = Arc::new(AtomicBool::new(false));
    let (sync_t, done_t) = (sync.clone(), done.clone());
    let waker = thread::spawn(move || {
        thread::sleep(Duration::from_millis(60));
        sync_t.set_flag_and_notify(&done_t);
    });
    let started = Instant::now();
    sync.wait_until_or_flag(Duration::MAX, Some(&done));
    let elapsed = started.elapsed();
    waker.join().expect("waker");
    assert!(
        elapsed >= Duration::from_millis(40),
        "Duration::MAX must clamp instead of returning immediately (took {elapsed:?})"
    );
}

#[test]
fn skeptic_r1_11_batch_heartbeat_spawn_failure_fails_every_pulled_job() {
    #[derive(Debug)]
    struct FailedRecord {
        id: String,
        token: String,
        unrecoverable: bool,
        error: String,
    }

    let broker = RealBroker::start();
    let proxy = RealTcpProxy::start(broker.port, None, None);
    let qname = unique_queue("hb-spawn-fail");
    let direct_opts = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: broker.port,
        ..Default::default()
    };
    let queue = Queue::new(qname.clone(), direct_opts.clone());
    let j1 = queue
        .add(
            "a",
            Value::Nil,
            JobOptions {
                attempts: Some(3),
                ..Default::default()
            },
        )
        .expect("enqueue a");
    let j2 = queue
        .add(
            "b",
            Value::Nil,
            JobOptions {
                attempts: Some(3),
                ..Default::default()
            },
        )
        .expect("enqueue b");

    let worker = Worker::new(
        qname.clone(),
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                ..Default::default()
            },
            heartbeat_interval: Some(Duration::from_millis(50)),
            ..Default::default()
        },
    );

    let pull_conn = Connection::new(direct_opts);
    let pull_resp = pull_conn
        .call(command(
            "PULLB",
            map([
                ("queue", Value::from(qname)),
                ("count", Value::from(2_i64)),
                ("timeout", Value::from(500_i64)),
                ("owner", Value::from(worker.id.clone())),
                ("lockTtl", Value::from(30_000_i64)),
            ]),
        ))
        .expect("real PULLB");
    let batch = extract_pulled_batch(pull_resp).expect("extract pulled batch");
    assert_eq!(batch.len(), 2);
    let expected_pairs: Vec<(String, String)> = batch
        .iter()
        .map(|(job_map, token)| {
            let id = get(job_map, "id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            (id, token.clone())
        })
        .collect();

    let err = dispatch_pulled_batch(&worker, batch, |_| {
        Err(Error::Connection(
            "failed to spawn job heartbeat thread: simulated EAGAIN".into(),
        ))
    });
    worker.close();
    pull_conn.close();

    assert!(
        matches!(err, Err(Error::Connection(_))),
        "must propagate heartbeat thread spawn error, got {err:?}"
    );
    let recorded: Vec<FailedRecord> = proxy
        .recorded_commands()
        .iter()
        .filter(|cmd| frame_cmd(cmd) == "FAIL")
        .map(|cmd| {
            let m = cmd.as_map().unwrap();
            FailedRecord {
                id: get(m, "id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned(),
                token: get(m, "token")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned(),
                unrecoverable: get(m, "unrecoverable")
                    .and_then(Value::as_bool)
                    .unwrap_or(true),
                error: get(m, "error")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned(),
            }
        })
        .collect();
    assert_eq!(
        recorded.len(),
        2,
        "every pulled job must receive FAIL when start_batch_job_heartbeat fails, got {recorded:?}"
    );
    assert_eq!(recorded[0].id, expected_pairs[0].0);
    assert_eq!(recorded[0].token, expected_pairs[0].1);
    assert!(
        !recorded[0].unrecoverable,
        "spawn failure FAIL must be retryable"
    );
    assert!(recorded[0].error.contains("simulated EAGAIN"));
    assert_eq!(recorded[1].id, expected_pairs[1].0);
    assert_eq!(recorded[1].token, expected_pairs[1].1);
    assert!(
        !recorded[1].unrecoverable,
        "spawn failure FAIL must be retryable"
    );
    assert_eq!(worker.stats.snapshot().2, 2);
    assert_ne!(queue.get_state(&j1.id()).expect("j1 state"), "failed");
    assert_ne!(queue.get_state(&j2.id()).expect("j2 state"), "failed");

    queue.obliterate().expect("cleanup queue");
    queue.close();
}
