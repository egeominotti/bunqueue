use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crate::worker::join_all;
use crate::worker_outcome::is_transient_settlement_error;
use crate::worker_state::generate_worker_id;
use crate::{Connection, ConnectionOptions, Error, Result};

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
        "reset".into()
    )));
    assert!(is_transient_settlement_error(&Error::Timeout(
        "deadline".into()
    )));
    assert!(is_transient_settlement_error(&Error::Command(
        "PostgreSQL operation queue is saturated".into()
    )));
    assert!(is_transient_settlement_error(&Error::Command(
        "Write lock acquisition timed out".into()
    )));
    assert!(!is_transient_settlement_error(&Error::Command(
        "Invalid token".into()
    )));
    assert!(!is_transient_settlement_error(&Error::Auth(
        "denied".into()
    )));
    assert!(!is_transient_settlement_error(&Error::Closed));
    assert!(!is_transient_settlement_error(&Error::Serialization(
        "bad".into()
    )));
}

#[test]
fn worker_heartbeat_guard_drop_wakes_immediately_on_closed_exit() {
    let worker = crate::Worker::new(
        "hb-drop-wakeup",
        |_| Ok(rmpv::Value::Nil),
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
    // Repeatedly start and immediately drop WorkerHeartbeatGuard while stopped == false
    // to exercise the condvar race window without stalling for 10s.
    let started = Instant::now();
    for _ in 0..50 {
        let guard = worker.start_worker_heartbeat().expect("heartbeat guard");
        drop(guard);
    }
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "WorkerHeartbeatGuard::drop stalled (lost condvar wakeup): {:?}",
        started.elapsed()
    );

    // Also verify Worker::run() exiting via Error::Closed (stopped == false) returns fast.
    worker.heartbeat_connection.close();
    let run_started = Instant::now();
    let result = worker.run();
    assert!(matches!(result, Err(Error::Closed)));
    assert!(
        run_started.elapsed() < Duration::from_millis(250),
        "Worker::run() exit via Error::Closed stalled in heartbeat join: {:?}",
        run_started.elapsed()
    );
}
