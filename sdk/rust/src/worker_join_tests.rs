use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use rmpv::{Value, decode::read_value, encode::write_value};

use crate::worker::join_all;
use crate::worker_outcome::{dispatch_pulled_batch, is_transient_settlement_error};
use crate::worker_runtime::generate_worker_id;
use crate::{Connection, ConnectionOptions, Error, Result, Worker, WorkerOptions};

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

    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nb");
    let stop_srv = Arc::new(AtomicBool::new(false));
    let failed_jobs: Arc<Mutex<Vec<FailedRecord>>> = Arc::new(Mutex::new(Vec::new()));
    let (stop_s, fails_s) = (stop_srv.clone(), failed_jobs.clone());

    let server = thread::spawn(move || {
        let mut conns = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                    let fails = fails_s.clone();
                    conns.push(thread::spawn(move || {
                        loop {
                            let mut hdr = [0_u8; 4];
                            if stream.read_exact(&mut hdr).is_err() {
                                break;
                            }
                            let mut body = vec![0_u8; u32::from_be_bytes(hdr) as usize];
                            if stream.read_exact(&mut body).is_err() {
                                break;
                            }
                            let Ok(req) = read_value(&mut body.as_slice()) else {
                                break;
                            };
                            let Some(entries) = req.as_map() else {
                                break;
                            };
                            let get_str = |k: &str| {
                                entries
                                    .iter()
                                    .find(|(ek, _)| ek.as_str() == Some(k))
                                    .and_then(|(_, v)| v.as_str())
                                    .unwrap_or("")
                                    .to_owned()
                            };
                            let cmd = get_str("cmd");
                            let req_id = get_str("reqId");
                            if cmd == "FAIL" {
                                let unrec = entries
                                    .iter()
                                    .find(|(ek, _)| ek.as_str() == Some("unrecoverable"))
                                    .and_then(|(_, v)| v.as_bool())
                                    .unwrap_or(true);
                                fails.lock().unwrap().push(FailedRecord {
                                    id: get_str("id"),
                                    token: get_str("token"),
                                    unrecoverable: unrec,
                                    error: get_str("error"),
                                });
                            }
                            let reply = Value::Map(vec![
                                (Value::from("ok"), Value::from(true)),
                                (Value::from("reqId"), Value::from(req_id)),
                                (Value::from("data"), Value::Map(Vec::new())),
                            ]);
                            let mut out = Vec::new();
                            write_value(&mut out, &reply).expect("encode");
                            let mut frame = Vec::with_capacity(4 + out.len());
                            frame.extend_from_slice(&(out.len() as u32).to_be_bytes());
                            frame.extend_from_slice(&out);
                            let _ = stream.write_all(&frame);
                            let _ = stream.flush();
                        }
                    }));
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
        for c in conns {
            let _ = c.join();
        }
    });

    let worker = Worker::new(
        "hb-spawn-fail",
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
                ..Default::default()
            },
            heartbeat_interval: Some(Duration::from_millis(50)),
            ..Default::default()
        },
    );
    let batch = vec![
        (
            vec![
                (Value::from("id"), Value::from("j-unspawned-1")),
                (Value::from("name"), Value::from("a")),
            ],
            "tok-unspawned-1".to_owned(),
        ),
        (
            vec![
                (Value::from("id"), Value::from("j-unspawned-2")),
                (Value::from("name"), Value::from("b")),
            ],
            "tok-unspawned-2".to_owned(),
        ),
    ];

    let err = dispatch_pulled_batch(&worker, batch, |_| {
        Err(Error::Connection(
            "failed to spawn job heartbeat thread: simulated EAGAIN".into(),
        ))
    });
    worker.close();
    stop_srv.store(true, Ordering::Release);
    server.join().expect("mock server");

    assert!(
        matches!(err, Err(Error::Connection(_))),
        "must propagate heartbeat thread spawn error, got {err:?}"
    );
    let recorded = failed_jobs.lock().unwrap();
    assert_eq!(
        recorded.len(),
        2,
        "every pulled job must receive FAIL when start_batch_job_heartbeat fails, got {recorded:?}"
    );
    assert_eq!(recorded[0].id, "j-unspawned-1");
    assert_eq!(recorded[0].token, "tok-unspawned-1");
    assert!(
        !recorded[0].unrecoverable,
        "spawn failure FAIL must be retryable"
    );
    assert!(recorded[0].error.contains("simulated EAGAIN"));
    assert_eq!(recorded[1].id, "j-unspawned-2");
    assert_eq!(recorded[1].token, "tok-unspawned-2");
    assert!(
        !recorded[1].unrecoverable,
        "spawn failure FAIL must be retryable"
    );
    assert_eq!(worker.stats.snapshot().2, 2);
}
