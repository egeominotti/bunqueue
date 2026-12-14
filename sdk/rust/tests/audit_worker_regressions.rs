mod support;

use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bunqueue_client::{
    Connection, ConnectionOptions, Error, JobOptions, Queue, TelemetryCallback, TelemetryEvent,
    Value, Worker, WorkerOptions,
};
use support::Server;
use support::proxy::{ProxyAction, RealTcpProxy, frame_cmd};

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("rust-worker-audit-{prefix}-{nanos}")
}

fn field<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    value.as_map().and_then(|entries| {
        entries
            .iter()
            .find(|(k, _)| k.as_str() == Some(key))
            .map(|(_, v)| v)
    })
}

#[test]
fn s2_processor_panic_sends_fail_and_returns_error() {
    let server = Server::start();
    let options = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    };
    let queue_name = unique("panic");
    let queue = Queue::new(queue_name.clone(), options.clone());
    let job = queue
        .add(
            "panicking",
            Value::from(1),
            JobOptions {
                attempts: Some(1),
                durable: Some(true),
                ..Default::default()
            },
        )
        .expect("add job");

    let worker = Worker::new(
        queue_name,
        |_| -> Result<Value, bunqueue_client::ProcessError> {
            panic!("boom processor panic");
        },
        WorkerOptions {
            connection: options,
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 100,
            heartbeat_interval: Some(Duration::from_millis(25)),
            ..Default::default()
        },
    );
    let outcome = worker.run_once();
    assert!(
        outcome.is_err(),
        "processor panic must return an error, got {outcome:?}"
    );
    assert_eq!(
        queue.get_state(&job.id()).expect("state after panic"),
        "failed",
        "processor panic must send FAIL immediately instead of leaving job active"
    );
    worker.close();
    queue.obliterate().expect("cleanup");
    queue.close();
}

#[test]
fn s3_and_m9_malformed_pullb_prevalidates_without_spawning_threads() {
    let server = Server::start();
    let pullb_count = Arc::new(AtomicUsize::new(0));
    let pullb_p = pullb_count.clone();

    let proxy = RealTcpProxy::start(
        server.port,
        Some(Arc::new(move |cmd, _| {
            if cmd == "PULLB" {
                let batch_idx = pullb_p.fetch_add(1, Ordering::SeqCst);
                let resp = if batch_idx == 0 {
                    // S3: Job 0 valid, Job 1 not a map
                    Value::Map(vec![
                        (Value::from("ok"), Value::from(true)),
                        (
                            Value::from("jobs"),
                            Value::Array(vec![
                                Value::Map(vec![
                                    (Value::from("id"), Value::from("j1")),
                                    (Value::from("name"), Value::from("ok")),
                                ]),
                                Value::from("not-a-map"),
                            ]),
                        ),
                        (
                            Value::from("tokens"),
                            Value::Array(vec![Value::from("tok1"), Value::from("tok2")]),
                        ),
                    ])
                } else {
                    // M9: Empty token
                    Value::Map(vec![
                        (Value::from("ok"), Value::from(true)),
                        (
                            Value::from("jobs"),
                            Value::Array(vec![Value::Map(vec![
                                (Value::from("id"), Value::from("j2")),
                                (Value::from("name"), Value::from("ok")),
                            ])]),
                        ),
                        (Value::from("tokens"), Value::Array(vec![Value::from("")])),
                    ])
                };
                return ProxyAction::Reply(resp);
            }
            ProxyAction::Forward
        })),
        None,
    );

    let invocations = Arc::new(AtomicUsize::new(0));
    let inv_clone = invocations.clone();
    let worker = Worker::new(
        unique("malformed-pullb"),
        move |_| {
            inv_clone.fetch_add(1, Ordering::SeqCst);
            Ok(Value::Nil)
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                ..Default::default()
            },
            concurrency: 2,
            batch_size: 2,
            poll_timeout_ms: 100,
            heartbeat_interval: None,
            ..Default::default()
        },
    );

    // Batch 0: valid job 0 + non-map job 1 -> must fail on non-map and spawn 0 threads
    let err1 = worker.run_once();
    thread::sleep(Duration::from_millis(50));
    match err1 {
        Err(Error::Serialization(message)) => assert!(
            message.contains("MessagePack map"),
            "expected non-map serialization error, got: {message}"
        ),
        other => panic!("expected Serialization error for non-map job, got {other:?}"),
    }
    assert_eq!(
        invocations.load(Ordering::SeqCst),
        0,
        "must not spawn any processor thread when batch has malformed job"
    );

    // Batch 1: valid job + empty token -> must fail on empty token and spawn 0 threads
    let err2 = worker.run_once();
    thread::sleep(Duration::from_millis(50));
    match err2 {
        Err(Error::Serialization(message)) => assert!(
            message.contains("non-empty string"),
            "expected empty-token serialization error, got: {message}"
        ),
        other => panic!("expected Serialization error for empty token, got {other:?}"),
    }
    assert_eq!(invocations.load(Ordering::SeqCst), 0);
    assert_eq!(pullb_count.load(Ordering::SeqCst), 2);

    worker.close();
}

#[test]
fn s4_worker_sends_periodic_worker_level_heartbeat() {
    let server = Server::start();
    let options = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    };
    let worker = Worker::new(
        unique("hb"),
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: options.clone(),
            poll_timeout_ms: 2_000,
            heartbeat_interval: Some(Duration::from_millis(80)),
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());

    let observer = Connection::new(options);
    let read_last_seen = || -> Option<f64> {
        let resp = observer
            .call(vec![(Value::from("cmd"), Value::from("ListWorkers"))])
            .ok()?;
        let workers = resp
            .iter()
            .find(|(k, _)| k.as_str() == Some("data"))
            .and_then(|(_, v)| v.as_map())
            .and_then(|d| {
                d.iter()
                    .find(|(k, _)| k.as_str() == Some("workers"))
                    .and_then(|(_, v)| v.as_array())
            })?;
        workers
            .first()?
            .as_map()?
            .iter()
            .find(|(k, _)| k.as_str() == Some("lastSeen"))
            .and_then(|(_, v)| v.as_f64().or_else(|| v.as_i64().map(|n| n as f64)))
    };

    let deadline = Instant::now() + Duration::from_secs(3);
    let first_seen = loop {
        if let Some(seen) = read_last_seen() {
            break seen;
        }
        assert!(Instant::now() < deadline, "worker never registered");
        thread::sleep(Duration::from_millis(25));
    };

    let mut advanced = false;
    let hb_deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < hb_deadline {
        if let Some(seen) = read_last_seen() {
            if seen > first_seen {
                advanced = true;
                break;
            }
        }
        thread::sleep(Duration::from_millis(50));
    }

    worker.close();
    let _ = handle.join();
    observer.close();
    assert!(
        advanced,
        "worker-level Heartbeat must advance lastSeen while worker is running"
    );
}

#[test]
fn s5_and_s6_ack_preserves_nil_and_retries_transient_error_on_separate_socket() {
    let server = Server::start();
    let qname = unique("ack-retry");
    let queue = Queue::new(
        qname.clone(),
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: server.port,
            ..Default::default()
        },
    );
    let job = queue
        .add("work", Value::Nil, JobOptions::default())
        .expect("enqueue work");

    let ack_attempts = Arc::new(AtomicUsize::new(0));
    let ack_has_nil_result = Arc::new(AtomicBool::new(false));
    let ack_attempts_p = ack_attempts.clone();
    let ack_nil_p = ack_has_nil_result.clone();

    let proxy = RealTcpProxy::start(
        server.port,
        Some(Arc::new(move |cmd, req| {
            if cmd == "ACK" {
                if field(req, "result").is_some_and(Value::is_nil) {
                    ack_nil_p.store(true, Ordering::SeqCst);
                }
                let attempt = ack_attempts_p.fetch_add(1, Ordering::SeqCst);
                if attempt < 2 {
                    return ProxyAction::Reply(Value::Map(vec![
                        (Value::from("ok"), Value::from(false)),
                        (
                            Value::from("error"),
                            Value::from("PostgreSQL operation queue is saturated"),
                        ),
                    ]));
                }
            }
            ProxyAction::Forward
        })),
        None,
    );

    let connected_count = Arc::new(AtomicUsize::new(0));
    let connected_c = connected_count.clone();
    let telemetry: TelemetryCallback = Arc::new(move |event| {
        if matches!(event, TelemetryEvent::Connected { .. }) {
            connected_c.fetch_add(1, Ordering::SeqCst);
        }
    });

    let worker = Worker::new(
        qname,
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                telemetry: Some(telemetry),
                ..Default::default()
            },
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 100,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    assert_eq!(
        worker
            .run_once()
            .expect("ACK must retry transient error and succeed"),
        1
    );
    worker.close();

    assert_eq!(ack_attempts.load(Ordering::SeqCst), 3);
    assert!(
        ack_has_nil_result.load(Ordering::SeqCst),
        "ACK(Ok(Value::Nil)) must preserve explicit result: Nil"
    );
    assert_eq!(
        connected_count.load(Ordering::SeqCst),
        3,
        "RegisterWorker, PULLB, and ACK must use 3 separate sockets (ACK separated from PULLB)"
    );
    assert_eq!(queue.get_state(&job.id()).expect("state"), "completed");
    queue.obliterate().expect("cleanup");
    queue.close();
}

#[test]
fn m6_close_never_dials_and_interrupts_long_poll_and_stop_interrupts_backoff() {
    // 1. Never-started worker close() must not dial
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind counter");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nonblocking");
    let idle = Worker::new(
        "never-started",
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
                ..Default::default()
            },
            ..Default::default()
        },
    );
    idle.close();
    assert!(
        listener.accept().is_err(),
        "close() on a never-started worker must not open a socket"
    );

    // 2. close() while blocked in 30s PULLB on real broker must return promptly (< 2s)
    let server = Server::start();
    let (pullb_arrived_tx, pullb_arrived_rx) = std::sync::mpsc::channel();
    let pullb_tx = Arc::new(Mutex::new(Some(pullb_arrived_tx)));
    let pullb_tx_p = pullb_tx.clone();
    let lp_proxy = RealTcpProxy::start(
        server.port,
        Some(Arc::new(move |cmd, _| {
            if cmd == "PULLB" {
                if let Some(tx) = pullb_tx_p.lock().unwrap_or_else(|p| p.into_inner()).take() {
                    let _ = tx.send(());
                }
            }
            ProxyAction::Forward
        })),
        None,
    );

    let worker = Worker::new(
        unique("long-poll-close"),
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: lp_proxy.port,
                ..Default::default()
            },
            poll_timeout_ms: 30_000,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());
    pullb_arrived_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("server must receive PULLB");

    let started = Instant::now();
    worker.close();
    let run_res = handle.join().expect("worker thread");
    let elapsed = started.elapsed();
    assert!(run_res.is_ok(), "worker run must exit cleanly: {run_res:?}");
    assert!(
        elapsed < Duration::from_secs(2),
        "close() blocked behind 30s PULLB for {elapsed:?}"
    );

    // 3. stop() must immediately interrupt error backoff sleep
    let refused_port = {
        let l = TcpListener::bind(("127.0.0.1", 0)).expect("reserve unused port");
        l.local_addr().expect("addr").port()
    };
    let retry_hits = Arc::new(AtomicUsize::new(0));
    let retry_hits_c = retry_hits.clone();
    let telemetry: bunqueue_client::TelemetryCallback = Arc::new(move |event| {
        if matches!(event, bunqueue_client::TelemetryEvent::WorkerRetry { .. }) {
            retry_hits_c.fetch_add(1, Ordering::SeqCst);
        }
    });
    let backoff_worker = Worker::new(
        "backoff-interrupt",
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: refused_port,
                connect_timeout: Duration::from_millis(100),
                telemetry: Some(telemetry),
                ..Default::default()
            },
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    let bw = backoff_worker.clone();
    let bh = thread::spawn(move || bw.run());
    // Wait until backoff reaches >= 400ms (3rd retry)
    let wait_deadline = Instant::now() + Duration::from_secs(3);
    while retry_hits.load(Ordering::SeqCst) < 3 && Instant::now() < wait_deadline {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        retry_hits.load(Ordering::SeqCst) >= 3,
        "expected at least 3 WorkerRetry events before testing backoff interrupt"
    );
    let stop_started = Instant::now();
    backoff_worker.stop();
    bh.join().expect("backoff thread").expect("clean stop");
    let stop_elapsed = stop_started.elapsed();
    assert!(
        stop_elapsed < Duration::from_millis(250),
        "stop() must interrupt backoff sleep immediately, took {stop_elapsed:?}"
    );
    backoff_worker.close();
}

#[test]
fn skeptic_r1_stop_and_close_before_run_never_polls() {
    let server = Server::start();
    let pulls = Arc::new(AtomicUsize::new(0));
    let pulls_c = pulls.clone();
    let telemetry: bunqueue_client::TelemetryCallback = Arc::new(move |event| {
        if matches!(
            &event,
            bunqueue_client::TelemetryEvent::CommandStarted { command, .. } if command == "PULLB"
        ) {
            pulls_c.fetch_add(1, Ordering::SeqCst);
        }
    });
    let worker = Worker::new(
        unique("stop-before-run"),
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: server.port,
                telemetry: Some(telemetry.clone()),
                ..Default::default()
            },
            poll_timeout_ms: 5_000,
            heartbeat_interval: Some(Duration::from_secs(10)),
            ..Default::default()
        },
    );
    worker.stop();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let runner = worker.clone();
    let handle = thread::spawn(move || {
        let res = runner.run();
        let _ = done_tx.send(());
        res
    });
    let exited_immediately = done_rx.recv_timeout(Duration::from_millis(300)).is_ok();
    if !exited_immediately {
        worker.close();
    }
    let run_res = handle.join().expect("worker thread");
    worker.close();
    assert!(
        exited_immediately,
        "run() after stop() must exit immediately instead of resetting stopped"
    );
    assert!(
        run_res.is_ok(),
        "run() after stop() must return Ok(()): {run_res:?}"
    );
    assert_eq!(
        pulls.load(Ordering::SeqCst),
        0,
        "must perform 0 PULLB calls"
    );

    let closed_worker = Worker::new(
        unique("close-before-run"),
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: server.port,
                telemetry: Some(telemetry),
                ..Default::default()
            },
            poll_timeout_ms: 5_000,
            heartbeat_interval: Some(Duration::from_secs(10)),
            ..Default::default()
        },
    );
    closed_worker.close();
    let started = Instant::now();
    let closed_res = closed_worker.run();
    assert!(
        closed_res.is_ok(),
        "run() after close() must exit cleanly without polling: {closed_res:?}"
    );
    assert!(started.elapsed() < Duration::from_millis(250));
    assert_eq!(pulls.load(Ordering::SeqCst), 0);
}

#[test]
fn skeptic_r1_worker_reregisters_after_broker_restart_without_heartbeat() {
    let mut server = Server::start();
    let options = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    };
    let worker = Worker::new(
        unique("pull-reconnect-rereg"),
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: options.clone(),
            poll_timeout_ms: 50,
            heartbeat_interval: None,
            ..Default::default()
        },
    );

    assert_eq!(worker.run_once().expect("initial poll"), 0);
    server.restart();

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut recovered = false;
    while Instant::now() < deadline {
        if worker.run_once().is_ok() {
            recovered = true;
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    assert!(recovered, "worker must recover after broker restart");

    let observer = Connection::new(options);
    let response = observer
        .call(vec![(Value::from("cmd"), Value::from("ListWorkers"))])
        .expect("list workers after restart");
    let workers = response
        .iter()
        .find(|(k, _)| k.as_str() == Some("data"))
        .and_then(|(_, v)| v.as_map())
        .and_then(|d| {
            d.iter()
                .find(|(k, _)| k.as_str() == Some("workers"))
                .and_then(|(_, v)| v.as_array())
        })
        .expect("workers array");
    assert_eq!(
        workers.len(),
        1,
        "worker must re-register after broker restart even with heartbeat_interval: None"
    );
    worker.close();
    observer.close();
}

#[test]
fn s4_register_heartbeat_unregister_share_same_socket_and_s6_permanent_ack_fails_fast() {
    let server = Server::start();
    let qname = unique("fencing-and-perm");
    let direct_opts = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    };
    let queue = Queue::new(qname.clone(), direct_opts.clone());
    queue
        .add("j-perm", Value::Nil, JobOptions::default())
        .expect("enqueue j-perm");

    let hb_seen = Arc::new(AtomicUsize::new(0));
    let permanent_ack_attempts = Arc::new(AtomicUsize::new(0));
    let hb_p = hb_seen.clone();
    let ack_p = permanent_ack_attempts.clone();

    let proxy = RealTcpProxy::start(
        server.port,
        Some(Arc::new(move |cmd, _| match cmd {
            "Heartbeat" => {
                hb_p.fetch_add(1, Ordering::SeqCst);
                ProxyAction::Forward
            }
            "ACK" => {
                ack_p.fetch_add(1, Ordering::SeqCst);
                ProxyAction::Reply(Value::Map(vec![
                    (Value::from("ok"), Value::from(false)),
                    (Value::from("error"), Value::from("Invalid token")),
                ]))
            }
            _ => ProxyAction::Forward,
        })),
        None,
    );

    let connected_count = Arc::new(AtomicUsize::new(0));
    let connected_c = connected_count.clone();
    let telemetry: TelemetryCallback = Arc::new(move |event| {
        if matches!(event, TelemetryEvent::Connected { .. }) {
            connected_c.fetch_add(1, Ordering::SeqCst);
        }
    });

    let worker = Worker::new(
        qname,
        |_| Ok(Value::from("ok")),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                telemetry: Some(telemetry),
                ..Default::default()
            },
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 50,
            heartbeat_interval: Some(Duration::from_millis(60)),
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());
    let deadline = Instant::now() + Duration::from_secs(3);
    while (hb_seen.load(Ordering::SeqCst) == 0
        || permanent_ack_attempts.load(Ordering::SeqCst) == 0)
        && Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(20));
    }
    worker.stop();
    let _ = handle.join();
    worker.close();

    let recorded = proxy.recorded_commands();
    let reg_count = recorded
        .iter()
        .filter(|c| frame_cmd(c) == "RegisterWorker")
        .count();
    let hb_count = recorded
        .iter()
        .filter(|c| frame_cmd(c) == "Heartbeat")
        .count();
    let unreg_count = recorded
        .iter()
        .filter(|c| frame_cmd(c) == "UnregisterWorker")
        .count();
    let saw_jhb = recorded.iter().any(|c| frame_cmd(c) == "JobHeartbeatB");
    let expected_conns = 3 + usize::from(saw_jhb);

    assert_eq!(reg_count, 1, "RegisterWorker must be sent");
    assert!(hb_count >= 1, "Heartbeat must be sent");
    assert_eq!(unreg_count, 1, "UnregisterWorker must be sent");
    assert_eq!(
        connected_count.load(Ordering::SeqCst),
        expected_conns,
        "RegisterWorker, Heartbeat, and UnregisterWorker must share the same socket for clientId fencing"
    );
    assert_eq!(
        permanent_ack_attempts.load(Ordering::SeqCst),
        1,
        "permanent ACK error must fail fast without retrying"
    );

    let observer = Connection::new(direct_opts);
    let list = observer
        .call(vec![(Value::from("cmd"), Value::from("ListWorkers"))])
        .expect("list workers");
    let workers = list
        .iter()
        .find(|(k, _)| k.as_str() == Some("data"))
        .and_then(|(_, v)| v.as_map())
        .and_then(|d| {
            d.iter()
                .find(|(k, _)| k.as_str() == Some("workers"))
                .and_then(|(_, v)| v.as_array())
        })
        .expect("workers array");
    assert!(
        workers.is_empty(),
        "real broker must accept clientId-fenced UnregisterWorker and remove worker"
    );
    observer.close();
    queue.obliterate().expect("cleanup");
    queue.close();
}

#[test]
fn skeptic_r2_heartbeat_reregistration_never_blocks_behind_inflight_pullb() {
    let server = Server::start();
    let register_count = Arc::new(AtomicUsize::new(0));
    let hb_count = Arc::new(AtomicUsize::new(0));

    let (pullb_arrived_tx, pullb_arrived_rx) = std::sync::mpsc::channel();
    let pullb_tx = Arc::new(Mutex::new(Some(pullb_arrived_tx)));
    let (rereg_tx, rereg_rx) = std::sync::mpsc::channel();
    let rereg_holder = Arc::new(Mutex::new(Some(rereg_tx)));

    let reg_p = register_count.clone();
    let hb_p = hb_count.clone();
    let pullb_tx_p = pullb_tx.clone();
    let rereg_p = rereg_holder.clone();

    let proxy = RealTcpProxy::start(
        server.port,
        Some(Arc::new(move |cmd, _| match cmd {
            "RegisterWorker" => {
                let n = reg_p.fetch_add(1, Ordering::SeqCst) + 1;
                if n >= 2 {
                    if let Some(tx) = rereg_p.lock().unwrap_or_else(|p| p.into_inner()).take() {
                        let _ = tx.send(());
                    }
                }
                ProxyAction::Forward
            }
            "Heartbeat" => {
                if hb_p.fetch_add(1, Ordering::SeqCst) == 0 {
                    ProxyAction::Reply(Value::Map(vec![
                        (Value::from("ok"), Value::from(false)),
                        (Value::from("error"), Value::from("Worker not found")),
                    ]))
                } else {
                    ProxyAction::Forward
                }
            }
            "PULLB" => {
                if let Some(tx) = pullb_tx_p.lock().unwrap_or_else(|p| p.into_inner()).take() {
                    let _ = tx.send(());
                }
                ProxyAction::Forward
            }
            _ => ProxyAction::Forward,
        })),
        None,
    );

    let worker = Worker::new(
        unique("hb-nonblocking-rereg"),
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                ..Default::default()
            },
            poll_timeout_ms: 5_000,
            heartbeat_interval: Some(Duration::from_millis(60)),
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let worker_handle = thread::spawn(move || runner.run());

    pullb_arrived_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("PULLB must reach server");

    // While PULLB is held open by the real broker for 5s, Heartbeat returns Worker not found and must
    // re-register in < 500ms without blocking behind pull_connection.inner.
    let started = Instant::now();
    let reregistered = rereg_rx.recv_timeout(Duration::from_millis(500)).is_ok();
    let rereg_elapsed = started.elapsed();

    worker.stop();
    let run_res = worker_handle.join().expect("worker thread");
    worker.close();

    assert!(run_res.is_ok(), "worker run must exit cleanly: {run_res:?}");
    assert!(
        reregistered,
        "heartbeat re-registration blocked behind in-flight PULLB (waited {rereg_elapsed:?}, registers={})",
        register_count.load(Ordering::SeqCst)
    );
}

#[test]
fn skeptic_r1_2_stop_during_multi_wave_batch_keeps_heartbeats_alive_for_wave_2() {
    let server = Server::start();
    let stopped_flag = Arc::new(AtomicBool::new(false));
    let wave2_hb_after_stop = Arc::new(AtomicUsize::new(0));
    let qname = unique("multi-wave-stop");
    let queue = Queue::new(
        qname.clone(),
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: server.port,
            ..Default::default()
        },
    );
    let j_w1 = queue
        .add("wave-1", Value::Nil, JobOptions::default())
        .expect("enqueue wave-1");
    let j_w2 = queue
        .add("wave-2", Value::Nil, JobOptions::default())
        .expect("enqueue wave-2");
    let w2_id = j_w2.id();

    let (stop_p, hb_p, w2_id_p) = (
        stopped_flag.clone(),
        wave2_hb_after_stop.clone(),
        w2_id.clone(),
    );
    let proxy = RealTcpProxy::start(
        server.port,
        Some(Arc::new(move |cmd, req| {
            if cmd == "JobHeartbeatB" && stop_p.load(Ordering::Acquire) {
                if let Some(ids) = field(req, "ids").and_then(Value::as_array) {
                    if ids.iter().any(|v| v.as_str() == Some(w2_id_p.as_str())) {
                        hb_p.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }
            ProxyAction::Forward
        })),
        None,
    );

    let (w1_delayed_tx, w1_delayed_rx) = std::sync::mpsc::channel();
    let (w2_entered_tx, w2_entered_rx) = std::sync::mpsc::channel();
    let (stopped1_tx, stopped1_rx) = std::sync::mpsc::channel();
    let (stopped2_tx, stopped2_rx) = std::sync::mpsc::channel();
    let w1_tx = Arc::new(Mutex::new(Some(w1_delayed_tx)));
    let w2_tx = Arc::new(Mutex::new(Some(w2_entered_tx)));
    let stop1_rx = Arc::new(Mutex::new(stopped1_rx));
    let stop2_rx = Arc::new(Mutex::new(stopped2_rx));

    let worker = Worker::new(
        qname,
        move |job| {
            if job.name() == "wave-1" {
                job.move_to_delayed(30_000)
                    .map_err(|e| bunqueue_client::ProcessError::unrecoverable(e.to_string()))?;
                if let Some(tx) = w1_tx.lock().unwrap_or_else(|p| p.into_inner()).take() {
                    let _ = tx.send(());
                }
                let _ = stop1_rx
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .recv_timeout(Duration::from_secs(2));
                thread::sleep(Duration::from_millis(60));
                Ok(Value::Nil)
            } else {
                if let Some(tx) = w2_tx.lock().unwrap_or_else(|p| p.into_inner()).take() {
                    let _ = tx.send(());
                }
                let _ = stop2_rx
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .recv_timeout(Duration::from_secs(2));
                thread::sleep(Duration::from_millis(180));
                Ok(Value::from("wave2-ok"))
            }
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                ..Default::default()
            },
            concurrency: 2,
            batch_size: 2,
            poll_timeout_ms: 50,
            heartbeat_interval: Some(Duration::from_millis(35)),
            ..Default::default()
        },
    );

    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());
    w1_delayed_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("wave-1 moved to delayed");
    w2_entered_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("wave-2 started");
    worker.stop();
    stopped_flag.store(true, Ordering::Release);
    let _ = stopped1_tx.send(());
    let _ = stopped2_tx.send(());

    let run_res = handle.join().expect("worker thread");
    worker.close();

    assert!(run_res.is_ok(), "worker run must exit cleanly: {run_res:?}");
    assert_eq!(queue.get_state(&j_w1.id()).expect("w1 state"), "delayed");
    assert_eq!(queue.get_state(&w2_id).expect("w2 state"), "completed");
    assert_eq!(
        queue.get_result(&w2_id).expect("w2 result"),
        Value::from("wave2-ok")
    );
    let post_stop_hbs = wave2_hb_after_stop.load(Ordering::SeqCst);
    assert!(
        post_stop_hbs >= 2,
        "wave-2 must keep receiving JobHeartbeatB after stop() in wave-1, got {post_stop_hbs}"
    );

    queue.obliterate().expect("cleanup");
    queue.close();
}

#[test]
fn skeptic_r1_8_reentrant_close_inside_processor_acks_self_and_peer_cleanly() {
    let server = Server::start();
    let options = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    };

    // Part A: Worker::run() with 2 concurrent jobs; one calls worker.close() inside its processor.
    let qname = unique("reentrant-close-run");
    let queue = Queue::new(qname.clone(), options.clone());
    let j_closer = queue
        .add(
            "closer",
            Value::from("c"),
            JobOptions {
                durable: Some(true),
                ..Default::default()
            },
        )
        .expect("add closer");
    let j_peer = queue
        .add(
            "peer",
            Value::from("p"),
            JobOptions {
                durable: Some(true),
                ..Default::default()
            },
        )
        .expect("add peer");

    let closed_events = Arc::new(AtomicUsize::new(0));
    let closed_t = closed_events.clone();
    let telemetry: bunqueue_client::TelemetryCallback = Arc::new(move |event| {
        if matches!(event, bunqueue_client::TelemetryEvent::Closed) {
            closed_t.fetch_add(1, Ordering::SeqCst);
        }
    });

    let worker_slot: Arc<Mutex<Option<Worker>>> = Arc::new(Mutex::new(None));
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let (close_done_tx, close_done_rx) = std::sync::mpsc::channel();
    let close_done_rx = Arc::new(Mutex::new(close_done_rx));
    let closed_during_proc = Arc::new(AtomicUsize::new(usize::MAX));

    let (slot_p, bar_p, close_tx, close_rx, closed_p, closed_rec) = (
        worker_slot.clone(),
        barrier.clone(),
        Arc::new(Mutex::new(Some(close_done_tx))),
        close_done_rx,
        closed_events.clone(),
        closed_during_proc.clone(),
    );
    let worker = Worker::new(
        qname.clone(),
        move |job| {
            bar_p.wait();
            if job.name() == "closer" {
                let w = slot_p
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .clone()
                    .expect("worker handle");
                w.close();
                closed_rec.store(closed_p.load(Ordering::SeqCst), Ordering::SeqCst);
                if let Some(tx) = close_tx.lock().unwrap_or_else(|p| p.into_inner()).take() {
                    let _ = tx.send(());
                }
                thread::sleep(Duration::from_millis(30));
                Ok(Value::from("closer-ok"))
            } else {
                let _ = close_rx
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .recv_timeout(Duration::from_secs(2));
                thread::sleep(Duration::from_millis(90));
                job.update_progress(50.0, Some("still-open"))
                    .map_err(|e| bunqueue_client::ProcessError::unrecoverable(e.to_string()))?;
                Ok(Value::from("peer-ok"))
            }
        },
        WorkerOptions {
            connection: ConnectionOptions {
                telemetry: Some(telemetry.clone()),
                ..options.clone()
            },
            concurrency: 2,
            batch_size: 2,
            poll_timeout_ms: 200,
            heartbeat_interval: Some(Duration::from_millis(35)),
            ..Default::default()
        },
    );
    *worker_slot.lock().unwrap() = Some(worker.clone());

    let runner = worker.clone();
    let run_res = thread::spawn(move || runner.run())
        .join()
        .expect("worker thread");
    *worker_slot.lock().unwrap() = None;

    assert!(
        run_res.is_ok(),
        "re-entrant Worker::close() inside processor must let batch ACK and return Ok(()), got {run_res:?}"
    );
    assert_eq!(
        closed_during_proc.load(Ordering::SeqCst),
        0,
        "re-entrant Worker::close() must defer connection teardown until after batch finishes"
    );
    assert_eq!(
        closed_events.load(Ordering::SeqCst),
        4,
        "deferred close must tear down all 4 connections once Worker::run() exits"
    );
    assert_eq!(
        queue.get_state(&j_closer.id()).expect("closer state"),
        "completed"
    );
    assert_eq!(
        queue.get_result(&j_closer.id()).expect("closer result"),
        Value::from("closer-ok")
    );
    assert_eq!(
        queue.get_state(&j_peer.id()).expect("peer state"),
        "completed"
    );
    assert_eq!(
        queue.get_result(&j_peer.id()).expect("peer result"),
        Value::from("peer-ok")
    );

    let observer = Connection::new(options.clone());
    let list = observer
        .call(vec![(Value::from("cmd"), Value::from("ListWorkers"))])
        .expect("list workers");
    let workers = list
        .iter()
        .find(|(k, _)| k.as_str() == Some("data"))
        .and_then(|(_, v)| v.as_map())
        .and_then(|d| {
            d.iter()
                .find(|(k, _)| k.as_str() == Some("workers"))
                .and_then(|(_, v)| v.as_array())
        })
        .expect("workers array");
    assert!(
        workers.is_empty(),
        "deferred close must unregister worker before returning from Worker::run()"
    );
    observer.close();
    queue.obliterate().expect("cleanup run queue");
    queue.close();

    // Part B: Worker::run_once() with re-entrant Worker::close() inside processor.
    let qname_once = unique("reentrant-close-once");
    let queue_once = Queue::new(qname_once.clone(), options.clone());
    let j_once = queue_once
        .add(
            "once-closer",
            Value::from("once"),
            JobOptions {
                durable: Some(true),
                ..Default::default()
            },
        )
        .expect("add once job");
    let closed_once = Arc::new(AtomicUsize::new(0));
    let closed_once_t = closed_once.clone();
    let telemetry_once: bunqueue_client::TelemetryCallback = Arc::new(move |event| {
        if matches!(event, bunqueue_client::TelemetryEvent::Closed) {
            closed_once_t.fetch_add(1, Ordering::SeqCst);
        }
    });
    let slot_once: Arc<Mutex<Option<Worker>>> = Arc::new(Mutex::new(None));
    let slot_once_p = slot_once.clone();
    let worker_once = Worker::new(
        qname_once,
        move |_| {
            let w = slot_once_p
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone()
                .expect("worker_once");
            w.close();
            Ok(Value::from("run-once-ok"))
        },
        WorkerOptions {
            connection: ConnectionOptions {
                telemetry: Some(telemetry_once),
                ..options
            },
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 200,
            heartbeat_interval: Some(Duration::from_millis(40)),
            ..Default::default()
        },
    );
    *slot_once.lock().unwrap() = Some(worker_once.clone());
    let once_res = worker_once.run_once();
    *slot_once.lock().unwrap() = None;

    assert_eq!(
        once_res.expect("run_once with re-entrant close must ACK cleanly"),
        1
    );
    assert_eq!(
        closed_once.load(Ordering::SeqCst),
        4,
        "deferred close must tear down all 4 connections after run_once() finishes"
    );
    assert_eq!(
        queue_once.get_state(&j_once.id()).expect("once state"),
        "completed"
    );
    assert_eq!(
        queue_once.get_result(&j_once.id()).expect("once result"),
        Value::from("run-once-ok")
    );
    assert_eq!(
        worker_once
            .run_once()
            .expect("follow-up run_once after deferred close returns 0"),
        0
    );
    queue_once.obliterate().expect("cleanup once queue");
    queue_once.close();
}
