mod support;

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bunqueue_client::{
    Connection, ConnectionOptions, Error, JobOptions, Queue, Value, Worker, WorkerOptions,
};
use rmpv::decode::read_value;
use rmpv::encode::write_value;
use support::Server;

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("rust-worker-audit-{prefix}-{nanos}")
}

fn read_frame(stream: &mut std::net::TcpStream) -> Option<Value> {
    let mut header = [0_u8; 4];
    if stream.read_exact(&mut header).is_err() {
        return None;
    }
    let length = u32::from_be_bytes(header) as usize;
    let mut body = vec![0_u8; length];
    if stream.read_exact(&mut body).is_err() {
        return None;
    }
    read_value(&mut body.as_slice()).ok()
}

fn write_frame(stream: &mut std::net::TcpStream, value: &Value) {
    let mut body = Vec::new();
    write_value(&mut body, value).expect("encode response");
    let header = (body.len() as u32).to_be_bytes();
    let _ = stream.write_all(&header);
    let _ = stream.write_all(&body);
    let _ = stream.flush();
}

fn field<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    value.as_map().and_then(|entries| {
        entries
            .iter()
            .find(|(k, _)| k.as_str() == Some(key))
            .map(|(_, v)| v)
    })
}

fn cmd_name(value: &Value) -> &str {
    field(value, "cmd").and_then(Value::as_str).unwrap_or("")
}

fn req_id(value: &Value) -> String {
    field(value, "reqId")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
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
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nonblocking");
    let done = Arc::new(AtomicBool::new(false));
    let done_clone = done.clone();
    let pullb_count = Arc::new(AtomicUsize::new(0));
    let pullb_count_s = pullb_count.clone();

    let server_handle = thread::spawn(move || {
        let mut conns = Vec::new();
        while !done_clone.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                    let pullb = pullb_count_s.clone();
                    conns.push(thread::spawn(move || {
                        while let Some(req) = read_frame(&mut stream) {
                            let id = req_id(&req);
                            match cmd_name(&req) {
                                "RegisterWorker" | "UnregisterWorker" => {
                                    write_frame(
                                        &mut stream,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(id)),
                                            (Value::from("data"), Value::Map(Vec::new())),
                                        ]),
                                    );
                                }
                                "PULLB" => {
                                    let batch_idx = pullb.fetch_add(1, Ordering::SeqCst);
                                    let resp = if batch_idx == 0 {
                                        // S3: Job 0 valid, Job 1 not a map
                                        Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(id)),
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
                                                Value::Array(vec![
                                                    Value::from("tok1"),
                                                    Value::from("tok2"),
                                                ]),
                                            ),
                                        ])
                                    } else {
                                        // M9: Empty token
                                        Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(id)),
                                            (
                                                Value::from("jobs"),
                                                Value::Array(vec![Value::Map(vec![
                                                    (Value::from("id"), Value::from("j2")),
                                                    (Value::from("name"), Value::from("ok")),
                                                ])]),
                                            ),
                                            (
                                                Value::from("tokens"),
                                                Value::Array(vec![Value::from("")]),
                                            ),
                                        ])
                                    };
                                    write_frame(&mut stream, &resp);
                                }
                                _ => break,
                            }
                        }
                    }));
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
        for h in conns {
            let _ = h.join();
        }
    });

    let invocations = Arc::new(AtomicUsize::new(0));
    let inv_clone = invocations.clone();
    let worker = Worker::new(
        "malformed-pullb",
        move |_| {
            inv_clone.fetch_add(1, Ordering::SeqCst);
            Ok(Value::Nil)
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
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
    done.store(true, Ordering::Release);
    server_handle.join().expect("mock server thread");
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
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    let ack_attempts = Arc::new(AtomicUsize::new(0));
    let ack_has_nil_result = Arc::new(AtomicBool::new(false));
    let ack_conn_ids = Arc::new(Mutex::new(Vec::new()));
    let pull_conn_id = Arc::new(AtomicUsize::new(0));
    let stop_mock = Arc::new(AtomicBool::new(false));

    let ack_attempts_s = ack_attempts.clone();
    let ack_nil_s = ack_has_nil_result.clone();
    let ack_conns_s = ack_conn_ids.clone();
    let pull_conn_s = pull_conn_id.clone();
    let stop_s = stop_mock.clone();

    let server_handle = thread::spawn(move || {
        listener.set_nonblocking(true).expect("nonblocking");
        let mut next_conn_id = 1usize;
        let mut threads = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let conn_id = next_conn_id;
                    next_conn_id += 1;
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
                    let ack_attempts = ack_attempts_s.clone();
                    let ack_nil = ack_nil_s.clone();
                    let ack_conns = ack_conns_s.clone();
                    let pull_conn = pull_conn_s.clone();
                    threads.push(thread::spawn(move || {
                        while let Some(req) = read_frame(&mut stream) {
                            let id = req_id(&req);
                            match cmd_name(&req) {
                                "RegisterWorker" | "UnregisterWorker" => {
                                    write_frame(
                                        &mut stream,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(id)),
                                            (Value::from("data"), Value::Map(Vec::new())),
                                        ]),
                                    );
                                }
                                "PULLB" => {
                                    pull_conn.store(conn_id, Ordering::SeqCst);
                                    write_frame(
                                        &mut stream,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(id)),
                                            (
                                                Value::from("jobs"),
                                                Value::Array(vec![Value::Map(vec![
                                                    (Value::from("id"), Value::from("job-nil")),
                                                    (Value::from("name"), Value::from("work")),
                                                ])]),
                                            ),
                                            (
                                                Value::from("tokens"),
                                                Value::Array(vec![Value::from("tok-nil")]),
                                            ),
                                        ]),
                                    );
                                }
                                "ACK" => {
                                    ack_conns.lock().unwrap().push(conn_id);
                                    if field(&req, "result").is_some_and(Value::is_nil) {
                                        ack_nil.store(true, Ordering::SeqCst);
                                    }
                                    let attempt = ack_attempts.fetch_add(1, Ordering::SeqCst);
                                    if attempt < 2 {
                                        write_frame(
                                            &mut stream,
                                            &Value::Map(vec![
                                                (Value::from("ok"), Value::from(false)),
                                                (Value::from("reqId"), Value::from(id)),
                                                (
                                                    Value::from("error"),
                                                    Value::from(
                                                        "PostgreSQL operation queue is saturated",
                                                    ),
                                                ),
                                            ]),
                                        );
                                    } else {
                                        write_frame(
                                            &mut stream,
                                            &Value::Map(vec![
                                                (Value::from("ok"), Value::from(true)),
                                                (Value::from("reqId"), Value::from(id)),
                                            ]),
                                        );
                                    }
                                }
                                _ => break,
                            }
                        }
                    }));
                }
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
        for t in threads {
            let _ = t.join();
        }
    });

    let worker = Worker::new(
        "ack-retry",
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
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
    stop_mock.store(true, Ordering::Release);
    server_handle.join().expect("mock server");

    assert_eq!(ack_attempts.load(Ordering::SeqCst), 3);
    assert!(
        ack_has_nil_result.load(Ordering::SeqCst),
        "ACK(Ok(Value::Nil)) must preserve explicit result: Nil"
    );
    let pull_id = pull_conn_id.load(Ordering::SeqCst);
    let ack_ids = ack_conn_ids.lock().unwrap();
    assert!(
        ack_ids.iter().all(|&id| id != pull_id),
        "ACK must run on a separate connection from PULLB (pull={pull_id}, ack={ack_ids:?})"
    );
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

    // 2. close() while blocked in 30s PULLB must return promptly (< 2s)
    let long_poll_listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind long-poll mock");
    let long_poll_port = long_poll_listener.local_addr().expect("addr").port();
    long_poll_listener.set_nonblocking(true).expect("nb");
    let stop_lp = Arc::new(AtomicBool::new(false));
    let stop_lp_s = stop_lp.clone();
    let (pullb_arrived_tx, pullb_arrived_rx) = std::sync::mpsc::channel();
    let pullb_tx = Arc::new(Mutex::new(Some(pullb_arrived_tx)));
    let pullb_tx_s = pullb_tx.clone();
    let lp_server = thread::spawn(move || {
        let mut conns = Vec::new();
        while !stop_lp_s.load(Ordering::Acquire) {
            match long_poll_listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                    let tx_holder = pullb_tx_s.clone();
                    conns.push(thread::spawn(move || {
                        while let Some(req) = read_frame(&mut stream) {
                            let id = req_id(&req);
                            match cmd_name(&req) {
                                "RegisterWorker" | "UnregisterWorker" => {
                                    write_frame(
                                        &mut stream,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(id)),
                                            (Value::from("data"), Value::Map(Vec::new())),
                                        ]),
                                    );
                                }
                                "PULLB" => {
                                    if let Some(tx) =
                                        tx_holder.lock().unwrap_or_else(|p| p.into_inner()).take()
                                    {
                                        let _ = tx.send(());
                                    }
                                    // Hold the long-poll open until the client shuts down the socket.
                                    let mut drain = [0_u8; 32];
                                    while matches!(stream.read(&mut drain), Ok(n) if n > 0) {}
                                    break;
                                }
                                _ => break,
                            }
                        }
                    }));
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
        for c in conns {
            let _ = c.join();
        }
    });

    let worker = Worker::new(
        unique("long-poll-close"),
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: long_poll_port,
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
    stop_lp.store(true, Ordering::Release);
    lp_server.join().expect("long-poll server");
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
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    let stop_mock = Arc::new(AtomicBool::new(false));
    let reg_conn = Arc::new(AtomicUsize::new(0));
    let hb_conn = Arc::new(AtomicUsize::new(0));
    let unreg_conn = Arc::new(AtomicUsize::new(0));
    let permanent_ack_attempts = Arc::new(AtomicUsize::new(0));

    let stop_s = stop_mock.clone();
    let reg_s = reg_conn.clone();
    let hb_s = hb_conn.clone();
    let unreg_s = unreg_conn.clone();
    let ack_s = permanent_ack_attempts.clone();

    let server = thread::spawn(move || {
        listener.set_nonblocking(true).expect("nb");
        let mut next_id = 1usize;
        let mut threads = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let cid = next_id;
                    next_id += 1;
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                    let reg = reg_s.clone();
                    let hb = hb_s.clone();
                    let unreg = unreg_s.clone();
                    let ack = ack_s.clone();
                    threads.push(thread::spawn(move || {
                        let mut pulled = false;
                        while let Some(req) = read_frame(&mut stream) {
                            let id = req_id(&req);
                            match cmd_name(&req) {
                                "RegisterWorker" => {
                                    reg.store(cid, Ordering::SeqCst);
                                    write_frame(
                                        &mut stream,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(id)),
                                            (Value::from("data"), Value::Map(Vec::new())),
                                        ]),
                                    );
                                }
                                "Heartbeat" => {
                                    hb.store(cid, Ordering::SeqCst);
                                    write_frame(
                                        &mut stream,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(id)),
                                            (
                                                Value::from("data"),
                                                Value::Map(vec![(
                                                    Value::from("ok"),
                                                    Value::from(true),
                                                )]),
                                            ),
                                        ]),
                                    );
                                }
                                "UnregisterWorker" => {
                                    unreg.store(cid, Ordering::SeqCst);
                                    write_frame(
                                        &mut stream,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(id)),
                                            (
                                                Value::from("data"),
                                                Value::Map(vec![(
                                                    Value::from("removed"),
                                                    Value::from(true),
                                                )]),
                                            ),
                                        ]),
                                    );
                                }
                                "PULLB" => {
                                    if !pulled {
                                        pulled = true;
                                        write_frame(
                                            &mut stream,
                                            &Value::Map(vec![
                                                (Value::from("ok"), Value::from(true)),
                                                (Value::from("reqId"), Value::from(id)),
                                                (
                                                    Value::from("jobs"),
                                                    Value::Array(vec![Value::Map(vec![
                                                        (Value::from("id"), Value::from("j-perm")),
                                                        (Value::from("name"), Value::from("w")),
                                                    ])]),
                                                ),
                                                (
                                                    Value::from("tokens"),
                                                    Value::Array(vec![Value::from("t-perm")]),
                                                ),
                                            ]),
                                        );
                                    } else {
                                        write_frame(
                                            &mut stream,
                                            &Value::Map(vec![
                                                (Value::from("ok"), Value::from(true)),
                                                (Value::from("reqId"), Value::from(id)),
                                                (Value::from("jobs"), Value::Array(Vec::new())),
                                                (Value::from("tokens"), Value::Array(Vec::new())),
                                            ]),
                                        );
                                    }
                                }
                                "ACK" => {
                                    ack.fetch_add(1, Ordering::SeqCst);
                                    write_frame(
                                        &mut stream,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(false)),
                                            (Value::from("reqId"), Value::from(id)),
                                            (Value::from("error"), Value::from("Invalid token")),
                                        ]),
                                    );
                                }
                                _ => break,
                            }
                        }
                    }));
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
        for t in threads {
            let _ = t.join();
        }
    });

    let worker = Worker::new(
        "fencing-and-perm",
        |_| Ok(Value::from("ok")),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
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
    let deadline = Instant::now() + Duration::from_secs(2);
    while hb_conn.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    worker.stop();
    let _ = handle.join();
    worker.close();
    stop_mock.store(true, Ordering::Release);
    let _ = server.join();

    let reg = reg_conn.load(Ordering::SeqCst);
    assert!(reg > 0, "RegisterWorker must be sent");
    assert_eq!(
        hb_conn.load(Ordering::SeqCst),
        reg,
        "Heartbeat must use the same socket as RegisterWorker for clientId fencing"
    );
    assert_eq!(
        unreg_conn.load(Ordering::SeqCst),
        reg,
        "UnregisterWorker must use the same socket as RegisterWorker for clientId fencing"
    );
    assert_eq!(
        permanent_ack_attempts.load(Ordering::SeqCst),
        1,
        "permanent ACK error must fail fast without retrying"
    );
}

#[test]
fn skeptic_r2_heartbeat_reregistration_never_blocks_behind_inflight_pullb() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nb");

    let stop_mock = Arc::new(AtomicBool::new(false));
    let register_count = Arc::new(AtomicUsize::new(0));
    let hb_count = Arc::new(AtomicUsize::new(0));
    let release_pullb = Arc::new((Mutex::new(false), std::sync::Condvar::new()));

    let (pullb_arrived_tx, pullb_arrived_rx) = std::sync::mpsc::channel();
    let pullb_tx = Arc::new(Mutex::new(Some(pullb_arrived_tx)));
    let (rereg_tx, rereg_rx) = std::sync::mpsc::channel();
    let rereg_holder = Arc::new(Mutex::new(Some(rereg_tx)));

    let stop_s = stop_mock.clone();
    let reg_s = register_count.clone();
    let hb_s = hb_count.clone();
    let release_s = release_pullb.clone();
    let pullb_tx_s = pullb_tx.clone();
    let rereg_s = rereg_holder.clone();

    let server = thread::spawn(move || {
        let mut conns = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(4)));
                    let reg = reg_s.clone();
                    let hb = hb_s.clone();
                    let release = release_s.clone();
                    let pullb_tx = pullb_tx_s.clone();
                    let rereg = rereg_s.clone();
                    conns.push(thread::spawn(move || {
                        while let Some(req) = read_frame(&mut stream) {
                            let id = req_id(&req);
                            match cmd_name(&req) {
                                "RegisterWorker" => {
                                    let n = reg.fetch_add(1, Ordering::SeqCst) + 1;
                                    write_frame(
                                        &mut stream,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(id)),
                                            (Value::from("data"), Value::Map(Vec::new())),
                                        ]),
                                    );
                                    if n >= 2 {
                                        if let Some(tx) =
                                            rereg.lock().unwrap_or_else(|p| p.into_inner()).take()
                                        {
                                            let _ = tx.send(());
                                        }
                                    }
                                }
                                "Heartbeat" => {
                                    let n = hb.fetch_add(1, Ordering::SeqCst);
                                    if n == 0 {
                                        write_frame(
                                            &mut stream,
                                            &Value::Map(vec![
                                                (Value::from("ok"), Value::from(false)),
                                                (Value::from("reqId"), Value::from(id)),
                                                (
                                                    Value::from("error"),
                                                    Value::from("Worker not found"),
                                                ),
                                            ]),
                                        );
                                    } else {
                                        write_frame(
                                            &mut stream,
                                            &Value::Map(vec![
                                                (Value::from("ok"), Value::from(true)),
                                                (Value::from("reqId"), Value::from(id)),
                                                (
                                                    Value::from("data"),
                                                    Value::Map(vec![(
                                                        Value::from("ok"),
                                                        Value::from(true),
                                                    )]),
                                                ),
                                            ]),
                                        );
                                    }
                                }
                                "PULLB" => {
                                    if let Some(tx) =
                                        pullb_tx.lock().unwrap_or_else(|p| p.into_inner()).take()
                                    {
                                        let _ = tx.send(());
                                    }
                                    let (lock, cvar) = &*release;
                                    let deadline = Instant::now() + Duration::from_secs(2);
                                    let mut released =
                                        lock.lock().unwrap_or_else(|p| p.into_inner());
                                    while !*released {
                                        let rem =
                                            deadline.saturating_duration_since(Instant::now());
                                        if rem.is_zero() {
                                            break;
                                        }
                                        let (g, _) = cvar
                                            .wait_timeout(released, rem)
                                            .unwrap_or_else(|p| p.into_inner());
                                        released = g;
                                    }
                                    write_frame(
                                        &mut stream,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(id)),
                                            (Value::from("jobs"), Value::Array(Vec::new())),
                                            (Value::from("tokens"), Value::Array(Vec::new())),
                                        ]),
                                    );
                                }
                                "UnregisterWorker" => {
                                    write_frame(
                                        &mut stream,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(id)),
                                            (
                                                Value::from("data"),
                                                Value::Map(vec![(
                                                    Value::from("removed"),
                                                    Value::from(true),
                                                )]),
                                            ),
                                        ]),
                                    );
                                }
                                _ => break,
                            }
                        }
                    }));
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
        for c in conns {
            let _ = c.join();
        }
    });

    let worker = Worker::new(
        "hb-nonblocking-rereg",
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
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
        .expect("PULLB must reach mock server");

    // While PULLB is held open for 2s, Heartbeat returns Worker not found and must
    // re-register in < 500ms without blocking behind pull_connection.inner.
    let started = Instant::now();
    let reregistered = rereg_rx.recv_timeout(Duration::from_millis(500)).is_ok();
    let rereg_elapsed = started.elapsed();

    // Unblock PULLB and shut down cleanly before asserting so no threads ever leak.
    {
        let (lock, cvar) = &*release_pullb;
        *lock.lock().unwrap_or_else(|p| p.into_inner()) = true;
        cvar.notify_all();
    }
    worker.stop();
    let run_res = worker_handle.join().expect("worker thread");
    worker.close();
    stop_mock.store(true, Ordering::Release);
    server.join().expect("mock server thread");

    assert!(run_res.is_ok(), "worker run must exit cleanly: {run_res:?}");
    assert!(
        reregistered,
        "heartbeat re-registration blocked behind in-flight PULLB (waited {rereg_elapsed:?}, registers={})",
        register_count.load(Ordering::SeqCst)
    );
}

#[test]
fn skeptic_r1_2_stop_during_multi_wave_batch_keeps_heartbeats_alive_for_wave_2() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nb");
    let stop_mock = Arc::new(AtomicBool::new(false));
    let wave2_hb_count = Arc::new(AtomicUsize::new(0));
    let wave2_acked = Arc::new(AtomicBool::new(false));

    let (stop_s, hb_s, ack_s) = (
        stop_mock.clone(),
        wave2_hb_count.clone(),
        wave2_acked.clone(),
    );
    let server = thread::spawn(move || {
        let mut conns = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(4)));
                    let (hb, ack) = (hb_s.clone(), ack_s.clone());
                    conns.push(thread::spawn(move || {
                        let mut pulled = false;
                        while let Some(req) = read_frame(&mut stream) {
                            let id = req_id(&req);
                            match cmd_name(&req) {
                                "RegisterWorker" | "UnregisterWorker" | "Heartbeat"
                                | "MoveToDelayed" => {
                                    write_frame(
                                        &mut stream,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(id)),
                                            (Value::from("data"), Value::Map(Vec::new())),
                                        ]),
                                    );
                                }
                                "JobHeartbeatB" => {
                                    if let Some(ids) = field(&req, "ids").and_then(Value::as_array)
                                    {
                                        if ids.iter().any(|v| v.as_str() == Some("wave-2")) {
                                            hb.fetch_add(1, Ordering::SeqCst);
                                        }
                                    }
                                    write_frame(
                                        &mut stream,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(id)),
                                            (Value::from("data"), Value::Map(Vec::new())),
                                        ]),
                                    );
                                }
                                "PULLB" => {
                                    if !pulled {
                                        pulled = true;
                                        write_frame(
                                            &mut stream,
                                            &Value::Map(vec![
                                                (Value::from("ok"), Value::from(true)),
                                                (Value::from("reqId"), Value::from(id)),
                                                (
                                                    Value::from("jobs"),
                                                    Value::Array(vec![
                                                        Value::Map(vec![
                                                            (
                                                                Value::from("id"),
                                                                Value::from("wave-1"),
                                                            ),
                                                            (
                                                                Value::from("name"),
                                                                Value::from("w1"),
                                                            ),
                                                        ]),
                                                        Value::Map(vec![
                                                            (
                                                                Value::from("id"),
                                                                Value::from("wave-2"),
                                                            ),
                                                            (
                                                                Value::from("name"),
                                                                Value::from("w2"),
                                                            ),
                                                        ]),
                                                    ]),
                                                ),
                                                (
                                                    Value::from("tokens"),
                                                    Value::Array(vec![
                                                        Value::from("tok-w1"),
                                                        Value::from("tok-w2"),
                                                    ]),
                                                ),
                                            ]),
                                        );
                                    } else {
                                        write_frame(
                                            &mut stream,
                                            &Value::Map(vec![
                                                (Value::from("ok"), Value::from(true)),
                                                (Value::from("reqId"), Value::from(id)),
                                                (Value::from("jobs"), Value::Array(Vec::new())),
                                                (Value::from("tokens"), Value::Array(Vec::new())),
                                            ]),
                                        );
                                    }
                                }
                                "ACK" => {
                                    if field(&req, "id").and_then(Value::as_str) == Some("wave-2") {
                                        ack.store(true, Ordering::SeqCst);
                                    }
                                    write_frame(
                                        &mut stream,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(id)),
                                        ]),
                                    );
                                }
                                _ => break,
                            }
                        }
                    }));
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
        for c in conns {
            let _ = c.join();
        }
    });

    let (w1_delayed_tx, w1_delayed_rx) = std::sync::mpsc::channel();
    let (stopped_tx, stopped_rx) = std::sync::mpsc::channel();
    let w1_tx = Arc::new(Mutex::new(Some(w1_delayed_tx)));
    let stop_rx = Arc::new(Mutex::new(stopped_rx));

    let worker = Worker::new(
        "multi-wave-stop",
        move |job| {
            if job.id() == "wave-1" {
                job.move_to_delayed(30_000)
                    .map_err(|e| bunqueue_client::ProcessError::unrecoverable(e.to_string()))?;
                if let Some(tx) = w1_tx.lock().unwrap_or_else(|p| p.into_inner()).take() {
                    let _ = tx.send(());
                }
                let _ = stop_rx
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .recv_timeout(Duration::from_secs(2));
                thread::sleep(Duration::from_millis(60));
                Ok(Value::Nil)
            } else {
                thread::sleep(Duration::from_millis(180));
                Ok(Value::from("wave2-ok"))
            }
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
                ..Default::default()
            },
            concurrency: 1,
            batch_size: 2,
            poll_timeout_ms: 50,
            heartbeat_interval: Some(Duration::from_millis(35)),
            ..Default::default()
        },
    );

    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());
    w1_delayed_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("wave-1 moved to delayed");
    worker.stop();
    let _ = stopped_tx.send(());

    let run_res = handle.join().expect("worker thread");
    worker.close();
    stop_mock.store(true, Ordering::Release);
    server.join().expect("mock server");

    assert!(run_res.is_ok(), "worker run must exit cleanly: {run_res:?}");
    assert!(
        wave2_acked.load(Ordering::SeqCst),
        "wave-2 job must finish and ACK cleanly"
    );
    assert!(
        wave2_hb_count.load(Ordering::SeqCst) >= 2,
        "wave-2 must keep receiving JobHeartbeatB after stop() in wave-1, got {}",
        wave2_hb_count.load(Ordering::SeqCst)
    );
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
