mod support;

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bunqueue_client::{
    BulkEntry, Connection, ConnectionOptions, Error, FlowJob, FlowProducer, JobOptions,
    ProcessError, Queue, TelemetryCallback, TelemetryEvent, TlsOptions, Value, Worker,
    WorkerOptions,
};
use rmpv::decode::read_value;
use rmpv::encode::write_value;
use support::Server;

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("rust-v2-{prefix}-{nanos}")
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
    let mut framed = Vec::with_capacity(4 + body.len());
    framed.extend_from_slice(&(body.len() as u32).to_be_bytes());
    framed.extend_from_slice(&body);
    let _ = stream.write_all(&framed);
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

fn ok_resp(id: String) -> Value {
    Value::Map(vec![
        (Value::from("ok"), Value::from(true)),
        (Value::from("reqId"), Value::from(id)),
        (Value::from("data"), Value::Map(Vec::new())),
    ])
}

#[test]
fn v2_worker_stop_interrupts_idle_long_poll_promptly() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nb");
    let stop_mock = Arc::new(AtomicBool::new(false));
    let stop_s = stop_mock.clone();
    let (pull_tx, pull_rx) = mpsc::channel();
    let pull_holder = Arc::new(Mutex::new(Some(pull_tx)));
    let pull_s = pull_holder.clone();

    let server = thread::spawn(move || {
        let mut conns = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(6)));
                    let pull_s = pull_s.clone();
                    conns.push(thread::spawn(move || {
                        while let Some(req) = read_frame(&mut stream) {
                            let id = req_id(&req);
                            match cmd_name(&req) {
                                "RegisterWorker" | "UnregisterWorker" => {
                                    write_frame(&mut stream, &ok_resp(id));
                                }
                                "PULLB" => {
                                    if let Some(tx) =
                                        pull_s.lock().unwrap_or_else(|p| p.into_inner()).take()
                                    {
                                        let _ = tx.send(());
                                    }
                                    let mut buf = [0_u8; 16];
                                    while matches!(stream.read(&mut buf), Ok(n) if n > 0) {}
                                    break;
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

    let worker = Worker::new(
        unique("fast-stop"),
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
                ..Default::default()
            },
            poll_timeout_ms: 30_000,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let (done_tx, done_rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        let res = runner.run();
        let _ = done_tx.send(());
        res
    });

    pull_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("PULLB reached server");
    let started = Instant::now();
    worker.stop();
    let exited_fast = done_rx.recv_timeout(Duration::from_millis(500)).is_ok();
    let elapsed = started.elapsed();
    if !exited_fast {
        worker.close();
    }
    let res = handle.join().expect("worker thread");
    worker.close();
    stop_mock.store(true, Ordering::Release);
    server.join().expect("mock server");

    assert!(
        exited_fast,
        "Worker::stop() must interrupt idle PULLB within 500ms, waited {elapsed:?}"
    );
    assert!(res.is_ok(), "idle stop must return Ok(()), got {res:?}");
}

#[test]
fn v2_worker_close_does_not_stall_behind_hung_heartbeat() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nb");
    let stop_mock = Arc::new(AtomicBool::new(false));
    let stop_s = stop_mock.clone();
    let (hb_tx, hb_rx) = mpsc::channel();
    let hb_holder = Arc::new(Mutex::new(Some(hb_tx)));
    let hb_s = hb_holder.clone();

    let server = thread::spawn(move || {
        let mut conns = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                    let hb_s = hb_s.clone();
                    conns.push(thread::spawn(move || {
                        while let Some(req) = read_frame(&mut stream) {
                            let id = req_id(&req);
                            match cmd_name(&req) {
                                "RegisterWorker" => write_frame(&mut stream, &ok_resp(id)),
                                "Heartbeat" => {
                                    if let Some(tx) =
                                        hb_s.lock().unwrap_or_else(|p| p.into_inner()).take()
                                    {
                                        let _ = tx.send(());
                                    }
                                    // Blackhole heartbeat until client closes socket
                                    let mut buf = [0_u8; 16];
                                    while matches!(stream.read(&mut buf), Ok(n) if n > 0) {}
                                    break;
                                }
                                "PULLB" => {
                                    let mut buf = [0_u8; 16];
                                    while matches!(stream.read(&mut buf), Ok(n) if n > 0) {}
                                    break;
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

    let worker = Worker::new(
        unique("hung-hb-close"),
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
                command_timeout: Duration::from_secs(4),
                ..Default::default()
            },
            poll_timeout_ms: 5_000,
            heartbeat_interval: Some(Duration::from_millis(40)),
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());

    hb_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("Heartbeat reached server");
    let started = Instant::now();
    worker.close();
    let close_elapsed = started.elapsed();
    let res = handle.join().expect("worker thread");
    stop_mock.store(true, Ordering::Release);
    server.join().expect("mock server");

    assert!(
        close_elapsed < Duration::from_secs(1),
        "Worker::close() stalled behind hung Heartbeat for {close_elapsed:?}"
    );
    assert!(
        res.is_ok(),
        "idle close behind hung heartbeat must exit cleanly: {res:?}"
    );
}

#[test]
fn v2_worker_close_lets_inflight_job_ack_and_run_surfaces_settlement_errors_on_stop() {
    // Part 1: real broker mid-flight Worker::close() must let active job finish and ACK cleanly.
    let server = Server::start();
    let options = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    };
    let qname = unique("midflight-close");
    let queue = Queue::new(qname.clone(), options.clone());
    let job = queue
        .add(
            "slow-ack",
            Value::from("payload"),
            JobOptions {
                durable: Some(true),
                ..Default::default()
            },
        )
        .expect("add job");

    let (started_tx, started_rx) = mpsc::channel();
    let started_holder = Arc::new(Mutex::new(Some(started_tx)));
    let worker = Worker::new(
        qname,
        move |_| {
            if let Some(tx) = started_holder
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take()
            {
                let _ = tx.send(());
            }
            thread::sleep(Duration::from_millis(160));
            Ok(Value::from("mid-flight-ok"))
        },
        WorkerOptions {
            connection: options,
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 500,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());
    started_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("processor started");
    worker.close();
    let run_res = handle.join().expect("worker thread");
    assert!(
        run_res.is_ok(),
        "mid-flight close must let active job settle cleanly, got {run_res:?}"
    );
    assert_eq!(
        queue.get_state(&job.id()).expect("state"),
        "completed",
        "mid-flight job must be completed after Worker::close()"
    );
    assert_eq!(
        queue.get_result(&job.id()).expect("result"),
        Value::from("mid-flight-ok")
    );
    queue.obliterate().expect("cleanup");
    queue.close();

    // Part 2: if ACK fails after stop() is called while processing, Worker::run() must NOT swallow Err as Ok(()).
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nb");
    let stop_mock = Arc::new(AtomicBool::new(false));
    let stop_s = stop_mock.clone();
    let mock_server = thread::spawn(move || {
        let mut conns = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
                    conns.push(thread::spawn(move || {
                        let mut pulled = false;
                        while let Some(req) = read_frame(&mut stream) {
                            let id = req_id(&req);
                            match cmd_name(&req) {
                                "RegisterWorker" | "UnregisterWorker" => {
                                    write_frame(&mut stream, &ok_resp(id));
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
                                                        (Value::from("id"), Value::from("j-err")),
                                                        (Value::from("name"), Value::from("w")),
                                                    ])]),
                                                ),
                                                (
                                                    Value::from("tokens"),
                                                    Value::Array(vec![Value::from("tok-err")]),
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
        for c in conns {
            let _ = c.join();
        }
    });

    let (p_tx, p_rx) = mpsc::channel();
    let p_holder = Arc::new(Mutex::new(Some(p_tx)));
    let w2 = Worker::new(
        "settlement-err-on-stop",
        move |_| {
            if let Some(tx) = p_holder.lock().unwrap_or_else(|p| p.into_inner()).take() {
                let _ = tx.send(());
            }
            thread::sleep(Duration::from_millis(80));
            Ok(Value::from("done"))
        },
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
    let r2 = w2.clone();
    let h2 = thread::spawn(move || r2.run());
    p_rx.recv_timeout(Duration::from_secs(2))
        .expect("job started");
    w2.stop();
    let res2 = h2.join().expect("worker2 thread");
    w2.close();
    stop_mock.store(true, Ordering::Release);
    mock_server.join().expect("mock server");

    assert!(
        matches!(res2, Err(Error::Command(_))),
        "settlement failure after stop() must NOT be swallowed as Ok(()), got {res2:?}"
    );
}

#[test]
fn v2_batched_job_heartbeat_emits_zero_per_job_closed_events_and_batches_ids() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nb");
    let stop_mock = Arc::new(AtomicBool::new(false));
    let stop_s = stop_mock.clone();
    let max_batch_len = Arc::new(AtomicUsize::new(0));
    let max_batch_s = max_batch_len.clone();
    let job_hb_conns = Arc::new(Mutex::new(std::collections::BTreeSet::new()));
    let job_hb_conns_s = job_hb_conns.clone();
    let acks = Arc::new(AtomicUsize::new(0));
    let acks_s = acks.clone();

    let server = thread::spawn(move || {
        let mut next_cid = 1usize;
        let mut conns = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let cid = next_cid;
                    next_cid += 1;
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
                    let max_batch_s = max_batch_s.clone();
                    let job_hb_conns_s = job_hb_conns_s.clone();
                    let acks_s = acks_s.clone();
                    conns.push(thread::spawn(move || {
                        let mut sent = false;
                        while let Some(req) = read_frame(&mut stream) {
                            let id = req_id(&req);
                            match cmd_name(&req) {
                                "RegisterWorker" | "UnregisterWorker" | "Heartbeat" => {
                                    write_frame(&mut stream, &ok_resp(id));
                                }
                                "JobHeartbeatB" => {
                                    job_hb_conns_s
                                        .lock()
                                        .unwrap_or_else(|p| p.into_inner())
                                        .insert(cid);
                                    if let Some(ids) = field(&req, "ids").and_then(Value::as_array)
                                    {
                                        max_batch_s.fetch_max(ids.len(), Ordering::SeqCst);
                                    }
                                    write_frame(&mut stream, &ok_resp(id));
                                }
                                "PULLB" => {
                                    if !sent {
                                        sent = true;
                                        let jobs: Vec<Value> = (0..4)
                                            .map(|i| {
                                                Value::Map(vec![
                                                    (
                                                        Value::from("id"),
                                                        Value::from(format!("j{i}")),
                                                    ),
                                                    (Value::from("name"), Value::from("batch")),
                                                ])
                                            })
                                            .collect();
                                        let tokens: Vec<Value> = (0..4)
                                            .map(|i| Value::from(format!("tok{i}")))
                                            .collect();
                                        write_frame(
                                            &mut stream,
                                            &Value::Map(vec![
                                                (Value::from("ok"), Value::from(true)),
                                                (Value::from("reqId"), Value::from(id)),
                                                (Value::from("jobs"), Value::Array(jobs)),
                                                (Value::from("tokens"), Value::Array(tokens)),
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
                                    acks_s.fetch_add(1, Ordering::SeqCst);
                                    write_frame(&mut stream, &ok_resp(id));
                                }
                                "ACKB" => {
                                    let n = field(&req, "ids")
                                        .and_then(Value::as_array)
                                        .map_or(0, Vec::len);
                                    acks_s.fetch_add(n, Ordering::SeqCst);
                                    write_frame(&mut stream, &ok_resp(id));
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

    let closed_events = Arc::new(AtomicUsize::new(0));
    let closed_c = closed_events.clone();
    let telemetry: TelemetryCallback = Arc::new(move |event| {
        if matches!(event, TelemetryEvent::Closed) {
            closed_c.fetch_add(1, Ordering::SeqCst);
        }
    });

    let worker = Worker::new(
        "batched-hb",
        |_| {
            thread::sleep(Duration::from_millis(200));
            Ok(Value::Nil)
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
                telemetry: Some(telemetry),
                ..Default::default()
            },
            concurrency: 4,
            batch_size: 4,
            poll_timeout_ms: 50,
            heartbeat_interval: Some(Duration::from_millis(50)),
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());

    let deadline = Instant::now() + Duration::from_secs(3);
    while acks.load(Ordering::SeqCst) < 4 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    worker.stop();
    handle.join().expect("worker thread").expect("clean stop");
    let closed_before_close = closed_events.load(Ordering::SeqCst);
    worker.close();
    stop_mock.store(true, Ordering::Release);
    server.join().expect("mock server");

    assert_eq!(acks.load(Ordering::SeqCst), 4);
    assert_eq!(
        closed_before_close, 0,
        "processing jobs must emit ZERO per-job TelemetryEvent::Closed events"
    );
    assert_eq!(
        max_batch_len.load(Ordering::SeqCst),
        4,
        "all 4 concurrent active jobs must be batched into a single JobHeartbeatB"
    );
    assert_eq!(
        job_hb_conns.lock().unwrap().len(),
        1,
        "JobHeartbeatB must reuse a single shared connection"
    );
}

#[test]
fn v2_tls_slow_drip_handshake_and_close_abort_respect_deadlines() {
    let tls_server = Server::start_tls();

    // 1. Slow-drip TLS handshake peer: drips 1 byte every 40ms for 1.6s against 150ms connect_timeout.
    let drip_listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind drip");
    let drip_port = drip_listener.local_addr().expect("addr").port();
    let drip_thread = thread::spawn(move || {
        let (mut stream, _) = drip_listener.accept().expect("accept drip");
        // Send partial TLS handshake record header + 1 byte every 40ms
        let fake_record = [
            0x16_u8, 0x03, 0x03, 0x00, 0x40, 0x02, 0x00, 0x00, 0x3c, 0x03, 0x03,
        ];
        for i in 0..40 {
            let byte = fake_record.get(i).copied().unwrap_or(0x00);
            if stream.write_all(&[byte]).is_err() {
                break;
            }
            let _ = stream.flush();
            thread::sleep(Duration::from_millis(40));
        }
    });

    let drip_conn = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port: drip_port,
        tls: Some(TlsOptions {
            ca_file: tls_server.ca_file(),
        }),
        connect_timeout: Duration::from_millis(150),
        ..Default::default()
    });
    let started = Instant::now();
    let drip_res = drip_conn.ensure_connected();
    let drip_elapsed = started.elapsed();
    drip_conn.close();
    drip_thread.join().expect("drip thread");

    assert!(
        matches!(drip_res, Err(Error::Timeout(_))),
        "slow-drip TLS handshake must return Error::Timeout, got {drip_res:?}"
    );
    assert!(
        drip_elapsed < Duration::from_millis(600),
        "slow-drip TLS handshake bypassed connect_timeout: took {drip_elapsed:?}"
    );

    // 2. Connection::close() must immediately abort a hung TLS handshake (< 400ms vs 2s connect_timeout).
    let hang_listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind hang");
    let hang_port = hang_listener.local_addr().expect("addr").port();
    let (acc_tx, acc_rx) = mpsc::channel();
    let hang_thread = thread::spawn(move || {
        let (mut stream, _) = hang_listener.accept().expect("accept hang");
        let _ = acc_tx.send(());
        let mut buf = [0_u8; 64];
        let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
        while matches!(stream.read(&mut buf), Ok(n) if n > 0) {}
    });

    let hang_conn = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port: hang_port,
        tls: Some(TlsOptions {
            ca_file: tls_server.ca_file(),
        }),
        connect_timeout: Duration::from_secs(2),
        ..Default::default()
    });
    let connector = hang_conn.clone();
    let connect_handle = thread::spawn(move || connector.ensure_connected());
    acc_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("TCP accepted");
    thread::sleep(Duration::from_millis(30));

    let close_started = Instant::now();
    hang_conn.close();
    let connect_res = connect_handle.join().expect("connect thread");
    let close_elapsed = close_started.elapsed();
    hang_thread.join().expect("hang thread");

    assert!(
        matches!(connect_res, Err(Error::Closed)),
        "close() during hung TLS handshake must return Error::Closed, got {connect_res:?}"
    );
    assert!(
        close_elapsed < Duration::from_millis(400),
        "close() during hung TLS handshake must abort immediately, took {close_elapsed:?}"
    );
}

#[test]
fn v2_worker_stop_preserves_zero_renewal_lease_until_ack() {
    let server = Server::start();
    let options = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    };
    let qname = unique("zero-renewal-stop");
    let queue = Queue::new(qname.clone(), options.clone());
    let job = queue
        .add(
            "lease-hold",
            Value::from(1),
            JobOptions {
                durable: Some(true),
                ..Default::default()
            },
        )
        .expect("add job");

    let (started_tx, started_rx) = mpsc::channel();
    let started_holder = Arc::new(Mutex::new(Some(started_tx)));
    let worker1 = Worker::new(
        qname.clone(),
        move |_| {
            if let Some(tx) = started_holder
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take()
            {
                let _ = tx.send(());
            }
            thread::sleep(Duration::from_millis(220));
            Ok(Value::from("owned-by-worker1"))
        },
        WorkerOptions {
            connection: options.clone(),
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 500,
            heartbeat_interval: None, // renewalCount stays 0!
            ..Default::default()
        },
    );
    let runner1 = worker1.clone();
    let h1 = thread::spawn(move || runner1.run());
    started_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("worker1 started job");

    // stop() while renewalCount == 0 must NOT close pull_connection or release the lease.
    worker1.stop();

    let stolen = Arc::new(AtomicUsize::new(0));
    let stolen_c = stolen.clone();
    let worker2 = Worker::new(
        qname,
        move |_| {
            stolen_c.fetch_add(1, Ordering::SeqCst);
            Ok(Value::from("stolen-by-worker2"))
        },
        WorkerOptions {
            connection: options,
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 80,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    let _ = worker2.run_once();
    worker2.close();

    h1.join().expect("worker1 thread").expect("clean stop");
    worker1.close();

    assert_eq!(
        stolen.load(Ordering::SeqCst),
        0,
        "Worker::stop() while active must not close pull_connection and release renewalCount==0 lease"
    );
    assert_eq!(queue.get_state(&job.id()).expect("state"), "completed");
    assert_eq!(
        queue.get_result(&job.id()).expect("result"),
        Value::from("owned-by-worker1")
    );
    queue.obliterate().expect("cleanup");
    queue.close();
}

#[test]
fn v2_tls_slow_drip_frame_response_enforces_command_timeout() {
    let tls_server = Server::start_tls();
    let relay = TcpListener::bind(("127.0.0.1", 0)).expect("bind tls relay");
    let relay_port = relay.local_addr().expect("relay addr").port();
    let target_port = tls_server.port;
    let drip_response = Arc::new(AtomicBool::new(false));
    let drip_flag = drip_response.clone();

    let relay_handle = thread::spawn(move || {
        let (mut client, _) = relay.accept().expect("relay accept");
        let mut upstream =
            std::net::TcpStream::connect(("127.0.0.1", target_port)).expect("connect upstream tls");
        let mut c_read = client.try_clone().expect("clone client");
        let mut u_write = upstream.try_clone().expect("clone upstream");
        let forward_req = thread::spawn(move || {
            let _ = std::io::copy(&mut c_read, &mut u_write);
            let _ = u_write.shutdown(std::net::Shutdown::Write);
        });
        let mut buf = [0_u8; 4096];
        loop {
            match upstream.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if !drip_flag.load(Ordering::Acquire) {
                        if client.write_all(&buf[..n]).is_err() {
                            break;
                        }
                    } else {
                        for &byte in &buf[..n] {
                            if client.write_all(&[byte]).is_err() {
                                break;
                            }
                            let _ = client.flush();
                            thread::sleep(Duration::from_millis(40));
                        }
                    }
                }
            }
        }
        let _ = client.shutdown(std::net::Shutdown::Both);
        let _ = upstream.shutdown(std::net::Shutdown::Both);
        let _ = forward_req.join();
    });

    let conn = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port: relay_port,
        tls: Some(TlsOptions {
            ca_file: tls_server.ca_file(),
        }),
        connect_timeout: Duration::from_secs(3),
        command_timeout: Duration::from_millis(160),
        ..Default::default()
    });
    // Handshake completes at full speed
    conn.ensure_connected().expect("verified TLS handshake");
    // Now drip the encrypted Ping response 1 byte every 40ms
    drip_response.store(true, Ordering::Release);
    let started = Instant::now();
    let ping_res = conn.ping();
    let elapsed = started.elapsed();
    conn.close();
    relay_handle.join().expect("relay thread");

    assert!(
        matches!(ping_res, Err(Error::Timeout(_))),
        "slow-drip encrypted TLS response must hit command_timeout, got {ping_res:?}"
    );
    assert!(
        elapsed < Duration::from_millis(700),
        "slow-drip TLS frame bypassed command_timeout: took {elapsed:?}"
    );
}

#[test]
fn v2_job_lease_bound_control_methods_suppress_auto_ack_and_heartbeats() {
    let server = Server::start();
    let options = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    };
    let qname = unique("job-lease-ctrl");
    let queue = Queue::new(qname.clone(), options.clone());

    let j_delay = queue
        .add("delay-me", Value::from("delay"), JobOptions::default())
        .expect("add delay");
    assert!(
        j_delay.token().is_none(),
        "producer Job must have token() == None"
    );

    let j_change = queue
        .add("change-me", Value::from("change"), JobOptions::default())
        .expect("add change");
    let j_discard = queue
        .add("discard-me", Value::from("discard"), JobOptions::default())
        .expect("add discard");
    let j_children = queue
        .add(
            "children-me",
            Value::from("children"),
            JobOptions::default(),
        )
        .expect("add children");
    // Enqueue wait-me last: MoveToWait preserves FIFO head runAt, so putting it ahead of
    // other ready jobs would legitimately re-deliver it at the queue head on the next pull.
    let j_wait = queue
        .add("wait-me", Value::from("wait"), JobOptions::default())
        .expect("add wait");

    let saw_tokens = Arc::new(AtomicUsize::new(0));
    let saw_tokens_c = saw_tokens.clone();
    let seen_names = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_names_c = seen_names.clone();
    let hb_after_transition = Arc::new(AtomicUsize::new(0));
    let hb_flag = Arc::new(AtomicBool::new(false));
    let hb_after_c = hb_after_transition.clone();
    let hb_flag_c = hb_flag.clone();
    let telemetry: TelemetryCallback = Arc::new(move |event| {
        if matches!(event, TelemetryEvent::CommandStarted { command, .. } if command == "JobHeartbeatB")
            && hb_flag_c.load(Ordering::Acquire)
        {
            hb_after_c.fetch_add(1, Ordering::SeqCst);
        }
    });

    let hb_flag_proc = hb_flag.clone();
    let worker = Worker::new(
        qname,
        move |job| {
            if job.token().is_some_and(|t| !t.is_empty()) {
                saw_tokens_c.fetch_add(1, Ordering::SeqCst);
            }
            seen_names_c.lock().unwrap().push(job.name().to_string());
            match job.name().as_str() {
                "delay-me" => {
                    job.move_to_delayed(30_000)
                        .map_err(|e| ProcessError::unrecoverable(e.to_string()))?;
                    // After external transition, sleep past heartbeat_interval to prove
                    // heartbeat was removed and auto-ACK is suppressed!
                    hb_flag_proc.store(true, Ordering::Release);
                    thread::sleep(Duration::from_millis(90));
                    hb_flag_proc.store(false, Ordering::Release);
                    Ok(Value::from("should-not-ack"))
                }
                "wait-me" => {
                    job.move_to_wait()
                        .map_err(|e| ProcessError::unrecoverable(e.to_string()))?;
                    // Returning Err must NOT auto-FAIL after move_to_wait!
                    Err(ProcessError::unrecoverable("should-not-fail"))
                }
                "change-me" => {
                    job.change_delay(30_000)
                        .map_err(|e| ProcessError::unrecoverable(e.to_string()))?;
                    Ok(Value::from("should-not-ack"))
                }
                "discard-me" => {
                    job.discard()
                        .map_err(|e| ProcessError::unrecoverable(e.to_string()))?;
                    Ok(Value::from("should-not-ack"))
                }
                "children-me" => {
                    let moved = job
                        .move_to_waiting_children()
                        .map_err(|e| ProcessError::unrecoverable(e.to_string()))?;
                    if !moved {
                        return Err(ProcessError::unrecoverable("expected moved == true"));
                    }
                    Ok(Value::from("should-not-ack"))
                }
                _ => Ok(Value::Nil),
            }
        },
        WorkerOptions {
            connection: ConnectionOptions {
                telemetry: Some(telemetry),
                ..options.clone()
            },
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 100,
            heartbeat_interval: Some(Duration::from_millis(30)),
            ..Default::default()
        },
    );

    // Process each of the 5 jobs once (wait-me re-enters waiting, so stop after 5 deliveries).
    for _ in 0..5 {
        assert_eq!(worker.run_once().expect("process transitioned job"), 1);
    }
    worker.close();

    assert_eq!(saw_tokens.load(Ordering::SeqCst), 5);
    assert_eq!(
        *seen_names.lock().unwrap(),
        vec![
            "delay-me",
            "change-me",
            "discard-me",
            "children-me",
            "wait-me"
        ]
    );
    assert_eq!(
        hb_after_transition.load(Ordering::SeqCst),
        0,
        "transitioned job must be removed from JobHeartbeatB immediately"
    );
    assert_eq!(queue.get_state(&j_delay.id()).expect("delay"), "delayed");
    assert_eq!(queue.get_state(&j_wait.id()).expect("wait"), "waiting");
    assert_eq!(queue.get_state(&j_change.id()).expect("change"), "delayed");
    assert_eq!(
        queue.get_state(&j_children.id()).expect("children"),
        "waiting-children"
    );
    assert_ne!(
        queue.get_state(&j_discard.id()).expect("discard"),
        "completed",
        "discarded job must not be auto-ACKed"
    );

    // Also verify Queue-level control methods (e.g. discard / move_to_wait on waiting job).
    queue
        .discard(&j_wait.id(), None)
        .expect("Queue::discard on waiting job");
    queue
        .move_to_wait(&j_delay.id(), None)
        .expect("Queue::move_to_wait on delayed job");
    assert_eq!(
        queue
            .get_state(&j_delay.id())
            .expect("after queue move_to_wait"),
        "waiting"
    );

    queue.obliterate().expect("cleanup");
    queue.close();
}

#[test]
fn v2_ergonomics_worker_options_debug_and_flow_producer_with_connection_clone() {
    let options = WorkerOptions {
        connection: ConnectionOptions {
            token: Some("super-secret-worker-token".into()),
            ..Default::default()
        },
        ..Default::default()
    };
    let debug = format!("{options:?}");
    assert!(debug.contains("WorkerOptions"));
    assert!(debug.contains("<redacted>"));
    assert!(!debug.contains("super-secret-worker-token"));

    let server = Server::start();
    let conn = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    });
    let qname = unique("flow-shared");
    let producer = FlowProducer::with_connection(conn.clone());
    let cloned = producer.clone();
    let node = cloned
        .add(FlowJob {
            name: "root".into(),
            queue_name: qname.clone(),
            data: Value::Nil,
            options: JobOptions::default(),
            children: Vec::new(),
        })
        .expect("flow add via cloned FlowProducer::with_connection");
    assert!(!node.job.id().is_empty());
    // Closing borrowed FlowProducer must NOT close the shared Connection!
    producer.close();
    cloned.close();
    assert!(
        conn.ping()
            .expect("borrowed connection must stay open after FlowProducer::close()")
    );
    let queue = Queue::with_connection(qname, conn.clone());
    queue.obliterate().expect("cleanup");
    conn.close();
}

#[test]
fn v2_reentrant_connection_close_emits_closed_once_without_recursion() {
    let closed_count = Arc::new(AtomicUsize::new(0));
    let conn_slot: Arc<Mutex<Option<Connection>>> = Arc::new(Mutex::new(None));
    let closed_c = closed_count.clone();
    let slot_c = conn_slot.clone();

    let telemetry: TelemetryCallback = Arc::new(move |event| {
        if matches!(event, TelemetryEvent::Closed) {
            let n = closed_c.fetch_add(1, Ordering::SeqCst) + 1;
            if n < 10 {
                let conn = slot_c.lock().unwrap().clone();
                if let Some(conn) = conn {
                    conn.close();
                }
            }
        }
    });

    let conn = Connection::new(ConnectionOptions {
        telemetry: Some(telemetry),
        ..Default::default()
    });
    *conn_slot.lock().unwrap() = Some(conn.clone());
    conn.close();
    *conn_slot.lock().unwrap() = None;

    assert_eq!(
        closed_count.load(Ordering::SeqCst),
        1,
        "re-entrant Connection::close() must emit Closed exactly once without recursing"
    );
}

#[test]
fn v2_cloned_worker_rejects_concurrent_run() {
    let server = Server::start();
    let worker = Worker::new(
        unique("single-runner"),
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: server.port,
                ..Default::default()
            },
            poll_timeout_ms: 2_000,
            heartbeat_interval: None,
            ..Default::default()
        },
    );

    let w1 = worker.clone();
    let h1 = thread::spawn(move || w1.run());
    thread::sleep(Duration::from_millis(80));

    let w2 = worker.clone();
    let (second_tx, second_rx) = mpsc::channel();
    let h2 = thread::spawn(move || {
        let res = w2.run();
        let _ = second_tx.send(res);
    });
    let second = second_rx.recv_timeout(Duration::from_millis(500));
    worker.close();
    let first = h1.join().expect("first runner");
    let _ = h2.join();

    assert!(
        matches!(second, Ok(Err(Error::Command(_)))),
        "concurrent Worker::run() on cloned worker must return an error promptly, got {second:?}"
    );
    assert!(first.is_ok(), "first runner must exit cleanly: {first:?}");
}

#[test]
fn v2_req_id_strip_add_id_validation_and_float64_counts() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    let req_id_key_count = Arc::new(AtomicUsize::new(0));
    let spoofed_seen = Arc::new(AtomicBool::new(false));
    let req_id_c = req_id_key_count.clone();
    let spoof_c = spoofed_seen.clone();

    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        // 1. Ping with caller-supplied reqId
        let ping = read_frame(&mut stream).expect("ping");
        let entries = ping.as_map().expect("map");
        let req_entries: Vec<_> = entries
            .iter()
            .filter(|(k, _)| k.as_str() == Some("reqId"))
            .collect();
        req_id_c.store(req_entries.len(), Ordering::SeqCst);
        if req_entries
            .iter()
            .any(|(_, v)| v.as_str() == Some("caller-spoof"))
        {
            spoof_c.store(true, Ordering::SeqCst);
        }
        let id = req_entries
            .last()
            .and_then(|(_, v)| v.as_str())
            .unwrap_or_default()
            .to_owned();
        write_frame(
            &mut stream,
            &Value::Map(vec![
                (Value::from("ok"), Value::from(true)),
                (Value::from("reqId"), Value::from(id)),
                (
                    Value::from("data"),
                    Value::Map(vec![(Value::from("pong"), Value::from(true))]),
                ),
            ]),
        );

        // 2. PUSH returning missing id
        let push = read_frame(&mut stream).expect("push");
        write_frame(
            &mut stream,
            &Value::Map(vec![
                (Value::from("ok"), Value::from(true)),
                (Value::from("reqId"), Value::from(req_id(&push))),
            ]),
        );

        // 3. Count returning float64 integer
        let count_req = read_frame(&mut stream).expect("count");
        write_frame(
            &mut stream,
            &Value::Map(vec![
                (Value::from("ok"), Value::from(true)),
                (Value::from("reqId"), Value::from(req_id(&count_req))),
                (Value::from("count"), Value::F64(42.0)),
            ]),
        );

        // 4. GetJobCounts returning float64 integer
        let counts_req = read_frame(&mut stream).expect("get_job_counts");
        write_frame(
            &mut stream,
            &Value::Map(vec![
                (Value::from("ok"), Value::from(true)),
                (Value::from("reqId"), Value::from(req_id(&counts_req))),
                (
                    Value::from("counts"),
                    Value::Map(vec![(Value::from("waiting"), Value::F64(7.0))]),
                ),
            ]),
        );

        // 5. PUSHB returning malformed empty id
        let bulk_req = read_frame(&mut stream).expect("pushb");
        write_frame(
            &mut stream,
            &Value::Map(vec![
                (Value::from("ok"), Value::from(true)),
                (Value::from("reqId"), Value::from(req_id(&bulk_req))),
                (Value::from("ids"), Value::Array(vec![Value::from("")])),
            ]),
        );
    });

    let conn = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port,
        ..Default::default()
    });
    let _ = conn
        .call(vec![
            (Value::from("cmd"), Value::from("Ping")),
            (Value::from("reqId"), Value::from("caller-spoof")),
        ])
        .expect("ping");

    let queue = Queue::with_connection("v2-proto", conn.clone());
    let bad_add = queue.add("missing-id", Value::Nil, JobOptions::default());
    let float_count = queue.count().expect("float64 count");
    let float_counts = queue.get_job_counts().expect("float64 counts");
    let bad_bulk = queue.add_bulk(vec![BulkEntry {
        name: "b".into(),
        data: Value::Nil,
        options: JobOptions::default(),
    }]);

    conn.close();
    server.join().expect("mock server");

    assert_eq!(
        req_id_key_count.load(Ordering::SeqCst),
        1,
        "caller-supplied reqId must be stripped before pushing generated reqId"
    );
    assert!(
        !spoofed_seen.load(Ordering::SeqCst),
        "caller-supplied reqId value must not appear on wire"
    );
    assert!(
        matches!(bad_add, Err(Error::Serialization(_))),
        "Queue::add() missing id must fail with Serialization error, got {:?}",
        bad_add.err()
    );
    assert!(
        matches!(bad_bulk, Err(Error::Serialization(_))),
        "Queue::add_bulk() empty id must fail with Serialization error, got {bad_bulk:?}"
    );
    assert_eq!(float_count, 42, "Count must accept float64-encoded integer");
    assert_eq!(
        float_counts.get("waiting"),
        Some(&7),
        "GetJobCounts must accept float64-encoded integer"
    );
}
