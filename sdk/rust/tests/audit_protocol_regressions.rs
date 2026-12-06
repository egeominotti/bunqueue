mod support;

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bunqueue_client::{
    Connection, ConnectionOptions, Deduplication, Error, JobOptions, Queue, SchedulerRepeat,
    SchedulerTemplate, TelemetryCallback, TelemetryEvent, TlsOptions, Value,
};
use rmpv::decode::read_value;
use rmpv::encode::write_value;
use support::Server;

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("rust-audit-{prefix}-{nanos}")
}

fn read_frame(stream: &mut std::net::TcpStream) -> Value {
    let mut header = [0_u8; 4];
    stream.read_exact(&mut header).expect("read request header");
    let length = u32::from_be_bytes(header) as usize;
    let mut body = vec![0_u8; length];
    stream.read_exact(&mut body).expect("read request body");
    read_value(&mut body.as_slice()).expect("decode request msgpack")
}

fn write_frame(stream: &mut std::net::TcpStream, value: &Value) {
    let mut body = Vec::new();
    write_value(&mut body, value).expect("encode response msgpack");
    let header = (body.len() as u32).to_be_bytes();
    stream.write_all(&header).expect("write response header");
    stream.write_all(&body).expect("write response body");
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

fn req_id(value: &Value) -> String {
    field(value, "reqId")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

#[test]
fn s1_get_job_logs_parses_broker_log_entries() {
    let server = Server::start();
    let queue = Queue::new(
        unique("logs"),
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: server.port,
            ..Default::default()
        },
    );
    let job = queue
        .add("log-job", Value::from(1), JobOptions::default())
        .expect("add job");
    job.log("first message", Some("info"))
        .expect("add info log");
    job.log("second warning", Some("warn"))
        .expect("add warn log");

    let logs = queue.get_job_logs(&job.id()).expect("get_job_logs");
    assert_eq!(
        logs,
        vec![
            "[info] first message".to_owned(),
            "[warn] second warning".to_owned(),
        ]
    );
    let ranged = queue
        .get_job_logs_range(&job.id(), Some(1), Some(1))
        .expect("get_job_logs_range");
    assert_eq!(ranged, vec!["[warn] second warning".to_owned()]);
    queue.obliterate().expect("cleanup");
    queue.close();
}

#[test]
fn s5_update_job_data_preserves_explicit_nil() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        let req = read_frame(&mut stream);
        let id = req_id(&req);
        let has_data = field(&req, "data").is_some_and(Value::is_nil);
        write_frame(
            &mut stream,
            &Value::Map(vec![
                (Value::from("ok"), Value::from(true)),
                (Value::from("reqId"), Value::from(id)),
            ]),
        );
        has_data
    });

    let queue = Queue::new(
        "nil-update",
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port,
            ..Default::default()
        },
    );
    queue
        .update_job_data("job-1", Value::Nil)
        .expect("update_job_data with Nil");
    queue.close();
    assert!(
        handle.join().expect("mock thread"),
        "Update command must keep explicit nil data field"
    );
}

#[test]
fn s7_dual_stack_localhost_falls_back_to_ipv4_listener() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind ipv4-only");
    let port = listener.local_addr().expect("addr").port();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept ipv4");
        let req = read_frame(&mut stream);
        let id = req_id(&req);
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
    });

    let connection = Connection::new(ConnectionOptions {
        host: "localhost".into(),
        port,
        connect_timeout: Duration::from_secs(2),
        ..Default::default()
    });
    assert!(
        connection
            .ping()
            .expect("localhost must fall back across resolved addresses")
    );
    connection.close();
    handle.join().expect("mock thread");
}

#[test]
fn s8_ensure_connected_completes_tls_handshake_without_token() {
    let trusted = Server::start_tls();
    let other = Server::start_tls();
    let untrusted = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port: trusted.port,
        token: None,
        tls: Some(TlsOptions {
            ca_file: other.ca_file(),
        }),
        ..Default::default()
    });

    let result = untrusted.ensure_connected();
    assert!(
        matches!(result, Err(Error::Connection(_))),
        "ensure_connected must verify TLS immediately even without auth token, got {result:?}"
    );
    assert!(!untrusted.is_connected());
    untrusted.close();
}

#[test]
fn m1_non_map_response_tears_down_socket() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        let _ = read_frame(&mut stream);
        write_frame(&mut stream, &Value::from(42));
    });

    let connection = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port,
        ..Default::default()
    });
    let result = connection.ping();
    assert!(matches!(result, Err(Error::Serialization(_))));
    assert!(
        !connection.is_connected(),
        "non-map response must tear down the socket"
    );
    connection.close();
    handle.join().expect("mock thread");
}

#[test]
fn m2_auth_verifies_req_id_and_skips_events_and_rejects_missing_req_id() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    let handle = thread::spawn(move || {
        // 1. Auth with mismatched reqId
        let (mut s1, _) = listener.accept().expect("accept 1");
        let _ = read_frame(&mut s1);
        write_frame(
            &mut s1,
            &Value::Map(vec![
                (Value::from("ok"), Value::from(true)),
                (Value::from("reqId"), Value::from("wrong-auth-id")),
            ]),
        );

        // 2. Event frame before valid Ping response
        let (mut s2, _) = listener.accept().expect("accept 2");
        let ping_req = read_frame(&mut s2);
        let id = req_id(&ping_req);
        write_frame(
            &mut s2,
            &Value::Map(vec![
                (Value::from("type"), Value::from("event")),
                (
                    Value::from("event"),
                    Value::Map(vec![(Value::from("eventType"), Value::from("completed"))]),
                ),
            ]),
        );
        write_frame(
            &mut s2,
            &Value::Map(vec![
                (Value::from("ok"), Value::from(true)),
                (Value::from("reqId"), Value::from(id)),
                (
                    Value::from("data"),
                    Value::Map(vec![(Value::from("pong"), Value::from(true))]),
                ),
            ]),
        );

        // 3. Non-event frame missing reqId
        let _ = read_frame(&mut s2);
        write_frame(
            &mut s2,
            &Value::Map(vec![
                (Value::from("ok"), Value::from(true)),
                (
                    Value::from("data"),
                    Value::Map(vec![(Value::from("pong"), Value::from(true))]),
                ),
            ]),
        );
    });

    let auth_conn = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port,
        token: Some("secret".into()),
        ..Default::default()
    });
    assert!(
        matches!(auth_conn.ensure_connected(), Err(Error::Connection(_))),
        "mismatched Auth reqId must fail"
    );
    assert!(!auth_conn.is_connected());
    auth_conn.close();

    let conn = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port,
        ..Default::default()
    });
    assert!(
        conn.ping()
            .expect("must skip server-pushed event frame and read Ping response")
    );
    assert!(
        matches!(conn.ping(), Err(Error::Connection(_))),
        "non-event response missing reqId must fail"
    );
    assert!(!conn.is_connected());
    conn.close();
    handle.join().expect("mock thread");
}

#[test]
fn m3_scheduler_forwards_priority_and_rejects_unsupported_options() {
    let server = Server::start();
    let queue = Queue::new(
        unique("sched"),
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: server.port,
            ..Default::default()
        },
    );

    let rejected = queue.upsert_job_scheduler(
        "bad-sched",
        SchedulerRepeat {
            every_ms: Some(1_000),
            ..Default::default()
        },
        SchedulerTemplate {
            name: Some("job".into()),
            data: Value::Nil,
            options: JobOptions {
                lifo: Some(true),
                ..Default::default()
            },
        },
    );
    assert!(
        matches!(rejected, Err(Error::Command(_))),
        "unsupported scheduler option must be rejected, got {rejected:?}"
    );

    let sched_id = unique("prio-sched");
    queue
        .upsert_job_scheduler(
            &sched_id,
            SchedulerRepeat {
                every_ms: Some(60_000),
                ..Default::default()
            },
            SchedulerTemplate {
                name: Some("prio-job".into()),
                data: Value::Nil,
                options: JobOptions {
                    priority: Some(7),
                    ..Default::default()
                },
            },
        )
        .expect("upsert scheduler with priority");
    let sched = queue
        .get_job_scheduler(&sched_id)
        .expect("get scheduler")
        .expect("scheduler exists");
    let priority = sched
        .iter()
        .find(|(k, _)| k.as_str() == Some("priority"))
        .and_then(|(_, v)| v.as_i64());
    assert_eq!(priority, Some(7), "scheduler priority must reach broker");
    let _ = queue.remove_job_scheduler(&sched_id);
    queue.close();
}

#[test]
fn m4_conflicting_unique_key_and_deduplication_id_is_rejected() {
    let queue = Queue::new(
        "dedup-conflict",
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: 1,
            ..Default::default()
        },
    );
    let result = queue.add(
        "job",
        Value::Nil,
        JobOptions {
            unique_key: Some("key-a".into()),
            deduplication: Some(Deduplication {
                id: "key-b".into(),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    assert!(
        matches!(result, Err(Error::Command(_))),
        "conflicting unique_key and deduplication.id must fail loudly"
    );
    queue.close();
}

#[test]
fn m8_depth_cap_and_slow_drip_deadline_and_m1_preconnect_validation() {
    // m1: invalid payload must not open a TCP connection
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind counter");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nonblocking");
    let conn = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port,
        ..Default::default()
    });
    let ext_err = conn.call(vec![
        (Value::from("cmd"), Value::from("Ping")),
        (Value::from("bad"), Value::Ext(7, vec![1])),
    ]);
    assert!(matches!(ext_err, Err(Error::Serialization(_))));
    assert!(
        listener.accept().is_err(),
        "invalid outgoing payload must be rejected before connecting"
    );

    // M8 outgoing depth limit > 128
    let mut deep = Value::from(1);
    for _ in 0..130 {
        deep = Value::Array(vec![deep]);
    }
    let depth_err = conn.call(vec![
        (Value::from("cmd"), Value::from("Ping")),
        (Value::from("deep"), deep),
    ]);
    assert!(
        matches!(depth_err, Err(Error::Serialization(_))),
        "deeply nested outgoing payload must fail"
    );
    conn.close();

    // M8 incoming depth limit > 128 + slow-drip peer
    let mock = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let mock_port = mock.local_addr().expect("addr").port();
    let handle = thread::spawn(move || {
        // 1. Deeply nested incoming msgpack (200 fixarrays + 0)
        let (mut s1, _) = mock.accept().expect("accept deep");
        let _ = read_frame(&mut s1);
        let mut raw = vec![0x91_u8; 200];
        raw.push(0x00);
        let header = (raw.len() as u32).to_be_bytes();
        let _ = s1.write_all(&header);
        let _ = s1.write_all(&raw);

        // 2. Slow-drip peer: 1 byte every 35ms for a 40-byte frame (total > 1.4s vs 120ms timeout)
        let (mut s2, _) = mock.accept().expect("accept slow");
        let _ = read_frame(&mut s2);
        let _ = s2.write_all(&40_u32.to_be_bytes());
        for _ in 0..40 {
            if s2.write_all(&[0x00]).is_err() {
                break;
            }
            thread::sleep(Duration::from_millis(35));
        }
    });

    let c1 = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port: mock_port,
        command_timeout: Duration::from_secs(2),
        ..Default::default()
    });
    assert!(matches!(c1.ping(), Err(Error::Serialization(_))));
    assert!(!c1.is_connected());
    c1.close();

    let c2 = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port: mock_port,
        command_timeout: Duration::from_millis(120),
        ..Default::default()
    });
    let started = Instant::now();
    let slow_res = c2.ping();
    let elapsed = started.elapsed();
    assert!(
        matches!(slow_res, Err(Error::Timeout(_))),
        "slow-drip peer must hit total deadline timeout, got {slow_res:?}"
    );
    assert!(
        elapsed < Duration::from_millis(700),
        "slow-drip timeout took too long: {elapsed:?}"
    );
    c2.close();
    handle.join().expect("mock thread");
}

#[test]
fn m10_empty_ca_file_errors_and_handshake_timeout_is_typed() {
    let empty_ca = std::env::temp_dir().join(format!("{}.pem", unique("empty-ca")));
    std::fs::write(&empty_ca, "").expect("write empty ca");

    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind stall");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nonblocking");
    let stop_accept = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_accept_c = stop_accept.clone();
    let accepted = Arc::new(AtomicUsize::new(0));
    let accepted_clone = accepted.clone();
    let handle = thread::spawn(move || {
        while !stop_accept_c.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((stream, _)) => {
                    accepted_clone.fetch_add(1, Ordering::SeqCst);
                    drop(stream);
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    });

    let empty_conn = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port,
        tls: Some(TlsOptions {
            ca_file: Some(empty_ca.clone()),
        }),
        connect_timeout: Duration::from_millis(200),
        ..Default::default()
    });
    let err = empty_conn.ensure_connected();
    let _ = std::fs::remove_file(&empty_ca);
    assert!(
        matches!(err, Err(Error::Connection(_))),
        "empty CA file must error instead of silently loading 0 certs, got {err:?}"
    );
    empty_conn.close();
    stop_accept.store(true, Ordering::Release);
    handle.join().expect("accept thread");
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        0,
        "empty CA file must fail locally before any TCP dial"
    );

    // TLS handshake timeout must map to Error::Timeout and emit TelemetryEvent::Timeout
    let server = Server::start_tls();
    let stall_listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind tls stall");
    let stall_port = stall_listener.local_addr().expect("addr").port();
    let stall_handle = thread::spawn(move || {
        let (_stream, _) = stall_listener.accept().expect("accept tls stall");
        thread::sleep(Duration::from_millis(500));
    });
    let timeouts = Arc::new(AtomicUsize::new(0));
    let timeouts_clone = timeouts.clone();
    let telemetry: TelemetryCallback = Arc::new(move |event| {
        if matches!(event, TelemetryEvent::Timeout { operation, .. } if operation == "connect") {
            timeouts_clone.fetch_add(1, Ordering::Relaxed);
        }
    });
    let stall_conn = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port: stall_port,
        tls: Some(TlsOptions {
            ca_file: server.ca_file(),
        }),
        connect_timeout: Duration::from_millis(100),
        telemetry: Some(telemetry),
        ..Default::default()
    });
    let timeout_err = stall_conn.ensure_connected();
    assert!(
        matches!(timeout_err, Err(Error::Timeout(_))),
        "TLS handshake timeout must return Error::Timeout, got {timeout_err:?}"
    );
    assert_eq!(timeouts.load(Ordering::Relaxed), 1);
    stall_conn.close();
    stall_handle.join().expect("stall thread");
}

#[test]
fn skeptic_r1_failed_auth_keeps_generation_and_skips_connected_event() {
    let server = Server::start_with_env(&[("AUTH_TOKENS", "right-secret")]);
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = events.clone();
    let telemetry: TelemetryCallback = Arc::new(move |event| {
        captured
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(event);
    });
    let connection = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        token: Some("wrong-secret".into()),
        telemetry: Some(telemetry),
        ..Default::default()
    });

    assert_eq!(connection.generation(), -1);
    assert!(matches!(connection.ensure_connected(), Err(Error::Auth(_))));
    assert_eq!(
        connection.generation(),
        -1,
        "failed Auth must not advance connection generation"
    );
    assert!(!connection.is_connected());

    let recorded = events.lock().unwrap_or_else(|p| p.into_inner());
    assert!(
        !recorded
            .iter()
            .any(|event| matches!(event, TelemetryEvent::Connected { .. })),
        "failed Auth must not emit TelemetryEvent::Connected: {recorded:?}"
    );
    assert!(
        !recorded
            .iter()
            .any(|event| matches!(event, TelemetryEvent::Reconnecting { .. })),
        "failed Auth must not emit TelemetryEvent::Reconnecting: {recorded:?}"
    );
    assert!(
        recorded.iter().any(
            |event| matches!(event, TelemetryEvent::Error { operation, .. } if operation == "auth")
        ),
        "failed Auth must emit auth error telemetry"
    );
    drop(recorded);
    connection.close();
}

#[test]
fn skeptic_r1_concurrent_close_during_connect_leaves_no_socket() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind slow auth");
    let port = listener.local_addr().expect("addr").port();
    let (accepted_tx, accepted_rx) = std::sync::mpsc::channel();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        let _ = accepted_tx.send(());
        // Hold open until client closes during Auth or TLS
        let mut buf = [0_u8; 64];
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        while matches!(stream.read(&mut buf), Ok(n) if n > 0) {}
    });

    let connection = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port,
        token: Some("secret".into()),
        connect_timeout: Duration::from_secs(2),
        command_timeout: Duration::from_secs(2),
        ..Default::default()
    });
    let connector = connection.clone();
    let connect_thread = thread::spawn(move || connector.ensure_connected());

    accepted_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("server accepted connection");
    connection.close();

    let result = connect_thread.join().expect("connect thread");
    assert!(
        matches!(result, Err(Error::Closed)),
        "concurrent close() during connect/auth must return Error::Closed, got {result:?}"
    );
    assert!(!connection.is_connected());
    assert_eq!(connection.generation(), -1);
    handle.join().expect("server thread");

    // Also test close() arriving DURING Socket::open (TLS handshake in flight, token: None)
    // before connect_locked installs close_handle/inner.socket.
    let tls_server = Server::start_tls();
    let relay = TcpListener::bind(("127.0.0.1", 0)).expect("bind tls relay");
    let relay_port = relay.local_addr().expect("relay addr").port();
    let (relay_accepted_tx, relay_accepted_rx) = std::sync::mpsc::channel();
    let target_port = tls_server.port;
    let relay_handle = thread::spawn(move || {
        let (mut client, _) = relay.accept().expect("relay accept");
        let _ = relay_accepted_tx.send(());
        // Delay before bridging to real TLS broker so close() fires during Socket::open
        thread::sleep(Duration::from_millis(120));
        let Ok(mut upstream) = std::net::TcpStream::connect(("127.0.0.1", target_port)) else {
            return;
        };
        let mut c_read = client.try_clone().expect("clone client");
        let mut u_write = upstream.try_clone().expect("clone upstream");
        let forward = thread::spawn(move || {
            let _ = std::io::copy(&mut c_read, &mut u_write);
            let _ = u_write.shutdown(std::net::Shutdown::Write);
        });
        let _ = std::io::copy(&mut upstream, &mut client);
        let _ = client.shutdown(std::net::Shutdown::Write);
        let _ = forward.join();
    });

    let tls_conn = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port: relay_port,
        token: None,
        tls: Some(TlsOptions {
            ca_file: tls_server.ca_file(),
        }),
        connect_timeout: Duration::from_secs(2),
        command_timeout: Duration::from_secs(2),
        ..Default::default()
    });
    let tls_connector = tls_conn.clone();
    let tls_connect_thread = thread::spawn(move || tls_connector.ensure_connected());

    relay_accepted_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("relay accepted TCP");
    let close_conn = tls_conn.clone();
    let closer = thread::spawn(move || close_conn.close());
    let tls_res = tls_connect_thread.join().expect("tls connect thread");
    closer.join().expect("closer thread");
    assert!(
        matches!(tls_res, Err(Error::Closed)),
        "concurrent close() during Socket::open must return Error::Closed, got {tls_res:?}"
    );
    assert!(!tls_conn.is_connected());
    assert_eq!(tls_conn.generation(), -1);
    relay_handle.join().expect("relay thread");
}

#[test]
fn m8_fake_64mib_header_eof_and_m3_m4_wire_fields() {
    let mock = TcpListener::bind(("127.0.0.1", 0)).expect("bind eof mock");
    let port = mock.local_addr().expect("addr").port();
    let handle = thread::spawn(move || {
        // M8: fake 64 MiB frame header followed by immediate EOF
        let (mut s1, _) = mock.accept().expect("accept fake 64mib");
        let _ = read_frame(&mut s1);
        let _ = s1.write_all(&(64_u32 * 1024 * 1024).to_be_bytes());
        drop(s1);

        // M3 wire check: scheduler forwards priority, uniqueKey, dedup, skipMissedOnRestart, preventOverlap
        let (mut s2, _) = mock.accept().expect("accept cron");
        let cron_req = read_frame(&mut s2);
        let id = req_id(&cron_req);
        let cron_ok = field(&cron_req, "priority").and_then(Value::as_i64) == Some(5)
            && field(&cron_req, "uniqueKey").and_then(Value::as_str) == Some("uk-1")
            && field(&cron_req, "skipMissedOnRestart").and_then(Value::as_bool) == Some(false)
            && field(&cron_req, "preventOverlap").and_then(Value::as_bool) == Some(false)
            && field(&cron_req, "dedup").and_then(Value::as_map).is_some();
        write_frame(
            &mut s2,
            &Value::Map(vec![
                (Value::from("ok"), Value::from(true)),
                (Value::from("reqId"), Value::from(id)),
            ]),
        );

        // M4 wire check: PUSH forwards groupMaxSize
        let push_req = read_frame(&mut s2);
        let push_id = req_id(&push_req);
        let push_ok = field(&push_req, "groupMaxSize").and_then(Value::as_u64) == Some(12);
        write_frame(
            &mut s2,
            &Value::Map(vec![
                (Value::from("ok"), Value::from(true)),
                (Value::from("reqId"), Value::from(push_id)),
                (Value::from("id"), Value::from("g-job-1")),
            ]),
        );
        (cron_ok, push_ok)
    });

    let c = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port,
        ..Default::default()
    });
    assert!(matches!(c.ping(), Err(Error::Connection(_))));
    c.close();

    let queue = Queue::new(
        "m3-m4-wire",
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port,
            ..Default::default()
        },
    );
    queue
        .upsert_job_scheduler(
            "sched-wire",
            SchedulerRepeat {
                every_ms: Some(1_000),
                skip_missed_on_restart: Some(false),
                prevent_overlap: Some(false),
                ..Default::default()
            },
            SchedulerTemplate {
                name: Some("job".into()),
                data: Value::Nil,
                options: JobOptions {
                    priority: Some(5),
                    deduplication: Some(Deduplication {
                        id: "uk-1".into(),
                        ttl: Some(5_000),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            },
        )
        .expect("upsert scheduler wire");
    queue
        .add(
            "grouped",
            Value::Nil,
            JobOptions {
                group_id: Some("grp".into()),
                group_max_size: Some(12),
                ..Default::default()
            },
        )
        .expect("add grouped job");
    queue.close();
    let (cron_ok, push_ok) = handle.join().expect("mock thread");
    assert!(cron_ok, "Cron command must forward M3 scheduler fields");
    assert!(push_ok, "PUSH command must forward groupMaxSize");
}
