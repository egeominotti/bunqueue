use std::net::TcpListener;

use rmpv::Value;

use crate::real_test_broker::{RealBroker, RealTcpProxy, frame_cmd, unique_queue};
use crate::wire::get;
use crate::worker_name::{INVALID_WORKER_NAME_ERROR, MAX_WORKER_NAME_LENGTH};
use crate::{ConnectionOptions, Error, Worker, WorkerOptions};

fn frame_field<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    value.as_map().and_then(|entries| get(entries, key))
}

#[test]
fn worker_rejects_invalid_name_before_connecting() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind guard listener");
    let port = listener.local_addr().expect("guard addr").port();
    listener.set_nonblocking(true).expect("set nonblocking");

    let base_conn = ConnectionOptions {
        host: "127.0.0.1".into(),
        port,
        ..Default::default()
    };
    for invalid in [
        String::new(),
        "   ".into(),
        "bad\0name".into(),
        "x".repeat(MAX_WORKER_NAME_LENGTH + 1),
        "🚀".repeat(129),
    ] {
        let worker = Worker::new(
            "name-validation",
            |_| Ok(Value::Nil),
            WorkerOptions {
                connection: base_conn.clone(),
                heartbeat_interval: None,
                name: Some(invalid.clone()),
                ..Default::default()
            },
        );
        assert!(
            matches!(worker.run_once(), Err(Error::Command(ref m)) if m == INVALID_WORKER_NAME_ERROR),
            "run_once must reject {invalid:?}"
        );
        assert!(
            matches!(worker.run(), Err(Error::Command(ref m)) if m == INVALID_WORKER_NAME_ERROR),
            "run must reject {invalid:?}"
        );
        worker.close();
    }
    assert!(
        listener.accept().is_err(),
        "invalid worker name must fail before opening any TCP socket"
    );
}

#[test]
fn register_worker_and_pullb_forward_trimmed_worker_name_on_wire() {
    let broker = RealBroker::start();
    let proxy = RealTcpProxy::start(broker.port, None, None);
    let qname = unique_queue("name-wire");

    let conn = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: proxy.port,
        ..Default::default()
    };
    let unnamed = Worker::new(
        qname.clone(),
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: conn.clone(),
            poll_timeout_ms: 50,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    let unnamed_id = unnamed.id.clone();
    assert_eq!(unnamed.run_once().expect("unnamed pull"), 0);
    unnamed.close();

    let named = Worker::new(
        qname,
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: conn,
            poll_timeout_ms: 50,
            heartbeat_interval: None,
            name: Some("  billing-worker-1  ".into()),
            ..Default::default()
        },
    );
    let named_id = named.id.clone();
    assert_eq!(named.run_once().expect("named pull"), 0);
    named.close();

    let frames = proxy.recorded_commands();
    let reg_unnamed = frames
        .iter()
        .find(|f| {
            frame_cmd(f) == "RegisterWorker"
                && frame_field(f, "workerId").and_then(Value::as_str) == Some(unnamed_id.as_str())
        })
        .expect("unnamed RegisterWorker");
    assert_eq!(
        frame_field(reg_unnamed, "name").and_then(Value::as_str),
        Some(unnamed_id.as_str())
    );
    let pull_unnamed = frames
        .iter()
        .find(|f| {
            frame_cmd(f) == "PULLB"
                && frame_field(f, "owner").and_then(Value::as_str) == Some(unnamed_id.as_str())
        })
        .expect("unnamed PULLB");
    assert_eq!(frame_field(pull_unnamed, "workerName"), None);

    let reg_named = frames
        .iter()
        .find(|f| {
            frame_cmd(f) == "RegisterWorker"
                && frame_field(f, "workerId").and_then(Value::as_str) == Some(named_id.as_str())
        })
        .expect("named RegisterWorker");
    assert_eq!(
        frame_field(reg_named, "name").and_then(Value::as_str),
        Some("billing-worker-1")
    );
    let pull_named = frames
        .iter()
        .find(|f| {
            frame_cmd(f) == "PULLB"
                && frame_field(f, "owner").and_then(Value::as_str) == Some(named_id.as_str())
        })
        .expect("named PULLB");
    assert_eq!(
        frame_field(pull_named, "workerName").and_then(Value::as_str),
        Some("billing-worker-1")
    );
}
