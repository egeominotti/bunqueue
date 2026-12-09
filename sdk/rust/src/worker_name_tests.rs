use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use rmpv::{Value, decode::read_value, encode::write_value};

use crate::wire::get;
use crate::worker_name::{INVALID_WORKER_NAME_ERROR, MAX_WORKER_NAME_LENGTH};
use crate::{ConnectionOptions, Error, Worker, WorkerOptions};

fn read_frame(stream: &mut std::net::TcpStream) -> Option<Value> {
    let mut hdr = [0_u8; 4];
    stream.read_exact(&mut hdr).ok()?;
    let mut body = vec![0_u8; u32::from_be_bytes(hdr) as usize];
    stream.read_exact(&mut body).ok()?;
    read_value(&mut body.as_slice()).ok()
}

fn write_frame(stream: &mut std::net::TcpStream, value: &Value) {
    let mut body = Vec::new();
    write_value(&mut body, value).expect("encode reply");
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
    frame.extend_from_slice(&body);
    let _ = stream.write_all(&frame);
    let _ = stream.flush();
}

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
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind wire mock");
    let port = listener.local_addr().expect("mock addr").port();
    listener.set_nonblocking(true).expect("nb");
    let stop = Arc::new(AtomicBool::new(false));
    let recorded: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let (stop_s, rec_s) = (stop.clone(), recorded.clone());
    let server = thread::spawn(move || {
        let mut conns = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));
                    let (stop_c, rec_c) = (stop_s.clone(), rec_s.clone());
                    conns.push(thread::spawn(move || {
                        while !stop_c.load(Ordering::Acquire) {
                            let Some(req) = read_frame(&mut stream) else {
                                continue;
                            };
                            let cmd = frame_field(&req, "cmd")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .to_owned();
                            let req_id = frame_field(&req, "reqId")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .to_owned();
                            if cmd == "RegisterWorker" || cmd == "PULLB" {
                                rec_c.lock().unwrap().push(req);
                            }
                            let resp = if cmd == "PULLB" {
                                Value::Map(vec![
                                    (Value::from("ok"), Value::from(true)),
                                    (Value::from("reqId"), Value::from(req_id)),
                                    (Value::from("jobs"), Value::Array(Vec::new())),
                                    (Value::from("tokens"), Value::Array(Vec::new())),
                                ])
                            } else {
                                Value::Map(vec![
                                    (Value::from("ok"), Value::from(true)),
                                    (Value::from("reqId"), Value::from(req_id)),
                                    (Value::from("data"), Value::Map(Vec::new())),
                                ])
                            };
                            write_frame(&mut stream, &resp);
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

    let conn = ConnectionOptions {
        host: "127.0.0.1".into(),
        port,
        ..Default::default()
    };
    let unnamed = Worker::new(
        "name-wire",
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
        "name-wire",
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

    stop.store(true, Ordering::Release);
    server.join().expect("join mock");

    let frames = recorded.lock().unwrap();
    let reg_unnamed = frames
        .iter()
        .find(|f| {
            frame_field(f, "cmd").and_then(Value::as_str) == Some("RegisterWorker")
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
            frame_field(f, "cmd").and_then(Value::as_str) == Some("PULLB")
                && frame_field(f, "owner").and_then(Value::as_str) == Some(unnamed_id.as_str())
        })
        .expect("unnamed PULLB");
    assert_eq!(frame_field(pull_unnamed, "workerName"), None);

    let reg_named = frames
        .iter()
        .find(|f| {
            frame_field(f, "cmd").and_then(Value::as_str) == Some("RegisterWorker")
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
            frame_field(f, "cmd").and_then(Value::as_str) == Some("PULLB")
                && frame_field(f, "owner").and_then(Value::as_str) == Some(named_id.as_str())
        })
        .expect("named PULLB");
    assert_eq!(
        frame_field(pull_named, "workerName").and_then(Value::as_str),
        Some("billing-worker-1")
    );
}
