use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use rmpv::{Value, decode::read_value, encode::write_value};

use crate::{ConnectionOptions, TelemetryCallback, TelemetryEvent};

fn mock_rpc(stream: &mut std::net::TcpStream) -> Option<(String, String)> {
    let mut hdr = [0_u8; 4];
    stream.read_exact(&mut hdr).ok()?;
    let mut body = vec![0_u8; u32::from_be_bytes(hdr) as usize];
    stream.read_exact(&mut body).ok()?;
    let val = read_value(&mut body.as_slice()).ok()?;
    let map = val.as_map()?;
    let cmd = map
        .iter()
        .find(|(k, _)| k.as_str() == Some("cmd"))
        .and_then(|(_, v)| v.as_str())
        .unwrap_or("")
        .to_owned();
    let id = map
        .iter()
        .find(|(k, _)| k.as_str() == Some("reqId"))
        .and_then(|(_, v)| v.as_str())
        .unwrap_or("")
        .to_owned();
    Some((cmd, id))
}

fn mock_reply(stream: &mut std::net::TcpStream, value: &Value) {
    let mut body = Vec::new();
    write_value(&mut body, value).expect("encode");
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
    frame.extend_from_slice(&body);
    let _ = stream.write_all(&frame);
    let _ = stream.flush();
}

#[test]
fn force_reregister_failure_keeps_leased_batch_and_register_lock_serializes() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nb");
    let stop = Arc::new(AtomicBool::new(false));
    let reg_calls = Arc::new(AtomicUsize::new(0));
    let acks = Arc::new(AtomicUsize::new(0));
    let (stop_s, reg_s, acks_s) = (stop.clone(), reg_calls.clone(), acks.clone());
    let server = thread::spawn(move || {
        let mut conns = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
                    let (reg_s, acks_s) = (reg_s.clone(), acks_s.clone());
                    conns.push(thread::spawn(move || {
                        while let Some((cmd, id)) = mock_rpc(&mut stream) {
                            let resp = match cmd.as_str() {
                                "RegisterWorker" => {
                                    let n = reg_s.fetch_add(1, Ordering::SeqCst);
                                    if n < 2 {
                                        if n == 0 {
                                            thread::sleep(Duration::from_millis(25));
                                        }
                                        Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(id)),
                                            (Value::from("data"), Value::Map(Vec::new())),
                                        ])
                                    } else {
                                        Value::Map(vec![
                                            (Value::from("ok"), Value::from(false)),
                                            (Value::from("reqId"), Value::from(id)),
                                            (Value::from("error"), Value::from("rereg fail")),
                                        ])
                                    }
                                }
                                "PULLB" => Value::Map(vec![
                                    (Value::from("ok"), Value::from(true)),
                                    (Value::from("reqId"), Value::from(id)),
                                    (
                                        Value::from("jobs"),
                                        Value::Array(vec![Value::Map(vec![
                                            (Value::from("id"), Value::from("j-keep")),
                                            (Value::from("name"), Value::from("keep")),
                                        ])]),
                                    ),
                                    (
                                        Value::from("tokens"),
                                        Value::Array(vec![Value::from("tok-keep")]),
                                    ),
                                ]),
                                "ACK" => {
                                    acks_s.fetch_add(1, Ordering::SeqCst);
                                    Value::Map(vec![
                                        (Value::from("ok"), Value::from(true)),
                                        (Value::from("reqId"), Value::from(id)),
                                    ])
                                }
                                "UnregisterWorker" => Value::Map(vec![
                                    (Value::from("ok"), Value::from(true)),
                                    (Value::from("reqId"), Value::from(id)),
                                ]),
                                _ => break,
                            };
                            mock_reply(&mut stream, &resp);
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

    let sync_slot: Arc<Mutex<Option<Arc<crate::worker_state::WorkerSync>>>> =
        Arc::new(Mutex::new(None));
    let pull_finished = Arc::new(AtomicUsize::new(0));
    let rereg_errors = Arc::new(AtomicUsize::new(0));
    let (slot_c, pf_c, re_c) = (
        sync_slot.clone(),
        pull_finished.clone(),
        rereg_errors.clone(),
    );
    let telemetry: TelemetryCallback = Arc::new(move |event| match event {
        TelemetryEvent::CommandFinished {
            command, ok: true, ..
        } if command == "PULLB" => {
            if pf_c.fetch_add(1, Ordering::SeqCst) == 1 {
                let sync = slot_c.lock().unwrap().clone();
                if let Some(sync) = sync {
                    sync.set_last_pull_generation(0);
                }
            }
        }
        TelemetryEvent::Error { operation, .. } if operation.ends_with(":reregister") => {
            re_c.fetch_add(1, Ordering::SeqCst);
        }
        _ => {}
    });
    let worker = crate::Worker::new(
        "rereg-keep",
        |_| Ok(Value::from("ok")),
        crate::WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
                telemetry: Some(telemetry),
                ..Default::default()
            },
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 50,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    *sync_slot.lock().unwrap() = Some(worker.sync.clone());

    let handles: Vec<_> = (0..6)
        .map(|_| {
            let w = worker.clone();
            thread::spawn(move || w.ensure_registered())
        })
        .collect();
    for h in handles {
        h.join().expect("reg thread").expect("ensure_registered");
    }
    assert_eq!(reg_calls.load(Ordering::SeqCst), 1);

    assert_eq!(worker.run_once().expect("poll 1"), 1);
    worker.pull_connection.disconnect();
    worker
        .pull_connection
        .ensure_connected()
        .expect("reconnect pull to gen 1");
    assert_eq!(
        worker
            .run_once()
            .expect("leased batch must still be processed when force_reregister fails"),
        1
    );
    assert_eq!(acks.load(Ordering::SeqCst), 2);
    assert_eq!(rereg_errors.load(Ordering::SeqCst), 1);
    assert_eq!(worker.sync.registered_generation(), -1);

    *sync_slot.lock().unwrap() = None;
    worker.close();
    stop.store(true, Ordering::Release);
    server.join().expect("mock server");
}
