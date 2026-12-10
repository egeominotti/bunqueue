use std::collections::HashSet;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use rmpv::{Value, decode::read_value, encode::write_value};

use crate::wire::get;
use crate::{ConnectionOptions, Worker, WorkerOptions};

pub(crate) fn read_mock_frame(stream: &mut TcpStream) -> Option<Value> {
    let mut hdr = [0_u8; 4];
    stream.read_exact(&mut hdr).ok()?;
    let mut body = vec![0_u8; u32::from_be_bytes(hdr) as usize];
    stream.read_exact(&mut body).ok()?;
    read_value(&mut body.as_slice()).ok()
}

pub(crate) fn write_mock_frame(stream: &mut TcpStream, value: &Value) {
    let mut body = Vec::new();
    write_value(&mut body, value).expect("encode reply");
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
    frame.extend_from_slice(&body);
    let _ = stream.write_all(&frame);
    let _ = stream.flush();
}

pub(crate) fn mock_field<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    value.as_map().and_then(|entries| get(entries, key))
}

pub(crate) fn mock_ok_reply(req_id: String) -> Value {
    Value::Map(vec![
        (Value::from("ok"), Value::from(true)),
        (Value::from("reqId"), Value::from(req_id)),
        (Value::from("data"), Value::Map(Vec::new())),
    ])
}

#[test]
fn fixed_worker_pool_reuses_at_most_concurrency_threads_across_200_jobs() {
    const TOTAL_JOBS: usize = 200;
    const CONCURRENCY: usize = 4;

    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nb");

    let stop_srv = Arc::new(AtomicBool::new(false));
    let next_job = Arc::new(AtomicUsize::new(0));
    let settled_acks = Arc::new(AtomicUsize::new(0));
    let (stop_s, next_s, acks_s) = (stop_srv.clone(), next_job.clone(), settled_acks.clone());

    let server = thread::spawn(move || {
        let mut conns = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_millis(250)));
                    let (stop_c, next_c, acks_c) = (stop_s.clone(), next_s.clone(), acks_s.clone());
                    conns.push(thread::spawn(move || {
                        while !stop_c.load(Ordering::Acquire) {
                            let Some(req) = read_mock_frame(&mut stream) else {
                                continue;
                            };
                            let cmd = mock_field(&req, "cmd")
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            let req_id = mock_field(&req, "reqId")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            match cmd {
                                "RegisterWorker" | "UnregisterWorker" | "Heartbeat"
                                | "JobHeartbeatB" => {
                                    write_mock_frame(&mut stream, &mock_ok_reply(req_id));
                                }
                                "PULLB" => {
                                    let want = mock_field(&req, "count")
                                        .and_then(Value::as_i64)
                                        .unwrap_or(1)
                                        .max(1)
                                        as usize;
                                    let mut jobs = Vec::new();
                                    let mut tokens = Vec::new();
                                    for _ in 0..want {
                                        let idx = next_c.fetch_add(1, Ordering::SeqCst);
                                        if idx >= TOTAL_JOBS {
                                            break;
                                        }
                                        jobs.push(Value::Map(vec![
                                            (Value::from("id"), Value::from(format!("j-{idx}"))),
                                            (Value::from("name"), Value::from("pool-job")),
                                        ]));
                                        tokens.push(Value::from(format!("tok-{idx}")));
                                    }
                                    write_mock_frame(
                                        &mut stream,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(req_id)),
                                            (Value::from("jobs"), Value::Array(jobs)),
                                            (Value::from("tokens"), Value::Array(tokens)),
                                        ]),
                                    );
                                }
                                "ACK" => {
                                    acks_c.fetch_add(1, Ordering::SeqCst);
                                    write_mock_frame(&mut stream, &mock_ok_reply(req_id));
                                }
                                "ACKB" => {
                                    let ids = mock_field(&req, "ids")
                                        .and_then(Value::as_array)
                                        .expect("ACKB ids");
                                    let tokens = mock_field(&req, "tokens")
                                        .and_then(Value::as_array)
                                        .expect("ACKB tokens");
                                    let results = mock_field(&req, "results")
                                        .and_then(Value::as_array)
                                        .expect("ACKB results");
                                    assert_eq!(ids.len(), tokens.len());
                                    assert_eq!(ids.len(), results.len());
                                    acks_c.fetch_add(ids.len(), Ordering::SeqCst);
                                    write_mock_frame(&mut stream, &mock_ok_reply(req_id));
                                }
                                _ => break,
                            }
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

    let thread_ids: Arc<Mutex<HashSet<ThreadId>>> = Arc::new(Mutex::new(HashSet::new()));
    let tids_c = thread_ids.clone();
    let worker = Worker::new(
        "pool-reuse",
        move |_| {
            tids_c.lock().unwrap().insert(thread::current().id());
            Ok(Value::from("ok"))
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
                ..Default::default()
            },
            concurrency: CONCURRENCY,
            batch_size: 10,
            poll_timeout_ms: 10,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());

    let deadline = Instant::now() + Duration::from_secs(5);
    while settled_acks.load(Ordering::Acquire) < TOTAL_JOBS && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    worker.stop();
    handle
        .join()
        .expect("worker run thread")
        .expect("clean run");
    worker.close();
    stop_srv.store(true, Ordering::Release);
    server.join().expect("mock server");

    assert_eq!(settled_acks.load(Ordering::Acquire), TOTAL_JOBS);
    let distinct = thread_ids.lock().unwrap().len();
    assert!(
        (1..=CONCURRENCY).contains(&distinct),
        "expected fixed worker pool of at most {CONCURRENCY} OS threads across {TOTAL_JOBS} jobs, but observed {distinct} distinct ThreadIds"
    );
}
