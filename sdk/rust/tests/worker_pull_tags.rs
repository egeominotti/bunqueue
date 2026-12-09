mod support;

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bunqueue_client::{
    ConnectionOptions, Error, JobOptions, Queue, TelemetryCallback, TelemetryEvent, Value, Worker,
    WorkerOptions,
};
use rmpv::decode::read_value;
use rmpv::encode::write_value;
use support::Server;

fn unique_queue(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("rust-pull-tags-{prefix}-{nanos}")
}

fn pull_started_telemetry(flag: Arc<AtomicBool>) -> TelemetryCallback {
    Arc::new(move |event| {
        if let TelemetryEvent::CommandStarted { command, .. } = event {
            if command == "PULLB" {
                flag.store(true, Ordering::Release);
            }
        }
    })
}

fn wait_until(timeout: Duration, mut predicate: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if predicate() {
            return true;
        }
        thread::sleep(Duration::from_millis(15));
    }
    predicate()
}

fn read_frame(stream: &mut std::net::TcpStream) -> Option<Value> {
    let mut header = [0_u8; 4];
    stream.read_exact(&mut header).ok()?;
    let length = u32::from_be_bytes(header) as usize;
    let mut body = vec![0_u8; length];
    stream.read_exact(&mut body).ok()?;
    read_value(&mut body.as_slice()).ok()
}

fn write_frame(stream: &mut std::net::TcpStream, value: &Value) {
    let mut body = Vec::new();
    write_value(&mut body, value).expect("encode response msgpack");
    let header = (body.len() as u32).to_be_bytes();
    let _ = stream.write_all(&header);
    let _ = stream.write_all(&body);
    let _ = stream.flush();
}

fn field<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    value.as_map().and_then(|entries| {
        entries
            .iter()
            .find(|(candidate, _)| candidate.as_str() == Some(key))
            .map(|(_, entry)| entry)
    })
}

fn assert_tags_error<T>(result: bunqueue_client::Result<T>, context: &str) {
    match result {
        Err(Error::Command(message)) => {
            assert!(
                message.to_ascii_lowercase().contains("tags"),
                "{context}: error must mention tags, got: {message}"
            );
        }
        Err(other) => panic!("{context}: expected Error::Command mentioning tags, got {other:?}"),
        Ok(_) => panic!("{context}: expected Error::Command mentioning tags, got Ok"),
    }
}

#[test]
fn invalid_tags_are_rejected_before_connecting() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind guard listener");
    let port = listener.local_addr().expect("guard addr").port();
    listener.set_nonblocking(true).expect("set nonblocking");

    let base_connection = ConnectionOptions {
        host: "127.0.0.1".into(),
        port,
        ..Default::default()
    };

    let cases: Vec<(&str, Vec<String>)> = vec![
        ("empty entry", vec![String::new()]),
        ("second empty entry", vec!["gpu:h100".into(), String::new()]),
        ("nul character", vec!["gpu\0h100".into()]),
        ("257 ascii chars", vec!["x".repeat(257)]),
        ("258 utf-16 code units", vec!["🚀".repeat(129)]),
        (
            "65 distinct tags",
            (0..65).map(|index| format!("tag-{index}")).collect(),
        ),
        ("65 duplicate tags", vec!["dup".into(); 65]),
    ];

    for (label, tags) in cases {
        let worker = Worker::new(
            "tags-validation",
            |_| Ok(Value::Nil),
            WorkerOptions {
                connection: base_connection.clone(),
                heartbeat_interval: None,
                tags,
                ..Default::default()
            },
        );
        assert_tags_error(worker.run_once(), &format!("run_once {label}"));
        assert_tags_error(worker.run(), &format!("run {label}"));
        worker.close();
    }

    assert!(
        listener.accept().is_err(),
        "invalid worker tags must be rejected before opening any TCP socket"
    );
}

#[test]
fn wire_omits_empty_tags_and_sends_deduplicated_tags_on_pullb() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind wire mock");
    let port = listener.local_addr().expect("mock addr").port();
    listener.set_nonblocking(true).expect("set nonblocking");

    let stop = Arc::new(AtomicBool::new(false));
    let pullb_frames: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let stop_srv = stop.clone();
    let frames_srv = pullb_frames.clone();

    let server_handle = thread::spawn(move || {
        let mut conn_handles = Vec::new();
        while !stop_srv.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));
                    let stop_conn = stop_srv.clone();
                    let frames_conn = frames_srv.clone();
                    conn_handles.push(thread::spawn(move || {
                        while !stop_conn.load(Ordering::Acquire) {
                            let Some(req) = read_frame(&mut stream) else {
                                continue;
                            };
                            let req_id = field(&req, "reqId")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .to_owned();
                            let cmd = field(&req, "cmd")
                                .and_then(Value::as_str)
                                .unwrap_or_default();
                            let response = if cmd == "PULLB" {
                                frames_conn
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                                    .push(req);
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
                            write_frame(&mut stream, &response);
                        }
                    }));
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
        for handle in conn_handles {
            let _ = handle.join();
        }
    });

    let base_connection = ConnectionOptions {
        host: "127.0.0.1".into(),
        port,
        ..Default::default()
    };

    let untagged = Worker::new(
        "tags-wire",
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: base_connection.clone(),
            poll_timeout_ms: 50,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    assert_eq!(untagged.run_once().expect("untagged pull"), 0);
    untagged.close();

    let tagged = Worker::new(
        "tags-wire",
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: base_connection,
            poll_timeout_ms: 50,
            heartbeat_interval: None,
            tags: vec![
                "gpu:h100".into(),
                "region:eu".into(),
                "gpu:h100".into(),
                "nvlink".into(),
            ],
            ..Default::default()
        },
    );
    assert_eq!(tagged.run_once().expect("tagged pull"), 0);
    tagged.close();

    stop.store(true, Ordering::Release);
    server_handle.join().expect("join wire mock");

    let frames = pullb_frames
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    assert_eq!(frames.len(), 2, "expected two PULLB frames");
    assert_eq!(
        field(&frames[0], "tags"),
        None,
        "PULLB with default empty tags must omit tags field"
    );
    assert_eq!(
        field(&frames[1], "tags"),
        Some(&Value::Array(vec![
            Value::from("gpu:h100"),
            Value::from("region:eu"),
            Value::from("nvlink"),
        ])),
        "PULLB with tags must send deduplicated tags preserving order"
    );
}

#[test]
fn tags_route_jobs_via_all_containment_and_roundtrip_job_tags() {
    let server = Server::start();
    let queue_name = unique_queue("routing");
    let base_connection = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    };
    let queue = Queue::new(queue_name.clone(), base_connection.clone());

    let h100_tags = vec![
        "gpu:h100".to_owned(),
        "region:eu".to_owned(),
        "model:llama3".to_owned(),
    ];
    let h100_job = queue
        .add(
            "h100-eu",
            Value::from("h100"),
            JobOptions {
                tags: h100_tags.clone(),
                ..Default::default()
            },
        )
        .expect("enqueue h100 job");
    let a100_job = queue
        .add(
            "a100-eu",
            Value::from("a100"),
            JobOptions {
                tags: vec!["gpu:a100".into(), "region:eu".into()],
                ..Default::default()
            },
        )
        .expect("enqueue a100 job");
    let plain_job = queue
        .add("plain", Value::from("any"), JobOptions::default())
        .expect("enqueue plain job");

    assert_eq!(h100_job.tags(), h100_tags);
    assert!(plain_job.tags().is_empty());
    let fetched = queue
        .get_job(&h100_job.id())
        .expect("get h100 job")
        .expect("h100 job exists");
    assert_eq!(fetched.tags(), h100_tags);

    // 1. Worker requiring gpu:h100 + region:eu (with duplicate tag) claims only h100_job.
    let h100_seen = Arc::new(Mutex::new(Vec::<(String, Vec<String>)>::new()));
    let h100_seen_worker = h100_seen.clone();
    let h100_worker = Worker::new(
        queue_name.clone(),
        move |job| {
            h100_seen_worker
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push((job.id(), job.tags()));
            Ok(Value::from("h100-done"))
        },
        WorkerOptions {
            connection: base_connection.clone(),
            concurrency: 2,
            batch_size: 4,
            poll_timeout_ms: 200,
            heartbeat_interval: None,
            tags: vec!["gpu:h100".into(), "region:eu".into(), "gpu:h100".into()],
            ..Default::default()
        },
    );
    let h100_runner = h100_worker.clone();
    let h100_handle = thread::spawn(move || h100_runner.run());

    assert!(
        wait_until(Duration::from_secs(5), || {
            queue.get_state(&h100_job.id()).ok().as_deref() == Some("completed")
        }),
        "h100 worker must complete matching job"
    );
    thread::sleep(Duration::from_millis(200));
    h100_worker.stop();
    h100_handle
        .join()
        .expect("join h100 worker")
        .expect("h100 worker clean exit");
    h100_worker.close();

    assert_eq!(
        *h100_seen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
        vec![(h100_job.id(), h100_tags)]
    );
    assert_eq!(
        queue.get_state(&a100_job.id()).expect("a100 state"),
        "waiting"
    );
    assert_eq!(
        queue.get_state(&plain_job.id()).expect("plain state"),
        "waiting"
    );

    // 2. Worker requiring gpu:a100 claims only a100_job; untagged job stays waiting.
    let a100_seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let a100_seen_worker = a100_seen.clone();
    let a100_worker = Worker::new(
        queue_name.clone(),
        move |job| {
            a100_seen_worker
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(job.id());
            Ok(Value::from("a100-done"))
        },
        WorkerOptions {
            connection: base_connection.clone(),
            concurrency: 2,
            batch_size: 4,
            poll_timeout_ms: 200,
            heartbeat_interval: None,
            tags: vec!["gpu:a100".into()],
            ..Default::default()
        },
    );
    let a100_runner = a100_worker.clone();
    let a100_handle = thread::spawn(move || a100_runner.run());

    assert!(
        wait_until(Duration::from_secs(5), || {
            queue.get_state(&a100_job.id()).ok().as_deref() == Some("completed")
        }),
        "a100 worker must complete matching job"
    );
    thread::sleep(Duration::from_millis(200));
    a100_worker.stop();
    a100_handle
        .join()
        .expect("join a100 worker")
        .expect("a100 worker clean exit");
    a100_worker.close();

    assert_eq!(
        *a100_seen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
        vec![a100_job.id()]
    );
    assert_eq!(
        queue
            .get_state(&plain_job.id())
            .expect("plain still waiting"),
        "waiting"
    );

    // 3. Unfiltered worker drains remaining untagged job.
    let plain_worker = Worker::new(
        queue_name,
        |_| Ok(Value::from("plain-done")),
        WorkerOptions {
            connection: base_connection,
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 200,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    assert_eq!(plain_worker.run_once().expect("drain plain job"), 1);
    plain_worker.close();
    assert_eq!(
        queue.get_state(&plain_job.id()).expect("plain completed"),
        "completed"
    );

    queue.obliterate().expect("cleanup routing queue");
    queue.close();
}

#[test]
fn tags_compose_with_min_waiting_on_matching_jobs_only() {
    let server = Server::start();
    let queue_name = unique_queue("compose-min-waiting");
    let base_connection = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    };
    let queue = Queue::new(queue_name.clone(), base_connection.clone());

    let ready = Arc::new(AtomicBool::new(false));
    let claimed: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let claimed_worker = claimed.clone();

    let worker = Worker::new(
        queue_name,
        move |job| {
            claimed_worker
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(job.id());
            Ok(Value::from("ok"))
        },
        WorkerOptions {
            connection: ConnectionOptions {
                telemetry: Some(pull_started_telemetry(ready.clone())),
                ..base_connection
            },
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 500,
            heartbeat_interval: None,
            min_waiting: 2,
            tags: vec!["gpu:h100".into()],
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());

    assert!(
        wait_until(Duration::from_secs(5), || ready.load(Ordering::Acquire)),
        "tagged worker must start pulling"
    );

    let h100_first = queue
        .add(
            "h100-1",
            Value::from(1),
            JobOptions {
                tags: vec!["gpu:h100".into()],
                ..Default::default()
            },
        )
        .expect("enqueue first h100 job");
    let unrelated = queue
        .add(
            "a100-1",
            Value::from(2),
            JobOptions {
                tags: vec!["gpu:a100".into()],
                ..Default::default()
            },
        )
        .expect("enqueue unrelated a100 job");
    queue
        .add("plain-1", Value::from(3), JobOptions::default())
        .expect("enqueue untagged job");

    thread::sleep(Duration::from_millis(250));
    assert!(
        claimed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_empty(),
        "unrelated jobs must not count toward min_waiting for a tagged worker"
    );

    let h100_second = queue
        .add(
            "h100-2",
            Value::from(4),
            JobOptions {
                tags: vec!["gpu:h100".into()],
                ..Default::default()
            },
        )
        .expect("enqueue second h100 job");

    assert!(
        wait_until(Duration::from_secs(5), || {
            claimed
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .len()
                == 1
        }),
        "tagged worker must claim once matching ready depth reaches min_waiting=2"
    );
    assert!(
        wait_until(Duration::from_secs(5), || {
            queue
                .get_job_counts()
                .ok()
                .and_then(|counts| counts.get("completed").copied())
                == Some(1)
        }),
        "claimed tagged job must complete"
    );
    thread::sleep(Duration::from_millis(200));

    let seen = claimed
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    assert_eq!(seen.len(), 1);
    assert!(
        seen[0] == h100_first.id() || seen[0] == h100_second.id(),
        "claimed job must be one of the gpu:h100 jobs, got {}",
        seen[0]
    );
    assert_eq!(
        queue.get_state(&unrelated.id()).expect("unrelated state"),
        "waiting"
    );

    worker.stop();
    handle
        .join()
        .expect("join composed worker")
        .expect("composed worker clean exit");
    worker.close();
    queue.obliterate().expect("cleanup composed queue");
    queue.close();
}
