mod support;

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bunqueue_client::{
    BulkEntry, ChainStep, ConnectionOptions, Error, FlowJob, FlowProducer, JobOptions, Queue,
    SchedulerRepeat, SchedulerTemplate, Value, Worker, WorkerOptions,
};
use rmpv::decode::read_value;
use rmpv::encode::write_value;
use support::Server;

const MAX_SAFE_INT: u64 = 9_007_199_254_740_991;

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("rust-weight-{prefix}-{nanos}")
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
            .find(|(candidate, _)| candidate.as_str() == Some(key))
            .map(|(_, entry)| entry)
    })
}

fn req_id(value: &Value) -> String {
    field(value, "reqId")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

fn assert_weight_error<T>(result: bunqueue_client::Result<T>, context: &str) {
    match result {
        Err(Error::Command(message)) => {
            assert!(
                message.to_ascii_lowercase().contains("weight"),
                "{context}: error message must mention weight, got: {message}"
            );
        }
        Err(other) => panic!("{context}: expected Error::Command mentioning weight, got {other:?}"),
        Ok(_) => panic!("{context}: expected Error::Command mentioning weight, got Ok"),
    }
}

#[test]
fn rejects_invalid_weight_before_connecting() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind guard listener");
    let port = listener.local_addr().expect("guard addr").port();
    listener.set_nonblocking(true).expect("set nonblocking");

    let connection = ConnectionOptions {
        host: "127.0.0.1".into(),
        port,
        ..Default::default()
    };
    let queue = Queue::new("weight-validation", connection.clone());
    let producer = FlowProducer::new(connection);

    for bad_weight in [0_u64, MAX_SAFE_INT + 1, u64::MAX] {
        assert_weight_error(
            queue.add(
                "single-bad",
                Value::Nil,
                JobOptions::default().weight(bad_weight),
            ),
            &format!("add weight={bad_weight}"),
        );
        assert_weight_error(
            queue.add_bulk(vec![
                BulkEntry {
                    name: "ok".into(),
                    data: Value::Nil,
                    options: JobOptions::default().weight(10),
                },
                BulkEntry {
                    name: "bad".into(),
                    data: Value::Nil,
                    options: JobOptions {
                        weight: Some(bad_weight),
                        ..Default::default()
                    },
                },
            ]),
            &format!("add_bulk weight={bad_weight}"),
        );
        assert_weight_error(
            producer.add(FlowJob {
                name: "root".into(),
                queue_name: "weight-validation".into(),
                data: Value::Nil,
                options: JobOptions::default().weight(bad_weight),
                children: Vec::new(),
            }),
            &format!("flow add weight={bad_weight}"),
        );
        assert_weight_error(
            producer.add_chain(vec![ChainStep {
                name: "step".into(),
                queue_name: "weight-validation".into(),
                data: Value::Nil,
                options: JobOptions::default().weight(bad_weight),
            }]),
            &format!("flow add_chain weight={bad_weight}"),
        );
    }

    assert_weight_error(
        queue.upsert_job_scheduler(
            "weighted-sched",
            SchedulerRepeat {
                every_ms: Some(1_000),
                ..Default::default()
            },
            SchedulerTemplate {
                name: Some("job".into()),
                data: Value::Nil,
                options: JobOptions::default().weight(5),
            },
        ),
        "scheduler template weight",
    );

    assert!(
        listener.accept().is_err(),
        "invalid weight must be rejected locally before opening any TCP socket"
    );
    producer.close();
    queue.close();
}

#[test]
fn wire_omits_default_or_unit_weight_and_sends_weights_above_one() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind wire mock");
    let port = listener.local_addr().expect("mock addr").port();

    let server_handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept client");
        let mut captured = Vec::new();
        for index in 0..5 {
            let req = read_frame(&mut stream);
            let id = req_id(&req);
            let cmd = field(&req, "cmd")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            captured.push(req);
            let response = if cmd == "PUSHB" {
                Value::Map(vec![
                    (Value::from("ok"), Value::from(true)),
                    (Value::from("reqId"), Value::from(id)),
                    (
                        Value::from("ids"),
                        Value::Array(vec![
                            Value::from("bulk-1"),
                            Value::from("bulk-2"),
                            Value::from("bulk-3"),
                        ]),
                    ),
                ])
            } else {
                Value::Map(vec![
                    (Value::from("ok"), Value::from(true)),
                    (Value::from("reqId"), Value::from(id)),
                    (Value::from("id"), Value::from(format!("job-{index}"))),
                ])
            };
            write_frame(&mut stream, &response);
        }
        captured
    });

    let queue = Queue::new(
        "weight-wire",
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port,
            ..Default::default()
        },
    );

    let j_default = queue
        .add("default", Value::from(1), JobOptions::default())
        .expect("push default");
    let j_one = queue
        .add("unit", Value::from(2), JobOptions::default().weight(1))
        .expect("push weight 1");
    let j_weighted = queue
        .add(
            "weighted",
            Value::from(3),
            JobOptions::default().weight(500),
        )
        .expect("push weight 500");
    let j_max = queue
        .add(
            "max-safe",
            Value::from(4),
            JobOptions::default().weight(MAX_SAFE_INT),
        )
        .expect("push MAX_SAFE_INT weight");
    let bulk_ids = queue
        .add_bulk(vec![
            BulkEntry {
                name: "b-none".into(),
                data: Value::from(1),
                options: JobOptions::default(),
            },
            BulkEntry {
                name: "b-one".into(),
                data: Value::from(2),
                options: JobOptions::default().weight(1),
            },
            BulkEntry {
                name: "b-heavy".into(),
                data: Value::from(3),
                options: JobOptions::default().weight(2_500),
            },
        ])
        .expect("push bulk");
    assert_eq!(bulk_ids, vec!["bulk-1", "bulk-2", "bulk-3"]);
    queue.close();

    assert_eq!(j_default.weight(), None);
    assert_eq!(j_one.weight(), None);
    assert_eq!(j_weighted.weight(), Some(500));
    assert_eq!(j_max.weight(), Some(MAX_SAFE_INT));

    let frames = server_handle.join().expect("join wire mock");
    assert_eq!(frames.len(), 5);
    assert_eq!(
        field(&frames[0], "weight"),
        None,
        "PUSH with weight=None must omit weight on wire"
    );
    assert_eq!(
        field(&frames[1], "weight"),
        None,
        "PUSH with weight=Some(1) must omit weight on wire"
    );
    assert_eq!(
        field(&frames[2], "weight").and_then(Value::as_u64),
        Some(500),
        "PUSH with weight=500 must include weight on wire"
    );
    assert_eq!(
        field(&frames[3], "weight"),
        Some(&Value::F64(MAX_SAFE_INT as f64)),
        "PUSH with weight=MAX_SAFE_INT must encode safely as float64 on wire"
    );

    let bulk_jobs = field(&frames[4], "jobs")
        .and_then(Value::as_array)
        .expect("PUSHB jobs array");
    assert_eq!(bulk_jobs.len(), 3);
    assert_eq!(
        field(&bulk_jobs[0], "weight"),
        None,
        "PUSHB entry with weight=None must omit weight"
    );
    assert_eq!(
        field(&bulk_jobs[1], "weight"),
        None,
        "PUSHB entry with weight=Some(1) must omit weight"
    );
    assert_eq!(
        field(&bulk_jobs[2], "weight").and_then(Value::as_u64),
        Some(2_500),
        "PUSHB entry with weight=2500 must include weight"
    );
}

#[test]
fn real_broker_roundtrips_weight_across_get_job_pull_and_bulk() {
    let server = Server::start();
    let queue_name = unique("roundtrip");
    let connection = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    };
    let queue = Queue::new(queue_name.clone(), connection.clone());

    let j_default = queue
        .add("default-job", Value::from("a"), JobOptions::default())
        .expect("add default");
    let j_unit = queue
        .add(
            "unit-job",
            Value::from("b"),
            JobOptions::default().weight(1),
        )
        .expect("add unit");
    let j_medium = queue
        .add(
            "medium-job",
            Value::from("c"),
            JobOptions::default().weight(750),
        )
        .expect("add medium");
    let large_weight: u64 = 5_000_000_000;
    let j_large = queue
        .add(
            "large-job",
            Value::from("d"),
            JobOptions::default().weight(large_weight),
        )
        .expect("add large");
    let bulk_ids = queue
        .add_bulk(vec![
            BulkEntry {
                name: "bulk-default".into(),
                data: Value::from("e"),
                options: JobOptions::default(),
            },
            BulkEntry {
                name: "bulk-unit".into(),
                data: Value::from("f"),
                options: JobOptions::default().weight(1),
            },
            BulkEntry {
                name: "bulk-weighted".into(),
                data: Value::from("g"),
                options: JobOptions::default().weight(1_250),
            },
        ])
        .expect("add bulk");

    let expected: HashMap<String, Option<u64>> = HashMap::from([
        (j_default.id(), None),
        (j_unit.id(), None),
        (j_medium.id(), Some(750)),
        (j_large.id(), Some(large_weight)),
        (bulk_ids[0].clone(), None),
        (bulk_ids[1].clone(), None),
        (bulk_ids[2].clone(), Some(1_250)),
    ]);

    for (id, expected_weight) in &expected {
        let fetched = queue.get_job(id).expect("get_job").expect("job must exist");
        assert_eq!(
            fetched.weight(),
            *expected_weight,
            "GetJob weight mismatch for {id}"
        );
    }

    let observed = Arc::new(Mutex::new(HashMap::new()));
    let observed_worker = observed.clone();
    let worker = Worker::new(
        queue_name,
        move |job| {
            observed_worker
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(job.id(), job.weight());
            Ok(Value::from("ok"))
        },
        WorkerOptions {
            connection,
            concurrency: 4,
            batch_size: 8,
            poll_timeout_ms: 100,
            heartbeat_interval: None,
            ..Default::default()
        },
    );

    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        worker.run_once().expect("worker run_once");
        let seen = observed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len();
        if seen == expected.len() {
            break;
        }
    }

    let recorded = observed
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    assert_eq!(recorded, expected, "PULLB worker must preserve job weights");

    worker.close();
    queue.obliterate().expect("cleanup roundtrip queue");
    queue.close();
}

#[test]
fn real_broker_enforces_weighted_tpm_rate_limit_and_oversize_admission() {
    let server = Server::start();
    let connection = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    };

    // 1. Weighted TPM budget: limit=1000 / 600ms, two jobs of weight 600 each.
    let tpm_queue_name = unique("tpm");
    let tpm_queue = Queue::new(tpm_queue_name.clone(), connection.clone());
    tpm_queue
        .set_rate_limit(1_000, Some(600), None)
        .expect("set weighted TPM rate limit");

    tpm_queue
        .add(
            "prompt-1",
            Value::from(1),
            JobOptions::default().weight(600),
        )
        .expect("enqueue prompt-1");
    tpm_queue
        .add(
            "prompt-2",
            Value::from(2),
            JobOptions::default().weight(600),
        )
        .expect("enqueue prompt-2");

    let seen_weights = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = seen_weights.clone();
    let tpm_worker = Worker::new(
        tpm_queue_name,
        move |job| {
            seen_clone
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(job.weight());
            Ok(Value::from("done"))
        },
        WorkerOptions {
            connection: connection.clone(),
            concurrency: 2,
            batch_size: 2,
            poll_timeout_ms: 50,
            heartbeat_interval: None,
            ..Default::default()
        },
    );

    let first_pulled = tpm_worker.run_once().expect("first weighted pull");
    assert_eq!(
        first_pulled, 1,
        "only one weight=600 job fits inside a 1000-token bucket"
    );
    let immediate_second = tpm_worker.run_once().expect("immediate second pull");
    assert_eq!(
        immediate_second, 0,
        "second weight=600 job must wait while only 400 tokens remain"
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut total = first_pulled;
    while total < 2 && Instant::now() < deadline {
        total += tpm_worker.run_once().expect("poll after refill");
        if total < 2 {
            thread::sleep(Duration::from_millis(50));
        }
    }
    assert_eq!(total, 2, "second weighted job must complete after refill");
    assert_eq!(
        *seen_weights
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
        vec![Some(600), Some(600)]
    );
    tpm_worker.close();
    tpm_queue.obliterate().expect("cleanup tpm queue");
    tpm_queue.close();

    // 2. Oversize admission on empty/full bucket: limit=1000 / 400ms, weight=1500 then 100.
    let oversize_queue_name = unique("oversize");
    let oversize_queue = Queue::new(oversize_queue_name.clone(), connection.clone());
    oversize_queue
        .set_rate_limit(1_000, Some(400), None)
        .expect("set oversize queue rate limit");

    oversize_queue
        .add(
            "huge-prompt",
            Value::from(1),
            JobOptions::default().weight(1_500),
        )
        .expect("enqueue oversize job");
    oversize_queue
        .add(
            "small-followup",
            Value::from(2),
            JobOptions::default().weight(100),
        )
        .expect("enqueue followup job");

    let order = Arc::new(Mutex::new(Vec::new()));
    let order_clone = order.clone();
    let oversize_worker = Worker::new(
        oversize_queue_name,
        move |job| {
            order_clone
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push((job.name(), job.weight()));
            Ok(Value::from("ok"))
        },
        WorkerOptions {
            connection,
            concurrency: 2,
            batch_size: 2,
            poll_timeout_ms: 50,
            heartbeat_interval: None,
            ..Default::default()
        },
    );

    let first = oversize_worker.run_once().expect("oversize pull");
    assert_eq!(
        first, 1,
        "oversize job must admit alone on a full bucket instead of starving"
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut completed = first;
    while completed < 2 && Instant::now() < deadline {
        completed += oversize_worker.run_once().expect("followup pull");
        if completed < 2 {
            thread::sleep(Duration::from_millis(50));
        }
    }
    assert_eq!(
        completed, 2,
        "followup job must complete once bucket refills"
    );
    assert_eq!(
        *order
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
        vec![
            ("huge-prompt".to_owned(), Some(1_500)),
            ("small-followup".to_owned(), Some(100)),
        ]
    );

    oversize_worker.close();
    oversize_queue.obliterate().expect("cleanup oversize queue");
    oversize_queue.close();
}

#[test]
fn real_broker_flow_producer_forwards_weighted_and_omits_unit_weight() {
    let server = Server::start();
    let queue_name = unique("flow-weight");
    let connection = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    };
    let producer = FlowProducer::new(connection.clone());
    let queue = Queue::new(queue_name.clone(), connection);

    let root = producer
        .add(FlowJob {
            name: "weighted-parent".into(),
            queue_name: queue_name.clone(),
            data: Value::Map(vec![(Value::from("stage"), Value::from("parent"))]),
            options: JobOptions::default().weight(900),
            children: vec![FlowJob {
                name: "unit-child".into(),
                queue_name,
                data: Value::Map(vec![(Value::from("stage"), Value::from("child"))]),
                options: JobOptions::default().weight(1),
                children: Vec::new(),
            }],
        })
        .expect("commit weighted flow");

    assert_eq!(root.job.weight(), Some(900));
    assert_eq!(root.children[0].job.weight(), None);

    let fetched_parent = queue
        .get_job(&root.job.id())
        .expect("get parent")
        .expect("parent exists");
    let fetched_child = queue
        .get_job(&root.children[0].job.id())
        .expect("get child")
        .expect("child exists");
    assert_eq!(fetched_parent.weight(), Some(900));
    assert_eq!(fetched_child.weight(), None);

    producer.close();
    queue.obliterate().expect("cleanup flow queue");
    queue.close();
}
