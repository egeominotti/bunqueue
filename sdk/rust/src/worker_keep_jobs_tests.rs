use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::Duration;

use rmpv::Value;

use crate::worker_pool_tests::{mock_field, mock_ok_reply, read_mock_frame, write_mock_frame};
use crate::{ConnectionOptions, Error, KeepJobs, ProcessError, Worker, WorkerOptions};

pub(crate) fn spawn_mock_server(
    handler: impl Fn(&str, String, &Value) -> Value + Send + Sync + 'static,
) -> (u16, Arc<AtomicBool>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nb");
    let stop = Arc::new(AtomicBool::new(false));
    let (stop_s, handler) = (stop.clone(), Arc::new(handler));
    let server = thread::spawn(move || {
        let mut conns = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut s, _)) => {
                    let _ = s.set_nonblocking(false);
                    let _ = s.set_read_timeout(Some(Duration::from_millis(250)));
                    let (stop_c, h_c) = (stop_s.clone(), handler.clone());
                    conns.push(thread::spawn(move || {
                        while !stop_c.load(Ordering::Acquire) {
                            let Some(req) = read_mock_frame(&mut s) else {
                                continue;
                            };
                            let cmd = mock_field(&req, "cmd")
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            let rid = mock_field(&req, "reqId")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            write_mock_frame(&mut s, &h_c(cmd, rid, &req));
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
    (port, stop, server)
}

fn pullb_reply(rid: String, items: &[(&str, &str)]) -> Value {
    let jobs = items
        .iter()
        .map(|(id, _)| {
            Value::Map(vec![
                (Value::from("id"), Value::from(*id)),
                (Value::from("name"), Value::from(*id)),
            ])
        })
        .collect();
    let tokens = items.iter().map(|(_, t)| Value::from(*t)).collect();
    Value::Map(vec![
        (Value::from("ok"), Value::from(true)),
        (Value::from("reqId"), Value::from(rid)),
        (Value::from("jobs"), Value::Array(jobs)),
        (Value::from("tokens"), Value::Array(tokens)),
    ])
}

#[test]
fn worker_rejects_invalid_keep_jobs_before_opening_socket() {
    let bad_complete = Worker::new(
        "q-bad-roc",
        |_| Ok(Value::Nil),
        WorkerOptions::default().with_remove_on_complete(-2_i64),
    );
    assert!(matches!(
        bad_complete.run(),
        Err(Error::Command(ref msg)) if msg.contains("removeOnComplete")
    ));
    assert!(matches!(
        bad_complete.run_once(),
        Err(Error::Command(ref msg)) if msg.contains("removeOnComplete")
    ));

    let bad_fail = Worker::new(
        "q-bad-rof",
        |_| Ok(Value::Nil),
        WorkerOptions::default().with_remove_on_fail(KeepJobs::Policy {
            age: None,
            count: None,
            limit: Some(0),
        }),
    );
    assert!(matches!(
        bad_fail.run(),
        Err(Error::Command(ref msg)) if msg.contains("removeOnFail")
    ));
    assert!(matches!(
        bad_fail.run_once(),
        Err(Error::Command(ref msg)) if msg.contains("removeOnFail")
    ));
}

#[test]
fn worker_forwards_keep_jobs_on_ack_ackb_and_fail_and_updates_counts() {
    let round = Arc::new(AtomicUsize::new(0));
    let ack_policies = Arc::new(Mutex::new(Vec::<Option<Value>>::new()));
    let ackb_policies = Arc::new(Mutex::new(Vec::<Option<Value>>::new()));
    let fail_policies = Arc::new(Mutex::new(Vec::<Option<Value>>::new()));
    let (round_s, ack_s, ackb_s, fail_s) = (
        round.clone(),
        ack_policies.clone(),
        ackb_policies.clone(),
        fail_policies.clone(),
    );

    let (port, stop, server) = spawn_mock_server(move |cmd, rid, req| match cmd {
        "PULLB" => {
            let items: &[(&str, &str)] = match round_s.fetch_add(1, Ordering::SeqCst) {
                0 => &[("single-ok", "t1")],
                1 => &[("batch-1", "t2"), ("batch-2", "t3")],
                _ => &[("fail-1", "t4")],
            };
            pullb_reply(rid, items)
        }
        "ACK" => {
            ack_s
                .lock()
                .unwrap()
                .push(mock_field(req, "removeOnComplete").cloned());
            mock_ok_reply(rid)
        }
        "ACKB" => {
            ackb_s
                .lock()
                .unwrap()
                .push(mock_field(req, "removeOnCompletes").cloned());
            mock_ok_reply(rid)
        }
        "FAIL" => {
            fail_s
                .lock()
                .unwrap()
                .push(mock_field(req, "removeOnFail").cloned());
            mock_ok_reply(rid)
        }
        _ => mock_ok_reply(rid),
    });

    let barrier = Arc::new(Barrier::new(2));
    let bar_p = barrier.clone();
    let worker = Worker::new(
        "keep-jobs-wire",
        move |job| {
            let id = job.id();
            if id.starts_with("batch-") {
                bar_p.wait();
                return Ok(Value::from("ok"));
            }
            if id == "fail-1" {
                return Err(ProcessError::unrecoverable("boom"));
            }
            Ok(Value::from("ok"))
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
                ..Default::default()
            },
            concurrency: 2,
            batch_size: 2,
            poll_timeout_ms: 10,
            heartbeat_interval: None,
            ..Default::default()
        }
        .with_remove_on_complete(KeepJobs::Policy {
            age: None,
            count: Some(2),
            limit: None,
        })
        .with_remove_on_fail(KeepJobs::Count(3)),
    );

    assert_eq!(worker.run_once().expect("single ACK"), 1);
    assert_eq!(worker.processed_count(), 1);
    assert_eq!(worker.failed_count(), 0);
    assert_eq!(worker.run_once().expect("batch ACKB"), 2);
    assert_eq!(worker.processed_count(), 3);
    assert_eq!(worker.run_once().expect("FAIL"), 1);
    assert_eq!(worker.failed_count(), 1);

    worker.close();
    stop.store(true, Ordering::Release);
    server.join().expect("mock server");

    let expected_roc = Value::Map(vec![(Value::from("count"), Value::from(2_i64))]);
    assert_eq!(
        *ack_policies.lock().unwrap(),
        vec![Some(expected_roc.clone())]
    );
    assert_eq!(
        *ackb_policies.lock().unwrap(),
        vec![Some(Value::Array(vec![expected_roc.clone(), expected_roc]))]
    );
    assert_eq!(
        *fail_policies.lock().unwrap(),
        vec![Some(Value::from(3_i64))]
    );
}

#[test]
fn worker_omits_inactive_keep_jobs_on_ack_and_fail() {
    let round = Arc::new(AtomicUsize::new(0));
    let saw_roc = Arc::new(AtomicBool::new(false));
    let saw_rof = Arc::new(AtomicBool::new(false));
    let (round_s, roc_s, rof_s) = (round.clone(), saw_roc.clone(), saw_rof.clone());

    let (port, stop, server) = spawn_mock_server(move |cmd, rid, req| match cmd {
        "PULLB" => {
            let item = if round_s.fetch_add(1, Ordering::SeqCst) == 0 {
                ("ok-1", "t1")
            } else {
                ("fail-1", "t2")
            };
            pullb_reply(rid, &[item])
        }
        "ACK" => {
            if mock_field(req, "removeOnComplete").is_some() {
                roc_s.store(true, Ordering::Release);
            }
            mock_ok_reply(rid)
        }
        "FAIL" => {
            if mock_field(req, "removeOnFail").is_some() {
                rof_s.store(true, Ordering::Release);
            }
            mock_ok_reply(rid)
        }
        _ => mock_ok_reply(rid),
    });

    let worker = Worker::new(
        "keep-jobs-inactive",
        |job| {
            if job.id() == "fail-1" {
                Err(ProcessError::unrecoverable("err"))
            } else {
                Ok(Value::Nil)
            }
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
                ..Default::default()
            },
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 10,
            heartbeat_interval: None,
            ..Default::default()
        }
        .with_remove_on_complete(KeepJobs::Count(-1))
        .with_remove_on_fail(KeepJobs::Bool(false)),
    );

    assert_eq!(worker.run_once().expect("ACK"), 1);
    assert_eq!(worker.run_once().expect("FAIL"), 1);
    worker.close();
    stop.store(true, Ordering::Release);
    server.join().expect("mock server");

    assert!(!saw_roc.load(Ordering::Acquire));
    assert!(!saw_rof.load(Ordering::Acquire));
}
