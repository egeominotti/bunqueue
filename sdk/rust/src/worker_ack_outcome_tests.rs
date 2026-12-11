use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::worker_ack_batch::{AckWaiter, PendingAck};
use crate::worker_ack_outcome::ignored_ack_positions;
use crate::worker_pool_tests::{mock_field, mock_ok_reply, read_mock_frame, write_mock_frame};
use crate::{ConnectionOptions, Worker, WorkerOptions};

#[test]
fn ackb_honors_ignored_ids_fallback_and_pool_survives_processor_panic() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nb");
    let stop_srv = Arc::new(AtomicBool::new(false));
    let pull_round = Arc::new(AtomicUsize::new(0));
    let fallback_acks = Arc::new(AtomicUsize::new(0));
    let fails_seen = Arc::new(AtomicUsize::new(0));
    let (stop_s, round_s, fback_s, fails_s) = (
        stop_srv.clone(),
        pull_round.clone(),
        fallback_acks.clone(),
        fails_seen.clone(),
    );

    let server = thread::spawn(move || {
        let mut conns = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut s, _)) => {
                    let _ = s.set_nonblocking(false);
                    let _ = s.set_read_timeout(Some(Duration::from_millis(250)));
                    let (stop_c, round_c, fback_c, fails_c) = (
                        stop_s.clone(),
                        round_s.clone(),
                        fback_s.clone(),
                        fails_s.clone(),
                    );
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
                            match cmd {
                                "RegisterWorker" | "UnregisterWorker" => {
                                    write_mock_frame(&mut s, &mock_ok_reply(rid));
                                }
                                "PULLB" => {
                                    let r = round_c.fetch_add(1, Ordering::SeqCst);
                                    let items: &[(&str, &str)] = match r {
                                        0 => &[("ig-1", "t1"), ("ig-2", "t2")],
                                        1 => &[("fb-ok", "t3"), ("fb-bad", "t4")],
                                        2 => &[("panic-1", "t5")],
                                        _ => &[("after-panic", "t6")],
                                    };
                                    let jobs = items
                                        .iter()
                                        .map(|(id, _)| {
                                            Value::Map(vec![
                                                (Value::from("id"), Value::from(*id)),
                                                (Value::from("name"), Value::from(*id)),
                                            ])
                                        })
                                        .collect();
                                    let tokens =
                                        items.iter().map(|(_, t)| Value::from(*t)).collect();
                                    write_mock_frame(
                                        &mut s,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(rid)),
                                            (Value::from("jobs"), Value::Array(jobs)),
                                            (Value::from("tokens"), Value::Array(tokens)),
                                        ]),
                                    );
                                }
                                "ACKB" => {
                                    let ids = mock_field(&req, "ids")
                                        .and_then(Value::as_array)
                                        .expect("ids");
                                    if ids.iter().any(|v| v.as_str() == Some("fb-bad")) {
                                        write_mock_frame(
                                            &mut s,
                                            &Value::Map(vec![
                                                (Value::from("ok"), Value::from(false)),
                                                (Value::from("reqId"), Value::from(rid)),
                                                (
                                                    Value::from("error"),
                                                    Value::from("Invalid lock token"),
                                                ),
                                            ]),
                                        );
                                    } else {
                                        write_mock_frame(
                                            &mut s,
                                            &Value::Map(vec![
                                                (Value::from("ok"), Value::from(true)),
                                                (Value::from("reqId"), Value::from(rid)),
                                                (
                                                    Value::from("data"),
                                                    Value::Map(vec![(
                                                        Value::from("ignoredIds"),
                                                        Value::Array(vec![Value::from("ig-1")]),
                                                    )]),
                                                ),
                                            ]),
                                        );
                                    }
                                }
                                "ACK" => {
                                    let jid = mock_field(&req, "id").and_then(Value::as_str);
                                    if jid == Some("fb-bad") {
                                        write_mock_frame(
                                            &mut s,
                                            &Value::Map(vec![
                                                (Value::from("ok"), Value::from(false)),
                                                (Value::from("reqId"), Value::from(rid)),
                                                (
                                                    Value::from("error"),
                                                    Value::from("Invalid lock token"),
                                                ),
                                            ]),
                                        );
                                    } else {
                                        fback_c.fetch_add(1, Ordering::SeqCst);
                                        write_mock_frame(&mut s, &mock_ok_reply(rid));
                                    }
                                }
                                "FAIL" => {
                                    fails_c.fetch_add(1, Ordering::SeqCst);
                                    write_mock_frame(&mut s, &mock_ok_reply(rid));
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

    let pair_barrier = Arc::new(Barrier::new(2));
    let bar_p = pair_barrier.clone();
    let worker = Worker::new(
        "ackb-edge",
        move |job| {
            let id = job.id();
            if id == "panic-1" {
                panic!("boom-pool");
            }
            if id.starts_with("ig-") || id.starts_with("fb-") {
                bar_p.wait();
            }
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
            poll_timeout_ms: 10,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    assert_eq!(worker.run_once().expect("ignoredIds ACKB"), 2);
    assert_eq!(worker.stats.snapshot().1, 1, "ig-1 ignored -> 1 processed");
    assert!(
        worker.run_once().is_err(),
        "fb-bad must surface command error"
    );
    assert_eq!(
        fallback_acks.load(Ordering::Acquire),
        1,
        "fb-ok isolated via ACK"
    );
    assert!(worker.run_once().is_err(), "panic-1 must surface error");
    assert_eq!(fails_seen.load(Ordering::Acquire), 1);
    assert_eq!(worker.run_once().expect("pool thread survives panic"), 1);
    worker.close();
    stop_srv.store(true, Ordering::Release);
    server.join().expect("mock");
}

fn pending(id: &str) -> PendingAck {
    PendingAck {
        delivery_id: 1,
        id: id.to_owned(),
        token: "tok".to_owned(),
        result: Value::Nil,
        remove_on_complete: None,
        queued_at: Instant::now(),
        waiter: AckWaiter::new(),
    }
}

fn kv(entries: &[(&str, Value)]) -> Value {
    Value::Map(
        entries
            .iter()
            .map(|(k, v)| (Value::from(*k), v.clone()))
            .collect(),
    )
}

#[test]
fn ignored_ack_positions_validates_schema_bounds_uniqueness_and_ids() {
    let unique = [pending("a"), pending("b")];
    let dup = [pending("same"), pending("same")];
    let wrap = |data: Value| vec![(Value::from("data"), data)];
    let i_arr = |xs: &[i64]| Value::Array(xs.iter().map(|&n| Value::from(n)).collect());
    let s_arr = |xs: &[&str]| Value::Array(xs.iter().map(|&s| Value::from(s)).collect());

    assert_eq!(
        ignored_ack_positions(&Vec::new(), &unique).unwrap(),
        [false, false]
    );
    assert_eq!(
        ignored_ack_positions(&wrap(Value::Nil), &unique).unwrap(),
        [false, false]
    );
    assert_eq!(
        ignored_ack_positions(&wrap(kv(&[])), &unique).unwrap(),
        [false, false]
    );
    assert_eq!(
        ignored_ack_positions(
            &wrap(kv(&[
                ("ignoredIndices", i_arr(&[1])),
                ("ignoredIds", s_arr(&["same"]))
            ])),
            &dup
        )
        .unwrap(),
        [false, true]
    );
    assert_eq!(
        ignored_ack_positions(
            &wrap(kv(&[
                ("ignoredIndices", Value::Nil),
                ("ignoredIds", s_arr(&["a"]))
            ])),
            &unique
        )
        .unwrap(),
        [true, false]
    );
    for bad in [
        Value::from("str"),
        kv(&[("unexpected", Value::from(true))]),
        kv(&[("ignoredIndices", i_arr(&[0])), ("extra", Value::from(1))]),
        kv(&[("ignoredIndices", i_arr(&[0, 0]))]),
        kv(&[("ignoredIndices", i_arr(&[2]))]),
        kv(&[("ignoredIndices", i_arr(&[-1]))]),
        kv(&[
            ("ignoredIndices", i_arr(&[0])),
            ("ignoredIds", s_arr(&["b"])),
        ]),
        kv(&[("ignoredIndices", i_arr(&[0])), ("ignoredIds", s_arr(&[]))]),
        kv(&[("ignoredIndices", Value::Nil)]),
        kv(&[("ignoredIds", s_arr(&["ghost"]))]),
        kv(&[("ignoredIds", s_arr(&["a", "a"]))]),
    ] {
        assert!(
            ignored_ack_positions(&wrap(bad.clone()), &unique).is_err(),
            "bad={bad:?}"
        );
    }
    assert!(ignored_ack_positions(&wrap(kv(&[("ignoredIds", s_arr(&["same"]))])), &dup).is_err());
}
