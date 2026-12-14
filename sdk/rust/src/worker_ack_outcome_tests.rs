use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::real_test_broker::{RealBroker, RealTcpProxy, frame_cmd, unique_queue};
use crate::wire::{command, get, map};
use crate::worker_ack_batch::{AckWaiter, PendingAck};
use crate::worker_ack_outcome::ignored_ack_positions;
use crate::{Connection, ConnectionOptions, JobOptions, Queue, Worker, WorkerOptions};

#[test]
fn ackb_honors_ignored_ids_fallback_and_pool_survives_processor_panic() {
    let broker = RealBroker::start();
    let proxy = RealTcpProxy::start(broker.port, None, None);
    let qname = unique_queue("ackb-edge");
    let direct_opts = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: broker.port,
        ..Default::default()
    };
    let queue = Queue::new(qname.clone(), direct_opts.clone());

    let pair_barrier = Arc::new(Barrier::new(2));
    let bar_p = pair_barrier.clone();
    let queue_p = Queue::new(qname.clone(), direct_opts.clone());
    let broker_conn_p = Connection::new(direct_opts);

    let worker = Worker::new(
        qname,
        move |job| {
            let name = job.name();
            if name == "panic-1" {
                panic!("boom-pool");
            }
            if name == "ig-1" {
                // Wait for the real broker's job timeout timer to retire ig-1 so ACKB returns ignoredIds.
                let deadline = Instant::now() + Duration::from_secs(3);
                while Instant::now() < deadline {
                    if queue_p.get_state(&job.id()).ok().as_deref() == Some("failed") {
                        break;
                    }
                    thread::sleep(Duration::from_millis(10));
                }
                bar_p.wait();
                return Ok(Value::Nil);
            }
            if name == "fb-bad" {
                // Externally complete fb-bad on the real broker so its lease is gone when ACKB runs,
                // triggering ACKB lock error -> per-item ACK isolation for fb-ok.
                let tok = job.token().expect("active job token").to_owned();
                broker_conn_p
                    .call(command(
                        "ACK",
                        map([
                            ("id", Value::from(job.id())),
                            ("token", Value::from(tok)),
                            ("result", Value::from("external")),
                        ]),
                    ))
                    .expect("external ACK for fb-bad");
                bar_p.wait();
                return Ok(Value::Nil);
            }
            if name == "ig-2" || name == "fb-ok" {
                bar_p.wait();
            }
            Ok(Value::Nil)
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                ..Default::default()
            },
            concurrency: 2,
            batch_size: 2,
            poll_timeout_ms: 50,
            heartbeat_interval: None,
            ..Default::default()
        },
    );

    // Round 0: ig-1 times out on the real broker while ig-2 succeeds -> ACKB returns ignoredIds.
    let ig1 = queue
        .add(
            "ig-1",
            Value::Nil,
            JobOptions {
                timeout: Some(50),
                attempts: Some(1),
                ..Default::default()
            },
        )
        .expect("enqueue ig-1");
    let ig2 = queue
        .add("ig-2", Value::Nil, JobOptions::default())
        .expect("enqueue ig-2");
    assert_eq!(worker.run_once().expect("ignoredIds ACKB"), 2);
    assert_eq!(worker.stats.snapshot().1, 1, "ig-1 ignored -> 1 processed");
    assert_eq!(queue.get_state(&ig1.id()).expect("ig-1 state"), "failed");
    assert_eq!(queue.get_state(&ig2.id()).expect("ig-2 state"), "completed");

    // Round 1: fb-bad loses lease externally -> ACKB fails, falls back to per-item ACK for fb-ok.
    let fb_ok = queue
        .add("fb-ok", Value::Nil, JobOptions::default())
        .expect("enqueue fb-ok");
    let _fb_bad = queue
        .add("fb-bad", Value::Nil, JobOptions::default())
        .expect("enqueue fb-bad");
    assert!(
        worker.run_once().is_err(),
        "fb-bad must surface command error"
    );
    assert_eq!(
        queue.get_state(&fb_ok.id()).expect("fb-ok state"),
        "completed"
    );

    // Round 2: processor panic sends FAIL to the real broker and surfaces Err.
    let panic_job = queue
        .add(
            "panic-1",
            Value::Nil,
            JobOptions {
                attempts: Some(1),
                ..Default::default()
            },
        )
        .expect("enqueue panic-1");
    assert!(worker.run_once().is_err(), "panic-1 must surface error");
    assert_eq!(
        queue.get_state(&panic_job.id()).expect("panic state"),
        "failed"
    );

    // Round 3: pool thread survives the panic and processes the next job cleanly.
    let after = queue
        .add("after-panic", Value::Nil, JobOptions::default())
        .expect("enqueue after-panic");
    assert_eq!(worker.run_once().expect("pool thread survives panic"), 1);
    assert_eq!(
        queue.get_state(&after.id()).expect("after-panic state"),
        "completed"
    );

    worker.close();

    let recorded = proxy.recorded_commands();
    let fallback_acks = recorded
        .iter()
        .filter(|cmd| {
            frame_cmd(cmd) == "ACK"
                && get(cmd.as_map().unwrap(), "id").and_then(Value::as_str)
                    == Some(fb_ok.id().as_str())
        })
        .count();
    let fails_seen = recorded
        .iter()
        .filter(|cmd| frame_cmd(cmd) == "FAIL")
        .count();
    assert_eq!(fallback_acks, 1, "fb-ok isolated via ACK");
    assert_eq!(fails_seen, 1);

    queue.obliterate().expect("cleanup queue");
    queue.close();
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
