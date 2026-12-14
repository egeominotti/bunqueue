use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::thread;
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::real_test_broker::{RealBroker, RealTcpProxy, frame_cmd, unique_queue};
use crate::wire::{command, get, map};
use crate::worker_outcome::extract_pulled_batch;
use crate::worker_state::WorkerSync;
use crate::{Connection, ConnectionOptions, JobOptions, Queue, Worker, WorkerOptions};

#[test]
fn skeptic_r1_1_wait_heartbeat_tick_sleeps_while_batch_in_flight_and_exits_on_force_close() {
    // 1A. Stopped with in_flight_batches > 0 and empty active_leases (e.g. after move_to_delayed)
    // must still sleep for the heartbeat interval instead of returning in 0 ns and spinning.
    let sync = Arc::new(WorkerSync::new());
    let done = AtomicBool::new(false);
    let batch_guard = sync.enter_in_flight_batch();
    assert!(!sync.signal_stop_and_check_idle());
    let started = Instant::now();
    let keep_running = sync.wait_heartbeat_tick(Duration::from_millis(80), &done);
    let elapsed = started.elapsed();
    assert!(
        keep_running,
        "wait_heartbeat_tick must keep running while batch is in flight"
    );
    assert!(
        elapsed >= Duration::from_millis(50),
        "wait_heartbeat_tick must sleep while batch is in flight even with empty active_leases (returned in {elapsed:?})"
    );

    // 1B. Dropping the last in_flight_batch while stopped must wake a long heartbeat wait promptly.
    let sync_drop = sync.clone();
    let releaser = thread::spawn(move || {
        thread::sleep(Duration::from_millis(40));
        drop(batch_guard);
    });
    let wake_started = Instant::now();
    let keep_after_drain = sync_drop.wait_heartbeat_tick(Duration::from_secs(10), &done);
    let wake_elapsed = wake_started.elapsed();
    releaser.join().expect("releaser");
    assert!(
        !keep_after_drain,
        "wait_heartbeat_tick must signal exit once stopped and drained"
    );
    assert!(
        wake_elapsed < Duration::from_millis(400),
        "dropping last in_flight_batch while stopped must wake wait_heartbeat_tick promptly (took {wake_elapsed:?})"
    );
}

#[test]
fn skeptic_r1_1_batch_heartbeat_exits_on_force_close_instead_of_spinning() {
    let broker = RealBroker::start();
    let proxy = RealTcpProxy::start(broker.port, None, None);

    let worker = Worker::new(
        unique_queue("batch-hb-spin"),
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                ..Default::default()
            },
            heartbeat_interval: Some(Duration::from_millis(60)),
            ..Default::default()
        },
    );
    let _batch = worker.sync.enter_in_flight_batch();
    let (_lease, _, _) = worker
        .sync
        .register_active_lease("j-spin".into(), "tok-spin".into());
    let hb = worker
        .start_batch_job_heartbeat()
        .expect("spawn batch hb")
        .expect("batch hb guard");
    thread::sleep(Duration::from_millis(15));
    worker.sync.signal_force_close();
    let exit_deadline = Instant::now() + Duration::from_millis(250);
    while !hb.handle.as_ref().expect("hb handle").is_finished() && Instant::now() < exit_deadline {
        thread::sleep(Duration::from_millis(5));
    }
    let exited_before_drop = hb.handle.as_ref().expect("hb handle").is_finished();
    drop(hb);
    worker.job_heartbeat_connection.close();

    let jhb_count = proxy
        .recorded_commands()
        .iter()
        .filter(|cmd| frame_cmd(cmd) == "JobHeartbeatB")
        .count();
    assert!(
        exited_before_drop,
        "start_batch_job_heartbeat thread must exit promptly on force_closing before guard drop"
    );
    assert_eq!(
        jhb_count, 0,
        "start_batch_job_heartbeat must exit immediately on force_closing instead of spinning JobHeartbeatB"
    );
}

#[test]
fn skeptic_r1_2_stop_before_lease_registration_keeps_worker_heartbeat_alive() {
    let broker = RealBroker::start();
    let proxy = RealTcpProxy::start(broker.port, None, None);
    let qname = unique_queue("stop-before-lease");
    let direct_opts = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: broker.port,
        ..Default::default()
    };
    let queue = Queue::new(qname.clone(), direct_opts.clone());
    queue
        .add("j-late", Value::Nil, JobOptions::default())
        .expect("enqueue j-late");
    let pull_conn = Connection::new(direct_opts);
    let pull_resp = pull_conn
        .call(command(
            "PULLB",
            map([
                ("queue", Value::from(qname.clone())),
                ("count", Value::from(1_i64)),
                ("timeout", Value::from(500_i64)),
                ("owner", Value::from("stop-before-lease-owner")),
                ("lockTtl", Value::from(30_000_i64)),
            ]),
        ))
        .expect("real PULLB");
    let batch = extract_pulled_batch(pull_resp).expect("extract lease");
    let late_id = get(&batch[0].0, "id")
        .and_then(Value::as_str)
        .expect("job id")
        .to_owned();
    let late_tok = batch[0].1.clone();

    let worker = Worker::new(
        qname,
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                ..Default::default()
            },
            heartbeat_interval: Some(Duration::from_millis(30)),
            ..Default::default()
        },
    );
    let hb = worker
        .start_worker_heartbeat()
        .expect("spawn worker hb")
        .expect("worker hb guard");
    let batch_guard = worker.sync.enter_in_flight_batch();
    worker.stop();
    // Let at least one heartbeat tick fire while active_leases is still empty.
    thread::sleep(Duration::from_millis(70));
    let (lease_guard, _, _) = worker.sync.register_active_lease(late_id.clone(), late_tok);
    thread::sleep(Duration::from_millis(120));
    drop(lease_guard);
    drop(batch_guard);
    let drain_deadline = Instant::now() + Duration::from_millis(250);
    while !hb.handle.as_ref().expect("hb handle").is_finished() && Instant::now() < drain_deadline {
        thread::sleep(Duration::from_millis(5));
    }
    let exited_after_drain = hb.handle.as_ref().expect("hb handle").is_finished();
    drop(hb);
    worker.close();
    pull_conn.close();

    let late_jhb = proxy
        .recorded_commands()
        .iter()
        .filter(|cmd| frame_cmd(cmd) == "JobHeartbeatB")
        .filter(|cmd| {
            cmd.as_map()
                .and_then(|m| get(m, "ids"))
                .and_then(Value::as_array)
                .is_some_and(|ids| ids.iter().any(|v| v.as_str() == Some(late_id.as_str())))
        })
        .count();

    assert!(
        exited_after_drain,
        "worker heartbeat thread must exit promptly once stopped and in_flight_batches drops to 0"
    );
    assert!(
        late_jhb >= 1,
        "worker heartbeat thread must stay alive after stop() while in_flight_batches > 0"
    );

    queue.obliterate().expect("cleanup queue");
    queue.close();
}
