use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use rmpv::Value;

use crate::real_test_broker::{RealBroker, RealTcpProxy, frame_cmd, unique_queue};
use crate::wire::get;
use crate::worker_ack_batch::AckBatcher;
use crate::worker_pool::PoolContext;
use crate::worker_runtime::WorkerStats;
use crate::worker_state::WorkerSync;
use crate::{Connection, ConnectionOptions, Error, JobOptions, Queue, Worker, WorkerOptions};

#[test]
fn ackb_serialization_error_falls_back_to_per_item_ack_mixed_and_oversized() {
    let broker = RealBroker::start();
    let proxy = RealTcpProxy::start(broker.port, None, None);
    let qname = unique_queue("ackb-ser-fb");
    let queue = Queue::new(
        qname.clone(),
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: broker.port,
            ..Default::default()
        },
    );

    let good = queue
        .add("good-1", Value::Nil, JobOptions::default())
        .expect("enqueue good-1");
    let _bad = queue
        .add("bad-ext", Value::Nil, JobOptions::default())
        .expect("enqueue bad-ext");

    let bar = Arc::new(Barrier::new(2));
    let bar_p = bar.clone();
    let worker = Worker::new(
        qname,
        move |job| {
            bar_p.wait();
            match job.name().as_str() {
                "good-1" => Ok(Value::from("healthy")),
                "bad-ext" => Ok(Value::Ext(9, vec![1, 2, 3])),
                "big-1" | "big-2" => Ok(Value::Binary(vec![b'x'; 33 * 1024 * 1024])),
                _ => Ok(Value::Nil),
            }
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                command_timeout: Duration::from_secs(15),
                ..Default::default()
            },
            concurrency: 2,
            batch_size: 2,
            poll_timeout_ms: 50,
            heartbeat_interval: None,
            ..Default::default()
        },
    );

    assert!(matches!(worker.run_once(), Err(Error::Serialization(_))));
    let recorded_after_mixed = proxy.recorded_commands();
    let ackb_count = recorded_after_mixed
        .iter()
        .filter(|cmd| frame_cmd(cmd) == "ACKB")
        .count();
    let ack_ids_first: Vec<String> = recorded_after_mixed
        .iter()
        .filter(|cmd| frame_cmd(cmd) == "ACK")
        .filter_map(|cmd| {
            get(cmd.as_map().unwrap(), "id")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .collect();
    assert_eq!(ackb_count, 0);
    assert_eq!(ack_ids_first, vec![good.id()]);
    assert_eq!(worker.stats.snapshot().1, 1);
    assert!(worker.sync.snapshot_active_leases().is_empty());
    assert_eq!(
        queue.get_state(&good.id()).expect("good state"),
        "completed"
    );

    let big1 = queue
        .add(
            "big-1",
            Value::Nil,
            JobOptions {
                remove_on_complete: Some(true),
                ..Default::default()
            },
        )
        .expect("enqueue big-1");
    let big2 = queue
        .add(
            "big-2",
            Value::Nil,
            JobOptions {
                remove_on_complete: Some(true),
                ..Default::default()
            },
        )
        .expect("enqueue big-2");

    assert_eq!(
        worker
            .run_once()
            .expect("two 33 MiB results must fall back to per-item ACK"),
        2
    );
    let recorded_all = proxy.recorded_commands();
    let ackb_count_all = recorded_all
        .iter()
        .filter(|cmd| frame_cmd(cmd) == "ACKB")
        .count();
    let mut ack_ids_all: Vec<String> = recorded_all
        .iter()
        .filter(|cmd| frame_cmd(cmd) == "ACK")
        .filter_map(|cmd| {
            get(cmd.as_map().unwrap(), "id")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .collect();
    ack_ids_all.sort();
    let mut expected_ids = vec![big1.id(), big2.id(), good.id()];
    expected_ids.sort();
    assert_eq!(ackb_count_all, 0);
    assert_eq!(ack_ids_all, expected_ids);
    assert_eq!(worker.stats.snapshot().1, 3);

    worker.close();
    queue.obliterate().expect("cleanup queue");
    queue.close();
}

#[test]
fn resolve_batch_error_notifies_every_waiter_in_multi_item_batch() {
    let broker = RealBroker::start_with_env(&[("AUTH_TOKENS", "secret")]);
    let opts = WorkerOptions {
        connection: ConnectionOptions {
            host: "127.0.0.1".into(),
            port: broker.port,
            ..Default::default()
        },
        concurrency: 3,
        batch_size: 3,
        heartbeat_interval: None,
        ..Default::default()
    };
    let ctx = Arc::new(PoolContext {
        id: "w-err".into(),
        pull_connection: Connection::new(opts.connection.clone()),
        command_connection: Connection::new(opts.connection.clone()),
        processor: Arc::new(|_| Ok(Value::Nil)),
        options: opts,
        sync: Arc::new(WorkerSync::new()),
        stats: Arc::new(WorkerStats::new()),
    });
    let batcher = Arc::new(AckBatcher::new());
    batcher.add_producers(3);
    let barrier = Arc::new(Barrier::new(3));
    let handles: Vec<_> = (0..3)
        .map(|i| {
            let (b, c, bar) = (batcher.clone(), ctx.clone(), barrier.clone());
            thread::spawn(move || {
                bar.wait();
                b.settle_ack(&c, i + 1, format!("j-{i}"), format!("t-{i}"), Value::Nil)
            })
        })
        .collect();
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    ctx.command_connection.close();
    ctx.pull_connection.close();

    for (idx, res) in results.iter().enumerate() {
        assert!(
            matches!(res, Err(Error::Command(msg)) if msg == "Not authenticated"),
            "waiter {idx} must receive Err(Command), got {res:?}"
        );
    }
}
