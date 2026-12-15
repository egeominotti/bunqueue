use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::real_test_broker::{ProxyAction, RealBroker, RealTcpProxy, unique_queue};
use crate::worker_ack_batch::PendingAck;
use crate::worker_pool::{BatchTracker, PoolContext, WorkerPoolHandle};
use crate::worker_runtime::WorkerStats;
use crate::worker_state::WorkerSync;
use crate::{
    BulkEntry, Connection, ConnectionOptions, Error, JobOptions, Queue, Worker, WorkerOptions,
};

fn add_jobs(queue: &Queue, prefix: &str, count: usize) -> Vec<String> {
    let entries: Vec<BulkEntry> = (0..count)
        .map(|idx| BulkEntry {
            name: format!("{prefix}-{idx}"),
            data: Value::from(idx as i64),
            options: JobOptions::default(),
        })
        .collect();
    queue.add_bulk(entries).expect("enqueue bulk jobs")
}

#[test]
fn graceful_stop_and_close_drain_inflight_ackb() {
    let broker = RealBroker::start();
    let direct = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: broker.port,
        ..Default::default()
    };

    for use_close in [false, true] {
        let tag = if use_close {
            "close-drain"
        } else {
            "stop-drain"
        };
        let qname = unique_queue(tag);
        let queue = Queue::new(qname.clone(), direct.clone());
        let ids = add_jobs(&queue, tag, 4);
        let (ackb_tx, ackb_rx) = mpsc::channel();
        let ackb_tx = Arc::new(Mutex::new(Some(ackb_tx)));
        let ackb_tx_p = ackb_tx.clone();
        let proxy = RealTcpProxy::start(
            broker.port,
            Some(Arc::new(move |cmd, _| {
                if cmd == "ACKB" {
                    if let Some(tx) = ackb_tx_p.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    return ProxyAction::Delay(Duration::from_millis(60));
                }
                ProxyAction::Forward
            })),
            None,
        );
        let bar = Arc::new(Barrier::new(4));
        let bar_p = bar.clone();
        let worker = Worker::new(
            qname,
            move |_| {
                bar_p.wait();
                Ok(Value::from("drained"))
            },
            WorkerOptions {
                connection: ConnectionOptions {
                    host: "127.0.0.1".into(),
                    port: proxy.port,
                    ..Default::default()
                },
                concurrency: 4,
                batch_size: 4,
                poll_timeout_ms: 20,
                heartbeat_interval: None,
                ..Default::default()
            },
        );
        let runner = worker.clone();
        let run_handle = thread::spawn(move || runner.run());
        ackb_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("ACKB entered proxy");
        if use_close {
            worker.close();
        } else {
            worker.stop();
        }
        run_handle
            .join()
            .expect("run thread")
            .expect("clean drain exit");
        if !use_close {
            worker.close();
        }
        assert_eq!(worker.processed_count(), 4);
        assert_eq!(worker.stats.snapshot(), (0, 4, 0));
        for id in &ids {
            assert_eq!(queue.get_state(id).expect("state"), "completed");
        }
        queue.obliterate().expect("cleanup");
        queue.close();
    }
}

#[test]
fn reentrant_close_inside_processor_and_force_close_settle_acks() {
    let broker = RealBroker::start();
    let direct = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: broker.port,
        ..Default::default()
    };

    // Part A: re-entrant close() inside processor drains sibling ACKs before teardown.
    let qname = unique_queue("reentrant-ack-drain");
    let queue = Queue::new(qname.clone(), direct.clone());
    let ids = add_jobs(&queue, "re", 2);
    let slot: Arc<Mutex<Option<Worker>>> = Arc::new(Mutex::new(None));
    let bar = Arc::new(Barrier::new(2));
    let (slot_p, bar_p) = (slot.clone(), bar.clone());
    let worker = Worker::new(
        qname,
        move |job| {
            bar_p.wait();
            if job.name() == "re-0" {
                slot_p
                    .lock()
                    .unwrap()
                    .clone()
                    .expect("worker handle")
                    .close();
                Ok(Value::from("closer-done"))
            } else {
                thread::sleep(Duration::from_millis(25));
                Ok(Value::from("peer-done"))
            }
        },
        WorkerOptions {
            connection: direct.clone(),
            concurrency: 2,
            batch_size: 2,
            poll_timeout_ms: 50,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    *slot.lock().unwrap() = Some(worker.clone());
    let runner = worker.clone();
    let res = thread::spawn(move || runner.run())
        .join()
        .expect("run thread");
    *slot.lock().unwrap() = None;
    assert!(res.is_ok(), "re-entrant close failed: {res:?}");
    assert_eq!(worker.processed_count(), 2);
    assert_eq!(worker.stats.snapshot(), (0, 2, 0));
    for id in &ids {
        assert_eq!(queue.get_state(id).expect("state"), "completed");
    }
    queue.obliterate().expect("cleanup");
    queue.close();

    // Part B: force_close() settles queued and post-close PendingAcks with Error::Closed.
    let sync = Arc::new(WorkerSync::new());
    let stats = Arc::new(WorkerStats::new());
    let pool = WorkerPoolHandle::new(PoolContext {
        id: "w-fc".into(),
        pull_connection: Connection::new(direct.clone()),
        command_connection: Connection::new(direct),
        processor: Arc::new(|_| Ok(Value::Nil)),
        options: WorkerOptions::default(),
        sync: sync.clone(),
        stats: stats.clone(),
    });
    let raw: Vec<_> = (0..3)
        .map(|i| {
            (
                vec![(Value::from("id"), Value::from(format!("fc-{i}")))],
                format!("t-{i}"),
            )
        })
        .collect();
    let mut deliveries = sync.reserve_deliveries(raw).into_iter();
    let trackers = [
        BatchTracker::new(1),
        BatchTracker::new(1),
        BatchTracker::new(1),
    ];
    let core = pool.core();
    core.ack_batcher.add_producers(3);
    for (idx, delivery) in deliveries.by_ref().take(2).enumerate() {
        stats.enter_active().defuse();
        core.ack_batcher.submit_ack(
            &core.ctx,
            PendingAck {
                delivery_id: delivery.delivery_id,
                id: format!("fc-{idx}"),
                token: delivery.token,
                result: Value::Nil,
                remove_on_complete: None,
                queued_at: Instant::now(),
                tracker: Some(trackers[idx].clone()),
            },
        );
    }
    pool.signal_force_close();
    let late = deliveries.next().expect("late delivery");
    stats.enter_active().defuse();
    core.ack_batcher.submit_ack(
        &core.ctx,
        PendingAck {
            delivery_id: late.delivery_id,
            id: "fc-2".into(),
            token: late.token,
            result: Value::Nil,
            remove_on_complete: None,
            queued_at: Instant::now(),
            tracker: Some(trackers[2].clone()),
        },
    );
    for (idx, tracker) in trackers.iter().enumerate() {
        assert!(
            matches!(tracker.wait(), Err(Error::Closed)),
            "tracker {idx} must resolve Err(Closed)"
        );
    }
    assert!(sync.snapshot_active_leases().is_empty());
    assert!(!sync.has_in_flight_work());
    assert_eq!(stats.snapshot(), (0, 0, 0));
    core.ctx.command_connection.close();
    core.ctx.pull_connection.close();
}
