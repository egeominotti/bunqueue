use std::collections::HashSet;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::real_test_broker::{RealBroker, RealTcpProxy, frame_cmd, unique_queue};
use crate::wire::get;
use crate::worker_state::WorkerSync;
use crate::{BulkEntry, ConnectionOptions, JobOptions, Queue, Worker, WorkerOptions};

fn add_fast_jobs(queue: &Queue, prefix: &str, count: usize) -> Vec<String> {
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
fn chain_wakeup_reaches_full_concurrency_barrier_without_deadlock() {
    let broker = RealBroker::start();
    let qname = unique_queue("chain-wake-bar");
    let conn = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: broker.port,
        ..Default::default()
    };
    let queue = Queue::new(qname.clone(), conn.clone());
    let ids = add_fast_jobs(&queue, "bar", 8);

    let barrier = Arc::new(Barrier::new(4));
    let tids: Arc<Mutex<HashSet<ThreadId>>> = Arc::new(Mutex::new(HashSet::new()));
    let (bar_p, tids_p) = (barrier.clone(), tids.clone());
    let worker = Worker::new(
        qname,
        move |_| {
            tids_p.lock().unwrap().insert(thread::current().id());
            bar_p.wait();
            Ok(Value::from("ok"))
        },
        WorkerOptions {
            connection: conn,
            concurrency: 4,
            batch_size: 4,
            poll_timeout_ms: 20,
            heartbeat_interval: None,
            ..Default::default()
        },
    );

    for wave in 0..2 {
        if wave == 1 {
            thread::sleep(Duration::from_millis(15));
        }
        let (tx, rx) = mpsc::channel();
        let w = worker.clone();
        let h = thread::spawn(move || {
            let _ = tx.send(w.run_once());
        });
        let pulled = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("chain-wakeup must reach all 4 barrier threads without deadlock")
            .expect("run_once wave");
        h.join().expect("wave thread");
        assert_eq!(pulled, 4);
    }
    worker.close();

    assert_eq!(worker.processed_count(), 8);
    assert_eq!(worker.stats.snapshot(), (0, 8, 0));
    assert_eq!(tids.lock().unwrap().len(), 4);
    for id in &ids {
        assert_eq!(queue.get_state(id).expect("state"), "completed");
    }
    queue.obliterate().expect("cleanup");
    queue.close();
}

#[test]
fn full_batch_ackb_coalescing_and_non_fragmented_pullb() {
    const TOTAL: usize = 64;
    let broker = RealBroker::start();
    let proxy = RealTcpProxy::start(broker.port, None, None);
    let qname = unique_queue("full-batch-ackb");
    let queue = Queue::new(
        qname.clone(),
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: broker.port,
            ..Default::default()
        },
    );
    add_fast_jobs(&queue, "fast", TOTAL);

    let worker = Worker::new(
        qname,
        |_| Ok(Value::from("ok")),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                ..Default::default()
            },
            concurrency: 8,
            batch_size: 8,
            poll_timeout_ms: 10,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());
    let deadline = Instant::now() + Duration::from_secs(20);
    while worker.processed_count() < TOTAL as u64 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    worker.stop();
    handle.join().expect("run thread").expect("clean run");
    worker.close();

    let recorded = proxy.recorded_commands();
    let mut ackb_lens = Vec::new();
    let mut single_acks = 0usize;
    let mut pullb_counts = Vec::new();
    for cmd in &recorded {
        let map = cmd.as_map().expect("command map");
        match frame_cmd(cmd) {
            "ACKB" => {
                ackb_lens.push(
                    get(map, "ids")
                        .and_then(Value::as_array)
                        .map_or(0, Vec::len),
                );
            }
            "ACK" => single_acks += 1,
            "PULLB" => {
                let c = get(map, "count").and_then(Value::as_i64).unwrap_or(0) as usize;
                pullb_counts.push(c);
            }
            _ => {}
        }
    }
    let settled: usize = ackb_lens.iter().sum::<usize>() + single_acks;
    let max_ackb = ackb_lens.iter().copied().max().unwrap_or(0);
    let full_pulls = pullb_counts.iter().filter(|&&c| c == 8).count();
    let micro_pulls = pullb_counts.iter().filter(|&&c| c == 1).count();
    assert_eq!(settled, TOTAL);
    assert_eq!(worker.processed_count(), TOTAL as u64);
    assert_eq!(max_ackb, 8, "expected full 8-item ACKB, got {ackb_lens:?}");
    assert!(
        full_pulls >= 6 && micro_pulls <= 2,
        "PULLB must not fragment into count=1 micro-batches: {pullb_counts:?}"
    );
    queue.obliterate().expect("cleanup");
    queue.close();
}

#[test]
fn zero_spurious_heartbeat_wake_notifications_while_draining() {
    const TOTAL: usize = 40;
    let broker = RealBroker::start();
    let qname = unique_queue("zero-hb-wakes");
    let conn = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: broker.port,
        ..Default::default()
    };
    let queue = Queue::new(qname.clone(), conn.clone());
    add_fast_jobs(&queue, "hb", TOTAL);

    let worker = Worker::new(
        qname,
        |_| Ok(Value::from("ok")),
        WorkerOptions {
            connection: conn,
            concurrency: 8,
            batch_size: 8,
            poll_timeout_ms: 10,
            heartbeat_interval: Some(Duration::from_secs(10)),
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());
    let deadline = Instant::now() + Duration::from_secs(20);
    while (worker.processed_count() < TOTAL as u64 || worker.sync.has_in_flight_work())
        && Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(worker.processed_count(), TOTAL as u64);
    let wakes_during_drain = worker.sync.wake_notifications();
    assert_eq!(
        wakes_during_drain, 0,
        "heartbeat wake condvar must receive 0 notifications while draining with !stopped"
    );
    worker.stop();
    handle.join().expect("run thread").expect("clean run");
    worker.close();
    assert!(worker.sync.wake_notifications() >= 1);

    // Direct WorkerSync check: live wait_heartbeat_tick thread never wakes until stop().
    let sync = Arc::new(WorkerSync::new());
    let done = Arc::new(AtomicBool::new(false));
    let (s_hb, d_hb) = (sync.clone(), done.clone());
    let (tx, rx) = mpsc::channel();
    let hb = thread::spawn(move || {
        let keep = s_hb.wait_heartbeat_tick(Duration::from_secs(10), &d_hb);
        let _ = tx.send(keep);
    });
    thread::sleep(Duration::from_millis(10));
    for i in 0..20 {
        let batch_guard = sync.enter_in_flight_batch();
        let deliveries = sync.reserve_deliveries(vec![
            (
                vec![(Value::from("id"), Value::from(format!("a-{i}")))],
                "t1".into(),
            ),
            (
                vec![(Value::from("id"), Value::from(format!("b-{i}")))],
                "t2".into(),
            ),
        ]);
        let ids: Vec<u64> = deliveries.iter().map(|d| d.delivery_id).collect();
        drop(batch_guard);
        assert!(!sync.finish_deliveries_batch(ids.len(), |id| ids.contains(&id), []));
    }
    assert_eq!(sync.wake_notifications(), 0);
    assert!(rx.try_recv().is_err());
    assert!(sync.signal_stop_and_check_idle());
    assert!(
        !rx.recv_timeout(Duration::from_millis(300))
            .expect("stop must wake heartbeat waiter")
    );
    hb.join().expect("hb thread");

    queue.obliterate().expect("cleanup");
    queue.close();
}
