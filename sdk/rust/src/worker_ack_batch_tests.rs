use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::real_test_broker::{ProxyAction, RealBroker, RealTcpProxy, unique_queue};
use crate::wire::get;
use crate::{BulkEntry, ConnectionOptions, JobOptions, Queue, Worker, WorkerOptions};

#[test]
fn continuous_pull_bypasses_slow_job_wave_barrier_and_coalesces_ackb() {
    const TOTAL_JOBS: usize = 28;

    let broker = RealBroker::start();
    let qname = unique_queue("wave-free");
    let queue = Queue::new(
        qname.clone(),
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: broker.port,
            ..Default::default()
        },
    );
    queue
        .add(
            "slow",
            Value::from(0),
            JobOptions {
                priority: Some(10),
                ..Default::default()
            },
        )
        .expect("enqueue slow job");
    let fast_jobs: Vec<BulkEntry> = (1..TOTAL_JOBS)
        .map(|idx| BulkEntry {
            name: "fast".into(),
            data: Value::from(idx as i64),
            options: JobOptions::default(),
        })
        .collect();
    queue.add_bulk(fast_jobs).expect("enqueue fast jobs");

    let settled_acks = Arc::new(AtomicUsize::new(0));
    let single_acks = Arc::new(AtomicUsize::new(0));
    let batch_acks = Arc::new(AtomicUsize::new(0));
    let max_ackb_len = Arc::new(AtomicUsize::new(0));
    let slow_active = Arc::new(AtomicBool::new(false));
    let pulls_while_slow = Arc::new(Mutex::new(Vec::<usize>::new()));

    let (acks_p, sack_p, back_p, max_p, slow_p, pulls_p) = (
        settled_acks.clone(),
        single_acks.clone(),
        batch_acks.clone(),
        max_ackb_len.clone(),
        slow_active.clone(),
        pulls_while_slow.clone(),
    );

    let proxy = RealTcpProxy::start(
        broker.port,
        Some(Arc::new(move |cmd, req| {
            let Some(map) = req.as_map() else {
                return ProxyAction::Forward;
            };
            match cmd {
                "PULLB" => {
                    if slow_p.load(Ordering::Acquire) {
                        let want = get(map, "count")
                            .and_then(Value::as_i64)
                            .unwrap_or(1)
                            .max(1) as usize;
                        pulls_p.lock().unwrap().push(want);
                    }
                }
                "ACK" => {
                    sack_p.fetch_add(1, Ordering::SeqCst);
                    acks_p.fetch_add(1, Ordering::SeqCst);
                }
                "ACKB" => {
                    let n = get(map, "ids")
                        .and_then(Value::as_array)
                        .map_or(0, Vec::len);
                    back_p.fetch_add(1, Ordering::SeqCst);
                    max_p.fetch_max(n, Ordering::SeqCst);
                    acks_p.fetch_add(n, Ordering::SeqCst);
                }
                _ => {}
            }
            ProxyAction::Forward
        })),
        None,
    );

    let settled_while_slow = Arc::new(AtomicUsize::new(0));
    let (slow_w, acks_w, settled_w) = (
        slow_active.clone(),
        settled_acks.clone(),
        settled_while_slow.clone(),
    );
    let worker = Worker::new(
        qname,
        move |job| {
            if job.name() == "slow" {
                slow_w.store(true, Ordering::Release);
                // Hold the slow slot until all sibling fast jobs settle (bounded by 5s so a
                // broken wave barrier fails cleanly instead of hanging, while ensuring the slow
                // job finishes alone as a single trailing ACK instead of coalescing into ACKB).
                let gate_deadline = Instant::now() + Duration::from_secs(5);
                while acks_w.load(Ordering::Acquire) < TOTAL_JOBS - 1
                    && Instant::now() < gate_deadline
                {
                    thread::sleep(Duration::from_millis(5));
                }
                settled_w.store(acks_w.load(Ordering::Acquire), Ordering::Release);
                slow_w.store(false, Ordering::Release);
                Ok(Value::from("slow-done"))
            } else {
                thread::sleep(Duration::from_micros(500));
                Ok(Value::from("fast-done"))
            }
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                ..Default::default()
            },
            concurrency: 4,
            batch_size: 4,
            poll_timeout_ms: 10,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());

    let deadline = Instant::now() + Duration::from_secs(30);
    while worker.processed_count() < TOTAL_JOBS as u64 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    worker.stop();
    handle.join().expect("worker thread").expect("clean stop");
    worker.close();

    assert_eq!(settled_acks.load(Ordering::Acquire), TOTAL_JOBS);
    assert_eq!(worker.processed_count(), TOTAL_JOBS as u64);
    let fast_during_slow = settled_while_slow.load(Ordering::Acquire);
    assert!(
        fast_during_slow >= TOTAL_JOBS - 1,
        "fast slots must keep pulling & settling while slow job runs (expected >= {}, got {fast_during_slow})",
        TOTAL_JOBS - 1
    );
    assert!(
        batch_acks.load(Ordering::Acquire) >= 1 && max_ackb_len.load(Ordering::Acquire) >= 2,
        "concurrent fast completions must coalesce into ACKB (batch_acks={}, max_len={})",
        batch_acks.load(Ordering::Acquire),
        max_ackb_len.load(Ordering::Acquire)
    );
    assert!(
        single_acks.load(Ordering::Acquire) >= 1,
        "lone trailing completion must flush as single ACK for wire compatibility"
    );
    let mid_pulls = pulls_while_slow.lock().unwrap().clone();
    assert!(
        !mid_pulls.is_empty() && mid_pulls.iter().all(|&c| (1..=3).contains(&c)),
        "PULLB while 1 slot busy must request 1..=3 free slots, got {mid_pulls:?}"
    );

    queue.obliterate().expect("cleanup queue");
    queue.close();
}
