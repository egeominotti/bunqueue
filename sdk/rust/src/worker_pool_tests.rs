use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::real_test_broker::{RealBroker, RealTcpProxy, frame_cmd, unique_queue};
use crate::wire::get;
use crate::{BulkEntry, ConnectionOptions, JobOptions, Queue, Worker, WorkerOptions};

#[test]
fn fixed_worker_pool_reuses_at_most_concurrency_threads_across_200_jobs() {
    const TOTAL_JOBS: usize = 200;
    const CONCURRENCY: usize = 4;

    let broker = RealBroker::start();
    let proxy = RealTcpProxy::start(broker.port, None, None);
    let qname = unique_queue("pool-reuse");
    let queue = Queue::new(
        qname.clone(),
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: broker.port,
            ..Default::default()
        },
    );
    let entries: Vec<BulkEntry> = (0..TOTAL_JOBS)
        .map(|idx| BulkEntry {
            name: format!("pool-job-{idx}"),
            data: Value::from(idx as i64),
            options: JobOptions::default(),
        })
        .collect();
    let ids = queue.add_bulk(entries).expect("enqueue 200 jobs");
    assert_eq!(ids.len(), TOTAL_JOBS);

    let thread_ids: Arc<Mutex<HashSet<ThreadId>>> = Arc::new(Mutex::new(HashSet::new()));
    let tids_c = thread_ids.clone();
    let worker = Worker::new(
        qname,
        move |_| {
            tids_c.lock().unwrap().insert(thread::current().id());
            Ok(Value::from("ok"))
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                ..Default::default()
            },
            concurrency: CONCURRENCY,
            batch_size: 10,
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
    handle
        .join()
        .expect("worker run thread")
        .expect("clean run");
    worker.close();

    let recorded = proxy.recorded_commands();
    let mut settled_acks = 0usize;
    for cmd in &recorded {
        match frame_cmd(cmd) {
            "ACK" => settled_acks += 1,
            "ACKB" => {
                let map = cmd.as_map().expect("ACKB map");
                let ids = get(map, "ids").and_then(Value::as_array).expect("ACKB ids");
                let tokens = get(map, "tokens")
                    .and_then(Value::as_array)
                    .expect("ACKB tokens");
                let results = get(map, "results")
                    .and_then(Value::as_array)
                    .expect("ACKB results");
                assert_eq!(ids.len(), tokens.len());
                assert_eq!(ids.len(), results.len());
                settled_acks += ids.len();
            }
            _ => {}
        }
    }
    assert_eq!(settled_acks, TOTAL_JOBS);
    assert_eq!(worker.processed_count(), TOTAL_JOBS as u64);
    let distinct = thread_ids.lock().unwrap().len();
    assert!(
        (1..=CONCURRENCY).contains(&distinct),
        "expected fixed worker pool of at most {CONCURRENCY} OS threads across {TOTAL_JOBS} jobs, but observed {distinct} distinct ThreadIds"
    );

    queue.obliterate().expect("cleanup queue");
    queue.close();
}
