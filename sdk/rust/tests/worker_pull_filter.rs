mod support;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bunqueue_client::{
    ConnectionOptions, JobOptions, Queue, TelemetryCallback, TelemetryEvent, Value, Worker,
    WorkerOptions,
};
use support::Server;

fn unique_queue(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("rust-pull-filter-{prefix}-{nanos}")
}

fn pull_started_telemetry(flag: Arc<AtomicBool>) -> TelemetryCallback {
    Arc::new(move |event| {
        if let TelemetryEvent::CommandStarted { command, .. } = event {
            if command == "PULLB" {
                flag.store(true, Ordering::Release);
            }
        }
    })
}

fn wait_until(timeout: Duration, mut predicate: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if predicate() {
            return true;
        }
        thread::sleep(Duration::from_millis(15));
    }
    predicate()
}

#[test]
fn min_wait_ms_routes_fresh_jobs_to_fast_worker_and_aged_jobs_to_slow_worker() {
    let server = Server::start();
    let queue_name = unique_queue("min-wait");
    let base_connection = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    };
    let queue = Queue::new(queue_name.clone(), base_connection.clone());

    let fast_ready = Arc::new(AtomicBool::new(false));
    let slow_ready = Arc::new(AtomicBool::new(false));
    let fast_claimed: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let slow_claimed: Arc<Mutex<Vec<(String, Instant)>>> = Arc::new(Mutex::new(Vec::new()));

    let fast_claimed_worker = fast_claimed.clone();
    let fast_worker = Worker::new(
        queue_name.clone(),
        move |job| {
            fast_claimed_worker
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(job.id());
            Ok(Value::from("fast"))
        },
        WorkerOptions {
            connection: ConnectionOptions {
                telemetry: Some(pull_started_telemetry(fast_ready.clone())),
                ..base_connection.clone()
            },
            concurrency: 4,
            batch_size: 4,
            poll_timeout_ms: 1_000,
            heartbeat_interval: None,
            min_wait_ms: 0,
            ..Default::default()
        },
    );

    let slow_claimed_worker = slow_claimed.clone();
    let slow_worker = Worker::new(
        queue_name,
        move |job| {
            slow_claimed_worker
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push((job.id(), Instant::now()));
            Ok(Value::from("slow"))
        },
        WorkerOptions {
            connection: ConnectionOptions {
                telemetry: Some(pull_started_telemetry(slow_ready.clone())),
                ..base_connection
            },
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 1_000,
            heartbeat_interval: None,
            min_wait_ms: 350,
            ..Default::default()
        },
    );

    let fast_runner = fast_worker.clone();
    let fast_handle = thread::spawn(move || fast_runner.run());
    let slow_runner = slow_worker.clone();
    let slow_handle = thread::spawn(move || slow_runner.run());

    assert!(
        wait_until(Duration::from_secs(5), || {
            fast_ready.load(Ordering::Acquire) && slow_ready.load(Ordering::Acquire)
        }),
        "both workers must start pulling before enqueuing jobs"
    );
    thread::sleep(Duration::from_millis(25));

    let mut fresh_ids = Vec::new();
    for index in 0..3 {
        let job = queue
            .add(
                format!("fresh-{index}"),
                Value::from(index),
                JobOptions::default(),
            )
            .expect("enqueue fresh job");
        fresh_ids.push(job.id());
    }

    assert!(
        wait_until(Duration::from_secs(5), || {
            fast_claimed
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .len()
                == fresh_ids.len()
        }),
        "fast worker must claim all fresh jobs"
    );
    assert!(
        slow_claimed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_empty(),
        "slow worker with min_wait_ms=350 must remain idle while fast worker handles fresh jobs"
    );

    fast_worker.stop();
    fast_handle
        .join()
        .expect("join fast worker")
        .expect("fast worker exit cleanly");
    fast_worker.close();

    let pushed_at = Instant::now();
    let aged = queue
        .add("aged-job", Value::from("fallback"), JobOptions::default())
        .expect("enqueue aged job");

    assert!(
        wait_until(Duration::from_secs(5), || {
            slow_claimed
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .len()
                == 1
        }),
        "slow worker must claim job once min_wait_ms elapses after fast worker stops"
    );

    let (claimed_id, claimed_at) = slow_claimed
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())[0]
        .clone();
    assert_eq!(claimed_id, aged.id());
    assert!(
        claimed_at.duration_since(pushed_at) >= Duration::from_millis(280),
        "slow worker claimed too early: {:?}",
        claimed_at.duration_since(pushed_at)
    );
    assert!(
        wait_until(Duration::from_secs(5), || {
            queue.get_state(&aged.id()).ok().as_deref() == Some("completed")
        }),
        "aged job must complete"
    );

    slow_worker.stop();
    slow_handle
        .join()
        .expect("join slow worker")
        .expect("slow worker exit cleanly");
    slow_worker.close();
    queue.obliterate().expect("cleanup min_wait queue");
    queue.close();
}

#[test]
fn min_waiting_holds_overflow_worker_until_ready_depth_reaches_threshold() {
    let server = Server::start();
    let queue_name = unique_queue("min-waiting");
    let base_connection = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    };
    let queue = Queue::new(queue_name.clone(), base_connection.clone());

    let overflow_ready = Arc::new(AtomicBool::new(false));
    let claimed: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let claimed_worker = claimed.clone();

    let overflow_worker = Worker::new(
        queue_name,
        move |job| {
            claimed_worker
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(job.id());
            Ok(Value::from("overflow"))
        },
        WorkerOptions {
            connection: ConnectionOptions {
                telemetry: Some(pull_started_telemetry(overflow_ready.clone())),
                ..base_connection
            },
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 1_000,
            heartbeat_interval: None,
            min_waiting: 3,
            ..Default::default()
        },
    );

    let runner = overflow_worker.clone();
    let handle = thread::spawn(move || runner.run());

    assert!(
        wait_until(Duration::from_secs(5), || {
            overflow_ready.load(Ordering::Acquire)
        }),
        "overflow worker must start pulling"
    );

    for index in 0..2 {
        queue
            .add(
                format!("below-threshold-{index}"),
                Value::from(index),
                JobOptions::default(),
            )
            .expect("enqueue job below min_waiting");
    }

    thread::sleep(Duration::from_millis(250));
    assert!(
        claimed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_empty(),
        "overflow worker with min_waiting=3 must not claim when only 2 ready jobs are queued"
    );
    assert_eq!(
        queue
            .get_job_counts()
            .expect("counts with 2 queued")
            .get("waiting"),
        Some(&2)
    );

    queue
        .add("threshold-job", Value::from(2), JobOptions::default())
        .expect("enqueue 3rd ready job");

    assert!(
        wait_until(Duration::from_secs(5), || {
            claimed
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .len()
                == 1
        }),
        "overflow worker must claim once 3rd ready job reaches min_waiting=3"
    );

    assert!(
        wait_until(Duration::from_secs(5), || {
            queue
                .get_job_counts()
                .ok()
                .and_then(|counts| counts.get("completed").copied())
                == Some(1)
        }),
        "claimed overflow job must complete"
    );

    thread::sleep(Duration::from_millis(250));
    assert_eq!(
        claimed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len(),
        1,
        "overflow worker must stop claiming once remaining waiting depth drops back below 3"
    );
    let counts = queue.get_job_counts().expect("final counts");
    assert_eq!(counts.get("waiting"), Some(&2));
    assert_eq!(counts.get("completed"), Some(&1));

    overflow_worker.stop();
    handle
        .join()
        .expect("join overflow worker")
        .expect("overflow worker exit cleanly");
    overflow_worker.close();
    queue.obliterate().expect("cleanup min_waiting queue");
    queue.close();
}
