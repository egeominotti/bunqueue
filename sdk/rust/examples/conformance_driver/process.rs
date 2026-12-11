use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use bunqueue_client::{
    BackoffStrategy, ConnectionOptions, Job, ProcessError, Queue, Value, Worker, WorkerOptions,
    json_to_value,
};
use serde_json::{Value as Json, json};

pub fn process_until(
    connection: ConnectionOptions,
    queue: &Queue,
    request: &Json,
) -> bunqueue_client::Result<()> {
    let queue_name = request["queue"].as_str().unwrap_or_default().to_owned();
    let behavior = request["behavior"].as_str().unwrap_or_default().to_owned();
    let result = json_to_value(request["result"].clone());
    let stream_chunks = crate::conformance_stream::parse_stream_chunks(request)?;
    let failed_once = Arc::new(Mutex::new(HashSet::new()));
    let seen = failed_once.clone();
    let processor = move |job: Job| {
        match behavior.as_str() {
            "unrecoverable" => return Err(ProcessError::unrecoverable("conformance poison")),
            "deepThrow" => return deep_error(25),
            "failOnce" => {
                let mut seen = seen.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                if seen.insert(job.id()) {
                    return Err(ProcessError::retryable("conformance transient"));
                }
            }
            _ => {}
        }
        for (event, data) in &stream_chunks {
            let receipt = match event.as_deref() {
                Some(event) => job.stream_event(event, data.clone()),
                None => job.stream(data.clone()),
            };
            receipt.map_err(|error| ProcessError::unrecoverable(error.to_string()))?;
        }
        if behavior == "returnProcessedBy" {
            return Ok(job.processed_by().map(Value::from).unwrap_or(Value::Nil));
        }
        Ok(result.clone())
    };
    let batch_size = request["batchSize"].as_i64().unwrap_or(10).max(0) as usize;
    let min_wait_ms = request["minWaitMs"].as_u64().unwrap_or(0);
    let min_waiting = request["minWaiting"].as_u64().unwrap_or(0) as usize;
    let worker_name = match &request["workerName"] {
        Json::Null => None,
        Json::String(name) => Some(name.clone()),
        _ => {
            return Err(bunqueue_client::Error::Command(
                "name must be a non-empty string (max 256 chars)".into(),
            ));
        }
    };
    let tags = match &request["tags"] {
        Json::Null => Vec::new(),
        Json::Array(items) => items
            .iter()
            .map(|item| {
                item.as_str().map(str::to_owned).ok_or_else(|| {
                    bunqueue_client::Error::Command(
                        "tags must be an array of non-empty strings".into(),
                    )
                })
            })
            .collect::<bunqueue_client::Result<Vec<_>>>()?,
        _ => {
            return Err(bunqueue_client::Error::Command(
                "tags must be an array of non-empty strings".into(),
            ));
        }
    };
    let remove_on_complete = crate::conformance_options::parse_keep_jobs(
        &request["removeOnComplete"],
        "removeOnComplete",
    )?;
    let remove_on_fail =
        crate::conformance_options::parse_keep_jobs(&request["removeOnFail"], "removeOnFail")?;
    let backoff_strategy: Option<BackoffStrategy> = match &request["backoffStrategy"] {
        Json::Null => None,
        Json::String(name) => match name.as_str() {
            "linear150" => Some(Arc::new(|attempts, _kind, _err, _job| {
                attempts.saturating_mul(150)
            })),
            "zero" => Some(Arc::new(|_attempts, _kind, _err, _job| 0)),
            "abort" => Some(Arc::new(|_attempts, _kind, _err, _job| -1)),
            other => {
                return Err(bunqueue_client::Error::Command(format!(
                    "unknown backoffStrategy: {other}"
                )));
            }
        },
        _ => {
            return Err(bunqueue_client::Error::Command(
                "backoffStrategy must be a string".into(),
            ));
        }
    };
    let timeout_ms = request["timeoutMs"].as_i64().unwrap_or(20_000).max(0) as u64;
    let worker = Worker::new(
        queue_name,
        processor,
        WorkerOptions {
            connection,
            batch_size,
            poll_timeout_ms: 300,
            name: worker_name,
            min_wait_ms,
            min_waiting,
            tags,
            remove_on_complete,
            remove_on_fail,
            backoff_strategy,
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    let until = &request["until"];
    let target_processed = until["processed"].as_u64().unwrap_or(0);
    let mut reached = false;
    while Instant::now() < deadline {
        let counts = queue.get_job_counts().unwrap_or_default();
        let completed = count(&counts, "completed") >= until["completed"].as_i64().unwrap_or(0);
        let failed = count(&counts, "failed") >= until["failed"].as_i64().unwrap_or(0);
        let dlq = queue.get_dlq(None).map(|v| v.len()).unwrap_or(0)
            >= until["dlq"].as_u64().unwrap_or(0) as usize;
        let processed = worker
            .processed_count()
            .saturating_add(worker.failed_count())
            >= target_processed;
        if completed && failed && dlq && processed {
            reached = true;
            break;
        }
        if handle.is_finished() {
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }
    worker.stop();
    let run_result = handle
        .join()
        .map_err(|_| bunqueue_client::Error::Command("worker thread panicked".into()))?;
    worker.close();
    run_result?;
    if reached {
        Ok(())
    } else {
        Err(bunqueue_client::Error::Timeout(
            "until condition not reached".into(),
        ))
    }
}

pub fn observe_lock_renewal_failed(
    connection: ConnectionOptions,
    request: &Json,
) -> bunqueue_client::Result<Json> {
    let queue_name = request["queue"].as_str().unwrap_or_default().to_owned();
    let lock_ttl_ms = request["lockTtlMs"].as_i64().unwrap_or(120);
    let hb_ms = request["heartbeatIntervalMs"].as_u64().unwrap_or(320);
    let extra_ms = request["extraWaitMs"].as_u64().unwrap_or(450);
    let timeout_ms = request["timeoutMs"].as_u64().unwrap_or(15_000);

    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let release_proc = release.clone();
    let events: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let events_cb = events.clone();
    let got_event = Arc::new(AtomicBool::new(false));
    let got_cb = got_event.clone();

    let worker = Worker::new(
        queue_name,
        move |_job: Job| {
            let (lock, cv) = &*release_proc;
            let mut released = lock.lock().unwrap_or_else(|p| p.into_inner());
            while !*released {
                released = cv.wait(released).unwrap_or_else(|p| p.into_inner());
            }
            Ok(Value::from("done"))
        },
        WorkerOptions {
            connection,
            concurrency: 1,
            poll_timeout_ms: 300,
            lock_ttl_ms,
            heartbeat_interval: Some(Duration::from_millis(hb_ms)),
            on_lock_renewal_failed: Some(Arc::new(move |ids: Vec<String>| {
                events_cb
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .push(ids);
                got_cb.store(true, Ordering::Release);
            })),
            ..Default::default()
        },
    );

    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    while Instant::now() < deadline && !got_event.load(Ordering::Acquire) {
        thread::sleep(Duration::from_millis(25));
    }
    let received = got_event.load(Ordering::Acquire);
    if received {
        thread::sleep(Duration::from_millis(extra_ms));
    }
    let snapshot = events.lock().unwrap_or_else(|p| p.into_inner()).clone();
    {
        let (lock, cv) = &*release;
        let mut released = lock.lock().unwrap_or_else(|p| p.into_inner());
        *released = true;
        cv.notify_all();
    }
    worker.stop();
    worker.close();
    let _ = handle.join();
    if !received {
        return Err(bunqueue_client::Error::Timeout(
            "lockRenewalFailed was not emitted before timeoutMs".into(),
        ));
    }
    Ok(json!({ "events": snapshot }))
}

fn deep_error(depth: usize) -> Result<Value, ProcessError> {
    if depth == 0 {
        Err(ProcessError::retryable("BOOM-CONFORMANCE"))
    } else {
        deep_error(depth - 1)
    }
}

fn count(counts: &BTreeMap<String, i64>, key: &str) -> i64 {
    counts.get(key).copied().unwrap_or(0)
}
