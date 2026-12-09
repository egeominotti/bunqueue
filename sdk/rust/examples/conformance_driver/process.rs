use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use bunqueue_client::{
    ConnectionOptions, Job, ProcessError, Queue, Value, Worker, WorkerOptions, json_to_value,
};
use serde_json::Value as Json;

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
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    let until = &request["until"];
    let mut reached = false;
    while Instant::now() < deadline {
        let counts = queue.get_job_counts().unwrap_or_default();
        let completed = count(&counts, "completed") >= until["completed"].as_i64().unwrap_or(0);
        let failed = count(&counts, "failed") >= until["failed"].as_i64().unwrap_or(0);
        let dlq = queue.get_dlq(None).map(|v| v.len()).unwrap_or(0)
            >= until["dlq"].as_u64().unwrap_or(0) as usize;
        if completed && failed && dlq {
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
