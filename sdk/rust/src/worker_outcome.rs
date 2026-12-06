use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

use rmpv::Value;

use crate::wire::{Map, as_map, command, get, id_string, map, map_with_nil, value_as_i64};
use crate::worker::Worker;
use crate::worker_lifecycle::WorkerHeartbeatGuard;
use crate::worker_runtime::{jittered_duration, join_all};
use crate::worker_state::WorkerSync;
use crate::{Connection, Error, Job, ProcessError, Result};

const MAX_SETTLEMENT_RETRIES: usize = 5;
const TRANSIENT_BROKER_ERRORS: &[&str] = &[
    "postgresql operation queue is saturated",
    "postgresql queue manager is shutting down",
    "internal server error",
    "storage unavailable",
    "rate limit exceeded",
    "write lock acquisition timed out",
];

/// Pre-validates every job snapshot and non-empty lease token before spawning any thread.
pub(crate) fn extract_pulled_batch(response: &Map) -> Result<Vec<(Map, String)>> {
    let jobs = match get(response, "jobs") {
        None | Some(Value::Nil) => return Ok(Vec::new()),
        Some(value) => value
            .as_array()
            .ok_or_else(|| Error::Serialization("PULLB jobs must be an array".into()))?,
    };
    if jobs.is_empty() {
        return Ok(Vec::new());
    }
    let tokens = get(response, "tokens")
        .and_then(Value::as_array)
        .ok_or_else(|| Error::Serialization("PULLB tokens missing or not an array".into()))?;
    if tokens.len() < jobs.len() {
        return Err(Error::Serialization(format!(
            "PULLB returned {} jobs but only {} tokens",
            jobs.len(),
            tokens.len()
        )));
    }
    let mut batch = Vec::with_capacity(jobs.len());
    for (index, raw) in jobs.iter().enumerate() {
        let raw_map = as_map(raw.clone())?;
        let token = tokens[index]
            .as_str()
            .filter(|token| !token.is_empty())
            .ok_or_else(|| {
                Error::Serialization(format!(
                    "PULLB token at index {index} must be a non-empty string"
                ))
            })?
            .to_owned();
        batch.push((raw_map, token));
    }
    Ok(batch)
}

pub(crate) fn dispatch_pulled_batch<F>(
    worker: &Worker,
    batch: Vec<(Map, String)>,
    start_hb: F,
) -> Result<usize>
where
    F: FnOnce(&Worker) -> Result<Option<WorkerHeartbeatGuard>>,
{
    let _batch_hb = match start_hb(worker) {
        Ok(guard) => guard,
        Err(error) => {
            let reason = error.to_string();
            fail_unspawned_batch(worker, batch, &reason);
            return Err(error);
        }
    };
    execute_pulled_batch(worker, batch)
}

pub(crate) fn execute_pulled_batch(worker: &Worker, batch: Vec<(Map, String)>) -> Result<usize> {
    let processed = batch.len();
    let mut handles = Vec::new();
    let mut first_error = None;
    let mut iter = batch.into_iter();
    while let Some((raw, token)) = iter.next() {
        let fallback_id = get(&raw, "id").and_then(id_string).unwrap_or_default();
        let fallback_token = token.clone();
        let cloned = worker.clone();
        match thread::Builder::new()
            .name(format!("bunqueue-job-{}", worker.id))
            .spawn(move || process_job(&cloned, raw, token))
        {
            Ok(handle) => handles.push(handle),
            Err(error) => {
                let reason = format!("failed to spawn processor thread: {error}");
                fail_unspawned_job(worker, fallback_id, fallback_token, &reason);
                fail_unspawned_batch(worker, iter, &reason);
                let _ = join_all(std::mem::take(&mut handles));
                return Err(Error::Connection(reason));
            }
        }
        if handles.len() == worker.options.concurrency {
            if let Err(error) = join_all(std::mem::take(&mut handles)) {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
    }
    if let Err(error) = join_all(handles) {
        if first_error.is_none() {
            first_error = Some(error);
        }
    }
    if let Some(error) = first_error {
        return Err(error);
    }
    Ok(processed)
}

pub(crate) fn process_job(worker: &Worker, raw: Map, token: String) -> Result<()> {
    let _active = worker.stats.enter_active();
    let id = get(&raw, "id").and_then(id_string).unwrap_or_default();
    let (_lease_guard, lease_handle, externally_transitioned) =
        worker.sync.register_active_lease(id.clone(), token.clone());
    let job = Job::new_active(
        raw.clone(),
        worker.command_connection.clone(),
        token.clone(),
        lease_handle,
    );
    let limit = get(&raw, "stackTraceLimit")
        .and_then(value_as_i64)
        .unwrap_or(10)
        .max(1) as usize;

    match catch_unwind(AssertUnwindSafe(|| (worker.processor)(job))) {
        Ok(Ok(value)) => {
            if externally_transitioned.load(Ordering::Acquire) {
                return Ok(());
            }
            let ack = command(
                "ACK",
                map_with_nil([
                    ("id", Value::from(id)),
                    ("token", Value::from(token)),
                    ("result", value),
                ]),
            );
            settle_with_retry(&worker.command_connection, &worker.sync, ack).map(|response| {
                if terminal_outcome_applied(&response) {
                    worker.stats.record_processed();
                }
            })
        }
        Ok(Err(error)) => {
            if externally_transitioned.load(Ordering::Acquire) {
                return Ok(());
            }
            let fail = build_fail_command(id, token, &error, limit);
            settle_with_retry(&worker.command_connection, &worker.sync, fail).map(|response| {
                if terminal_outcome_applied(&response) {
                    worker.stats.record_failed();
                }
            })
        }
        Err(payload) => {
            let message = panic_message(payload);
            if !externally_transitioned.load(Ordering::Acquire) {
                let panic_error = ProcessError::retryable(format!("processor panicked: {message}"));
                let fail = build_fail_command(id, token, &panic_error, limit);
                if let Ok(response) =
                    settle_with_retry(&worker.command_connection, &worker.sync, fail)
                {
                    if terminal_outcome_applied(&response) {
                        worker.stats.record_failed();
                    }
                }
            }
            Err(Error::Command(format!("processor panicked: {message}")))
        }
    }
}

pub(crate) fn fail_unspawned_batch<I>(worker: &Worker, batch: I, reason: &str)
where
    I: IntoIterator<Item = (Map, String)>,
{
    for (raw, token) in batch {
        let id = get(&raw, "id").and_then(id_string).unwrap_or_default();
        fail_unspawned_job(worker, id, token, reason);
    }
}

pub(crate) fn fail_unspawned_job(worker: &Worker, id: String, token: String, reason: &str) {
    if id.is_empty() {
        return;
    }
    let error = ProcessError::retryable(reason);
    let fail = build_fail_command(id, token, &error, 10);
    if let Ok(response) = settle_with_retry(&worker.command_connection, &worker.sync, fail) {
        if terminal_outcome_applied(&response) {
            worker.stats.record_failed();
        }
    }
}

fn build_fail_command(id: String, token: String, error: &ProcessError, limit: usize) -> Map {
    command(
        "FAIL",
        map([
            ("id", Value::from(id)),
            ("token", Value::from(token)),
            ("error", Value::from(error.message())),
            (
                "stack",
                Value::Array(error.stack(limit).into_iter().map(Value::from).collect()),
            ),
            ("unrecoverable", Value::from(error.is_unrecoverable())),
        ]),
    )
}

fn settle_with_retry(connection: &Connection, sync: &WorkerSync, cmd: Map) -> Result<Map> {
    let mut backoff = Duration::from_millis(50);
    for attempt in 0..=MAX_SETTLEMENT_RETRIES {
        match connection.call(cmd.clone()) {
            Ok(response) => return Ok(response),
            Err(error) => {
                if attempt == MAX_SETTLEMENT_RETRIES || !is_transient_settlement_error(&error) {
                    return Err(error);
                }
                let delay = jittered_duration(backoff);
                if sync.wait_until_closing(delay) || connection.is_closed() {
                    return Err(Error::Closed);
                }
                backoff = (backoff * 2).min(Duration::from_millis(500));
            }
        }
    }
    Err(Error::Connection("settlement retries exhausted".into()))
}

pub(crate) fn is_transient_settlement_error(error: &Error) -> bool {
    match error {
        Error::Connection(_) | Error::Timeout(_) => true,
        Error::Command(message) => {
            let lower = message.to_ascii_lowercase();
            TRANSIENT_BROKER_ERRORS
                .iter()
                .any(|pattern| lower.contains(pattern))
        }
        Error::Auth(_) | Error::Serialization(_) | Error::Closed => false,
    }
}

fn terminal_outcome_applied(response: &Map) -> bool {
    get(response, "data")
        .and_then(Value::as_map)
        .and_then(|data| get(data, "applied"))
        .and_then(Value::as_bool)
        != Some(false)
}

fn panic_message(payload: Box<dyn Any + Send>) -> String {
    if let Some(text) = payload.downcast_ref::<&str>() {
        (*text).to_owned()
    } else if let Some(text) = payload.downcast_ref::<String>() {
        text.clone()
    } else {
        "unexpected panic".to_owned()
    }
}
