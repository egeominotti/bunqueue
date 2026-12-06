use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use rmpv::Value;

use crate::wire::{Map, as_map, command, get, map, map_with_nil};
use crate::worker::Worker;
use crate::{Connection, Error, Job, ProcessError, Result, WorkerOptions};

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

pub(crate) struct JobHeartbeatGuard {
    stop: Option<mpsc::Sender<()>>,
    connection: Connection,
    handle: Option<thread::JoinHandle<()>>,
}

impl Drop for JobHeartbeatGuard {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        self.connection.close();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

pub(crate) fn process_job(worker: &Worker, raw: Map, token: String) -> Result<()> {
    let _active = worker.stats.enter_active();
    let job = Job::new(
        raw.clone(),
        worker.command_connection.clone(),
        Some(token.clone()),
    );
    let id = job.id();
    let heartbeat = start_job_heartbeat(&worker.options, id.clone(), token.clone());
    let limit = get(&raw, "stackTraceLimit")
        .and_then(Value::as_i64)
        .unwrap_or(10)
        .max(1) as usize;

    let result = match catch_unwind(AssertUnwindSafe(|| (worker.processor)(job))) {
        Ok(Ok(value)) => {
            let ack = command(
                "ACK",
                map_with_nil([
                    ("id", Value::from(id)),
                    ("token", Value::from(token)),
                    ("result", value),
                ]),
            );
            settle_with_retry(&worker.command_connection, ack).map(|response| {
                if terminal_outcome_applied(&response) {
                    worker.stats.record_processed();
                }
            })
        }
        Ok(Err(error)) => {
            let fail = build_fail_command(id, token, &error, limit);
            settle_with_retry(&worker.command_connection, fail).map(|response| {
                if terminal_outcome_applied(&response) {
                    worker.stats.record_failed();
                }
            })
        }
        Err(payload) => {
            let message = panic_message(payload);
            let panic_error = ProcessError::retryable(format!("processor panicked: {message}"));
            let fail = build_fail_command(id, token, &panic_error, limit);
            if let Ok(response) = settle_with_retry(&worker.command_connection, fail) {
                if terminal_outcome_applied(&response) {
                    worker.stats.record_failed();
                }
            }
            Err(Error::Command(format!("processor panicked: {message}")))
        }
    };
    drop(heartbeat);
    result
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

fn settle_with_retry(connection: &Connection, cmd: Map) -> Result<Map> {
    let mut backoff = Duration::from_millis(50);
    for attempt in 0..=MAX_SETTLEMENT_RETRIES {
        match connection.call(cmd.clone()) {
            Ok(response) => return Ok(response),
            Err(error) => {
                if attempt == MAX_SETTLEMENT_RETRIES || !is_transient_settlement_error(&error) {
                    return Err(error);
                }
                thread::sleep(backoff);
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

fn start_job_heartbeat(
    options: &WorkerOptions,
    id: String,
    token: String,
) -> Option<JobHeartbeatGuard> {
    let interval = options.heartbeat_interval?;
    if interval.is_zero() {
        return None;
    }
    let connection = Connection::new(options.connection.clone());
    let thread_connection = connection.clone();
    let (send, receive) = mpsc::channel();
    let handle = thread::spawn(move || {
        loop {
            match receive.recv_timeout(interval) {
                Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    let outcome = thread_connection.call(command(
                        "JobHeartbeatB",
                        map([
                            ("ids", Value::Array(vec![Value::from(id.clone())])),
                            ("tokens", Value::Array(vec![Value::from(token.clone())])),
                        ]),
                    ));
                    if matches!(outcome, Err(Error::Closed)) {
                        break;
                    }
                }
            }
        }
        thread_connection.close();
    });
    Some(JobHeartbeatGuard {
        stop: Some(send),
        connection,
        handle: Some(handle),
    })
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
