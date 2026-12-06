use std::sync::Arc;
use std::thread;
use std::time::Duration;

use rmpv::Value;

use crate::telemetry::{TelemetryEvent, emit};
use crate::wire::{command, map};
use crate::worker_limits::{idle_delay, normalize_options, pull_count};
use crate::worker_outcome::{extract_pulled_batch, process_job};
pub(crate) use crate::worker_runtime::join_all;
use crate::worker_state::{WorkerStats, WorkerSync, generate_worker_id};
use crate::{Connection, ConnectionOptions, Error, Job, ProcessError, Result};

pub type Processor =
    Arc<dyn Fn(Job) -> std::result::Result<Value, ProcessError> + Send + Sync + 'static>;

#[derive(Clone)]
pub struct WorkerOptions {
    pub connection: ConnectionOptions,
    pub concurrency: usize,
    pub batch_size: usize,
    /// Long poll in ms, clamped to 0..=30000. After an empty pull `run` waits
    /// 10 ms (50 ms when 0, a non-blocking pull), like the main client.
    pub poll_timeout_ms: i64,
    /// Lease length in ms; a value <= 0 falls back to the 30000 default.
    pub lock_ttl_ms: i64,
    pub heartbeat_interval: Option<Duration>,
    pub name: Option<String>,
}

impl Default for WorkerOptions {
    fn default() -> Self {
        Self {
            connection: ConnectionOptions::default(),
            concurrency: 4,
            batch_size: 10,
            poll_timeout_ms: 5_000,
            lock_ttl_ms: 30_000,
            heartbeat_interval: Some(Duration::from_secs(10)),
            name: None,
        }
    }
}

#[derive(Clone)]
pub struct Worker {
    pub(crate) queue: String,
    pub(crate) id: String,
    pub(crate) pull_connection: Connection,
    pub(crate) command_connection: Connection,
    pub(crate) heartbeat_connection: Connection,
    pub(crate) processor: Processor,
    pub(crate) options: WorkerOptions,
    pub(crate) sync: Arc<WorkerSync>,
    pub(crate) stats: Arc<WorkerStats>,
}

impl Worker {
    pub fn new(
        queue: impl Into<String>,
        processor: impl Fn(Job) -> std::result::Result<Value, ProcessError> + Send + Sync + 'static,
        mut options: WorkerOptions,
    ) -> Self {
        normalize_options(&mut options);
        let id = generate_worker_id();
        Self {
            queue: queue.into(),
            id,
            pull_connection: Connection::new(options.connection.clone()),
            command_connection: Connection::new(options.connection.clone()),
            heartbeat_connection: Connection::new(options.connection.clone()),
            processor: Arc::new(processor),
            options,
            sync: Arc::new(WorkerSync::new()),
            stats: Arc::new(WorkerStats::new()),
        }
    }

    pub fn batch_size(&self) -> usize {
        self.options.batch_size
    }

    pub fn run(&self) -> Result<()> {
        if self.sync.is_stopped() {
            self.unregister_if_registered();
            return Ok(());
        }
        let heartbeat = self.start_worker_heartbeat();
        let mut backoff = Duration::from_millis(100);
        let mut exit_error = None;
        while !self.sync.is_stopped() {
            match self.run_once() {
                Ok(pulled) => {
                    backoff = Duration::from_millis(100);
                    if let Some(delay) = idle_delay(self.options.poll_timeout_ms, pulled) {
                        self.sync.wait_or_stop(delay);
                    }
                }
                Err(error) => {
                    if self.sync.is_stopped() {
                        break;
                    }
                    emit(
                        self.options.connection.telemetry.as_ref(),
                        TelemetryEvent::Error {
                            operation: format!("worker:{}", self.queue),
                            message: error.to_string(),
                        },
                    );
                    if matches!(error, Error::Closed) {
                        exit_error = Some(error);
                        break;
                    }
                    emit(
                        self.options.connection.telemetry.as_ref(),
                        TelemetryEvent::WorkerRetry {
                            queue: self.queue.clone(),
                            message: error.to_string(),
                            retry_in: backoff,
                        },
                    );
                    self.sync.wait_or_stop(backoff);
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
            }
        }
        drop(heartbeat);
        self.unregister_if_registered();
        match exit_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub fn run_once(&self) -> Result<usize> {
        self.ensure_registered()?;
        let response = self.pull_connection.call_timeout(
            command(
                "PULLB",
                map([
                    ("queue", Value::from(self.queue.clone())),
                    (
                        "count",
                        Value::from(
                            pull_count(self.options.batch_size, self.options.concurrency) as i64,
                        ),
                    ),
                    ("timeout", Value::from(self.options.poll_timeout_ms)),
                    ("owner", Value::from(self.id.clone())),
                    ("lockTtl", Value::from(self.options.lock_ttl_ms)),
                ]),
            ),
            Duration::from_millis(self.options.poll_timeout_ms as u64) + Duration::from_secs(5),
        )?;
        let pull_gen = self.pull_connection.generation();
        let prev_pull_gen = self.sync.last_pull_generation();
        if prev_pull_gen >= 0 && pull_gen != prev_pull_gen {
            self.force_reregister()?;
        }
        self.sync.set_last_pull_generation(pull_gen);
        let batch = extract_pulled_batch(&response)?;
        let processed = batch.len();
        let mut handles = Vec::new();
        let mut first_error = None;
        for (raw, token) in batch {
            let worker = self.clone();
            match thread::Builder::new().spawn(move || process_job(&worker, raw, token)) {
                Ok(handle) => handles.push(handle),
                Err(error) => {
                    let _ = join_all(std::mem::take(&mut handles));
                    return Err(Error::Connection(format!(
                        "failed to spawn processor thread: {error}"
                    )));
                }
            }
            if handles.len() == self.options.concurrency {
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

    pub fn stop(&self) {
        self.sync.signal_stop();
    }

    pub fn close(&self) {
        self.stop();
        self.unregister_if_registered();
        self.heartbeat_connection.close();
        self.pull_connection.close();
        self.command_connection.close();
    }
}
