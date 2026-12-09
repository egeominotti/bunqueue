use std::sync::Arc;
use std::time::Duration;

use rmpv::Value;

use crate::telemetry::{TelemetryEvent, emit};
use crate::wire::command;
use crate::worker_limits::{build_pull_fields, idle_delay, normalize_options, validate_pull_tags};
use crate::worker_name::validate_worker_name;
use crate::worker_outcome::{dispatch_pulled_batch, extract_pulled_batch};
#[cfg(test)]
pub(crate) use crate::worker_runtime::join_all;
use crate::worker_runtime::{RunGuard, WorkerStats, generate_worker_id, jittered_duration};
use crate::worker_state::WorkerSync;
use crate::{Connection, ConnectionOptions, Error, Job, ProcessError, Result};

const CLOSE_DRAIN_CAP: Duration = Duration::from_secs(5);

pub type Processor =
    Arc<dyn Fn(Job) -> std::result::Result<Value, ProcessError> + Send + Sync + 'static>;

#[derive(Clone, Debug)]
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
    /// Optional human-readable worker name (trimmed, 1..=256 UTF-16 code units,
    /// no NUL). Sent on `RegisterWorker` and as `workerName` on `PULLB`.
    pub name: Option<String>,
    /// Only claim ready jobs whose `runAt <= now - min_wait_ms` (0 disables;
    /// clamped to JS `Number.MAX_SAFE_INTEGER`).
    pub min_wait_ms: u64,
    /// Only claim when ready non-expired queue depth is at least `min_waiting`
    /// (0 disables; clamped to JS `Number.MAX_SAFE_INTEGER`).
    pub min_waiting: usize,
    /// Only claim jobs carrying every specified tag (`job.tags @> tags`; empty
    /// disables and omits `tags` from `PULLB`).
    pub tags: Vec<String>,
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
            min_wait_ms: 0,
            min_waiting: 0,
            tags: Vec::new(),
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
    pub(crate) job_heartbeat_connection: Connection,
    pub(crate) processor: Processor,
    pub(crate) options: WorkerOptions,
    pub(crate) sync: Arc<WorkerSync>,
    pub(crate) stats: Arc<WorkerStats>,
}

enum RunOnceError {
    Idle(Error),
    Settling(Error),
}

impl RunOnceError {
    fn into_error(self) -> Error {
        match self {
            Self::Idle(error) | Self::Settling(error) => error,
        }
    }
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
            job_heartbeat_connection: Connection::new(options.connection.clone()),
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
        validate_worker_name(self.options.name.as_deref())?;
        validate_pull_tags(&self.options.tags)?;
        let run_guard = self.sync.try_enter_run()?;
        if self.sync.is_stopped() {
            self.finish_run(run_guard);
            return Ok(());
        }
        let heartbeat = self.start_worker_heartbeat()?;
        let mut backoff = Duration::from_millis(100);
        let mut exit_error = None;
        while !self.sync.is_stopped() {
            match self.run_once_inner() {
                Ok(pulled) => {
                    backoff = Duration::from_millis(100);
                    if let Some(delay) = idle_delay(self.options.poll_timeout_ms, pulled) {
                        self.sync.wait_or_stop(delay);
                    }
                }
                Err(RunOnceError::Idle(error)) => {
                    if self.sync.is_stopped() {
                        break;
                    }
                    if self.handle_loop_error(error, &mut backoff, &mut exit_error) {
                        break;
                    }
                }
                Err(RunOnceError::Settling(error)) => {
                    emit(
                        self.options.connection.telemetry.as_ref(),
                        TelemetryEvent::Error {
                            operation: format!("worker:{}", self.queue),
                            message: error.to_string(),
                        },
                    );
                    if self.sync.is_stopped() || matches!(error, Error::Closed) {
                        exit_error = Some(error);
                        break;
                    }
                    self.backoff_retry(&error, &mut backoff);
                }
            }
        }
        drop(heartbeat);
        self.finish_run(run_guard);
        match exit_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub fn run_once(&self) -> Result<usize> {
        validate_worker_name(self.options.name.as_deref())?;
        validate_pull_tags(&self.options.tags)?;
        let outcome = self.run_once_inner().map_err(RunOnceError::into_error);
        if self.sync.take_deferred_close_if_idle() {
            self.finish_close();
        }
        outcome
    }

    fn finish_run(&self, run_guard: RunGuard) {
        if run_guard.finish_and_take_deferred_close() {
            self.finish_close();
        } else {
            self.unregister_if_registered();
        }
    }

    fn handle_loop_error(
        &self,
        error: Error,
        backoff: &mut Duration,
        exit_error: &mut Option<Error>,
    ) -> bool {
        emit(
            self.options.connection.telemetry.as_ref(),
            TelemetryEvent::Error {
                operation: format!("worker:{}", self.queue),
                message: error.to_string(),
            },
        );
        if matches!(error, Error::Closed) {
            *exit_error = Some(error);
            return true;
        }
        self.backoff_retry(&error, backoff);
        false
    }

    fn backoff_retry(&self, error: &Error, backoff: &mut Duration) {
        let retry_in = jittered_duration(*backoff);
        emit(
            self.options.connection.telemetry.as_ref(),
            TelemetryEvent::WorkerRetry {
                queue: self.queue.clone(),
                message: error.to_string(),
                retry_in,
            },
        );
        self.sync.wait_or_stop(retry_in);
        *backoff = (*backoff * 2).min(Duration::from_secs(5));
    }

    fn run_once_inner(&self) -> std::result::Result<usize, RunOnceError> {
        self.ensure_registered().map_err(RunOnceError::Idle)?;
        if self.sync.is_stopped() {
            return Ok(0);
        }
        self.pull_connection
            .ensure_connected()
            .map_err(RunOnceError::Idle)?;
        if self.sync.is_stopped() {
            return Ok(0);
        }
        let response = self
            .pull_connection
            .call_timeout(
                command(
                    "PULLB",
                    build_pull_fields(&self.queue, &self.id, &self.options),
                ),
                Duration::from_millis(self.options.poll_timeout_ms as u64) + Duration::from_secs(5),
            )
            .map_err(RunOnceError::Idle)?;
        let pull_gen = self.pull_connection.generation();
        let prev_pull_gen = self.sync.last_pull_generation();
        self.sync.set_last_pull_generation(pull_gen);
        let batch = extract_pulled_batch(&response).map_err(RunOnceError::Settling)?;
        let _batch_guard = (!batch.is_empty()).then(|| self.sync.enter_in_flight_batch());
        if prev_pull_gen >= 0 && pull_gen != prev_pull_gen {
            if let Err(error) = self.force_reregister() {
                self.sync.set_registered_generation(-1);
                emit(
                    self.options.connection.telemetry.as_ref(),
                    TelemetryEvent::Error {
                        operation: format!("worker:{}:reregister", self.queue),
                        message: error.to_string(),
                    },
                );
            }
        }
        if batch.is_empty() {
            return Ok(0);
        }
        dispatch_pulled_batch(self, batch, Self::start_batch_job_heartbeat)
            .map_err(RunOnceError::Settling)
    }

    pub fn stop(&self) {
        if self.sync.signal_stop_and_check_idle() {
            self.pull_connection.interrupt();
        }
    }

    pub fn close(&self) {
        if self.sync.request_deferred_close_if_processor() {
            return;
        }
        let was_idle = self.sync.signal_stop_and_check_idle();
        if was_idle {
            self.pull_connection.interrupt();
        } else {
            let drain_timeout = self.options.connection.command_timeout.min(CLOSE_DRAIN_CAP);
            self.sync.wait_in_flight_drained(drain_timeout);
        }
        self.finish_close();
    }

    fn finish_close(&self) {
        self.sync.signal_force_close();
        self.unregister_if_registered();
        self.heartbeat_connection.close();
        self.job_heartbeat_connection.close();
        self.pull_connection.close();
        self.command_connection.close();
    }
}
