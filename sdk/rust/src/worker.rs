use std::sync::Arc;
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::worker_limits::{idle_delay, normalize_options, validate_pull_tags};
use crate::worker_name::validate_worker_name;
pub use crate::worker_options::{
    BackoffStrategy, LockRenewalFailedCallback, LocksRenewedCallback, Processor, WorkerOptions,
};
use crate::worker_pool::{PoolContext, WorkerPoolHandle};
use crate::worker_pull::RunStepError;
#[cfg(test)]
pub(crate) use crate::worker_runtime::join_all;
use crate::worker_runtime::{RunGuard, WorkerStats, clamped_deadline, generate_worker_id};
use crate::worker_state::WorkerSync;
use crate::{Connection, Job, ProcessError, Result};

pub(crate) const CLOSE_DRAIN_CAP: Duration = Duration::from_secs(5);
const POST_FORCE_CLOSE_JOIN_GRACE: Duration = Duration::from_millis(50);

#[derive(Clone)]
pub struct Worker {
    pub(crate) queue: String,
    pub(crate) id: String,
    pub(crate) pull_connection: Connection,
    pub(crate) command_connection: Connection,
    pub(crate) heartbeat_connection: Connection,
    pub(crate) job_heartbeat_connection: Connection,
    pub(crate) options: WorkerOptions,
    pub(crate) sync: Arc<WorkerSync>,
    pub(crate) stats: Arc<WorkerStats>,
    pub(crate) pool: Arc<WorkerPoolHandle>,
}

impl Worker {
    pub fn new(
        queue: impl Into<String>,
        processor: impl Fn(Job) -> std::result::Result<Value, ProcessError> + Send + Sync + 'static,
        mut options: WorkerOptions,
    ) -> Self {
        normalize_options(&mut options);
        let id = generate_worker_id();
        let pull_connection = Connection::new(options.connection.clone());
        let command_connection = Connection::new(options.connection.clone());
        let heartbeat_connection = Connection::new(options.connection.clone());
        let job_heartbeat_connection = Connection::new(options.connection.clone());
        let processor: Processor = Arc::new(processor);
        let sync = Arc::new(WorkerSync::new());
        let stats = Arc::new(WorkerStats::new());
        let pool = WorkerPoolHandle::new(PoolContext {
            id: id.clone(),
            pull_connection: pull_connection.clone(),
            command_connection: command_connection.clone(),
            processor,
            options: options.clone(),
            sync: sync.clone(),
            stats: stats.clone(),
        });
        Self {
            queue: queue.into(),
            id,
            pull_connection,
            command_connection,
            heartbeat_connection,
            job_heartbeat_connection,
            options,
            sync,
            stats,
            pool,
        }
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn batch_size(&self) -> usize {
        self.options.batch_size
    }

    /// Number of jobs whose `ACK` / `ACKB` completion was applied by the broker.
    pub fn processed_count(&self) -> u64 {
        self.stats.processed()
    }

    /// Number of jobs whose `FAIL` outcome was applied by the broker.
    pub fn failed_count(&self) -> u64 {
        self.stats.failed()
    }

    pub fn run(&self) -> Result<()> {
        validate_worker_name(self.options.name.as_deref())?;
        validate_pull_tags(&self.options.tags)?;
        self.options.validate_retention()?;
        let run_guard = self.sync.try_enter_run()?;
        if self.sync.is_stopped() {
            self.finish_run(run_guard);
            return Ok(());
        }
        let heartbeat = self.start_worker_heartbeat()?;
        let mut backoff = Duration::from_millis(100);
        let mut exit_error = None;
        while !self.sync.is_stopped() {
            if let Some(error) = self.sync.take_settling_error() {
                if self.handle_settling_error(error, &mut backoff, &mut exit_error) {
                    break;
                }
                continue;
            }
            let free_slots = self
                .sync
                .wait_for_free_slots_or_stop(self.options.concurrency);
            if let Some(error) = self.sync.take_settling_error() {
                if self.handle_settling_error(error, &mut backoff, &mut exit_error) {
                    break;
                }
                continue;
            }
            if self.sync.is_stopped() || free_slots == 0 {
                break;
            }
            match self.pull_and_stream(free_slots) {
                Ok(pulled) => {
                    backoff = Duration::from_millis(100);
                    if let Some(delay) = idle_delay(self.options.poll_timeout_ms, pulled) {
                        self.sync.wait_or_stop(delay);
                    }
                }
                Err(RunStepError::Idle(error)) => {
                    if self.sync.is_stopped()
                        || self.handle_loop_error(error, &mut backoff, &mut exit_error)
                    {
                        break;
                    }
                }
                Err(RunStepError::Settling(error)) => {
                    if self.handle_settling_error(error, &mut backoff, &mut exit_error) {
                        break;
                    }
                }
            }
        }
        self.sync.wait_until_drained_or_force_close();
        while let Some(error) = self.sync.take_settling_error() {
            self.emit_worker_error(&error);
            if exit_error.is_none() {
                exit_error = Some(error);
            }
        }
        drop(heartbeat);
        self.finish_run(run_guard);
        exit_error.map_or(Ok(()), Err)
    }

    pub fn run_once(&self) -> Result<usize> {
        validate_worker_name(self.options.name.as_deref())?;
        validate_pull_tags(&self.options.tags)?;
        self.options.validate_retention()?;
        let outcome = self.run_once_inner().map_err(RunStepError::into_error);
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

    pub fn stop(&self) {
        if self.sync.signal_stop_and_check_idle() {
            self.pull_connection.interrupt();
        }
    }

    pub fn close(&self) {
        if self.sync.request_deferred_close_if_processor() {
            return;
        }
        let drain_timeout = self.options.connection.command_timeout.min(CLOSE_DRAIN_CAP);
        let deadline = clamped_deadline(drain_timeout);
        if self.sync.signal_stop_and_check_idle() {
            self.pull_connection.interrupt();
        } else {
            self.sync.wait_in_flight_drained(drain_timeout);
        }
        let join_timeout = deadline
            .saturating_duration_since(Instant::now())
            .max(POST_FORCE_CLOSE_JOIN_GRACE);
        self.finish_close_with_timeout(join_timeout);
    }

    fn finish_close(&self) {
        let join_timeout = self.options.connection.command_timeout.min(CLOSE_DRAIN_CAP);
        self.finish_close_with_timeout(join_timeout);
    }

    fn finish_close_with_timeout(&self, join_timeout: Duration) {
        self.sync.signal_force_close();
        self.pool.signal_force_close();
        self.unregister_if_registered();
        self.heartbeat_connection.close();
        self.job_heartbeat_connection.close();
        self.pull_connection.close();
        self.command_connection.close();
        self.pool.shutdown_and_join_timeout(join_timeout);
    }
}
