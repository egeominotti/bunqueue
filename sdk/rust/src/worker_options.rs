use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use rmpv::Value;

use crate::{ConnectionOptions, Job, KeepJobs, ProcessError, Result};

pub type Processor =
    Arc<dyn Fn(Job) -> std::result::Result<Value, ProcessError> + Send + Sync + 'static>;

/// Callback invoked at most once per active delivery when the broker definitively
/// rejects lease renewal for one or more job IDs.
pub type LockRenewalFailedCallback = Arc<dyn Fn(Vec<String>) + Send + Sync + 'static>;

/// Callback invoked when one or more active job leases are renewed.
pub type LocksRenewedCallback = Arc<dyn Fn(Vec<String>) + Send + Sync + 'static>;

/// Custom retry backoff strategy evaluated for retryable failures whose
/// `backoffConfig.type` is custom (not `"fixed"` or `"exponential"`).
///
/// Arguments are `(attempts_made, backoff_type, error, job)`. Return `-1` to
/// mark the job unrecoverable, `>= 0` for the next retry delay in milliseconds,
/// or any other value to fall back to broker backoff.
pub type BackoffStrategy =
    Arc<dyn Fn(i64, &str, &ProcessError, &Job) -> i64 + Send + Sync + 'static>;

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
    /// Optional callback invoked when the broker definitively rejects lease renewal.
    pub on_lock_renewal_failed: Option<LockRenewalFailedCallback>,
    /// Optional callback invoked when active job leases are renewed.
    pub on_locks_renewed: Option<LocksRenewedCallback>,
    /// Optional worker-level completion retention policy (`removeOnComplete`),
    /// forwarded on `ACK` / `ACKB` when active.
    pub remove_on_complete: Option<KeepJobs>,
    /// Optional worker-level failure retention policy (`removeOnFail`),
    /// forwarded on `FAIL` when active.
    pub remove_on_fail: Option<KeepJobs>,
    /// Optional custom retry backoff strategy for jobs with a custom `backoff.type`.
    pub backoff_strategy: Option<BackoffStrategy>,
}

impl WorkerOptions {
    /// Sets the worker-level completion retention policy (`removeOnComplete`).
    pub fn with_remove_on_complete(mut self, policy: impl Into<KeepJobs>) -> Self {
        self.remove_on_complete = Some(policy.into());
        self
    }

    /// Sets the worker-level failure retention policy (`removeOnFail`).
    pub fn with_remove_on_fail(mut self, policy: impl Into<KeepJobs>) -> Self {
        self.remove_on_fail = Some(policy.into());
        self
    }

    /// Sets a custom retry backoff strategy for jobs with a custom `backoff.type`.
    pub fn with_backoff_strategy(
        mut self,
        strategy: impl Fn(i64, &str, &ProcessError, &Job) -> i64 + Send + Sync + 'static,
    ) -> Self {
        self.backoff_strategy = Some(Arc::new(strategy));
        self
    }

    pub(crate) fn validate_retention(&self) -> Result<()> {
        if let Some(policy) = &self.remove_on_complete {
            policy.validate("removeOnComplete")?;
        }
        if let Some(policy) = &self.remove_on_fail {
            policy.validate("removeOnFail")?;
        }
        Ok(())
    }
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
            on_lock_renewal_failed: None,
            on_locks_renewed: None,
            remove_on_complete: None,
            remove_on_fail: None,
            backoff_strategy: None,
        }
    }
}

impl fmt::Debug for WorkerOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WorkerOptions")
            .field("connection", &self.connection)
            .field("concurrency", &self.concurrency)
            .field("batch_size", &self.batch_size)
            .field("poll_timeout_ms", &self.poll_timeout_ms)
            .field("lock_ttl_ms", &self.lock_ttl_ms)
            .field("heartbeat_interval", &self.heartbeat_interval)
            .field("name", &self.name)
            .field("min_wait_ms", &self.min_wait_ms)
            .field("min_waiting", &self.min_waiting)
            .field("tags", &self.tags)
            .field(
                "on_lock_renewal_failed",
                &self.on_lock_renewal_failed.is_some(),
            )
            .field("on_locks_renewed", &self.on_locks_renewed.is_some())
            .field("remove_on_complete", &self.remove_on_complete)
            .field("remove_on_fail", &self.remove_on_fail)
            .field("backoff_strategy", &self.backoff_strategy.is_some())
            .finish()
    }
}
