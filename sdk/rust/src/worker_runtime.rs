use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::wire::random_hex;
use crate::worker_state::WorkerSync;
use crate::{Error, Result};

const MAX_WAIT_CLAMP: Duration = Duration::from_secs(365 * 24 * 3600);

pub(crate) fn clamped_deadline(duration: Duration) -> Instant {
    let clamped = duration.min(MAX_WAIT_CLAMP);
    Instant::now()
        .checked_add(clamped)
        .or_else(|| Instant::now().checked_add(Duration::from_secs(3600)))
        .unwrap_or_else(Instant::now)
}

pub(crate) fn join_all(handles: Vec<thread::JoinHandle<Result<()>>>) -> Result<()> {
    let mut first_error = None;
    for handle in handles {
        let outcome = handle
            .join()
            .map_err(|_| Error::Command("processor thread panicked".into()))
            .and_then(|result| result);
        if first_error.is_none() {
            if let Err(error) = outcome {
                first_error = Some(error);
            }
        }
    }
    if let Some(error) = first_error {
        Err(error)
    } else {
        Ok(())
    }
}

pub(crate) fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as f64
}

/// Applies bounded [75%, 100%] jitter to a retry backoff duration.
pub(crate) fn jittered_duration(base: Duration) -> Duration {
    if base.is_zero() {
        return Duration::ZERO;
    }
    let mut bytes = [0_u8; 8];
    let sample = if getrandom::fill(&mut bytes).is_ok() {
        u64::from_le_bytes(bytes)
    } else {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos() as u64
    };
    let factor_millis = 750 + (sample % 251);
    let nanos = (base.as_nanos().saturating_mul(u128::from(factor_millis))) / 1_000;
    let clamped = u64::try_from(nanos).unwrap_or(u64::MAX);
    Duration::from_nanos(clamped).max(Duration::from_millis(1))
}

pub(crate) struct WorkerStats {
    active_jobs: AtomicUsize,
    processed: AtomicU64,
    failed: AtomicU64,
}

impl WorkerStats {
    pub(crate) fn new() -> Self {
        Self {
            active_jobs: AtomicUsize::new(0),
            processed: AtomicU64::new(0),
            failed: AtomicU64::new(0),
        }
    }

    pub(crate) fn enter_active(self: &Arc<Self>) -> ActiveJobGuard {
        self.active_jobs.fetch_add(1, Ordering::AcqRel);
        ActiveJobGuard {
            stats: self.clone(),
        }
    }

    pub(crate) fn record_processed(&self) {
        self.processed.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn record_failed(&self) {
        self.failed.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn snapshot(&self) -> (i64, i64, i64) {
        let active = i64::try_from(self.active_jobs.load(Ordering::Acquire)).unwrap_or(i64::MAX);
        let processed = i64::try_from(self.processed.load(Ordering::Acquire)).unwrap_or(i64::MAX);
        let failed = i64::try_from(self.failed.load(Ordering::Acquire)).unwrap_or(i64::MAX);
        (active, processed, failed)
    }
}

pub(crate) struct ActiveJobGuard {
    stats: Arc<WorkerStats>,
}

impl Drop for ActiveJobGuard {
    fn drop(&mut self) {
        self.stats.active_jobs.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(crate) fn generate_worker_id() -> String {
    let suffix = random_hex(8).unwrap_or_else(|_| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
            .to_string()
    });
    format!("rust-{}-{suffix}", std::process::id())
}

pub(crate) struct RunGuard {
    sync: Arc<WorkerSync>,
    active: bool,
}

impl RunGuard {
    pub(crate) fn new(sync: Arc<WorkerSync>) -> Self {
        Self { sync, active: true }
    }

    pub(crate) fn finish_and_take_deferred_close(mut self) -> bool {
        self.active = false;
        let mut guard = self.sync.lock_state();
        guard.running = false;
        self.sync.notify_all();
        if guard.has_in_flight_work() {
            return false;
        }
        std::mem::take(&mut guard.deferred_close)
    }
}

impl Drop for RunGuard {
    fn drop(&mut self) {
        if self.active {
            self.sync.lock_state().running = false;
            self.sync.notify_all();
        }
    }
}

pub(crate) struct HeartbeatLoopGuard {
    sync: Arc<WorkerSync>,
}

impl HeartbeatLoopGuard {
    pub(crate) fn new(sync: Arc<WorkerSync>) -> Self {
        Self { sync }
    }
}

impl Drop for HeartbeatLoopGuard {
    fn drop(&mut self) {
        self.sync.lock_state().heartbeat_loop_active = false;
    }
}

pub(crate) struct InFlightBatchGuard {
    sync: Arc<WorkerSync>,
}

impl InFlightBatchGuard {
    pub(crate) fn new(sync: Arc<WorkerSync>) -> Self {
        Self { sync }
    }
}

impl Drop for InFlightBatchGuard {
    fn drop(&mut self) {
        let mut guard = self.sync.lock_state();
        guard.in_flight_batches = guard.in_flight_batches.saturating_sub(1);
        if !guard.has_in_flight_work() {
            self.sync.notify_all();
        }
    }
}

#[derive(Clone)]
pub(crate) struct ActiveLeaseHandle {
    transitioned: Arc<AtomicBool>,
    sync: Arc<WorkerSync>,
    delivery_id: u64,
}

impl ActiveLeaseHandle {
    pub(crate) fn new(
        transitioned: Arc<AtomicBool>,
        sync: Arc<WorkerSync>,
        delivery_id: u64,
    ) -> Self {
        Self {
            transitioned,
            sync,
            delivery_id,
        }
    }

    pub(crate) fn mark_transitioned(&self) {
        self.transitioned.store(true, Ordering::Release);
        self.sync.remove_active_lease(self.delivery_id);
    }
}

pub(crate) struct ActiveLeaseGuard {
    sync: Arc<WorkerSync>,
    delivery_id: u64,
    thread_id: ThreadId,
}

impl ActiveLeaseGuard {
    pub(crate) fn new(sync: Arc<WorkerSync>, delivery_id: u64, thread_id: ThreadId) -> Self {
        Self {
            sync,
            delivery_id,
            thread_id,
        }
    }
}

impl Drop for ActiveLeaseGuard {
    fn drop(&mut self) {
        self.sync
            .release_active_lease(self.delivery_id, self.thread_id);
    }
}

impl WorkerSync {
    pub(crate) fn take_deferred_close_if_idle(&self) -> bool {
        let mut guard = self.lock_state();
        if guard.running || guard.has_in_flight_work() {
            return false;
        }
        std::mem::take(&mut guard.deferred_close)
    }

    pub(crate) fn registered_generation(&self) -> i64 {
        self.lock_state().registered_generation
    }

    pub(crate) fn set_registered_generation(&self, generation: i64) {
        self.lock_state().registered_generation = generation;
    }

    pub(crate) fn registration_snapshot(&self) -> (i64, i64) {
        let guard = self.lock_state();
        (guard.registered_generation, guard.last_pull_generation)
    }

    pub(crate) fn set_registration(&self, registered_gen: i64, pull_gen: i64) {
        let mut guard = self.lock_state();
        guard.registered_generation = registered_gen;
        guard.last_pull_generation = pull_gen;
    }

    pub(crate) fn last_pull_generation(&self) -> i64 {
        self.lock_state().last_pull_generation
    }

    pub(crate) fn set_last_pull_generation(&self, generation: i64) {
        self.lock_state().last_pull_generation = generation;
    }

    pub(crate) fn take_registered(&self) -> bool {
        let mut guard = self.lock_state();
        let was_registered = guard.registered_generation >= 0;
        guard.registered_generation = -1;
        guard.last_pull_generation = -1;
        was_registered
    }
}
