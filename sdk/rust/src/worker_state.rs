use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::wire::random_hex;

pub(crate) struct WorkerState {
    pub(crate) stopped: bool,
    pub(crate) registered_generation: i64,
    pub(crate) last_pull_generation: i64,
}

pub(crate) struct WorkerSync {
    state: Mutex<WorkerState>,
    wake: Condvar,
}

impl WorkerSync {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(WorkerState {
                stopped: false,
                registered_generation: -1,
                last_pull_generation: -1,
            }),
            wake: Condvar::new(),
        }
    }

    fn lock_state(&self) -> MutexGuard<'_, WorkerState> {
        match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                self.state.clear_poison();
                poisoned.into_inner()
            }
        }
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.lock_state().stopped
    }

    pub(crate) fn signal_stop(&self) {
        self.lock_state().stopped = true;
        self.wake.notify_all();
    }

    pub(crate) fn set_flag_and_notify(&self, flag: &AtomicBool) {
        let _guard = self.lock_state();
        flag.store(true, Ordering::Release);
        self.wake.notify_all();
    }

    pub(crate) fn wait_or_stop(&self, duration: Duration) {
        self.wait_until_or_flag(duration, None);
    }

    pub(crate) fn wait_until_or_flag(&self, duration: Duration, done: Option<&AtomicBool>) {
        let Some(deadline) = Instant::now().checked_add(duration) else {
            return;
        };
        let mut guard = self.lock_state();
        while !guard.stopped && !done.is_some_and(|flag| flag.load(Ordering::Acquire)) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            guard = match self.wake.wait_timeout(guard, remaining) {
                Ok((next, _)) => next,
                Err(poisoned) => {
                    self.state.clear_poison();
                    poisoned.into_inner().0
                }
            };
        }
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
