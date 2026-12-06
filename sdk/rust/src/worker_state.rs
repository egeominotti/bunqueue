use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use crate::worker_runtime::{
    ActiveLeaseGuard, ActiveLeaseHandle, HeartbeatLoopGuard, InFlightBatchGuard, RunGuard,
    clamped_deadline,
};
use crate::{Error, Result};

struct ActiveLease {
    delivery_id: u64,
    job_id: String,
    token: String,
}

pub(crate) struct WorkerState {
    pub(crate) stopped: bool,
    pub(crate) running: bool,
    pub(crate) force_closing: bool,
    pub(crate) deferred_close: bool,
    pub(crate) heartbeat_loop_active: bool,
    pub(crate) in_flight_batches: usize,
    pub(crate) registered_generation: i64,
    pub(crate) last_pull_generation: i64,
    next_delivery_id: u64,
    active_leases: Vec<ActiveLease>,
    processor_threads: Vec<ThreadId>,
}

impl WorkerState {
    pub(crate) fn has_in_flight_work(&self) -> bool {
        self.in_flight_batches > 0 || !self.active_leases.is_empty()
    }
}

pub(crate) struct WorkerSync {
    state: Mutex<WorkerState>,
    wake: Condvar,
    register_lock: Mutex<()>,
}

impl WorkerSync {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(WorkerState {
                stopped: false,
                running: false,
                force_closing: false,
                deferred_close: false,
                heartbeat_loop_active: false,
                in_flight_batches: 0,
                registered_generation: -1,
                last_pull_generation: -1,
                next_delivery_id: 0,
                active_leases: Vec::new(),
                processor_threads: Vec::new(),
            }),
            wake: Condvar::new(),
            register_lock: Mutex::new(()),
        }
    }

    pub(crate) fn lock_state(&self) -> MutexGuard<'_, WorkerState> {
        match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                self.state.clear_poison();
                poisoned.into_inner()
            }
        }
    }

    pub(crate) fn lock_register(&self) -> MutexGuard<'_, ()> {
        match self.register_lock.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                self.register_lock.clear_poison();
                poisoned.into_inner()
            }
        }
    }

    fn wait_timeout<'a>(
        &self,
        guard: MutexGuard<'a, WorkerState>,
        remaining: Duration,
    ) -> MutexGuard<'a, WorkerState> {
        match self.wake.wait_timeout(guard, remaining) {
            Ok((next, _)) => next,
            Err(poisoned) => {
                self.state.clear_poison();
                poisoned.into_inner().0
            }
        }
    }

    pub(crate) fn notify_all(&self) {
        self.wake.notify_all();
    }

    pub(crate) fn try_enter_run(self: &Arc<Self>) -> Result<RunGuard> {
        let mut guard = self.lock_state();
        if guard.running {
            return Err(Error::Command("worker is already running".into()));
        }
        guard.running = true;
        Ok(RunGuard::new(self.clone()))
    }

    pub(crate) fn enter_heartbeat_loop(self: &Arc<Self>) -> HeartbeatLoopGuard {
        self.lock_state().heartbeat_loop_active = true;
        HeartbeatLoopGuard::new(self.clone())
    }

    pub(crate) fn has_heartbeat_loop(&self) -> bool {
        self.lock_state().heartbeat_loop_active
    }

    pub(crate) fn enter_in_flight_batch(self: &Arc<Self>) -> InFlightBatchGuard {
        self.lock_state().in_flight_batches += 1;
        InFlightBatchGuard::new(self.clone())
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.lock_state().stopped
    }

    pub(crate) fn has_in_flight_work(&self) -> bool {
        self.lock_state().has_in_flight_work()
    }

    /// Marks the worker stopped, wakes waiters, and reports whether no jobs are in flight.
    pub(crate) fn signal_stop_and_check_idle(&self) -> bool {
        let mut guard = self.lock_state();
        guard.stopped = true;
        let idle = !guard.has_in_flight_work();
        self.wake.notify_all();
        idle
    }

    pub(crate) fn signal_force_close(&self) {
        let mut guard = self.lock_state();
        guard.stopped = true;
        guard.force_closing = true;
        guard.deferred_close = false;
        self.wake.notify_all();
    }

    /// Defers full teardown when `close()` is called re-entrantly from a processor thread.
    pub(crate) fn request_deferred_close_if_processor(&self) -> bool {
        let current = thread::current().id();
        let mut guard = self.lock_state();
        if !guard.processor_threads.contains(&current) {
            return false;
        }
        guard.stopped = true;
        guard.deferred_close = true;
        self.wake.notify_all();
        true
    }

    pub(crate) fn set_flag_and_notify(&self, flag: &AtomicBool) {
        let _guard = self.lock_state();
        flag.store(true, Ordering::Release);
        self.wake.notify_all();
    }

    pub(crate) fn wait_or_stop(&self, duration: Duration) {
        self.wait_until_or_flag(duration, None);
    }

    fn wait_while(
        &self,
        duration: Duration,
        mut should_wait: impl FnMut(&WorkerState) -> bool,
    ) -> MutexGuard<'_, WorkerState> {
        let deadline = clamped_deadline(duration);
        let mut guard = self.lock_state();
        while should_wait(&guard) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            guard = self.wait_timeout(guard, remaining);
        }
        guard
    }

    pub(crate) fn wait_until_or_flag(&self, duration: Duration, done: Option<&AtomicBool>) {
        drop(self.wait_while(duration, |guard| {
            !guard.stopped && !done.is_some_and(|flag| flag.load(Ordering::Acquire))
        }));
    }

    /// Waits for one heartbeat interval or shutdown; returns `false` when the loop should exit.
    pub(crate) fn wait_heartbeat_tick(&self, duration: Duration, done: &AtomicBool) -> bool {
        let should_exit = |guard: &WorkerState| {
            if done.load(Ordering::Acquire) || guard.force_closing {
                return true;
            }
            guard.stopped && !guard.has_in_flight_work()
        };
        let guard = self.wait_while(duration, |guard| !should_exit(guard));
        !should_exit(&guard)
    }

    pub(crate) fn wait_until_closing(&self, duration: Duration) -> bool {
        self.wait_while(duration, |guard| !guard.force_closing)
            .force_closing
    }

    pub(crate) fn wait_in_flight_drained(&self, timeout: Duration) -> bool {
        let current = thread::current().id();
        let guard = self.wait_while(timeout, |guard| {
            if guard.processor_threads.contains(&current) {
                return false;
            }
            guard.has_in_flight_work()
        });
        !guard.has_in_flight_work()
    }

    pub(crate) fn register_active_lease(
        self: &Arc<Self>,
        job_id: String,
        token: String,
    ) -> (ActiveLeaseGuard, ActiveLeaseHandle, Arc<AtomicBool>) {
        let thread_id = thread::current().id();
        let delivery_id = {
            let mut guard = self.lock_state();
            guard.next_delivery_id = guard.next_delivery_id.wrapping_add(1);
            let id = guard.next_delivery_id;
            guard.active_leases.push(ActiveLease {
                delivery_id: id,
                job_id,
                token,
            });
            guard.processor_threads.push(thread_id);
            id
        };
        let transitioned = Arc::new(AtomicBool::new(false));
        let handle = ActiveLeaseHandle::new(transitioned.clone(), self.clone(), delivery_id);
        let lease_guard = ActiveLeaseGuard::new(self.clone(), delivery_id, thread_id);
        (lease_guard, handle, transitioned)
    }

    pub(crate) fn release_active_lease(&self, delivery_id: u64, thread_id: ThreadId) {
        let mut guard = self.lock_state();
        guard
            .active_leases
            .retain(|lease| lease.delivery_id != delivery_id);
        if let Some(pos) = guard
            .processor_threads
            .iter()
            .position(|id| *id == thread_id)
        {
            guard.processor_threads.swap_remove(pos);
        }
        if !guard.has_in_flight_work() {
            self.wake.notify_all();
        }
    }

    pub(crate) fn remove_active_lease(&self, delivery_id: u64) {
        let mut guard = self.lock_state();
        guard
            .active_leases
            .retain(|lease| lease.delivery_id != delivery_id);
        if !guard.has_in_flight_work() {
            self.wake.notify_all();
        }
    }

    pub(crate) fn snapshot_active_leases(&self) -> Vec<(String, String)> {
        self.lock_state()
            .active_leases
            .iter()
            .map(|lease| (lease.job_id.clone(), lease.token.clone()))
            .collect()
    }
}
