use std::collections::VecDeque;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

pub(crate) use crate::worker_leases::ActiveLease;
use crate::worker_runtime::{HeartbeatLoopGuard, InFlightBatchGuard, RunGuard, clamped_deadline};
use crate::{Error, Result};

pub(crate) struct WorkerState {
    pub(crate) stopped: bool,
    pub(crate) running: bool,
    pub(crate) force_closing: bool,
    pub(crate) deferred_close: bool,
    pub(crate) heartbeat_loop_active: bool,
    pub(crate) in_flight_batches: usize,
    pub(crate) in_flight_jobs: usize,
    pub(crate) waiting_for_slots: usize,
    pub(crate) drain_waiters: usize,
    pub(crate) registered_generation: i64,
    pub(crate) last_pull_generation: i64,
    pub(crate) settling_errors: VecDeque<Error>,
    pub(crate) next_delivery_id: u64,
    pub(crate) active_leases: Vec<ActiveLease>,
    pub(crate) processor_threads: Vec<ThreadId>,
}

impl WorkerState {
    pub(crate) fn has_in_flight_work(&self) -> bool {
        self.in_flight_batches > 0 || self.in_flight_jobs > 0 || !self.active_leases.is_empty()
    }

    pub(crate) fn should_notify_drained(&self) -> bool {
        !self.has_in_flight_work() && (self.stopped || self.drain_waiters > 0)
    }
}

pub(crate) struct WorkerSync {
    state: Mutex<WorkerState>,
    wake: Condvar,
    slot_cv: Condvar,
    register_lock: Mutex<()>,
    #[cfg(test)]
    wake_notifications: AtomicUsize,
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
                in_flight_jobs: 0,
                waiting_for_slots: 0,
                drain_waiters: 0,
                registered_generation: -1,
                last_pull_generation: -1,
                settling_errors: VecDeque::new(),
                next_delivery_id: 0,
                active_leases: Vec::new(),
                processor_threads: Vec::new(),
            }),
            wake: Condvar::new(),
            slot_cv: Condvar::new(),
            register_lock: Mutex::new(()),
            #[cfg(test)]
            wake_notifications: AtomicUsize::new(0),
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

    pub(crate) fn wait_state<'a>(
        &self,
        guard: MutexGuard<'a, WorkerState>,
    ) -> MutexGuard<'a, WorkerState> {
        match self.wake.wait(guard) {
            Ok(next) => next,
            Err(poisoned) => {
                self.state.clear_poison();
                poisoned.into_inner()
            }
        }
    }

    pub(crate) fn wait_slot<'a>(
        &self,
        guard: MutexGuard<'a, WorkerState>,
    ) -> MutexGuard<'a, WorkerState> {
        match self.slot_cv.wait(guard) {
            Ok(next) => next,
            Err(poisoned) => {
                self.state.clear_poison();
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
        #[cfg(test)]
        self.wake_notifications.fetch_add(1, Ordering::SeqCst);
        self.wake.notify_all();
    }

    pub(crate) fn notify_slot(&self) {
        self.slot_cv.notify_one();
    }

    #[cfg(test)]
    pub(crate) fn wake_notifications(&self) -> usize {
        self.wake_notifications.load(Ordering::SeqCst)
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

    pub(crate) fn is_force_closing(&self) -> bool {
        self.lock_state().force_closing
    }

    pub(crate) fn has_in_flight_work(&self) -> bool {
        self.lock_state().has_in_flight_work()
    }

    fn notify_stop(&self, wake_slots: bool) {
        if wake_slots {
            self.slot_cv.notify_all();
        }
        self.notify_all();
    }

    pub(crate) fn signal_stop_and_check_idle(&self) -> bool {
        let (idle, wake_slots) = {
            let mut guard = self.lock_state();
            guard.stopped = true;
            (!guard.has_in_flight_work(), guard.waiting_for_slots > 0)
        };
        self.notify_stop(wake_slots);
        idle
    }

    pub(crate) fn signal_force_close(&self) {
        let wake_slots = {
            let mut guard = self.lock_state();
            guard.stopped = true;
            guard.force_closing = true;
            guard.deferred_close = false;
            guard.waiting_for_slots > 0
        };
        self.notify_stop(wake_slots);
    }

    pub(crate) fn request_deferred_close_if_processor(&self) -> bool {
        let current = thread::current().id();
        let wake_slots = {
            let mut guard = self.lock_state();
            if !guard.processor_threads.contains(&current) {
                return false;
            }
            guard.stopped = true;
            guard.deferred_close = true;
            guard.waiting_for_slots > 0
        };
        self.notify_stop(wake_slots);
        true
    }

    pub(crate) fn set_flag_and_notify(&self, flag: &AtomicBool) {
        {
            let _guard = self.lock_state();
            flag.store(true, Ordering::Release);
        }
        self.notify_all();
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

    pub(crate) fn wait_heartbeat_tick(&self, duration: Duration, done: &AtomicBool) -> bool {
        let should_exit = |guard: &WorkerState| {
            done.load(Ordering::Acquire)
                || guard.force_closing
                || (guard.stopped && !guard.has_in_flight_work())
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
        let deadline = clamped_deadline(timeout);
        let mut guard = self.lock_state();
        guard.drain_waiters += 1;
        while !guard.processor_threads.contains(&current) && guard.has_in_flight_work() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            guard = self.wait_timeout(guard, remaining);
        }
        guard.drain_waiters = guard.drain_waiters.saturating_sub(1);
        !guard.has_in_flight_work()
    }
}
