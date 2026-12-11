use std::sync::Arc;
use std::sync::atomic::AtomicBool;
#[cfg(test)]
use std::thread::{self, ThreadId};
use std::time::Duration;

use crate::Error;
use crate::telemetry::{TelemetryEvent, emit};
use crate::wire::{Map, command, get, id_string};
use crate::worker::Worker;
use crate::worker_limits::build_pull_fields_for_slots;
use crate::worker_outcome::{dispatch_pulled_batch, extract_pulled_batch, fail_unspawned_batch};
use crate::worker_pool::ReservedDelivery;
#[cfg(test)]
use crate::worker_runtime::ActiveLeaseGuard;
use crate::worker_runtime::{ActiveLeaseHandle, InFlightBatchGuard, jittered_duration};
use crate::worker_state::{ActiveLease, WorkerSync};

type PulledBatch = (Vec<(Map, String)>, Option<InFlightBatchGuard>);

pub(crate) enum RunStepError {
    Idle(Error),
    Settling(Error),
}

impl RunStepError {
    pub(crate) fn into_error(self) -> Error {
        match self {
            Self::Idle(error) | Self::Settling(error) => error,
        }
    }
}

impl Worker {
    pub(crate) fn emit_worker_error(&self, error: &Error) {
        emit(
            self.options.connection.telemetry.as_ref(),
            TelemetryEvent::Error {
                operation: format!("worker:{}", self.queue),
                message: error.to_string(),
            },
        );
    }

    pub(crate) fn handle_loop_error(
        &self,
        error: Error,
        backoff: &mut Duration,
        exit_error: &mut Option<Error>,
    ) -> bool {
        self.emit_worker_error(&error);
        if matches!(error, Error::Closed) {
            *exit_error = Some(error);
            return true;
        }
        self.backoff_retry(&error, backoff);
        false
    }

    pub(crate) fn handle_settling_error(
        &self,
        error: Error,
        backoff: &mut Duration,
        exit_error: &mut Option<Error>,
    ) -> bool {
        self.emit_worker_error(&error);
        if self.sync.is_stopped() || matches!(error, Error::Closed) {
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

    fn pull_batch(&self, free_slots: usize) -> std::result::Result<PulledBatch, RunStepError> {
        self.ensure_registered().map_err(RunStepError::Idle)?;
        if self.sync.is_stopped() {
            return Ok((Vec::new(), None));
        }
        self.pull_connection
            .ensure_connected()
            .map_err(RunStepError::Idle)?;
        if self.sync.is_stopped() {
            return Ok((Vec::new(), None));
        }
        let before_pull_gen = self.pull_connection.generation();
        let response = self
            .pull_connection
            .call_timeout(
                command(
                    "PULLB",
                    build_pull_fields_for_slots(&self.queue, &self.id, &self.options, free_slots),
                ),
                Duration::from_millis(self.options.poll_timeout_ms as u64) + Duration::from_secs(5),
            )
            .map_err(RunStepError::Idle)?;
        let pull_gen = self.pull_connection.generation();
        let prev_pull_gen = self.sync.last_pull_generation();
        if pull_gen >= 0 {
            self.sync.set_last_pull_generation(pull_gen);
        }
        let batch = extract_pulled_batch(response).map_err(RunStepError::Settling)?;
        let batch_guard = (!batch.is_empty()).then(|| self.sync.enter_in_flight_batch());
        let reconnected = pull_gen >= 0
            && ((before_pull_gen >= 0 && pull_gen != before_pull_gen)
                || (prev_pull_gen >= 0 && pull_gen != prev_pull_gen));
        if reconnected {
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
        Ok((batch, batch_guard))
    }

    pub(crate) fn pull_and_stream(
        &self,
        free_slots: usize,
    ) -> std::result::Result<usize, RunStepError> {
        let (batch, batch_guard) = self.pull_batch(free_slots)?;
        if batch.is_empty() {
            return Ok(0);
        }
        if let Err(error) = self.pool.ensure_started() {
            let reason = error.to_string();
            fail_unspawned_batch(self, batch, &reason);
            return Err(RunStepError::Settling(error));
        }
        let pulled = batch.len();
        self.pool.submit_streaming(batch);
        drop(batch_guard);
        Ok(pulled)
    }

    pub(crate) fn run_once_inner(&self) -> std::result::Result<usize, RunStepError> {
        let (batch, _batch_guard) = self.pull_batch(self.options.concurrency)?;
        if batch.is_empty() {
            return Ok(0);
        }
        dispatch_pulled_batch(self, batch, Self::start_batch_job_heartbeat)
            .map_err(RunStepError::Settling)
    }
}

impl WorkerSync {
    pub(crate) fn take_settling_error(&self) -> Option<Error> {
        self.lock_state().settling_errors.pop_front()
    }

    pub(crate) fn remove_active_leases(&self, delivery_ids: &[u64]) {
        let mut guard = self.lock_state();
        guard
            .active_leases
            .retain(|lease| !delivery_ids.contains(&lease.delivery_id));
        if !guard.has_in_flight_work() {
            self.notify_all();
        }
    }

    pub(crate) fn finish_delivery_and_error(&self, delivery_id: u64, error: Option<Error>) -> bool {
        let mut guard = self.lock_state();
        guard
            .active_leases
            .retain(|lease| lease.delivery_id != delivery_id);
        if let Some(error) = error {
            guard.settling_errors.push_back(error);
        }
        guard.in_flight_jobs = guard.in_flight_jobs.saturating_sub(1);
        let interrupt_pull = guard.stopped && !guard.has_in_flight_work();
        self.notify_all();
        interrupt_pull
    }

    pub(crate) fn wait_for_free_slots_or_stop(&self, concurrency: usize) -> usize {
        let mut guard = self.lock_state();
        while !guard.stopped
            && guard.settling_errors.is_empty()
            && guard.in_flight_jobs >= concurrency
        {
            guard = self.wait_state(guard);
        }
        if guard.stopped || !guard.settling_errors.is_empty() {
            0
        } else {
            concurrency.saturating_sub(guard.in_flight_jobs)
        }
    }

    pub(crate) fn wait_until_drained_or_force_close(&self) {
        let mut guard = self.lock_state();
        while !guard.force_closing && guard.has_in_flight_work() {
            guard = self.wait_state(guard);
        }
    }

    pub(crate) fn reserve_deliveries(
        self: &Arc<Self>,
        batch: Vec<(Map, String)>,
    ) -> Vec<ReservedDelivery> {
        let mut guard = self.lock_state();
        guard.in_flight_jobs += batch.len();
        let mut out = Vec::with_capacity(batch.len());
        for (raw, token) in batch {
            guard.next_delivery_id = guard.next_delivery_id.wrapping_add(1);
            let delivery_id = guard.next_delivery_id;
            let job_id = get(&raw, "id").and_then(id_string).unwrap_or_default();
            guard.active_leases.push(ActiveLease {
                delivery_id,
                job_id,
                token: token.clone(),
                lock_lost: false,
            });
            let transitioned = Arc::new(AtomicBool::new(false));
            let lease_handle =
                ActiveLeaseHandle::new(transitioned.clone(), self.clone(), delivery_id);
            out.push(ReservedDelivery {
                delivery_id,
                raw,
                token,
                lease_handle,
                transitioned,
            });
        }
        out
    }

    #[cfg(test)]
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
                lock_lost: false,
            });
            guard.processor_threads.push(thread_id);
            id
        };
        let transitioned = Arc::new(AtomicBool::new(false));
        let handle = ActiveLeaseHandle::new(transitioned.clone(), self.clone(), delivery_id);
        let lease_guard = ActiveLeaseGuard::new(self.clone(), delivery_id, thread_id);
        (lease_guard, handle, transitioned)
    }

    #[cfg(test)]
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
            self.notify_all();
        }
    }
}
