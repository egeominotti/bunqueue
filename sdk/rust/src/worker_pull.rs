use std::time::Duration;

use crate::Error;
use crate::telemetry::{TelemetryEvent, emit};
use crate::wire::{Map, command};
use crate::worker::Worker;
use crate::worker_limits::build_pull_fields_for_slots;
use crate::worker_outcome::{dispatch_pulled_batch, extract_pulled_batch, fail_unspawned_batch};
use crate::worker_runtime::{InFlightBatchGuard, jittered_duration};
use crate::worker_state::WorkerSync;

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

    pub(crate) fn finish_delivery_and_error(&self, delivery_id: u64, error: Option<Error>) -> bool {
        let (wake_slots, wake_drain, interrupt_pull) = {
            let mut guard = self.lock_state();
            guard
                .active_leases
                .retain(|lease| lease.delivery_id != delivery_id);
            if let Some(error) = error {
                guard.settling_errors.push_back(error);
            }
            guard.in_flight_jobs = guard.in_flight_jobs.saturating_sub(1);
            (
                guard.waiting_for_slots > 0,
                guard.should_notify_drained(),
                guard.stopped && !guard.has_in_flight_work(),
            )
        };
        if wake_slots {
            self.notify_slot();
        }
        if wake_drain {
            self.notify_all();
        }
        interrupt_pull
    }

    pub(crate) fn finish_deliveries_batch(
        &self,
        batch_len: usize,
        mut matches_delivery: impl FnMut(u64) -> bool,
        errors: impl IntoIterator<Item = Error>,
    ) -> bool {
        if batch_len == 0 {
            return false;
        }
        let (wake_slots, wake_drain, interrupt_pull) = {
            let mut guard = self.lock_state();
            guard
                .active_leases
                .retain(|lease| !matches_delivery(lease.delivery_id));
            guard.settling_errors.extend(errors);
            guard.in_flight_jobs = guard.in_flight_jobs.saturating_sub(batch_len);
            (
                guard.waiting_for_slots > 0,
                guard.should_notify_drained(),
                guard.stopped && !guard.has_in_flight_work(),
            )
        };
        if wake_slots {
            self.notify_slot();
        }
        if wake_drain {
            self.notify_all();
        }
        interrupt_pull
    }

    pub(crate) fn wait_for_free_slots_or_stop(&self, concurrency: usize) -> usize {
        let mut guard = self.lock_state();
        while !guard.stopped
            && guard.settling_errors.is_empty()
            && guard.in_flight_jobs >= concurrency
        {
            guard.waiting_for_slots += 1;
            guard = self.wait_slot(guard);
            guard.waiting_for_slots = guard.waiting_for_slots.saturating_sub(1);
        }
        if guard.stopped || !guard.settling_errors.is_empty() {
            0
        } else {
            concurrency.saturating_sub(guard.in_flight_jobs)
        }
    }

    pub(crate) fn wait_until_drained_or_force_close(&self) {
        let mut guard = self.lock_state();
        guard.drain_waiters += 1;
        while !guard.force_closing && guard.has_in_flight_work() {
            guard = self.wait_state(guard);
        }
        guard.drain_waiters = guard.drain_waiters.saturating_sub(1);
    }
}
