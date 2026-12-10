use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::thread;
use std::time::Duration;

use rmpv::Value;

use crate::wire::{command, map};
use crate::worker::Worker;
use crate::worker_name::trimmed_worker_name;
use crate::worker_runtime::{HeartbeatLoopGuard, now_ms};
use crate::worker_state::WorkerSync;
use crate::{Error, Result};

const MAX_JOB_HEARTBEAT_BATCH: usize = 10_000;
const UNREGISTER_TIMEOUT: Duration = Duration::from_secs(1);

pub(crate) struct WorkerHeartbeatGuard {
    done: Arc<AtomicBool>,
    sync: Arc<WorkerSync>,
    pub(crate) handle: Option<thread::JoinHandle<()>>,
    _loop_flag: Option<HeartbeatLoopGuard>,
}

impl Drop for WorkerHeartbeatGuard {
    fn drop(&mut self) {
        self.sync.set_flag_and_notify(&self.done);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Worker {
    pub(crate) fn ensure_registered(&self) -> Result<()> {
        let _reg_guard = self.sync.lock_register();
        if self.sync.is_stopped() {
            return Ok(());
        }
        let pull_connected = self.pull_connection.is_connected();
        let pull_gen = self.pull_connection.generation();
        let (reg_gen, last_pull_gen) = self.sync.registration_snapshot();
        let pull_reconnected = last_pull_gen >= 0 && (!pull_connected || pull_gen != last_pull_gen);
        if pull_reconnected {
            self.heartbeat_connection.disconnect();
        }
        self.heartbeat_connection.ensure_connected()?;
        let current_generation = self.heartbeat_connection.generation();
        if !pull_reconnected && current_generation >= 0 && reg_gen == current_generation {
            return Ok(());
        }
        self.send_register_worker_locked()
    }

    pub(crate) fn force_reregister(&self) -> Result<()> {
        let _reg_guard = self.sync.lock_register();
        if self.sync.is_stopped() {
            return Ok(());
        }
        self.heartbeat_connection.disconnect();
        self.heartbeat_connection.ensure_connected()?;
        self.send_register_worker_locked()
    }

    fn send_register_worker_locked(&self) -> Result<()> {
        if self.sync.is_stopped() {
            return Ok(());
        }
        let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".into());
        let concurrency = i64::try_from(self.options.concurrency).unwrap_or(i64::MAX);
        let worker_name = trimmed_worker_name(self.options.name.as_deref()).unwrap_or(&self.id);
        self.heartbeat_connection.call(command(
            "RegisterWorker",
            map([
                ("workerId", Value::from(self.id.clone())),
                ("name", Value::from(worker_name)),
                (
                    "queues",
                    Value::Array(vec![Value::from(self.queue.clone())]),
                ),
                ("concurrency", Value::from(concurrency)),
                ("hostname", Value::from(hostname)),
                ("pid", Value::from(std::process::id())),
                ("startedAt", Value::from(now_ms())),
            ]),
        ))?;
        let registered_generation = self.heartbeat_connection.generation();
        let pull_gen = if self.pull_connection.is_connected() {
            self.pull_connection.generation()
        } else {
            -1
        };
        self.sync.set_registration(registered_generation, pull_gen);
        Ok(())
    }

    pub(crate) fn unregister_if_registered(&self) {
        if self.sync.take_registered() {
            let timeout = self
                .options
                .connection
                .command_timeout
                .min(UNREGISTER_TIMEOUT);
            let _ = self.heartbeat_connection.try_call_if_connected_timeout(
                command(
                    "UnregisterWorker",
                    map([("workerId", Value::from(self.id.clone()))]),
                ),
                timeout,
            );
        }
    }

    pub(crate) fn start_worker_heartbeat(&self) -> Result<Option<WorkerHeartbeatGuard>> {
        let Some(interval) = self.options.heartbeat_interval else {
            return Ok(None);
        };
        if interval.is_zero() {
            return Ok(None);
        }
        let done = Arc::new(AtomicBool::new(false));
        let thread_done = done.clone();
        let worker = self.clone();
        let loop_flag = self.sync.enter_heartbeat_loop();
        let handle = thread::Builder::new()
            .name(format!("bunqueue-hb-{}", self.id))
            .spawn(move || {
                while worker.sync.wait_heartbeat_tick(interval, &thread_done) {
                    if !worker.send_active_job_heartbeats() {
                        break;
                    }
                    if worker.sync.is_stopped() {
                        if !worker.sync.has_in_flight_work() {
                            break;
                        }
                        continue;
                    }
                    if !worker.send_worker_heartbeat() {
                        break;
                    }
                }
            })
            .map_err(|error| {
                Error::Connection(format!("failed to spawn worker heartbeat thread: {error}"))
            })?;
        Ok(Some(WorkerHeartbeatGuard {
            done,
            sync: self.sync.clone(),
            handle: Some(handle),
            _loop_flag: Some(loop_flag),
        }))
    }

    pub(crate) fn start_batch_job_heartbeat(&self) -> Result<Option<WorkerHeartbeatGuard>> {
        if self.sync.has_heartbeat_loop() {
            return Ok(None);
        }
        let Some(interval) = self.options.heartbeat_interval else {
            return Ok(None);
        };
        if interval.is_zero() {
            return Ok(None);
        }
        let done = Arc::new(AtomicBool::new(false));
        let thread_done = done.clone();
        let worker = self.clone();
        let handle = thread::Builder::new()
            .name(format!("bunqueue-jhb-{}", self.id))
            .spawn(move || {
                while worker.sync.wait_heartbeat_tick(interval, &thread_done) {
                    if !worker.send_active_job_heartbeats() {
                        break;
                    }
                    if worker.sync.is_stopped() && !worker.sync.has_in_flight_work() {
                        break;
                    }
                }
            })
            .map_err(|error| {
                Error::Connection(format!("failed to spawn job heartbeat thread: {error}"))
            })?;
        Ok(Some(WorkerHeartbeatGuard {
            done,
            sync: self.sync.clone(),
            handle: Some(handle),
            _loop_flag: None,
        }))
    }

    fn send_worker_heartbeat(&self) -> bool {
        let registered_gen = self.sync.registered_generation();
        if registered_gen < 0 {
            return true;
        }
        if !self.heartbeat_connection.is_connected()
            || self.heartbeat_connection.generation() != registered_gen
        {
            return !matches!(self.ensure_registered(), Err(Error::Closed));
        }
        let (active_jobs, processed, failed) = self.stats.snapshot();
        match self.heartbeat_connection.call(command(
            "Heartbeat",
            map([
                ("id", Value::from(self.id.clone())),
                ("activeJobs", Value::from(active_jobs)),
                ("processed", Value::from(processed)),
                ("failed", Value::from(failed)),
            ]),
        )) {
            Ok(_) => true,
            Err(Error::Closed) => false,
            Err(error) if error.is_not_found() => {
                self.sync.set_registered_generation(-1);
                !matches!(self.ensure_registered(), Err(Error::Closed))
            }
            Err(_) => true,
        }
    }

    /// Sends batched job lease heartbeats; returns `false` only when the heartbeat connection closed.
    pub(crate) fn send_active_job_heartbeats(&self) -> bool {
        let leases = self.sync.snapshot_active_leases();
        if leases.is_empty() {
            return true;
        }
        for chunk in leases.chunks(MAX_JOB_HEARTBEAT_BATCH) {
            let ids = chunk
                .iter()
                .map(|(id, _)| Value::from(id.clone()))
                .collect();
            let tokens = chunk
                .iter()
                .map(|(_, token)| Value::from(token.clone()))
                .collect();
            let outcome = self.job_heartbeat_connection.call(command(
                "JobHeartbeatB",
                map([("ids", Value::Array(ids)), ("tokens", Value::Array(tokens))]),
            ));
            if matches!(outcome, Err(Error::Closed)) {
                return false;
            }
        }
        true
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
