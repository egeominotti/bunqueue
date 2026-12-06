use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use rmpv::Value;

use crate::wire::{command, map};
use crate::worker::Worker;
use crate::worker_runtime::now_ms;
use crate::worker_state::WorkerSync;
use crate::{Error, Result};

pub(crate) struct WorkerHeartbeatGuard {
    done: Arc<AtomicBool>,
    sync: Arc<WorkerSync>,
    handle: Option<thread::JoinHandle<()>>,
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
        self.send_register_worker()
    }

    pub(crate) fn force_reregister(&self) -> Result<()> {
        if self.sync.is_stopped() {
            return Ok(());
        }
        self.heartbeat_connection.disconnect();
        self.heartbeat_connection.ensure_connected()?;
        self.send_register_worker()
    }

    fn send_register_worker(&self) -> Result<()> {
        if self.sync.is_stopped() {
            return Ok(());
        }
        let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".into());
        let concurrency = i64::try_from(self.options.concurrency).unwrap_or(i64::MAX);
        self.heartbeat_connection.call(command(
            "RegisterWorker",
            map([
                ("workerId", Value::from(self.id.clone())),
                (
                    "name",
                    Value::from(self.options.name.clone().unwrap_or_else(|| self.id.clone())),
                ),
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
            let _ = self.heartbeat_connection.call_if_connected(command(
                "UnregisterWorker",
                map([("workerId", Value::from(self.id.clone()))]),
            ));
        }
    }

    pub(crate) fn start_worker_heartbeat(&self) -> Option<WorkerHeartbeatGuard> {
        let interval = self.options.heartbeat_interval?;
        if interval.is_zero() {
            return None;
        }
        let done = Arc::new(AtomicBool::new(false));
        let thread_done = done.clone();
        let worker = self.clone();
        let handle = thread::spawn(move || {
            while !worker.sync.is_stopped() && !thread_done.load(Ordering::Acquire) {
                worker.sync.wait_until_or_flag(interval, Some(&thread_done));
                if worker.sync.is_stopped() || thread_done.load(Ordering::Acquire) {
                    break;
                }
                let registered_gen = worker.sync.registered_generation();
                if registered_gen < 0 {
                    continue;
                }
                if !worker.heartbeat_connection.is_connected()
                    || worker.heartbeat_connection.generation() != registered_gen
                {
                    if matches!(worker.ensure_registered(), Err(Error::Closed)) {
                        break;
                    }
                    continue;
                }
                let (active_jobs, processed, failed) = worker.stats.snapshot();
                match worker.heartbeat_connection.call(command(
                    "Heartbeat",
                    map([
                        ("id", Value::from(worker.id.clone())),
                        ("activeJobs", Value::from(active_jobs)),
                        ("processed", Value::from(processed)),
                        ("failed", Value::from(failed)),
                    ]),
                )) {
                    Ok(_) => {}
                    Err(Error::Closed) => break,
                    Err(error) if error.is_not_found() => {
                        worker.sync.set_registered_generation(-1);
                        if matches!(worker.ensure_registered(), Err(Error::Closed)) {
                            break;
                        }
                    }
                    Err(_) => {}
                }
            }
        });
        Some(WorkerHeartbeatGuard {
            done,
            sync: self.sync.clone(),
            handle: Some(handle),
        })
    }
}
