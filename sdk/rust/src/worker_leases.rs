use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
#[cfg(test)]
use std::thread::{self, ThreadId};

use crate::wire::{Map, get, id_string};
use crate::worker_pool::ReservedDelivery;
use crate::worker_runtime::ActiveLeaseHandle;
use crate::worker_state::WorkerSync;

pub(crate) struct ActiveLease {
    pub(crate) delivery_id: u64,
    pub(crate) job_id: String,
    pub(crate) token: String,
    pub(crate) lock_lost: bool,
}

impl WorkerSync {
    pub(crate) fn remove_active_lease(&self, delivery_id: u64) {
        let notify = {
            let mut guard = self.lock_state();
            guard
                .active_leases
                .retain(|lease| lease.delivery_id != delivery_id);
            guard.should_notify_drained()
        };
        if notify {
            self.notify_all();
        }
    }

    pub(crate) fn snapshot_active_leases(&self) -> Vec<(u64, String, String)> {
        self.lock_state()
            .active_leases
            .iter()
            .filter(|lease| !lease.lock_lost)
            .map(|lease| (lease.delivery_id, lease.job_id.clone(), lease.token.clone()))
            .collect()
    }

    pub(crate) fn settle_heartbeat_chunk(
        &self,
        chunk: &[(u64, String, String)],
        stale_ids: &HashSet<String>,
    ) -> (Vec<String>, Vec<String>) {
        let mut guard = self.lock_state();
        let mut renewed = Vec::new();
        let mut failed = Vec::new();
        for (delivery_id, job_id, _) in chunk {
            let Some(lease) = guard
                .active_leases
                .iter_mut()
                .find(|lease| lease.delivery_id == *delivery_id)
            else {
                continue;
            };
            if lease.lock_lost {
                continue;
            }
            if stale_ids.contains(job_id) {
                lease.lock_lost = true;
                failed.push(job_id.clone());
            } else {
                renewed.push(job_id.clone());
            }
        }
        (renewed, failed)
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
        let notify = {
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
            guard.should_notify_drained()
        };
        if notify {
            self.notify_all();
        }
    }
}

#[cfg(test)]
pub(crate) struct ActiveLeaseGuard {
    sync: Arc<WorkerSync>,
    delivery_id: u64,
    thread_id: ThreadId,
}

#[cfg(test)]
impl ActiveLeaseGuard {
    pub(crate) fn new(sync: Arc<WorkerSync>, delivery_id: u64, thread_id: ThreadId) -> Self {
        Self {
            sync,
            delivery_id,
            thread_id,
        }
    }
}

#[cfg(test)]
impl Drop for ActiveLeaseGuard {
    fn drop(&mut self) {
        self.sync
            .release_active_lease(self.delivery_id, self.thread_id);
    }
}
