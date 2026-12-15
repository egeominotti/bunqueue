use std::collections::{HashSet, VecDeque};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Condvar, Mutex};

use crate::wire::Map;
use crate::worker::{Processor, WorkerOptions};
use crate::worker_ack_batch::PendingAck;
use crate::worker_outcome::{DeliveryDisposition, process_reserved_delivery};
use crate::worker_pool::{PoolCore, QueuedTask};
use crate::worker_runtime::{ActiveLeaseHandle, ProcessorThreadGuard, WorkerStats};
use crate::worker_state::WorkerSync;
use crate::{Connection, Error, Result};

pub(crate) struct ReservedDelivery {
    pub(crate) delivery_id: u64,
    pub(crate) raw: Map,
    pub(crate) token: String,
    pub(crate) lease_handle: ActiveLeaseHandle,
    pub(crate) transitioned: Arc<AtomicBool>,
}

pub(crate) struct PoolContext {
    pub(crate) id: String,
    pub(crate) pull_connection: Connection,
    pub(crate) command_connection: Connection,
    pub(crate) processor: Processor,
    pub(crate) options: WorkerOptions,
    pub(crate) sync: Arc<WorkerSync>,
    pub(crate) stats: Arc<WorkerStats>,
}

impl PoolContext {
    pub(crate) fn complete_task(
        &self,
        delivery_id: u64,
        tracker: Option<Arc<BatchTracker>>,
        outcome: Result<()>,
    ) {
        match tracker {
            Some(tracker) => {
                if self.sync.finish_delivery_and_error(delivery_id, None) {
                    self.pull_connection.interrupt();
                }
                tracker.record(outcome);
            }
            None => {
                if self
                    .sync
                    .finish_delivery_and_error(delivery_id, outcome.err())
                {
                    self.pull_connection.interrupt();
                }
            }
        }
    }

    pub(crate) fn complete_single_ack(
        &self,
        delivery_id: u64,
        tracker: Option<Arc<BatchTracker>>,
        applied: bool,
        outcome: Result<()>,
    ) {
        if applied {
            self.stats.record_processed_batch(1);
        }
        self.stats.leave_active_batch(1);
        self.complete_task(delivery_id, tracker, outcome);
    }

    pub(crate) fn complete_ack_batch(
        &self,
        batch: VecDeque<PendingAck>,
        applied_count: u64,
        error: Option<Error>,
    ) {
        let batch_len = batch.len();
        if batch_len == 0 {
            return;
        }
        self.stats.record_processed_batch(applied_count);
        self.stats.leave_active_batch(batch_len);

        let untracked_errors = match &error {
            Some(err) => {
                let count = batch.iter().filter(|item| item.tracker.is_none()).count();
                let mut errs = Vec::with_capacity(count);
                for _ in 0..count {
                    errs.push(err.duplicate());
                }
                errs
            }
            None => Vec::new(),
        };

        let interrupt_pull = if batch_len > 32 {
            let id_set: HashSet<u64> = batch.iter().map(|item| item.delivery_id).collect();
            self.sync.finish_deliveries_batch(
                batch_len,
                |id| id_set.contains(&id),
                untracked_errors,
            )
        } else {
            self.sync.finish_deliveries_batch(
                batch_len,
                |id| batch.iter().any(|item| item.delivery_id == id),
                untracked_errors,
            )
        };
        if interrupt_pull {
            self.pull_connection.interrupt();
        }

        let mut pending_tracker: Option<(Arc<BatchTracker>, usize)> = None;
        for item in batch {
            let Some(tracker) = item.tracker else {
                continue;
            };
            match &mut pending_tracker {
                Some((current, count)) if Arc::ptr_eq(current, &tracker) => {
                    *count += 1;
                }
                Some((current, count)) => {
                    current.record_batch(*count, error.as_ref().map(Error::duplicate));
                    *current = tracker;
                    *count = 1;
                }
                None => {
                    pending_tracker = Some((tracker, 1));
                }
            }
        }
        if let Some((tracker, count)) = pending_tracker {
            tracker.record_batch(count, error);
        }
    }
}

pub(crate) struct BatchTracker {
    state: Mutex<(usize, Option<Error>)>,
    cv: Condvar,
}

impl BatchTracker {
    pub(crate) fn new(count: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new((count, None)),
            cv: Condvar::new(),
        })
    }

    pub(crate) fn record(&self, outcome: Result<()>) {
        self.record_batch(1, outcome.err());
    }

    pub(crate) fn record_batch(&self, count: usize, error: Option<Error>) {
        if count == 0 {
            return;
        }
        let notify = {
            let mut guard = match self.state.lock() {
                Ok(guard) => guard,
                Err(poisoned) => {
                    self.state.clear_poison();
                    poisoned.into_inner()
                }
            };
            if guard.1.is_none() {
                if let Some(error) = error {
                    guard.1 = Some(error);
                }
            }
            guard.0 = guard.0.saturating_sub(count);
            guard.0 == 0
        };
        if notify {
            self.cv.notify_all();
        }
    }

    pub(crate) fn wait(&self) -> Result<()> {
        let mut guard = match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                self.state.clear_poison();
                poisoned.into_inner()
            }
        };
        while guard.0 > 0 {
            guard = match self.cv.wait(guard) {
                Ok(next) => next,
                Err(poisoned) => {
                    self.state.clear_poison();
                    poisoned.into_inner()
                }
            };
        }
        guard.1.take().map_or(Ok(()), Err)
    }
}

impl PoolCore {
    fn pop_task_or_wait(&self) -> Option<QueuedTask> {
        let (task, wake_next) = {
            let mut guard = self.lock_queue();
            loop {
                if guard.shutdown {
                    break (None, false);
                }
                if let Some(task) = guard.tasks.pop_front() {
                    let wake_next = !guard.tasks.is_empty() && guard.idle_workers > 0;
                    break (Some(task), wake_next);
                }
                guard.idle_workers += 1;
                guard = self.wait_queue(guard);
                guard.idle_workers = guard.idle_workers.saturating_sub(1);
            }
        };
        if wake_next {
            self.cv.notify_one();
        }
        task
    }

    fn on_worker_exit(&self) {
        {
            let mut guard = self.lock_queue();
            guard.live_workers = guard.live_workers.saturating_sub(1);
        }
        self.cv.notify_all();
    }
}

struct WorkerExitGuard<'a> {
    core: &'a PoolCore,
}

impl Drop for WorkerExitGuard<'_> {
    fn drop(&mut self) {
        self.core.on_worker_exit();
    }
}

pub(crate) fn pool_worker_loop(core: Arc<PoolCore>) {
    let _exit = WorkerExitGuard { core: &core };
    let _proc_thread = ProcessorThreadGuard::enter(&core.ctx.sync);
    while let Some(task) = core.pop_task_or_wait() {
        let delivery_id = task.delivery.delivery_id;
        let mut tracker = task.tracker;
        match process_reserved_delivery(&core, task.delivery, &mut tracker) {
            DeliveryDisposition::HandedToAckBatcher => {}
            DeliveryDisposition::Settled(outcome) => {
                core.ctx.complete_task(delivery_id, tracker, outcome);
            }
        }
    }
}

pub(crate) fn ack_flusher_loop(core: Arc<PoolCore>) {
    let _exit = WorkerExitGuard { core: &core };
    core.ack_batcher.run_flusher_loop(&core.ctx);
}
