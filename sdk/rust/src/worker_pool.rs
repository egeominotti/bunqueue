use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::wire::Map;
use crate::worker::CLOSE_DRAIN_CAP;
use crate::worker_ack_batch::AckBatcher;
use crate::worker_outcome::process_reserved_delivery;
pub(crate) use crate::worker_pool_sync::{BatchTracker, PoolContext, ReservedDelivery};
use crate::worker_runtime::clamped_deadline;
use crate::{Error, Result};

struct QueuedTask {
    delivery: ReservedDelivery,
    tracker: Option<Arc<BatchTracker>>,
}

struct PoolQueue {
    tasks: VecDeque<QueuedTask>,
    shutdown: bool,
    live_workers: usize,
}

pub(crate) struct PoolCore {
    pub(crate) ctx: PoolContext,
    pub(crate) ack_batcher: AckBatcher,
    queue: Mutex<PoolQueue>,
    cv: Condvar,
}

impl PoolCore {
    fn lock_queue(&self) -> MutexGuard<'_, PoolQueue> {
        match self.queue.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                self.queue.clear_poison();
                poisoned.into_inner()
            }
        }
    }

    fn wait_queue<'a>(&self, guard: MutexGuard<'a, PoolQueue>) -> MutexGuard<'a, PoolQueue> {
        match self.cv.wait(guard) {
            Ok(next) => next,
            Err(poisoned) => {
                self.queue.clear_poison();
                poisoned.into_inner()
            }
        }
    }

    fn wait_queue_timeout<'a>(
        &self,
        guard: MutexGuard<'a, PoolQueue>,
        timeout: Duration,
    ) -> MutexGuard<'a, PoolQueue> {
        match self.cv.wait_timeout(guard, timeout) {
            Ok((next, _)) => next,
            Err(poisoned) => {
                self.queue.clear_poison();
                poisoned.into_inner().0
            }
        }
    }

    fn enqueue(&self, deliveries: Vec<ReservedDelivery>, tracker: Option<&Arc<BatchTracker>>) {
        let count = deliveries.len();
        self.ack_batcher.add_producers(count);
        let mut guard = self.lock_queue();
        if guard.shutdown {
            drop(guard);
            for delivery in deliveries {
                self.ack_batcher.release_non_ack_producer();
                self.ctx
                    .complete_task(delivery.delivery_id, tracker.cloned(), Err(Error::Closed));
            }
            return;
        }
        for delivery in deliveries {
            guard.tasks.push_back(QueuedTask {
                delivery,
                tracker: tracker.cloned(),
            });
        }
        self.cv.notify_all();
    }

    fn signal_shutdown(&self) {
        self.ack_batcher.signal_force_close();
        let cancelled: Vec<QueuedTask> = {
            let mut guard = self.lock_queue();
            guard.shutdown = true;
            let drained = guard.tasks.drain(..).collect();
            self.cv.notify_all();
            drained
        };
        for task in cancelled {
            self.ack_batcher.release_non_ack_producer();
            self.ctx
                .complete_task(task.delivery.delivery_id, task.tracker, Err(Error::Closed));
        }
    }
}

struct WorkerExitGuard<'a> {
    core: &'a PoolCore,
}

impl Drop for WorkerExitGuard<'_> {
    fn drop(&mut self) {
        let mut guard = self.core.lock_queue();
        guard.live_workers = guard.live_workers.saturating_sub(1);
        self.core.cv.notify_all();
    }
}

/// Fixed `concurrency`-thread pool shared across `Worker` clones; joins cleanly on `close()` or `Drop`.
pub(crate) struct WorkerPoolHandle {
    core: Arc<PoolCore>,
    handles: Mutex<Vec<JoinHandle<()>>>,
}

impl WorkerPoolHandle {
    pub(crate) fn new(ctx: PoolContext) -> Arc<Self> {
        Arc::new(Self {
            core: Arc::new(PoolCore {
                ctx,
                ack_batcher: AckBatcher::new(),
                queue: Mutex::new(PoolQueue {
                    tasks: VecDeque::new(),
                    shutdown: false,
                    live_workers: 0,
                }),
                cv: Condvar::new(),
            }),
            handles: Mutex::new(Vec::new()),
        })
    }

    pub(crate) fn ensure_started(&self) -> Result<()> {
        let mut handles = match self.handles.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let target = self.core.ctx.options.concurrency.max(1);
        while handles.len() < target {
            let slot = handles.len();
            let core = self.core.clone();
            {
                let mut q = core.lock_queue();
                if q.shutdown {
                    return Err(Error::Closed);
                }
                q.live_workers += 1;
            }
            match thread::Builder::new()
                .name(format!("bunqueue-pool-{}-{slot}", self.core.ctx.id))
                .spawn(move || pool_worker_loop(core))
            {
                Ok(handle) => handles.push(handle),
                Err(error) => {
                    let mut q = self.core.lock_queue();
                    q.live_workers = q.live_workers.saturating_sub(1);
                    self.core.cv.notify_all();
                    if handles.is_empty() {
                        return Err(Error::Connection(format!(
                            "failed to spawn processor thread: {error}"
                        )));
                    }
                    break;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn submit_streaming(&self, batch: Vec<(Map, String)>) {
        let deliveries = self.core.ctx.sync.reserve_deliveries(batch);
        self.core.enqueue(deliveries, None);
    }

    pub(crate) fn submit_and_wait(&self, batch: Vec<(Map, String)>) -> Result<usize> {
        let count = batch.len();
        let tracker = BatchTracker::new(count);
        let deliveries = self.core.ctx.sync.reserve_deliveries(batch);
        self.core.enqueue(deliveries, Some(&tracker));
        tracker.wait()?;
        Ok(count)
    }

    pub(crate) fn signal_force_close(&self) {
        self.core.signal_shutdown();
    }

    pub(crate) fn shutdown_and_join_timeout(&self, timeout: Duration) {
        self.core.signal_shutdown();
        let handles = {
            let mut guard = match self.handles.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            std::mem::take(&mut *guard)
        };
        if handles.is_empty() {
            return;
        }
        let current = thread::current().id();
        let self_count = handles
            .iter()
            .filter(|handle| handle.thread().id() == current)
            .count();
        let deadline = clamped_deadline(timeout);
        let drained = {
            let mut guard = self.core.lock_queue();
            while guard.live_workers > self_count {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                guard = self.core.wait_queue_timeout(guard, remaining);
            }
            guard.live_workers <= self_count
        };
        for handle in handles {
            if handle.thread().id() == current {
                continue;
            }
            if drained || handle.is_finished() {
                let _ = handle.join();
            }
        }
    }
}

impl Drop for WorkerPoolHandle {
    fn drop(&mut self) {
        let has_handles = !self
            .handles
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_empty();
        if has_handles {
            self.core.ctx.sync.signal_force_close();
            self.core.ctx.command_connection.close();
            self.core.ctx.pull_connection.close();
        }
        let timeout = self
            .core
            .ctx
            .options
            .connection
            .command_timeout
            .min(CLOSE_DRAIN_CAP);
        self.shutdown_and_join_timeout(timeout);
    }
}

fn pool_worker_loop(core: Arc<PoolCore>) {
    let _exit = WorkerExitGuard { core: &core };
    loop {
        let task = {
            let mut guard = core.lock_queue();
            loop {
                if guard.shutdown {
                    break None;
                }
                if let Some(task) = guard.tasks.pop_front() {
                    break Some(task);
                }
                guard = core.wait_queue(guard);
            }
        };
        let Some(task) = task else {
            break;
        };
        let delivery_id = task.delivery.delivery_id;
        let tracker = task.tracker;
        let outcome = process_reserved_delivery(&core, task.delivery);
        core.ctx.complete_task(delivery_id, tracker, outcome);
    }
}
