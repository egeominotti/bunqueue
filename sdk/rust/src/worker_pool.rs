use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::wire::Map;
use crate::worker::CLOSE_DRAIN_CAP;
use crate::worker_ack_batch::AckBatcher;
pub(crate) use crate::worker_pool_sync::{BatchTracker, PoolContext, ReservedDelivery};
use crate::worker_pool_sync::{ack_flusher_loop, pool_worker_loop};
use crate::worker_runtime::clamped_deadline;
use crate::{Error, Result};

pub(crate) struct QueuedTask {
    pub(crate) delivery: ReservedDelivery,
    pub(crate) tracker: Option<Arc<BatchTracker>>,
}

pub(crate) struct PoolQueue {
    pub(crate) tasks: VecDeque<QueuedTask>,
    pub(crate) shutdown: bool,
    pub(crate) live_workers: usize,
    pub(crate) idle_workers: usize,
}

struct PoolHandles {
    workers: Vec<JoinHandle<()>>,
    flusher: Option<JoinHandle<()>>,
}

pub(crate) struct PoolCore {
    pub(crate) ctx: PoolContext,
    pub(crate) ack_batcher: AckBatcher,
    queue: Mutex<PoolQueue>,
    pub(crate) cv: Condvar,
}

impl PoolCore {
    pub(crate) fn lock_queue(&self) -> MutexGuard<'_, PoolQueue> {
        match self.queue.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                self.queue.clear_poison();
                poisoned.into_inner()
            }
        }
    }

    pub(crate) fn wait_queue<'a>(
        &self,
        guard: MutexGuard<'a, PoolQueue>,
    ) -> MutexGuard<'a, PoolQueue> {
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
        if count == 0 {
            return;
        }
        self.ack_batcher.add_producers(count);
        let should_wake = {
            let mut guard = self.lock_queue();
            if guard.shutdown {
                drop(guard);
                for delivery in deliveries {
                    self.ack_batcher.release_non_ack_producer();
                    self.ctx.complete_task(
                        delivery.delivery_id,
                        tracker.cloned(),
                        Err(Error::Closed),
                    );
                }
                return;
            }
            for delivery in deliveries {
                guard.tasks.push_back(QueuedTask {
                    delivery,
                    tracker: tracker.cloned(),
                });
            }
            guard.idle_workers > 0
        };
        if should_wake {
            self.cv.notify_one();
        }
    }

    fn signal_shutdown(&self) {
        self.ack_batcher.signal_force_close(&self.ctx);
        let cancelled: Vec<QueuedTask> = {
            let mut guard = self.lock_queue();
            guard.shutdown = true;
            guard.tasks.drain(..).collect()
        };
        self.cv.notify_all();
        for task in cancelled {
            self.ack_batcher.release_non_ack_producer();
            self.ctx
                .complete_task(task.delivery.delivery_id, task.tracker, Err(Error::Closed));
        }
    }
}

/// Fixed `concurrency`-thread pool + dedicated ACK flusher shared across `Worker` clones.
pub(crate) struct WorkerPoolHandle {
    core: Arc<PoolCore>,
    handles: Mutex<PoolHandles>,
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
                    idle_workers: 0,
                }),
                cv: Condvar::new(),
            }),
            handles: Mutex::new(PoolHandles {
                workers: Vec::new(),
                flusher: None,
            }),
        })
    }

    #[cfg(test)]
    pub(crate) fn core(&self) -> &Arc<PoolCore> {
        &self.core
    }

    fn spawn_managed_thread<F>(&self, name: String, body: F) -> Result<JoinHandle<()>>
    where
        F: FnOnce(Arc<PoolCore>) + Send + 'static,
    {
        let core = self.core.clone();
        {
            let mut q = core.lock_queue();
            if q.shutdown {
                return Err(Error::Closed);
            }
            q.live_workers += 1;
        }
        match thread::Builder::new().name(name).spawn(move || body(core)) {
            Ok(handle) => Ok(handle),
            Err(error) => {
                {
                    let mut q = self.core.lock_queue();
                    q.live_workers = q.live_workers.saturating_sub(1);
                }
                self.core.cv.notify_all();
                Err(Error::Connection(format!(
                    "failed to spawn worker thread: {error}"
                )))
            }
        }
    }

    fn lock_handles(&self) -> MutexGuard<'_, PoolHandles> {
        match self.handles.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                self.handles.clear_poison();
                poisoned.into_inner()
            }
        }
    }

    pub(crate) fn ensure_started(&self) -> Result<()> {
        let mut handles = self.lock_handles();
        if handles.flusher.is_none() {
            let name = format!("bunqueue-ack-{}", self.core.ctx.id);
            handles.flusher = Some(self.spawn_managed_thread(name, ack_flusher_loop)?);
        }
        let target = self.core.ctx.options.concurrency.max(1);
        while handles.workers.len() < target {
            let slot = handles.workers.len();
            let name = format!("bunqueue-pool-{}-{slot}", self.core.ctx.id);
            match self.spawn_managed_thread(name, pool_worker_loop) {
                Ok(handle) => handles.workers.push(handle),
                Err(Error::Closed) => return Err(Error::Closed),
                Err(error) if handles.workers.is_empty() => return Err(error),
                Err(_) => break,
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
        let mut handles = {
            let mut guard = self.lock_handles();
            let mut all = std::mem::take(&mut guard.workers);
            if let Some(flusher) = guard.flusher.take() {
                all.push(flusher);
            }
            all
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
        for handle in handles.drain(..) {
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
        let has_handles = {
            let guard = self.lock_handles();
            !guard.workers.is_empty() || guard.flusher.is_some()
        };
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
