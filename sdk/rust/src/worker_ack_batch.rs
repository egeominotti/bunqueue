use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::worker_ack_outcome::flush_batch;
use crate::worker_pool::{BatchTracker, PoolContext};
use crate::{Error, KeepJobs};

const MAX_ACK_BATCH_SIZE: usize = 1_000;
const ACK_COALESCE_WINDOW: Duration = Duration::from_millis(1);

pub(crate) struct PendingAck {
    pub(crate) delivery_id: u64,
    pub(crate) id: String,
    pub(crate) token: String,
    pub(crate) result: Value,
    pub(crate) remove_on_complete: Option<KeepJobs>,
    pub(crate) queued_at: Instant,
    pub(crate) tracker: Option<Arc<BatchTracker>>,
}

struct AckBatchState {
    pending_producers: usize,
    queue: VecDeque<PendingAck>,
    flushing: bool,
    flusher_waiting: bool,
    force_closing: bool,
}

pub(crate) struct FlushGuard<'a> {
    batcher: &'a AckBatcher,
    ctx: &'a PoolContext,
    pub(crate) remaining: VecDeque<PendingAck>,
}

impl<'a> FlushGuard<'a> {
    fn enter(
        batcher: &'a AckBatcher,
        ctx: &'a PoolContext,
        guard: &mut AckBatchState,
        remaining: VecDeque<PendingAck>,
    ) -> Self {
        guard.flushing = true;
        Self {
            batcher,
            ctx,
            remaining,
        }
    }

    #[cfg(test)]
    pub(crate) fn enter_for_unwind(
        batcher: &'a AckBatcher,
        ctx: &'a PoolContext,
        remaining: VecDeque<PendingAck>,
    ) -> Self {
        let mut guard = batcher.lock_state();
        Self::enter(batcher, ctx, &mut guard, remaining)
    }
}

impl Drop for FlushGuard<'_> {
    fn drop(&mut self) {
        if !self.remaining.is_empty() {
            let remaining = std::mem::take(&mut self.remaining);
            self.ctx.complete_ack_batch(
                remaining,
                0,
                Some(Error::Connection(
                    "ACK batch flush terminated unexpectedly".into(),
                )),
            );
        }
        let should_notify = {
            let mut guard = self.batcher.lock_state();
            guard.flushing = false;
            guard.flusher_waiting
        };
        if should_notify {
            self.batcher.cv.notify_all();
        }
    }
}

/// Non-blocking dynamic-frontier `ACK` / `ACKB` batcher drained by a dedicated flusher thread.
/// Single ready item flushes immediately as `"ACK"`; `>= 2` items coalesce as `"ACKB"`.
pub(crate) struct AckBatcher {
    state: Mutex<AckBatchState>,
    cv: Condvar,
}

impl AckBatcher {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(AckBatchState {
                pending_producers: 0,
                queue: VecDeque::new(),
                flushing: false,
                flusher_waiting: false,
                force_closing: false,
            }),
            cv: Condvar::new(),
        }
    }

    fn lock_state(&self) -> MutexGuard<'_, AckBatchState> {
        match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                self.state.clear_poison();
                poisoned.into_inner()
            }
        }
    }

    fn wait<'a>(&self, guard: MutexGuard<'a, AckBatchState>) -> MutexGuard<'a, AckBatchState> {
        match self.cv.wait(guard) {
            Ok(next) => next,
            Err(poisoned) => {
                self.state.clear_poison();
                poisoned.into_inner()
            }
        }
    }

    fn wait_timeout<'a>(
        &self,
        guard: MutexGuard<'a, AckBatchState>,
        timeout: Duration,
    ) -> MutexGuard<'a, AckBatchState> {
        match self.cv.wait_timeout(guard, timeout) {
            Ok((next, _)) => next,
            Err(poisoned) => {
                self.state.clear_poison();
                poisoned.into_inner().0
            }
        }
    }

    pub(crate) fn add_producers(&self, count: usize) {
        let mut guard = self.lock_state();
        guard.pending_producers += count;
    }

    pub(crate) fn release_non_ack_producer(&self) {
        let should_wake = {
            let mut guard = self.lock_state();
            guard.pending_producers = guard.pending_producers.saturating_sub(1);
            guard.flusher_waiting && guard.pending_producers == 0 && !guard.queue.is_empty()
        };
        if should_wake {
            self.cv.notify_one();
        }
    }

    pub(crate) fn submit_ack(&self, ctx: &PoolContext, item: PendingAck) {
        let max_batch = max_ack_batch_size(ctx);
        let should_wake = {
            let mut guard = self.lock_state();
            guard.pending_producers = guard.pending_producers.saturating_sub(1);
            if guard.force_closing {
                drop(guard);
                ctx.complete_single_ack(item.delivery_id, item.tracker, false, Err(Error::Closed));
                return;
            }
            let was_empty = guard.queue.is_empty();
            guard.queue.push_back(item);
            guard.flusher_waiting
                && (was_empty || guard.pending_producers == 0 || guard.queue.len() >= max_batch)
        };
        if should_wake {
            self.cv.notify_one();
        }
    }

    pub(crate) fn signal_force_close(&self, ctx: &PoolContext) {
        let drained = {
            let mut guard = self.lock_state();
            guard.force_closing = true;
            std::mem::take(&mut guard.queue)
        };
        self.cv.notify_all();
        if !drained.is_empty() {
            ctx.complete_ack_batch(drained, 0, Some(Error::Closed));
        }
    }

    pub(crate) fn run_flusher_loop(&self, ctx: &PoolContext) {
        let max_batch = max_ack_batch_size(ctx);
        let mut guard = self.lock_state();
        loop {
            if guard.force_closing && guard.queue.is_empty() {
                break;
            }
            if guard.queue.is_empty() || guard.flushing {
                guard.flusher_waiting = true;
                guard = self.wait(guard);
                guard.flusher_waiting = false;
                continue;
            }
            let frontier_reached = guard.pending_producers == 0 || guard.force_closing;
            let batch_full = guard.queue.len() >= max_batch;
            let remaining = guard
                .queue
                .front()
                .map(|front| {
                    (front.queued_at + ACK_COALESCE_WINDOW)
                        .saturating_duration_since(Instant::now())
                })
                .unwrap_or(Duration::ZERO);
            if frontier_reached || batch_full || remaining.is_zero() {
                let take = guard.queue.len().min(max_batch);
                let batch: VecDeque<PendingAck> = guard.queue.drain(..take).collect();
                let flush_guard = FlushGuard::enter(self, ctx, &mut guard, batch);
                drop(guard);
                let _ = catch_unwind(AssertUnwindSafe(move || {
                    let mut flush_guard = flush_guard;
                    flush_batch(ctx, &mut flush_guard);
                }));
                guard = self.lock_state();
                continue;
            }
            guard.flusher_waiting = true;
            guard = self.wait_timeout(guard, remaining);
            guard.flusher_waiting = false;
        }
    }
}

fn max_ack_batch_size(ctx: &PoolContext) -> usize {
    ctx.options
        .batch_size
        .max(ctx.options.concurrency)
        .clamp(1, MAX_ACK_BATCH_SIZE)
}
