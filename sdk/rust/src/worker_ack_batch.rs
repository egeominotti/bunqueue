use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::worker_ack_outcome::flush_batch;
use crate::worker_pool::PoolContext;
use crate::{Error, KeepJobs, Result};

const MAX_ACK_BATCH_SIZE: usize = 1_000;
const ACK_COALESCE_WINDOW: Duration = Duration::from_micros(250);

pub(crate) struct AckWaiter {
    done: AtomicBool,
    outcome: Mutex<Option<Result<()>>>,
}

impl AckWaiter {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            done: AtomicBool::new(false),
            outcome: Mutex::new(None),
        })
    }

    pub(crate) fn resolve(&self, outcome: Result<()>) {
        match self.outcome.lock() {
            Ok(mut slot) => *slot = Some(outcome),
            Err(poisoned) => *poisoned.into_inner() = Some(outcome),
        }
        self.done.store(true, Ordering::Release);
    }

    pub(crate) fn is_done(&self) -> bool {
        self.done.load(Ordering::Acquire)
    }

    pub(crate) fn take(&self) -> Result<()> {
        let mut guard = match self.outcome.lock() {
            Ok(slot) => slot,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.take().unwrap_or(Ok(()))
    }
}

pub(crate) struct PendingAck {
    pub(crate) delivery_id: u64,
    pub(crate) id: String,
    pub(crate) token: String,
    pub(crate) result: Value,
    pub(crate) remove_on_complete: Option<KeepJobs>,
    pub(crate) queued_at: Instant,
    pub(crate) waiter: Arc<AckWaiter>,
}

struct AckBatchState {
    pending_producers: usize,
    queue: VecDeque<PendingAck>,
    flushing: bool,
    timer_armed: bool,
    timer_epoch: u64,
    force_closing: bool,
}

pub(crate) struct FlushLeaderGuard<'a> {
    batcher: &'a AckBatcher,
    ctx: &'a PoolContext,
    drained: Vec<(u64, Arc<AckWaiter>)>,
}

impl<'a> FlushLeaderGuard<'a> {
    fn enter(
        batcher: &'a AckBatcher,
        ctx: &'a PoolContext,
        guard: &mut AckBatchState,
        batch: &[PendingAck],
    ) -> Self {
        let drained = batch
            .iter()
            .map(|item| (item.delivery_id, item.waiter.clone()))
            .collect();
        guard.flushing = true;
        guard.timer_armed = false;
        guard.timer_epoch = guard.timer_epoch.wrapping_add(1);
        Self {
            batcher,
            ctx,
            drained,
        }
    }

    #[cfg(test)]
    pub(crate) fn enter_for_unwind(
        batcher: &'a AckBatcher,
        ctx: &'a PoolContext,
        batch: &[PendingAck],
    ) -> Self {
        let mut guard = batcher.lock_state();
        Self::enter(batcher, ctx, &mut guard, batch)
    }
}

impl Drop for FlushLeaderGuard<'_> {
    fn drop(&mut self) {
        let mut unresolved = Vec::new();
        for (delivery_id, waiter) in &self.drained {
            if !waiter.is_done() {
                unresolved.push(*delivery_id);
                waiter.resolve(Err(Error::Connection(
                    "ACK batch flush terminated unexpectedly".into(),
                )));
            }
        }
        if !unresolved.is_empty() {
            self.ctx.sync.remove_active_leases(&unresolved);
        }
        let mut guard = self.batcher.lock_state();
        guard.flushing = false;
        guard.timer_armed = false;
        guard.timer_epoch = guard.timer_epoch.wrapping_add(1);
        self.batcher.cv.notify_all();
    }
}

/// Leader-Follower `ACK` / `ACKB` dynamic-frontier batcher.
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
                timer_armed: false,
                timer_epoch: 0,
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
        let mut guard = self.lock_state();
        guard.pending_producers = guard.pending_producers.saturating_sub(1);
        if guard.pending_producers == 0 && !guard.flushing && !guard.queue.is_empty() {
            self.cv.notify_one();
        }
    }

    pub(crate) fn signal_force_close(&self) {
        let mut guard = self.lock_state();
        guard.force_closing = true;
        self.cv.notify_all();
    }

    pub(crate) fn settle_ack(
        &self,
        ctx: &PoolContext,
        delivery_id: u64,
        id: String,
        token: String,
        result: Value,
    ) -> Result<()> {
        let waiter = AckWaiter::new();
        let mut guard = self.lock_state();
        guard.pending_producers = guard.pending_producers.saturating_sub(1);
        if guard.force_closing {
            drop(guard);
            return Err(Error::Closed);
        }
        let remove_on_complete = ctx
            .options
            .remove_on_complete
            .as_ref()
            .map(KeepJobs::normalize)
            .filter(KeepJobs::is_active);
        guard.queue.push_back(PendingAck {
            delivery_id,
            id,
            token,
            result,
            remove_on_complete,
            queued_at: Instant::now(),
            waiter: waiter.clone(),
        });

        let max_batch = ctx
            .options
            .batch_size
            .max(ctx.options.concurrency)
            .clamp(1, MAX_ACK_BATCH_SIZE);
        loop {
            if waiter.done.load(Ordering::Acquire) {
                drop(guard);
                return waiter.take();
            }
            if !guard.flushing && !guard.queue.is_empty() {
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
                    let batch: Vec<PendingAck> = guard.queue.drain(..take).collect();
                    let leader = FlushLeaderGuard::enter(self, ctx, &mut guard, &batch);
                    drop(guard);
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        let _leader = leader;
                        flush_batch(ctx, batch);
                    }));
                    guard = self.lock_state();
                    continue;
                }
                if !guard.timer_armed {
                    guard.timer_armed = true;
                    let my_epoch = guard.timer_epoch;
                    guard = self.wait_timeout(guard, remaining);
                    if guard.timer_epoch == my_epoch {
                        guard.timer_armed = false;
                    }
                } else {
                    guard = self.wait(guard);
                }
            } else {
                guard = self.wait(guard);
            }
        }
    }
}
