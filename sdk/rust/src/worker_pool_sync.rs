use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Condvar, Mutex};

use crate::wire::Map;
use crate::worker::{Processor, WorkerOptions};
use crate::worker_runtime::{ActiveLeaseHandle, WorkerStats};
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
        let mut guard = match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        if guard.1.is_none() {
            if let Err(error) = outcome {
                guard.1 = Some(error);
            }
        }
        guard.0 = guard.0.saturating_sub(1);
        if guard.0 == 0 {
            self.cv.notify_all();
        }
    }

    pub(crate) fn wait(&self) -> Result<()> {
        let mut guard = match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        while guard.0 > 0 {
            guard = match self.cv.wait(guard) {
                Ok(next) => next,
                Err(poisoned) => poisoned.into_inner(),
            };
        }
        guard.1.take().map_or(Ok(()), Err)
    }
}
