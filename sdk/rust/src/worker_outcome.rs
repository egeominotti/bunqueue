use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use rmpv::Value;

use crate::wire::{Map, as_map, command, get, id_string, map, value_as_i64};
use crate::worker::Worker;
use crate::worker_ack_batch::PendingAck;
#[cfg(test)]
pub(crate) use crate::worker_ack_outcome::is_transient_settlement_error;
use crate::worker_ack_outcome::{settle_with_retry, terminal_outcome_applied};
use crate::worker_backoff::{CustomBackoffOutcome, maybe_resolve_custom_backoff, panic_message};
use crate::worker_lifecycle::WorkerHeartbeatGuard;
use crate::worker_pool::{BatchTracker, PoolCore, ReservedDelivery};
use crate::{Error, Job, KeepJobs, ProcessError, Result};

pub(crate) enum DeliveryDisposition {
    HandedToAckBatcher,
    Settled(Result<()>),
}

/// Pre-validates and moves every job snapshot and non-empty lease token without cloning `raw`.
pub(crate) fn extract_pulled_batch(response: Map) -> Result<Vec<(Map, String)>> {
    let mut jobs_val = None;
    let mut tokens_val = None;
    for (key, value) in response {
        match key.as_str() {
            Some("jobs") => jobs_val = Some(value),
            Some("tokens") => tokens_val = Some(value),
            _ => {}
        }
    }
    let jobs = match jobs_val {
        None | Some(Value::Nil) => return Ok(Vec::new()),
        Some(Value::Array(items)) => items,
        Some(_) => return Err(Error::Serialization("PULLB jobs must be an array".into())),
    };
    if jobs.is_empty() {
        return Ok(Vec::new());
    }
    let tokens = match tokens_val {
        Some(Value::Array(items)) => items,
        _ => {
            return Err(Error::Serialization(
                "PULLB tokens missing or not an array".into(),
            ));
        }
    };
    if tokens.len() < jobs.len() {
        return Err(Error::Serialization(format!(
            "PULLB returned {} jobs but only {} tokens",
            jobs.len(),
            tokens.len()
        )));
    }
    let mut batch = Vec::with_capacity(jobs.len());
    for (index, (raw, raw_token)) in jobs.into_iter().zip(tokens).enumerate() {
        let raw_map = as_map(raw)?;
        let token = match raw_token {
            Value::String(utf8) => utf8
                .into_str()
                .filter(|token| !token.is_empty())
                .ok_or_else(|| {
                    Error::Serialization(format!(
                        "PULLB token at index {index} must be a non-empty string"
                    ))
                })?,
            _ => {
                return Err(Error::Serialization(format!(
                    "PULLB token at index {index} must be a non-empty string"
                )));
            }
        };
        batch.push((raw_map, token));
    }
    Ok(batch)
}

pub(crate) fn dispatch_pulled_batch<F>(
    worker: &Worker,
    batch: Vec<(Map, String)>,
    start_hb: F,
) -> Result<usize>
where
    F: FnOnce(&Worker) -> Result<Option<WorkerHeartbeatGuard>>,
{
    let _batch_hb = match start_hb(worker) {
        Ok(guard) => guard,
        Err(error) => {
            let reason = error.to_string();
            fail_unspawned_batch(worker, batch, &reason);
            return Err(error);
        }
    };
    if let Err(error) = worker.pool.ensure_started() {
        let reason = error.to_string();
        fail_unspawned_batch(worker, batch, &reason);
        return Err(error);
    }
    worker.pool.submit_and_wait(batch)
}

pub(crate) fn process_reserved_delivery(
    core: &PoolCore,
    delivery: ReservedDelivery,
    tracker: &mut Option<Arc<BatchTracker>>,
) -> DeliveryDisposition {
    let ctx = &core.ctx;
    let active = ctx.stats.enter_active();
    let ReservedDelivery {
        delivery_id,
        raw,
        token,
        lease_handle,
        transitioned,
    } = delivery;
    let id = get(&raw, "id").and_then(id_string).unwrap_or_default();
    let limit = get(&raw, "stackTraceLimit")
        .and_then(value_as_i64)
        .unwrap_or(10)
        .max(1) as usize;
    let job = Job::new_active(
        raw,
        ctx.command_connection.clone(),
        token.clone(),
        lease_handle,
    );
    let strategy_job = if ctx.options.backoff_strategy.is_some() {
        Some(job.clone())
    } else {
        None
    };

    match catch_unwind(AssertUnwindSafe(|| (ctx.processor)(job))) {
        Ok(Ok(value)) => {
            if transitioned.load(Ordering::Acquire) {
                core.ack_batcher.release_non_ack_producer();
                return DeliveryDisposition::Settled(Ok(()));
            }
            let remove_on_complete = ctx
                .options
                .remove_on_complete
                .as_ref()
                .map(KeepJobs::normalize)
                .filter(KeepJobs::is_active);
            active.defuse();
            core.ack_batcher.submit_ack(
                ctx,
                PendingAck {
                    delivery_id,
                    id,
                    token,
                    result: value,
                    remove_on_complete,
                    queued_at: Instant::now(),
                    tracker: tracker.take(),
                },
            );
            DeliveryDisposition::HandedToAckBatcher
        }
        Ok(Err(error)) => {
            core.ack_batcher.release_non_ack_producer();
            if transitioned.load(Ordering::Acquire) {
                return DeliveryDisposition::Settled(Ok(()));
            }
            let backoff_outcome = maybe_resolve_custom_backoff(
                ctx.options.backoff_strategy.as_ref(),
                strategy_job.as_ref(),
                &error,
                ctx.options.connection.telemetry.as_ref(),
            );
            let fail = build_fail_command(
                id,
                token,
                &error,
                limit,
                ctx.options.remove_on_fail.as_ref(),
                backoff_outcome,
            );
            let outcome = settle_with_retry(&ctx.command_connection, &ctx.sync, fail);
            ctx.sync.remove_active_lease(delivery_id);
            DeliveryDisposition::Settled(outcome.map(|response| {
                if terminal_outcome_applied(&response) {
                    ctx.stats.record_failed();
                }
            }))
        }
        Err(payload) => {
            core.ack_batcher.release_non_ack_producer();
            let message = panic_message(payload);
            if !transitioned.load(Ordering::Acquire) {
                let panic_error = ProcessError::retryable(format!("processor panicked: {message}"));
                let fail = build_fail_command(
                    id,
                    token,
                    &panic_error,
                    limit,
                    ctx.options.remove_on_fail.as_ref(),
                    CustomBackoffOutcome::default(),
                );
                if let Ok(response) = settle_with_retry(&ctx.command_connection, &ctx.sync, fail) {
                    if terminal_outcome_applied(&response) {
                        ctx.stats.record_failed();
                    }
                }
            }
            ctx.sync.remove_active_lease(delivery_id);
            DeliveryDisposition::Settled(Err(Error::Command(format!(
                "processor panicked: {message}"
            ))))
        }
    }
}

pub(crate) fn fail_unspawned_batch<I>(worker: &Worker, batch: I, reason: &str)
where
    I: IntoIterator<Item = (Map, String)>,
{
    for (raw, token) in batch {
        let id = get(&raw, "id").and_then(id_string).unwrap_or_default();
        if id.is_empty() {
            continue;
        }
        let error = ProcessError::retryable(reason);
        let fail = build_fail_command(
            id,
            token,
            &error,
            10,
            worker.options.remove_on_fail.as_ref(),
            CustomBackoffOutcome::default(),
        );
        if let Ok(response) = settle_with_retry(&worker.command_connection, &worker.sync, fail) {
            if terminal_outcome_applied(&response) {
                worker.stats.record_failed();
            }
        }
    }
}

fn build_fail_command(
    id: String,
    token: String,
    error: &ProcessError,
    limit: usize,
    remove_on_fail: Option<&KeepJobs>,
    backoff_outcome: CustomBackoffOutcome,
) -> Map {
    let unrecoverable = error.is_unrecoverable() || backoff_outcome.unrecoverable;
    let mut fields = map([
        ("id", Value::from(id)),
        ("token", Value::from(token)),
        ("error", Value::from(error.message())),
        (
            "stack",
            Value::Array(error.stack(limit).into_iter().map(Value::from).collect()),
        ),
        ("unrecoverable", Value::from(unrecoverable)),
    ]);
    if !unrecoverable {
        if let Some(delay) = backoff_outcome.retry_delay {
            fields.push((Value::from("retryDelay"), Value::from(delay)));
        }
    }
    if let Some(policy) = remove_on_fail {
        if policy.is_active() {
            fields.push((Value::from("removeOnFail"), policy.normalize().to_value()));
        }
    }
    command("FAIL", fields)
}
