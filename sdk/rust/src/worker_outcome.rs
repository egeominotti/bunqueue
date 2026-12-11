use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::Ordering;
use std::time::Duration;

use rmpv::Value;

use crate::wire::{Map, as_map, command, get, id_string, map, value_as_i64};
use crate::worker::Worker;
use crate::worker_backoff::{CustomBackoffOutcome, maybe_resolve_custom_backoff, panic_message};
use crate::worker_lifecycle::WorkerHeartbeatGuard;
use crate::worker_pool::{PoolCore, ReservedDelivery};
use crate::worker_runtime::{ProcessorThreadGuard, jittered_duration};
use crate::worker_state::WorkerSync;
use crate::{Connection, Error, Job, KeepJobs, ProcessError, Result};

const MAX_SETTLEMENT_RETRIES: usize = 5;
const TRANSIENT_BROKER_ERRORS: &[&str] = &[
    "postgresql operation queue is saturated",
    "postgresql queue manager is shutting down",
    "internal server error",
    "storage unavailable",
    "rate limit exceeded",
    "write lock acquisition timed out",
];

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

pub(crate) fn process_reserved_delivery(core: &PoolCore, delivery: ReservedDelivery) -> Result<()> {
    let ctx = &core.ctx;
    let _active = ctx.stats.enter_active();
    let _proc_thread = ProcessorThreadGuard::enter(&ctx.sync);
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
                return Ok(());
            }
            core.ack_batcher
                .settle_ack(ctx, delivery_id, id, token, value)
        }
        Ok(Err(error)) => {
            core.ack_batcher.release_non_ack_producer();
            if transitioned.load(Ordering::Acquire) {
                return Ok(());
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
            outcome.map(|response| {
                if terminal_outcome_applied(&response) {
                    ctx.stats.record_failed();
                }
            })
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
            Err(Error::Command(format!("processor panicked: {message}")))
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

pub(crate) fn settle_with_retry(
    connection: &Connection,
    sync: &WorkerSync,
    cmd: Map,
) -> Result<Map> {
    let mut backoff = Duration::from_millis(50);
    for attempt in 0..=MAX_SETTLEMENT_RETRIES {
        match connection.call(cmd.clone()) {
            Ok(response) => return Ok(response),
            Err(error) => {
                if attempt == MAX_SETTLEMENT_RETRIES || !is_transient_settlement_error(&error) {
                    return Err(error);
                }
                let delay = jittered_duration(backoff);
                if sync.wait_until_closing(delay) || connection.is_closed() {
                    return Err(Error::Closed);
                }
                backoff = (backoff * 2).min(Duration::from_millis(500));
            }
        }
    }
    Err(Error::Connection("settlement retries exhausted".into()))
}

pub(crate) fn is_transient_settlement_error(error: &Error) -> bool {
    match error {
        Error::Connection(_) | Error::Timeout(_) => true,
        Error::Command(message) => {
            let lower = message.to_ascii_lowercase();
            TRANSIENT_BROKER_ERRORS
                .iter()
                .any(|pattern| lower.contains(pattern))
        }
        Error::Auth(_) | Error::Serialization(_) | Error::Closed => false,
    }
}

pub(crate) fn terminal_outcome_applied(response: &Map) -> bool {
    get(response, "data")
        .and_then(Value::as_map)
        .and_then(|data| get(data, "applied"))
        .and_then(Value::as_bool)
        != Some(false)
}
