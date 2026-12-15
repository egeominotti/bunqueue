use std::collections::HashSet;
use std::time::Duration;

use rmpv::Value;

use crate::wire::{Map, command, get, map, map_with_nil, value_as_u64};
use crate::worker_ack_batch::{FlushGuard, PendingAck};
use crate::worker_pool::PoolContext;
use crate::worker_runtime::jittered_duration;
use crate::worker_state::WorkerSync;
use crate::{Connection, Error, KeepJobs, Result};

const MAX_SETTLEMENT_RETRIES: usize = 5;
const TRANSIENT_BROKER_ERRORS: &[&str] = &[
    "postgresql operation queue is saturated",
    "postgresql queue manager is shutting down",
    "internal server error",
    "storage unavailable",
    "rate limit exceeded",
    "write lock acquisition timed out",
];

pub(crate) fn flush_batch(ctx: &PoolContext, guard: &mut FlushGuard<'_>) {
    if guard.remaining.is_empty() {
        return;
    }
    if guard.remaining.len() == 1 {
        flush_front_item(ctx, guard);
        return;
    }
    let batch_len = guard.remaining.len();
    let mut ids = Vec::with_capacity(batch_len);
    let mut tokens = Vec::with_capacity(batch_len);
    let mut results = Vec::with_capacity(batch_len);
    let mut has_remove_on_complete = false;
    for item in &guard.remaining {
        ids.push(Value::from(item.id.as_str()));
        tokens.push(Value::from(item.token.as_str()));
        results.push(item.result.clone());
        if item
            .remove_on_complete
            .as_ref()
            .is_some_and(KeepJobs::is_active)
        {
            has_remove_on_complete = true;
        }
    }
    let mut ackb_fields = map([
        ("ids", Value::Array(ids)),
        ("tokens", Value::Array(tokens)),
        ("results", Value::Array(results)),
    ]);
    if has_remove_on_complete {
        let policies = guard
            .remaining
            .iter()
            .map(|item| match &item.remove_on_complete {
                Some(policy) if policy.is_active() => policy.normalize().to_value(),
                _ => Value::Nil,
            })
            .collect();
        ackb_fields.push((Value::from("removeOnCompletes"), Value::Array(policies)));
    }
    let ackb = command("ACKB", ackb_fields);
    match settle_with_retry(&ctx.command_connection, &ctx.sync, ackb) {
        Ok(response) => {
            let parsed = ignored_ack_positions(&response, guard.remaining.make_contiguous());
            let batch = std::mem::take(&mut guard.remaining);
            match parsed {
                Ok(ignored) => {
                    let applied_count = ignored.iter().filter(|&&is_ignored| !is_ignored).count();
                    ctx.complete_ack_batch(batch, applied_count as u64, None);
                }
                Err(error) => ctx.complete_ack_batch(batch, 0, Some(error)),
            }
        }
        Err(error) => {
            if should_fallback_per_item(&error)
                && !ctx.sync.is_force_closing()
                && !ctx.command_connection.is_closed()
            {
                while !guard.remaining.is_empty() {
                    if ctx.sync.is_force_closing() {
                        let remaining = std::mem::take(&mut guard.remaining);
                        ctx.complete_ack_batch(remaining, 0, Some(Error::Closed));
                        break;
                    }
                    flush_front_item(ctx, guard);
                }
            } else {
                let batch = std::mem::take(&mut guard.remaining);
                ctx.complete_ack_batch(batch, 0, Some(error));
            }
        }
    }
}

fn flush_front_item(ctx: &PoolContext, guard: &mut FlushGuard<'_>) {
    let ack = {
        let Some(front) = guard.remaining.front_mut() else {
            return;
        };
        let result = std::mem::replace(&mut front.result, Value::Nil);
        let mut fields = map_with_nil([
            ("id", Value::from(front.id.as_str())),
            ("token", Value::from(front.token.as_str())),
            ("result", result),
        ]);
        if let Some(policy) = front.remove_on_complete.as_ref() {
            if policy.is_active() {
                fields.push((
                    Value::from("removeOnComplete"),
                    policy.normalize().to_value(),
                ));
            }
        }
        command("ACK", fields)
    };
    let outcome = settle_with_retry(&ctx.command_connection, &ctx.sync, ack);
    let Some(item) = guard.remaining.pop_front() else {
        return;
    };
    match outcome {
        Ok(response) => {
            let applied = terminal_outcome_applied(&response);
            ctx.complete_single_ack(item.delivery_id, item.tracker, applied, Ok(()));
        }
        Err(error) => {
            ctx.complete_single_ack(item.delivery_id, item.tracker, false, Err(error));
        }
    }
}

fn should_fallback_per_item(error: &Error) -> bool {
    match error {
        Error::Serialization(_) => true,
        Error::Command(msg) => {
            let lower = msg.to_ascii_lowercase();
            !lower.contains("not authenticated") && !lower.contains("authentication")
        }
        _ => false,
    }
}

pub(crate) fn ignored_ack_positions(response: &Map, batch: &[PendingAck]) -> Result<Vec<bool>> {
    let Some(data_val) = get(response, "data") else {
        return Ok(vec![false; batch.len()]);
    };
    if data_val.is_nil() {
        return Ok(vec![false; batch.len()]);
    }
    let data = data_val
        .as_map()
        .ok_or_else(|| Error::Command("invalid ACKB response data".into()))?;
    if data.is_empty() {
        return Ok(vec![false; batch.len()]);
    }
    let mut indices_val: Option<&Value> = None;
    let mut ids_val: Option<&Value> = None;
    for (key, value) in data {
        match key.as_str() {
            Some("ignoredIndices") if indices_val.is_none() => indices_val = Some(value),
            Some("ignoredIds") if ids_val.is_none() => ids_val = Some(value),
            _ => return Err(Error::Command("invalid ACKB response data".into())),
        }
    }
    let mut ignored = vec![false; batch.len()];
    if let Some(indices_val) = indices_val.filter(|v| !v.is_nil()) {
        let indices = indices_val
            .as_array()
            .ok_or_else(|| Error::Command("invalid ACKB ignoredIndices response".into()))?;
        let mut parsed = Vec::with_capacity(indices.len());
        for raw_idx in indices {
            let idx = value_as_u64(raw_idx)
                .and_then(|v| usize::try_from(v).ok())
                .filter(|&i| i < batch.len() && !ignored[i])
                .ok_or_else(|| Error::Command("invalid ACKB ignoredIndices response".into()))?;
            ignored[idx] = true;
            parsed.push(idx);
        }
        if let Some(ids_val) = ids_val.filter(|v| !v.is_nil()) {
            let ids = parse_string_ids(ids_val)?;
            if ids.len() != parsed.len() {
                return Err(Error::Command("mismatched ACKB ignored evidence".into()));
            }
            for (offset, &idx) in parsed.iter().enumerate() {
                if batch[idx].id != ids[offset] {
                    return Err(Error::Command("mismatched ACKB ignored evidence".into()));
                }
            }
        }
        return Ok(ignored);
    }
    if let Some(ids_val) = ids_val.filter(|v| !v.is_nil()) {
        let ids = parse_string_ids(ids_val)?;
        let mut seen = HashSet::with_capacity(ids.len());
        for id in ids {
            if !seen.insert(id) {
                return Err(Error::Command("invalid ACKB ignoredIds response".into()));
            }
            let mut matched: Option<usize> = None;
            for (i, item) in batch.iter().enumerate() {
                if item.id == id {
                    if matched.is_some() {
                        return Err(Error::Command(
                            "invalid ACKB ignoredIndices response".into(),
                        ));
                    }
                    matched = Some(i);
                }
            }
            let pos =
                matched.ok_or_else(|| Error::Command("mismatched ACKB ignored evidence".into()))?;
            ignored[pos] = true;
        }
        return Ok(ignored);
    }
    Err(Error::Command("invalid ACKB response data".into()))
}

fn parse_string_ids(value: &Value) -> Result<Vec<&str>> {
    let items = value
        .as_array()
        .ok_or_else(|| Error::Command("invalid ACKB ignoredIds response".into()))?;
    let mut out = Vec::with_capacity(items.len());
    for raw in items {
        let id = raw
            .as_str()
            .ok_or_else(|| Error::Command("invalid ACKB ignoredIds response".into()))?;
        out.push(id);
    }
    Ok(out)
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
