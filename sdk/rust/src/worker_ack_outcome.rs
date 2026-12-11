use std::collections::HashSet;

use rmpv::Value;

use crate::wire::{Map, command, get, map, map_with_nil, value_as_u64};
use crate::worker_ack_batch::PendingAck;
use crate::worker_outcome::{settle_with_retry, terminal_outcome_applied};
use crate::worker_pool::PoolContext;
use crate::{Error, KeepJobs, Result};

pub(crate) fn flush_batch(ctx: &PoolContext, mut batch: Vec<PendingAck>) {
    if batch.len() == 1 {
        let item = batch.pop().expect("single item");
        flush_single_item(ctx, item);
        return;
    }
    let delivery_ids: Vec<u64> = batch.iter().map(|item| item.delivery_id).collect();
    let mut ids = Vec::with_capacity(batch.len());
    let mut tokens = Vec::with_capacity(batch.len());
    let mut results = Vec::with_capacity(batch.len());
    let mut has_remove_on_complete = false;
    for item in &batch {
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
        let policies = batch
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
            let parsed = ignored_ack_positions(&response, &batch);
            ctx.sync.remove_active_leases(&delivery_ids);
            match parsed {
                Ok(ignored) => {
                    for (item, is_ignored) in batch.into_iter().zip(ignored) {
                        if !is_ignored {
                            ctx.stats.record_processed();
                        }
                        item.waiter.resolve(Ok(()));
                    }
                }
                Err(error) => resolve_batch_error(batch, error),
            }
        }
        Err(error) => {
            if should_fallback_per_item(&error)
                && !ctx.sync.is_force_closing()
                && !ctx.command_connection.is_closed()
            {
                for item in batch {
                    if ctx.sync.is_force_closing() {
                        ctx.sync.remove_active_lease(item.delivery_id);
                        item.waiter.resolve(Err(Error::Closed));
                        continue;
                    }
                    flush_single_item(ctx, item);
                }
            } else {
                ctx.sync.remove_active_leases(&delivery_ids);
                resolve_batch_error(batch, error);
            }
        }
    }
}

fn flush_single_item(ctx: &PoolContext, item: PendingAck) {
    let mut fields = map_with_nil([
        ("id", Value::from(item.id)),
        ("token", Value::from(item.token)),
        ("result", item.result),
    ]);
    if let Some(policy) = item.remove_on_complete.as_ref() {
        if policy.is_active() {
            fields.push((
                Value::from("removeOnComplete"),
                policy.normalize().to_value(),
            ));
        }
    }
    let ack = command("ACK", fields);
    let outcome = settle_with_retry(&ctx.command_connection, &ctx.sync, ack);
    ctx.sync.remove_active_lease(item.delivery_id);
    match outcome {
        Ok(response) => {
            if terminal_outcome_applied(&response) {
                ctx.stats.record_processed();
            }
            item.waiter.resolve(Ok(()));
        }
        Err(error) => item.waiter.resolve(Err(error)),
    }
}

fn resolve_batch_error(mut batch: Vec<PendingAck>, error: Error) {
    let Some(last) = batch.pop() else {
        return;
    };
    for item in batch {
        item.waiter.resolve(Err(error.duplicate()));
    }
    last.waiter.resolve(Err(error));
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
