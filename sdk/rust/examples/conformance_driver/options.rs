use bunqueue_client::{Backoff, Deduplication, JobOptions, KeepJobs, json_to_value};
use serde_json::Value as Json;

pub fn parse_keep_jobs(value: &Json, field: &str) -> bunqueue_client::Result<Option<KeepJobs>> {
    if value.is_null() {
        return Ok(None);
    }
    let policy: KeepJobs = serde_json::from_value(value.clone()).map_err(|error| {
        bunqueue_client::Error::Command(format!(
            "{field} must be a boolean, integer >= -1, or {{ age?, count?, limit? }} object ({error})"
        ))
    })?;
    Ok(Some(policy))
}

pub fn parse(value: &Json) -> bunqueue_client::Result<JobOptions> {
    let backoff = if let Some(ms) = value["backoff"].as_i64() {
        Some(Backoff::Milliseconds(ms))
    } else if let Some(obj) = value["backoff"].as_object() {
        let kind = obj
            .get("type")
            .and_then(Json::as_str)
            .unwrap_or("exponential")
            .to_owned();
        let delay = match obj.get("delay") {
            None | Some(Json::Null) => None,
            Some(raw) => match raw.as_i64() {
                Some(ms) => Some(ms),
                None => {
                    return Err(bunqueue_client::Error::Command(
                        "backoff.delay must be a non-negative integer".into(),
                    ));
                }
            },
        };
        let max_delay = match obj.get("maxDelay") {
            None | Some(Json::Null) => None,
            Some(raw) => match raw.as_i64() {
                Some(ms) => Some(ms),
                None => {
                    return Err(bunqueue_client::Error::Command(
                        "backoff.maxDelay must be a non-negative integer".into(),
                    ));
                }
            },
        };
        let jitter = match obj.get("jitter") {
            None | Some(Json::Null) => None,
            Some(raw) => match raw.as_f64() {
                Some(fraction) => Some(fraction),
                None => {
                    return Err(bunqueue_client::Error::Command(
                        "backoff.jitter must be a finite number between 0 and 1".into(),
                    ));
                }
            },
        };
        if jitter.is_some() || delay.is_none() {
            Some(Backoff::Custom {
                kind,
                delay,
                max_delay,
                jitter,
            })
        } else {
            Some(Backoff::Strategy {
                kind,
                delay: delay.unwrap_or(1_000),
                max_delay,
            })
        }
    } else {
        None
    };

    let deduplication = value["deduplication"].as_object().map(|obj| Deduplication {
        id: obj
            .get("id")
            .and_then(Json::as_str)
            .unwrap_or_default()
            .to_owned(),
        ttl: obj.get("ttl").and_then(Json::as_i64),
        extend: obj.get("extend").and_then(Json::as_bool),
        replace: obj.get("replace").and_then(Json::as_bool),
    });

    let weight = match &value["weight"] {
        Json::Null => None,
        Json::Number(number) => match number.as_u64() {
            Some(weight) => Some(weight),
            None => {
                return Err(bunqueue_client::Error::Command(
                    "weight must be a positive safe integer".into(),
                ));
            }
        },
        _ => {
            return Err(bunqueue_client::Error::Command(
                "weight must be a positive safe integer".into(),
            ));
        }
    };

    let remove_on_complete_policy =
        parse_keep_jobs(&value["removeOnComplete"], "removeOnComplete")?;
    let remove_on_fail_policy = parse_keep_jobs(&value["removeOnFail"], "removeOnFail")?;

    Ok(JobOptions {
        priority: value["priority"].as_i64(),
        delay: value["delay"].as_i64(),
        attempts: value["attempts"].as_i64(),
        backoff,
        ttl: value["ttl"].as_i64(),
        timeout: value["timeout"].as_i64(),
        job_id: value["jobId"].as_str().map(str::to_owned),
        unique_key: value["uniqueKey"].as_str().map(str::to_owned),
        deduplication,
        depends_on: string_vec(&value["dependsOn"]),
        parent_id: value["parentId"].as_str().map(str::to_owned),
        children_ids: string_vec(&value["childrenIds"]),
        tags: string_vec(&value["tags"]),
        group_id: value["groupId"].as_str().map(str::to_owned),
        group_max_size: value["groupMaxSize"].as_u64(),
        lifo: value["lifo"].as_bool(),
        remove_on_complete: None,
        remove_on_fail: None,
        remove_on_complete_policy,
        remove_on_fail_policy,
        stall_timeout: value["stallTimeout"].as_i64(),
        durable: value["durable"].as_bool(),
        repeat: (!value["repeat"].is_null()).then(|| json_to_value(value["repeat"].clone())),
        debounce_id: value["debounceId"].as_str().map(str::to_owned),
        debounce_ttl: value["debounceTtl"].as_i64(),
        stack_trace_limit: value["stackTraceLimit"].as_i64(),
        keep_logs: value["keepLogs"].as_i64(),
        size_limit: value["sizeLimit"].as_i64(),
        timestamp: value["timestamp"].as_i64(),
        fail_parent_on_failure: value["failParentOnFailure"].as_bool(),
        remove_dependency_on_failure: value["removeDependencyOnFailure"].as_bool(),
        ignore_dependency_on_failure: value["ignoreDependencyOnFailure"].as_bool(),
        continue_parent_on_failure: value["continueParentOnFailure"].as_bool(),
        weight,
    })
}

fn string_vec(value: &Json) -> Vec<String> {
    value
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(Json::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}
