use rmpv::Value;

use crate::wire::{MAX_SAFE_INT, Map, map};
use crate::{Error, KeepJobs, Result};

#[derive(Clone, Debug)]
pub enum Backoff {
    Milliseconds(i64),
    Strategy {
        kind: String,
        delay: i64,
        max_delay: Option<i64>,
    },
}

impl Backoff {
    pub(crate) fn to_value(&self) -> Value {
        match self {
            Self::Milliseconds(delay) => Value::from(*delay),
            Self::Strategy {
                kind,
                delay,
                max_delay,
            } => Value::Map(map([
                ("type", Value::from(kind.clone())),
                ("delay", Value::from(*delay)),
                ("maxDelay", max_delay.map(Value::from).unwrap_or(Value::Nil)),
            ])),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Deduplication {
    pub id: String,
    pub ttl: Option<i64>,
    pub extend: Option<bool>,
    pub replace: Option<bool>,
}

/// Per-job options. Static fields make silently ignored options impossible.
#[derive(Clone, Debug, Default)]
pub struct JobOptions {
    pub priority: Option<i64>,
    pub delay: Option<i64>,
    pub attempts: Option<i64>,
    pub backoff: Option<Backoff>,
    pub ttl: Option<i64>,
    pub timeout: Option<i64>,
    pub job_id: Option<String>,
    pub unique_key: Option<String>,
    pub deduplication: Option<Deduplication>,
    pub depends_on: Vec<String>,
    pub parent_id: Option<String>,
    pub children_ids: Vec<String>,
    pub tags: Vec<String>,
    pub group_id: Option<String>,
    pub group_max_size: Option<u64>,
    pub lifo: Option<bool>,
    pub remove_on_complete: Option<bool>,
    pub remove_on_fail: Option<bool>,
    pub remove_on_complete_policy: Option<KeepJobs>,
    pub remove_on_fail_policy: Option<KeepJobs>,
    pub stall_timeout: Option<i64>,
    pub durable: Option<bool>,
    pub repeat: Option<Value>,
    pub debounce_id: Option<String>,
    pub debounce_ttl: Option<i64>,
    pub stack_trace_limit: Option<i64>,
    pub keep_logs: Option<i64>,
    pub size_limit: Option<i64>,
    pub timestamp: Option<i64>,
    pub fail_parent_on_failure: Option<bool>,
    pub remove_dependency_on_failure: Option<bool>,
    pub ignore_dependency_on_failure: Option<bool>,
    pub continue_parent_on_failure: Option<bool>,
    /// Optional per-job rate-limit cost/weight (`1..=9_007_199_254_740_991`;
    /// omitted on the wire when `None` or `Some(1)`).
    pub weight: Option<u64>,
}

impl JobOptions {
    /// Sets the per-job rate-limit cost/weight (`1..=9_007_199_254_740_991`).
    pub fn weight(mut self, weight: u64) -> Self {
        self.weight = Some(weight);
        self
    }

    fn is_all_default(&self) -> bool {
        let Self {
            priority,
            delay,
            attempts,
            backoff,
            ttl,
            timeout,
            job_id,
            unique_key,
            deduplication,
            depends_on,
            parent_id,
            children_ids,
            tags,
            group_id,
            group_max_size,
            lifo,
            remove_on_complete,
            remove_on_fail,
            remove_on_complete_policy,
            remove_on_fail_policy,
            stall_timeout,
            durable,
            repeat,
            debounce_id,
            debounce_ttl,
            stack_trace_limit,
            keep_logs,
            size_limit,
            timestamp,
            fail_parent_on_failure,
            remove_dependency_on_failure,
            ignore_dependency_on_failure,
            continue_parent_on_failure,
            weight,
        } = self;
        priority.is_none()
            && delay.is_none()
            && attempts.is_none()
            && backoff.is_none()
            && ttl.is_none()
            && timeout.is_none()
            && job_id.is_none()
            && unique_key.is_none()
            && deduplication.is_none()
            && depends_on.is_empty()
            && parent_id.is_none()
            && children_ids.is_empty()
            && tags.is_empty()
            && group_id.is_none()
            && group_max_size.is_none()
            && lifo.is_none()
            && remove_on_complete.is_none()
            && remove_on_fail.is_none()
            && remove_on_complete_policy.is_none()
            && remove_on_fail_policy.is_none()
            && stall_timeout.is_none()
            && durable.is_none()
            && repeat.is_none()
            && debounce_id.is_none()
            && debounce_ttl.is_none()
            && stack_trace_limit.is_none()
            && keep_logs.is_none()
            && size_limit.is_none()
            && timestamp.is_none()
            && fail_parent_on_failure.is_none()
            && remove_dependency_on_failure.is_none()
            && ignore_dependency_on_failure.is_none()
            && continue_parent_on_failure.is_none()
            && weight.is_none()
    }

    pub(crate) fn validate_weight(&self) -> Result<()> {
        if let Some(weight) = self.weight {
            if weight == 0 || weight > MAX_SAFE_INT {
                return Err(Error::Command(format!(
                    "weight must be a positive safe integer (1..={MAX_SAFE_INT})"
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn validate_dedup(&self) -> Result<()> {
        if let Some(dedup) = &self.deduplication {
            if let Some(unique_key) = &self.unique_key {
                if !dedup.id.is_empty() && unique_key != &dedup.id {
                    return Err(Error::Command(
                        "unique_key and deduplication.id must not conflict".into(),
                    ));
                }
            } else if dedup.id.is_empty() {
                return Err(Error::Command("deduplication.id must not be empty".into()));
            }
        }
        Ok(())
    }

    pub(crate) fn dedup_wire(&self) -> Result<(Option<String>, Option<Value>)> {
        self.validate_dedup()?;
        let dedup = self.deduplication.as_ref();
        let unique_key = self
            .unique_key
            .clone()
            .or_else(|| dedup.map(|value| value.id.clone()));
        let dedup_value = dedup.map(|value| {
            Value::Map(map([
                ("ttl", value.ttl.map(Value::from).unwrap_or(Value::Nil)),
                (
                    "extend",
                    value.extend.map(Value::from).unwrap_or(Value::Nil),
                ),
                (
                    "replace",
                    value.replace.map(Value::from).unwrap_or(Value::Nil),
                ),
            ]))
        });
        Ok((unique_key, dedup_value))
    }

    pub(crate) fn to_wire(&self, bulk: bool) -> Result<Map> {
        if self.is_all_default() {
            return Ok(Vec::new());
        }
        self.validate_weight()?;
        self.validate_retention()?;
        let (unique_key, dedup_value) = self.dedup_wire()?;
        let custom_key = if bulk { "customId" } else { "jobId" };
        let mut out = Vec::new();
        macro_rules! push_fields {
            ($($key:expr => $val:expr),+ $(,)?) => {
                $( push_opt(&mut out, $key, $val); )+
            };
        }
        push_fields!(
            "priority" => self.priority.map(Value::from),
            "delay" => self.delay.map(Value::from),
            "maxAttempts" => self.attempts.map(Value::from),
            "backoff" => self.backoff.as_ref().map(Backoff::to_value),
            "ttl" => self.ttl.map(Value::from),
            "timeout" => self.timeout.map(Value::from),
            custom_key => self.job_id.as_deref().map(Value::from),
            "uniqueKey" => unique_key.map(Value::from),
            "dedup" => dedup_value,
        );
        push_strings(&mut out, "dependsOn", &self.depends_on);
        push_opt(
            &mut out,
            "parentId",
            self.parent_id.as_deref().map(Value::from),
        );
        push_strings(&mut out, "childrenIds", &self.children_ids);
        push_strings(&mut out, "tags", &self.tags);
        push_fields!(
            "groupId" => self.group_id.as_deref().map(Value::from),
            "groupMaxSize" => self.group_max_size.map(Value::from),
            "lifo" => self.lifo.map(Value::from),
            "removeOnComplete" => self.effective_remove_on_complete().as_ref().map(KeepJobs::to_value),
            "removeOnFail" => self.effective_remove_on_fail().as_ref().map(KeepJobs::to_value),
            "stallTimeout" => self.stall_timeout.map(Value::from),
            "durable" => self.durable.map(Value::from),
            "repeat" => self.repeat.as_ref().filter(|v| !v.is_nil()).cloned(),
            "debounceId" => self.debounce_id.as_deref().map(Value::from),
            "debounceTtl" => self.debounce_ttl.map(Value::from),
            "stackTraceLimit" => self.stack_trace_limit.map(Value::from),
            "keepLogs" => self.keep_logs.map(Value::from),
            "sizeLimit" => self.size_limit.map(Value::from),
            "timestamp" => self.timestamp.map(Value::from),
            "failParentOnFailure" => self.fail_parent_on_failure.map(Value::from),
            "removeDependencyOnFailure" => self.remove_dependency_on_failure.map(Value::from),
            "ignoreDependencyOnFailure" => self.ignore_dependency_on_failure.map(Value::from),
            "continueParentOnFailure" => self.continue_parent_on_failure.map(Value::from),
            "weight" => self.weight.filter(|&w| w > 1).map(Value::from),
        );
        Ok(out)
    }
}

fn push_opt(out: &mut Map, key: &str, value: Option<Value>) {
    if let Some(value) = value {
        out.push((Value::from(key), value));
    }
}

fn push_strings(out: &mut Map, key: &str, items: &[String]) {
    if !items.is_empty() {
        out.push((
            Value::from(key),
            Value::Array(items.iter().map(|s| Value::from(s.as_str())).collect()),
        ));
    }
}

#[derive(Clone, Debug)]
pub struct BulkEntry {
    pub name: String,
    pub data: Value,
    pub options: JobOptions,
}
