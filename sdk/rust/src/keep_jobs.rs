use rmpv::Value;

use crate::wire::{MAX_SAFE_INT, get, value_as_i64};
use crate::{Error, JobOptions, Result};

const MAX_SAFE_INT_I64: i64 = MAX_SAFE_INT as i64;

/// BullMQ-compatible retention policy for `removeOnComplete` and `removeOnFail`.
///
/// - `KeepJobs::Bool(false)` or `KeepJobs::Count(-1)`: keep all finished jobs.
/// - `KeepJobs::Bool(true)` or `KeepJobs::Count(0)`: remove the finished job immediately.
/// - `KeepJobs::Count(n)` (`n > 0`): keep at most the newest `n` finished jobs per queue.
/// - `KeepJobs::Policy { age, count, limit }`: prune finished jobs older than `age` seconds
///   (up to `limit`, broker default `1000`) and/or beyond the newest `count` jobs.
#[derive(Debug, Clone, PartialEq)]
pub enum KeepJobs {
    Bool(bool),
    Count(i64),
    Policy {
        age: Option<f64>,
        count: Option<i64>,
        limit: Option<i64>,
    },
}

impl KeepJobs {
    /// Validates this policy against broker retention rules before network I/O.
    pub fn validate(&self, field: &str) -> Result<()> {
        match self {
            Self::Bool(_) => Ok(()),
            Self::Count(n) => {
                if (-1..=MAX_SAFE_INT_I64).contains(n) {
                    Ok(())
                } else {
                    Err(Error::Command(format!(
                        "{field} must be a boolean, integer >= -1, or {{ age?, count?, limit? }} object"
                    )))
                }
            }
            Self::Policy { age, count, limit } => {
                if let Some(seconds) = age {
                    if !seconds.is_finite() || *seconds < 0.0 {
                        return Err(Error::Command(format!(
                            "{field}.age must be a non-negative finite number of seconds"
                        )));
                    }
                }
                if let Some(n) = count {
                    if !(-1..=MAX_SAFE_INT_I64).contains(n) {
                        return Err(Error::Command(format!(
                            "{field}.count must be an integer >= -1"
                        )));
                    }
                }
                if let Some(n) = limit {
                    if !(1..=MAX_SAFE_INT_I64).contains(n) {
                        return Err(Error::Command(format!(
                            "{field}.limit must be an integer >= 1"
                        )));
                    }
                }
                Ok(())
            }
        }
    }

    /// Normalizes this policy to match broker retention semantics.
    pub fn normalize(&self) -> Self {
        match self {
            Self::Bool(flag) => Self::Bool(*flag),
            Self::Count(n) => {
                if (0..=MAX_SAFE_INT_I64).contains(n) {
                    Self::Count(*n)
                } else {
                    Self::Bool(false)
                }
            }
            Self::Policy { age, count, limit } => Self::Policy {
                age: age.filter(|seconds| seconds.is_finite() && *seconds >= 0.0),
                count: count.filter(|n| (-1..=MAX_SAFE_INT_I64).contains(n)),
                limit: limit.filter(|n| (1..=MAX_SAFE_INT_I64).contains(n)),
            },
        }
    }

    /// Returns `true` when this policy is explicitly active (anything other than `false` / `-1`).
    pub fn is_active(&self) -> bool {
        !matches!(self.normalize(), Self::Bool(false))
    }

    /// Encodes this policy as a MessagePack `Value` for wire commands.
    pub(crate) fn to_value(&self) -> Value {
        match self {
            Self::Bool(flag) => Value::from(*flag),
            Self::Count(n) => Value::from(*n),
            Self::Policy { age, count, limit } => {
                let mut entries = Vec::with_capacity(3);
                if let Some(seconds) = age {
                    entries.push((Value::from("age"), Value::from(*seconds)));
                }
                if let Some(n) = count {
                    entries.push((Value::from("count"), Value::from(*n)));
                }
                if let Some(n) = limit {
                    entries.push((Value::from("limit"), Value::from(*n)));
                }
                Value::Map(entries)
            }
        }
    }

    /// Decodes a wire `Value` into a validated `KeepJobs` policy (`None` if absent or malformed).
    pub(crate) fn from_value(value: &Value) -> Option<Self> {
        match value {
            Value::Boolean(flag) => Some(Self::Bool(*flag)),
            Value::Integer(_) | Value::F32(_) | Value::F64(_) => value_as_i64(value)
                .filter(|n| (-1..=MAX_SAFE_INT_I64).contains(n))
                .map(Self::Count),
            Value::Map(entries) => {
                let age = match get(entries, "age") {
                    None | Some(Value::Nil) => None,
                    Some(raw) => {
                        let seconds = value_as_f64(raw)?;
                        if !seconds.is_finite() || seconds < 0.0 {
                            return None;
                        }
                        Some(seconds)
                    }
                };
                let count = match get(entries, "count") {
                    None | Some(Value::Nil) => None,
                    Some(raw) => {
                        let n = value_as_i64(raw)?;
                        if !(-1..=MAX_SAFE_INT_I64).contains(&n) {
                            return None;
                        }
                        Some(n)
                    }
                };
                let limit = match get(entries, "limit") {
                    None | Some(Value::Nil) => None,
                    Some(raw) => {
                        let n = value_as_i64(raw)?;
                        if !(1..=MAX_SAFE_INT_I64).contains(&n) {
                            return None;
                        }
                        Some(n)
                    }
                };
                Some(Self::Policy { age, count, limit })
            }
            _ => None,
        }
    }
}

impl From<bool> for KeepJobs {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<i64> for KeepJobs {
    fn from(value: i64) -> Self {
        Self::Count(value)
    }
}

impl From<u64> for KeepJobs {
    fn from(value: u64) -> Self {
        Self::Count(i64::try_from(value).unwrap_or(i64::MAX))
    }
}

impl From<usize> for KeepJobs {
    fn from(value: usize) -> Self {
        Self::Count(i64::try_from(value).unwrap_or(i64::MAX))
    }
}

fn value_as_f64(value: &Value) -> Option<f64> {
    if let Some(number) = value.as_f64() {
        return Some(number);
    }
    if let Some(number) = value.as_i64() {
        return Some(number as f64);
    }
    value.as_u64().map(|number| number as f64)
}

impl JobOptions {
    /// Sets the BullMQ-compatible completion retention policy (`removeOnComplete`).
    pub fn with_remove_on_complete_policy(mut self, policy: impl Into<KeepJobs>) -> Self {
        self.remove_on_complete_policy = Some(policy.into());
        self
    }

    /// Sets the BullMQ-compatible failure retention policy (`removeOnFail`).
    pub fn with_remove_on_fail_policy(mut self, policy: impl Into<KeepJobs>) -> Self {
        self.remove_on_fail_policy = Some(policy.into());
        self
    }

    pub(crate) fn validate_retention(&self) -> Result<()> {
        if let Some(policy) = &self.remove_on_complete_policy {
            policy.validate("removeOnComplete")?;
        }
        if let Some(policy) = &self.remove_on_fail_policy {
            policy.validate("removeOnFail")?;
        }
        Ok(())
    }

    pub(crate) fn effective_remove_on_complete(&self) -> Option<KeepJobs> {
        self.remove_on_complete_policy
            .clone()
            .or_else(|| self.remove_on_complete.map(KeepJobs::Bool))
    }

    pub(crate) fn effective_remove_on_fail(&self) -> Option<KeepJobs> {
        self.remove_on_fail_policy
            .clone()
            .or_else(|| self.remove_on_fail.map(KeepJobs::Bool))
    }
}
