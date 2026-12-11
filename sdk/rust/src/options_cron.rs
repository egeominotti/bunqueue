use rmpv::Value;

use crate::options::Backoff;
use crate::wire::map;
use crate::{Error, JobOptions, KeepJobs, Result};

impl JobOptions {
    /// Rejects any `JobOptions` field that the broker `Cron` command cannot honor.
    pub(crate) fn validate_cron_options(&self) -> Result<()> {
        self.validate_dedup()?;
        self.validate_retention()?;
        self.validate_backoff()?;
        let Self {
            priority: _,
            delay: _,
            attempts: _,
            backoff: _,
            timeout: _,
            unique_key: _,
            deduplication: _,
            remove_on_complete: _,
            remove_on_fail: _,
            remove_on_complete_policy: _,
            remove_on_fail_policy: _,
            stall_timeout: _,
            ttl,
            job_id,
            depends_on,
            parent_id,
            children_ids,
            tags,
            group_id,
            group_max_size,
            lifo,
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

        let unsupported = [
            ("ttl", ttl.is_some()),
            ("job_id", job_id.is_some()),
            ("depends_on", !depends_on.is_empty()),
            ("parent_id", parent_id.is_some()),
            ("children_ids", !children_ids.is_empty()),
            ("tags", !tags.is_empty()),
            ("group_id", group_id.is_some()),
            ("group_max_size", group_max_size.is_some()),
            ("lifo", lifo.is_some()),
            ("durable", durable.is_some()),
            ("repeat", repeat.is_some()),
            ("debounce_id", debounce_id.is_some()),
            ("debounce_ttl", debounce_ttl.is_some()),
            ("stack_trace_limit", stack_trace_limit.is_some()),
            ("keep_logs", keep_logs.is_some()),
            ("size_limit", size_limit.is_some()),
            ("timestamp", timestamp.is_some()),
            ("fail_parent_on_failure", fail_parent_on_failure.is_some()),
            (
                "remove_dependency_on_failure",
                remove_dependency_on_failure.is_some(),
            ),
            (
                "ignore_dependency_on_failure",
                ignore_dependency_on_failure.is_some(),
            ),
            (
                "continue_parent_on_failure",
                continue_parent_on_failure.is_some(),
            ),
            ("weight", weight.is_some()),
        ];
        for (name, present) in unsupported {
            if present {
                return Err(Error::Command(format!(
                    "scheduler template options do not support `{name}`"
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn cron_options(&self) -> Value {
        Value::Map(map([
            (
                "maxAttempts",
                self.attempts.map(Value::from).unwrap_or(Value::Nil),
            ),
            (
                "backoff",
                self.backoff
                    .as_ref()
                    .map(Backoff::to_value)
                    .unwrap_or(Value::Nil),
            ),
            (
                "timeout",
                self.timeout.map(Value::from).unwrap_or(Value::Nil),
            ),
            ("delay", self.delay.map(Value::from).unwrap_or(Value::Nil)),
            (
                "stallTimeout",
                self.stall_timeout.map(Value::from).unwrap_or(Value::Nil),
            ),
            (
                "removeOnComplete",
                self.effective_remove_on_complete()
                    .as_ref()
                    .map(KeepJobs::to_value)
                    .unwrap_or(Value::Nil),
            ),
            (
                "removeOnFail",
                self.effective_remove_on_fail()
                    .as_ref()
                    .map(KeepJobs::to_value)
                    .unwrap_or(Value::Nil),
            ),
        ]))
    }
}
