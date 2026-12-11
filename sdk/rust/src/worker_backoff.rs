use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};

use rmpv::Value;

use crate::telemetry::{TelemetryCallback, TelemetryEvent, emit};
use crate::wire::{get, value_as_i64};
use crate::worker_options::BackoffStrategy;
use crate::{Job, ProcessError};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct CustomBackoffOutcome {
    pub(crate) unrecoverable: bool,
    pub(crate) retry_delay: Option<i64>,
}

pub(crate) fn maybe_resolve_custom_backoff(
    strategy: Option<&BackoffStrategy>,
    job: Option<&Job>,
    error: &ProcessError,
    telemetry: Option<&TelemetryCallback>,
) -> CustomBackoffOutcome {
    if error.is_unrecoverable() {
        return CustomBackoffOutcome::default();
    }
    let Some(strategy) = strategy else {
        return CustomBackoffOutcome::default();
    };
    let Some(job) = job else {
        return CustomBackoffOutcome::default();
    };
    resolve_custom_backoff(strategy, job, error, telemetry)
}

fn resolve_custom_backoff(
    strategy: &BackoffStrategy,
    job: &Job,
    error: &ProcessError,
    telemetry: Option<&TelemetryCallback>,
) -> CustomBackoffOutcome {
    let raw = job.raw();
    let attempts = get(raw, "attempts").and_then(value_as_i64).unwrap_or(0);
    let max_attempts = get(raw, "maxAttempts").and_then(value_as_i64).unwrap_or(3);
    let next_attempt = attempts.saturating_add(1);
    if next_attempt >= max_attempts {
        return CustomBackoffOutcome::default();
    }
    let backoff_type = match get(raw, "backoffConfig")
        .and_then(Value::as_map)
        .and_then(|cfg| get(cfg, "type"))
        .and_then(Value::as_str)
    {
        Some(kind) => kind,
        None => return CustomBackoffOutcome::default(),
    };
    if backoff_type.is_empty() || backoff_type == "fixed" || backoff_type == "exponential" {
        return CustomBackoffOutcome::default();
    }

    match catch_unwind(AssertUnwindSafe(|| {
        strategy(next_attempt, backoff_type, error, job)
    })) {
        Ok(-1) => CustomBackoffOutcome {
            unrecoverable: true,
            retry_delay: None,
        },
        Ok(delay) if delay >= 0 => CustomBackoffOutcome {
            unrecoverable: false,
            retry_delay: Some(delay),
        },
        Ok(neg) => {
            emit(
                telemetry,
                TelemetryEvent::Error {
                    operation: "worker:backoff_strategy".to_owned(),
                    message: format!(
                        "backoffStrategy returned invalid delay {neg} for job {} (expected >= 0 or -1); falling back to broker backoff",
                        job.id()
                    ),
                },
            );
            CustomBackoffOutcome::default()
        }
        Err(payload) => {
            let message = panic_message(payload);
            emit(
                telemetry,
                TelemetryEvent::Error {
                    operation: "worker:backoff_strategy".to_owned(),
                    message: format!(
                        "backoffStrategy panicked for job {}: {message}; falling back to broker backoff",
                        job.id()
                    ),
                },
            );
            CustomBackoffOutcome::default()
        }
    }
}

pub(crate) fn panic_message(payload: Box<dyn Any + Send>) -> String {
    if let Some(text) = payload.downcast_ref::<&str>() {
        (*text).to_owned()
    } else if let Some(text) = payload.downcast_ref::<String>() {
        text.clone()
    } else {
        "unexpected panic".to_owned()
    }
}
