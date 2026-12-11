use rmpv::Value;

use crate::wire::map;
use crate::{Error, Result};

/// Retry backoff configuration for a job.
#[derive(Clone, Debug, PartialEq)]
pub enum Backoff {
    /// Fixed/base delay in milliseconds.
    Milliseconds(i64),
    /// Named strategy with an explicit delay and optional cap.
    Strategy {
        kind: String,
        delay: i64,
        max_delay: Option<i64>,
    },
    /// BullMQ-compatible backoff configuration supporting custom strategy names,
    /// optional `delay`, optional `max_delay`, and optional `jitter` in `0.0..=1.0`.
    Custom {
        kind: String,
        delay: Option<i64>,
        max_delay: Option<i64>,
        jitter: Option<f64>,
    },
}

impl Backoff {
    /// Creates a `"fixed"` backoff with the given delay in milliseconds.
    pub fn fixed(delay: i64) -> Self {
        Self::Custom {
            kind: "fixed".into(),
            delay: Some(delay),
            max_delay: None,
            jitter: None,
        }
    }

    /// Creates an `"exponential"` backoff with the given base delay in milliseconds.
    pub fn exponential(delay: i64) -> Self {
        Self::Custom {
            kind: "exponential".into(),
            delay: Some(delay),
            max_delay: None,
            jitter: None,
        }
    }

    /// Creates a custom-named backoff strategy evaluated by `WorkerOptions::backoff_strategy`.
    pub fn custom(kind: impl Into<String>) -> Self {
        Self::Custom {
            kind: kind.into(),
            delay: None,
            max_delay: None,
            jitter: None,
        }
    }

    /// Sets the base delay in milliseconds.
    pub fn with_delay(self, delay: i64) -> Self {
        match self {
            Self::Milliseconds(_) => Self::Milliseconds(delay),
            Self::Strategy {
                kind, max_delay, ..
            } => Self::Strategy {
                kind,
                delay,
                max_delay,
            },
            Self::Custom {
                kind,
                max_delay,
                jitter,
                ..
            } => Self::Custom {
                kind,
                delay: Some(delay),
                max_delay,
                jitter,
            },
        }
    }

    /// Sets the maximum delay cap in milliseconds (`maxDelay`).
    pub fn with_max_delay(self, max_delay: i64) -> Self {
        match self {
            Self::Milliseconds(delay) => Self::Custom {
                kind: "exponential".into(),
                delay: Some(delay),
                max_delay: Some(max_delay),
                jitter: None,
            },
            Self::Strategy { kind, delay, .. } => Self::Strategy {
                kind,
                delay,
                max_delay: Some(max_delay),
            },
            Self::Custom {
                kind,
                delay,
                jitter,
                ..
            } => Self::Custom {
                kind,
                delay,
                max_delay: Some(max_delay),
                jitter,
            },
        }
    }

    /// Sets the BullMQ jitter fraction in `0.0..=1.0` (`0.0` disables broker jitter).
    pub fn with_jitter(self, jitter: f64) -> Self {
        match self {
            Self::Milliseconds(delay) => Self::Custom {
                kind: "exponential".into(),
                delay: Some(delay),
                max_delay: None,
                jitter: Some(jitter),
            },
            Self::Strategy {
                kind,
                delay,
                max_delay,
            } => Self::Custom {
                kind,
                delay: Some(delay),
                max_delay,
                jitter: Some(jitter),
            },
            Self::Custom {
                kind,
                delay,
                max_delay,
                ..
            } => Self::Custom {
                kind,
                delay,
                max_delay,
                jitter: Some(jitter),
            },
        }
    }

    /// Validates backoff fields before network I/O.
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Milliseconds(delay) => {
                if *delay < 0 {
                    return Err(Error::Command(
                        "backoff must be a non-negative integer".into(),
                    ));
                }
                Ok(())
            }
            Self::Strategy {
                kind,
                delay,
                max_delay,
            } => {
                if kind.trim().is_empty() {
                    return Err(Error::Command(
                        "backoff.type must be a non-empty string".into(),
                    ));
                }
                if *delay < 0 {
                    return Err(Error::Command(
                        "backoff.delay must be a non-negative integer".into(),
                    ));
                }
                if let Some(max) = max_delay {
                    if *max < 0 {
                        return Err(Error::Command(
                            "backoff.maxDelay must be a non-negative integer".into(),
                        ));
                    }
                }
                Ok(())
            }
            Self::Custom {
                kind,
                delay,
                max_delay,
                jitter,
            } => {
                if kind.trim().is_empty() {
                    return Err(Error::Command(
                        "backoff.type must be a non-empty string".into(),
                    ));
                }
                if let Some(delay) = delay {
                    if *delay < 0 {
                        return Err(Error::Command(
                            "backoff.delay must be a non-negative integer".into(),
                        ));
                    }
                }
                if let Some(max) = max_delay {
                    if *max < 0 {
                        return Err(Error::Command(
                            "backoff.maxDelay must be a non-negative integer".into(),
                        ));
                    }
                }
                if let Some(jitter) = jitter {
                    if !jitter.is_finite() || !(0.0..=1.0).contains(jitter) {
                        return Err(Error::Command(
                            "backoff.jitter must be a finite number between 0 and 1".into(),
                        ));
                    }
                }
                Ok(())
            }
        }
    }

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
            Self::Custom {
                kind,
                delay,
                max_delay,
                jitter,
            } => Value::Map(map([
                ("type", Value::from(kind.clone())),
                ("delay", delay.map(Value::from).unwrap_or(Value::Nil)),
                ("maxDelay", max_delay.map(Value::from).unwrap_or(Value::Nil)),
                (
                    "jitter",
                    jitter
                        .map(|j| Value::from(if j == 0.0 { 0.0 } else { j }))
                        .unwrap_or(Value::Nil),
                ),
            ])),
        }
    }
}
