use std::time::Duration;

use rmpv::Value;

use crate::WorkerOptions;
use crate::wire::{Map, map};

/// Lease length used when `lock_ttl_ms` is not positive (the broker default).
pub(crate) const DEFAULT_LOCK_TTL_MS: i64 = 30_000;

/// Maximum integer representable exactly as a JS IEEE-754 `Number` (`2^53 - 1`).
pub(crate) const MAX_SAFE_INT: u64 = 9_007_199_254_740_991;

/// Pause after a non-blocking pull (`poll_timeout_ms == 0`) that found no
/// jobs. It mirrors the main client's default `drainDelay`: without it an
/// empty queue is re-polled with zero delay, one PULLB per round trip.
pub(crate) const EMPTY_POLL_DELAY: Duration = Duration::from_millis(50);

/// Pause after a long poll (`poll_timeout_ms > 0`) that found no jobs. It
/// mirrors the main client (`src/client/worker/runtime/polling.ts`:
/// `pollTimeout > 0 ? 10 : drainDelay`): a 1-9 ms long poll would otherwise
/// re-poll every few milliseconds, hundreds of PULLB per second.
pub(crate) const EMPTY_LONG_POLL_DELAY: Duration = Duration::from_millis(10);

/// Clamp the worker options the broker would otherwise reject or that would
/// turn into a busy loop. `Worker::new` is infallible, so out-of-range values
/// are mapped to the nearest safe value or to the documented default.
pub(crate) fn normalize_options(options: &mut WorkerOptions) {
    options.concurrency = options.concurrency.max(1);
    options.batch_size = options.batch_size.clamp(1, 1_000);
    options.poll_timeout_ms = options.poll_timeout_ms.clamp(0, 30_000);
    if options.lock_ttl_ms <= 0 {
        options.lock_ttl_ms = DEFAULT_LOCK_TTL_MS;
    }
    options.min_wait_ms = options.min_wait_ms.min(MAX_SAFE_INT);
    options.min_waiting = options
        .min_waiting
        .min(usize::try_from(MAX_SAFE_INT).unwrap_or(usize::MAX));
}

/// Build the `PULLB` argument map, omitting `minWaitMs` and `minWaiting` when
/// disabled (`0`) for wire compatibility with older brokers.
pub(crate) fn build_pull_fields(queue: &str, owner: &str, options: &WorkerOptions) -> Map {
    let mut fields = map([
        ("queue", Value::from(queue)),
        (
            "count",
            Value::from(pull_count(options.batch_size, options.concurrency) as i64),
        ),
        ("timeout", Value::from(options.poll_timeout_ms)),
        ("owner", Value::from(owner)),
        ("lockTtl", Value::from(options.lock_ttl_ms)),
    ]);
    if options.min_wait_ms > 0 {
        fields.push((
            Value::from("minWaitMs"),
            Value::from(options.min_wait_ms.min(MAX_SAFE_INT)),
        ));
    }
    if options.min_waiting > 0 {
        fields.push((
            Value::from("minWaiting"),
            Value::from((options.min_waiting as u64).min(MAX_SAFE_INT)),
        ));
    }
    fields
}

/// How long `Worker::run` waits before the next pull, given what the last
/// `run_once` pulled: nothing after a pull that found jobs, otherwise 10 ms
/// after a long poll and 50 ms after a non-blocking one (the main client's
/// `pollTimeout > 0 ? 10 : drainDelay`).
pub(crate) fn idle_delay(poll_timeout_ms: i64, pulled: usize) -> Option<Duration> {
    if pulled > 0 {
        None
    } else if poll_timeout_ms > 0 {
        Some(EMPTY_LONG_POLL_DELAY)
    } else {
        Some(EMPTY_POLL_DELAY)
    }
}

pub(crate) fn pull_count(batch_size: usize, concurrency: usize) -> usize {
    batch_size.min(concurrency)
}

#[cfg(test)]
mod tests {
    use super::{
        DEFAULT_LOCK_TTL_MS, EMPTY_LONG_POLL_DELAY, EMPTY_POLL_DELAY, MAX_SAFE_INT,
        build_pull_fields, idle_delay, normalize_options, pull_count,
    };
    use crate::WorkerOptions;
    use crate::wire::{get, prepare_outgoing};
    use rmpv::Value;

    #[test]
    fn pull_count_never_leases_more_jobs_than_can_be_heartbeated() {
        assert_eq!(pull_count(10, 4), 4);
        assert_eq!(pull_count(2, 4), 2);
    }

    #[test]
    fn non_positive_lock_ttl_falls_back_to_the_default() {
        for (given, expected) in [
            (-1, DEFAULT_LOCK_TTL_MS),
            (0, DEFAULT_LOCK_TTL_MS),
            (i64::MIN, DEFAULT_LOCK_TTL_MS),
            (1, 1),
            (45_000, 45_000),
        ] {
            let mut options = WorkerOptions {
                lock_ttl_ms: given,
                ..Default::default()
            };
            normalize_options(&mut options);
            assert_eq!(options.lock_ttl_ms, expected, "lock_ttl_ms {given}");
        }
    }

    #[test]
    fn poll_timeout_is_clamped_to_the_broker_window() {
        for (given, expected) in [(-5, 0), (0, 0), (250, 250), (i64::MAX, 30_000)] {
            let mut options = WorkerOptions {
                poll_timeout_ms: given,
                ..Default::default()
            };
            normalize_options(&mut options);
            assert_eq!(options.poll_timeout_ms, expected, "poll_timeout_ms {given}");
        }
    }

    #[test]
    fn an_empty_pull_waits_like_the_main_client() {
        assert_eq!(idle_delay(0, 0), Some(EMPTY_POLL_DELAY));
        assert_eq!(idle_delay(1, 0), Some(EMPTY_LONG_POLL_DELAY));
        assert_eq!(idle_delay(5_000, 0), Some(EMPTY_LONG_POLL_DELAY));
        assert_eq!(idle_delay(30_000, 0), Some(EMPTY_LONG_POLL_DELAY));
        for poll_timeout_ms in [0, 1, 5_000] {
            assert_eq!(idle_delay(poll_timeout_ms, 1), None);
            assert_eq!(idle_delay(poll_timeout_ms, 3), None);
        }
    }

    #[test]
    fn default_worker_options_leave_pull_predicates_disabled() {
        let options = WorkerOptions::default();
        assert_eq!(options.min_wait_ms, 0);
        assert_eq!(options.min_waiting, 0);
    }

    #[test]
    fn pull_predicates_are_clamped_to_js_max_safe_integer() {
        for (given, expected) in [
            (0, 0),
            (350, 350),
            (MAX_SAFE_INT, MAX_SAFE_INT),
            (MAX_SAFE_INT + 1, MAX_SAFE_INT),
            (u64::MAX, MAX_SAFE_INT),
        ] {
            let mut options = WorkerOptions {
                min_wait_ms: given,
                ..Default::default()
            };
            normalize_options(&mut options);
            assert_eq!(options.min_wait_ms, expected, "min_wait_ms {given}");
        }

        let max_waiting = usize::try_from(MAX_SAFE_INT).unwrap_or(usize::MAX);
        for (given, expected) in [
            (0, 0),
            (3, 3),
            (max_waiting, max_waiting),
            (usize::MAX, max_waiting),
        ] {
            let mut options = WorkerOptions {
                min_waiting: given,
                ..Default::default()
            };
            normalize_options(&mut options);
            assert_eq!(options.min_waiting, expected, "min_waiting {given}");
        }
    }

    #[test]
    fn build_pull_fields_omits_zero_predicates_and_includes_positive_values() {
        let defaults = WorkerOptions::default();
        let fields = build_pull_fields("emails", "worker-1", &defaults);
        assert_eq!(get(&fields, "queue"), Some(&Value::from("emails")));
        assert_eq!(get(&fields, "owner"), Some(&Value::from("worker-1")));
        assert_eq!(get(&fields, "minWaitMs"), None);
        assert_eq!(get(&fields, "minWaiting"), None);

        let only_wait = WorkerOptions {
            min_wait_ms: 350,
            ..Default::default()
        };
        let fields = build_pull_fields("emails", "worker-1", &only_wait);
        assert_eq!(get(&fields, "minWaitMs"), Some(&Value::from(350_u64)));
        assert_eq!(get(&fields, "minWaiting"), None);

        let only_waiting = WorkerOptions {
            min_waiting: 3,
            ..Default::default()
        };
        let fields = build_pull_fields("emails", "worker-1", &only_waiting);
        assert_eq!(get(&fields, "minWaitMs"), None);
        assert_eq!(get(&fields, "minWaiting"), Some(&Value::from(3_u64)));

        let oversized = WorkerOptions {
            min_wait_ms: u64::MAX,
            min_waiting: usize::MAX,
            ..Default::default()
        };
        let fields = build_pull_fields("emails", "worker-1", &oversized);
        assert_eq!(get(&fields, "minWaitMs"), Some(&Value::from(MAX_SAFE_INT)));
        let expected_waiting = (usize::MAX as u64).min(MAX_SAFE_INT);
        assert_eq!(
            get(&fields, "minWaiting"),
            Some(&Value::from(expected_waiting))
        );

        let prepared = prepare_outgoing(Value::Map(fields)).expect("wire safe PULLB map");
        let Value::Map(entries) = prepared else {
            panic!("expected prepared map");
        };
        assert_eq!(
            get(&entries, "minWaitMs"),
            Some(&Value::F64(MAX_SAFE_INT as f64))
        );
    }
}
