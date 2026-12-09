use std::collections::HashSet;
use std::time::Duration;

use rmpv::Value;

use crate::wire::{MAX_SAFE_INT, Map, map};
use crate::worker_name::trimmed_worker_name;
use crate::{Error, Result, WorkerOptions};

/// Maximum number of capability tags allowed on a `PULL` / `PULLB` predicate.
pub(crate) const MAX_PULL_FILTER_TAGS: usize = 64;

/// Maximum UTF-16 code-unit length of a single pull predicate tag.
pub(crate) const MAX_PULL_FILTER_TAG_LENGTH: usize = 256;

/// Lease length used when `lock_ttl_ms` is not positive (the broker default).
pub(crate) const DEFAULT_LOCK_TTL_MS: i64 = 30_000;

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
    normalize_tags(&mut options.tags);
}

/// Validate worker pull capability tags against the broker's wire limits
/// before any network I/O occurs.
pub(crate) fn validate_pull_tags(tags: &[String]) -> Result<()> {
    if tags.len() > MAX_PULL_FILTER_TAGS {
        return Err(Error::Command(format!(
            "tags must contain at most {MAX_PULL_FILTER_TAGS} entries"
        )));
    }
    for (index, tag) in tags.iter().enumerate() {
        if tag.is_empty() || tag.encode_utf16().count() > MAX_PULL_FILTER_TAG_LENGTH {
            return Err(Error::Command(format!(
                "tags[{index}] must be 1..{MAX_PULL_FILTER_TAG_LENGTH} characters"
            )));
        }
        if tag.contains('\0') {
            return Err(Error::Command(format!(
                "tags[{index}] must not contain NUL characters"
            )));
        }
    }
    Ok(())
}

fn normalize_tags(tags: &mut Vec<String>) {
    if validate_pull_tags(tags).is_err() {
        return;
    }
    let mut seen = HashSet::with_capacity(tags.len());
    tags.retain(|tag| seen.insert(tag.clone()));
}

/// Build the `PULLB` argument map, omitting `minWaitMs`, `minWaiting`, `tags`,
/// and `workerName` when disabled/empty/unset for wire compatibility.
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
    if let Some(worker_name) = trimmed_worker_name(options.name.as_deref()) {
        fields.push((Value::from("workerName"), Value::from(worker_name)));
    }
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
    if !options.tags.is_empty() {
        let mut seen = HashSet::with_capacity(options.tags.len());
        let tags = options
            .tags
            .iter()
            .filter(|tag| seen.insert(tag.as_str()))
            .cloned()
            .map(Value::from)
            .collect();
        fields.push((Value::from("tags"), Value::Array(tags)));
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
        DEFAULT_LOCK_TTL_MS, EMPTY_LONG_POLL_DELAY, EMPTY_POLL_DELAY, MAX_PULL_FILTER_TAGS,
        MAX_SAFE_INT, build_pull_fields, idle_delay, normalize_options, pull_count,
        validate_pull_tags,
    };
    use crate::WorkerOptions;
    use crate::wire::{get, prepare_outgoing};
    use rmpv::Value;

    fn with_opts(init: impl FnOnce(&mut WorkerOptions)) -> WorkerOptions {
        let mut options = WorkerOptions::default();
        init(&mut options);
        normalize_options(&mut options);
        options
    }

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
            let options = with_opts(|o| o.lock_ttl_ms = given);
            assert_eq!(options.lock_ttl_ms, expected, "lock_ttl_ms {given}");
        }
    }

    #[test]
    fn poll_timeout_is_clamped_to_the_broker_window() {
        for (given, expected) in [(-5, 0), (0, 0), (250, 250), (i64::MAX, 30_000)] {
            let options = with_opts(|o| o.poll_timeout_ms = given);
            assert_eq!(options.poll_timeout_ms, expected, "poll_timeout_ms {given}");
        }
    }

    #[test]
    fn an_empty_pull_waits_like_the_main_client() {
        assert_eq!(idle_delay(0, 0), Some(EMPTY_POLL_DELAY));
        for ms in [1, 5_000, 30_000] {
            assert_eq!(idle_delay(ms, 0), Some(EMPTY_LONG_POLL_DELAY));
        }
        for ms in [0, 1, 5_000] {
            assert_eq!(idle_delay(ms, 1), None);
            assert_eq!(idle_delay(ms, 3), None);
        }
    }

    #[test]
    fn default_worker_options_leave_pull_predicates_disabled() {
        let options = WorkerOptions::default();
        assert_eq!(options.min_wait_ms, 0);
        assert_eq!(options.min_waiting, 0);
        assert!(options.tags.is_empty());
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
            let options = with_opts(|o| o.min_wait_ms = given);
            assert_eq!(options.min_wait_ms, expected, "min_wait_ms {given}");
        }
        let max_w = usize::try_from(MAX_SAFE_INT).unwrap_or(usize::MAX);
        for (given, expected) in [(0, 0), (3, 3), (max_w, max_w), (usize::MAX, max_w)] {
            let options = with_opts(|o| o.min_waiting = given);
            assert_eq!(options.min_waiting, expected, "min_waiting {given}");
        }
    }

    #[test]
    fn build_pull_fields_omits_zero_predicates_and_includes_positive_values() {
        let fields = build_pull_fields("emails", "worker-1", &WorkerOptions::default());
        assert_eq!(get(&fields, "queue"), Some(&Value::from("emails")));
        assert_eq!(get(&fields, "owner"), Some(&Value::from("worker-1")));
        assert_eq!(get(&fields, "minWaitMs"), None);
        assert_eq!(get(&fields, "minWaiting"), None);
        assert_eq!(get(&fields, "tags"), None);

        let fields = build_pull_fields("emails", "worker-1", &with_opts(|o| o.min_wait_ms = 350));
        assert_eq!(get(&fields, "minWaitMs"), Some(&Value::from(350_u64)));
        assert_eq!(get(&fields, "minWaiting"), None);

        let fields = build_pull_fields("emails", "worker-1", &with_opts(|o| o.min_waiting = 3));
        assert_eq!(get(&fields, "minWaitMs"), None);
        assert_eq!(get(&fields, "minWaiting"), Some(&Value::from(3_u64)));

        let oversized = WorkerOptions {
            min_wait_ms: u64::MAX,
            min_waiting: usize::MAX,
            ..Default::default()
        };
        let fields = build_pull_fields("emails", "worker-1", &oversized);
        assert_eq!(get(&fields, "minWaitMs"), Some(&Value::from(MAX_SAFE_INT)));
        assert_eq!(
            get(&fields, "minWaiting"),
            Some(&Value::from((usize::MAX as u64).min(MAX_SAFE_INT)))
        );
        let Value::Map(entries) =
            prepare_outgoing(Value::Map(fields)).expect("wire safe PULLB map")
        else {
            panic!("expected prepared map");
        };
        assert_eq!(
            get(&entries, "minWaitMs"),
            Some(&Value::F64(MAX_SAFE_INT as f64))
        );
    }

    #[test]
    fn pull_tags_deduplicate_validate_and_serialize_on_pullb() {
        let opts = with_opts(|o| {
            o.tags = ["gpu:h100", "region:eu", "gpu:h100", "nvlink"]
                .into_iter()
                .map(str::to_owned)
                .collect();
        });
        assert_eq!(opts.tags, vec!["gpu:h100", "region:eu", "nvlink"]);
        assert!(validate_pull_tags(&opts.tags).is_ok());

        let fields = build_pull_fields("ai", "w-1", &opts);
        assert_eq!(
            get(&fields, "tags"),
            Some(&Value::Array(vec![
                Value::from("gpu:h100"),
                Value::from("region:eu"),
                Value::from("nvlink"),
            ]))
        );

        let too_many = with_opts(|o| o.tags = vec!["dup".into(); MAX_PULL_FILTER_TAGS + 1]);
        assert!(validate_pull_tags(&too_many.tags).is_err());
        assert!(validate_pull_tags(&[String::new()]).is_err());
        assert!(validate_pull_tags(&["bad\0tag".into()]).is_err());
        assert!(validate_pull_tags(&["x".repeat(257)]).is_err());
        assert!(validate_pull_tags(&["🚀".repeat(129)]).is_err());
        assert!(validate_pull_tags(&["🚀".repeat(128)]).is_ok());
    }
}
