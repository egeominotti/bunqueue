use rmpv::Value;

use crate::wire::get;
use crate::{Backoff, Deduplication, JobOptions};

#[test]
fn single_and_bulk_custom_ids_use_their_distinct_wire_names() {
    let options = JobOptions {
        attempts: Some(5),
        job_id: Some("custom".into()),
        ..Default::default()
    };
    let single = options.to_wire(false).expect("single options");
    let bulk = options.to_wire(true).expect("bulk options");

    assert_eq!(get(&single, "maxAttempts").and_then(Value::as_i64), Some(5));
    assert_eq!(
        get(&single, "jobId").and_then(Value::as_str),
        Some("custom")
    );
    assert!(get(&single, "customId").is_none());
    assert_eq!(
        get(&bulk, "customId").and_then(Value::as_str),
        Some("custom")
    );
    assert!(get(&bulk, "jobId").is_none());
}

#[test]
fn deduplication_and_backoff_keep_every_advertised_field() {
    let options = JobOptions {
        backoff: Some(Backoff::Strategy {
            kind: "exponential".into(),
            delay: 250,
            max_delay: Some(5_000),
        }),
        deduplication: Some(Deduplication {
            id: "dedup-key".into(),
            ttl: Some(10_000),
            extend: Some(true),
            replace: Some(false),
        }),
        ..Default::default()
    };
    let wire = options.to_wire(false).expect("dedup options");
    let backoff = get(&wire, "backoff").and_then(Value::as_map).unwrap();
    let dedup = get(&wire, "dedup").and_then(Value::as_map).unwrap();

    assert_eq!(
        get(&wire, "uniqueKey").and_then(Value::as_str),
        Some("dedup-key")
    );
    assert_eq!(
        get(backoff, "type").and_then(Value::as_str),
        Some("exponential")
    );
    assert_eq!(
        get(backoff, "maxDelay").and_then(Value::as_i64),
        Some(5_000)
    );
    assert_eq!(get(dedup, "ttl").and_then(Value::as_i64), Some(10_000));
    assert_eq!(get(dedup, "extend").and_then(Value::as_bool), Some(true));
    assert_eq!(get(dedup, "replace").and_then(Value::as_bool), Some(false));
}

#[test]
fn cron_options_only_emit_the_supported_subset() {
    let options = JobOptions {
        priority: Some(9),
        attempts: Some(3),
        timeout: Some(500),
        remove_on_complete: Some(true),
        ..Default::default()
    };
    let cron = options.cron_options();
    let cron = cron.as_map().unwrap();

    assert_eq!(get(cron, "maxAttempts").and_then(Value::as_i64), Some(3));
    assert_eq!(get(cron, "timeout").and_then(Value::as_i64), Some(500));
    assert_eq!(
        get(cron, "removeOnComplete").and_then(Value::as_bool),
        Some(true)
    );
    assert!(get(cron, "priority").is_none());
}

#[test]
fn group_max_size_and_dedup_conflicts_and_cron_validation_are_enforced() {
    let grouped = JobOptions {
        group_id: Some("tenant-1".into()),
        group_max_size: Some(25),
        ..Default::default()
    };
    let single = grouped.to_wire(false).expect("grouped single");
    let bulk = grouped.to_wire(true).expect("grouped bulk");
    assert_eq!(
        get(&single, "groupMaxSize").and_then(Value::as_u64),
        Some(25)
    );
    assert_eq!(get(&bulk, "groupMaxSize").and_then(Value::as_u64), Some(25));

    let conflict = JobOptions {
        unique_key: Some("a".into()),
        deduplication: Some(Deduplication {
            id: "b".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(conflict.to_wire(false).is_err());
    assert!(conflict.validate_cron_options().is_err());

    let same_key = JobOptions {
        unique_key: Some("same".into()),
        deduplication: Some(Deduplication {
            id: "same".into(),
            ttl: Some(1_000),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(same_key.to_wire(false).is_ok());
    assert!(same_key.validate_cron_options().is_ok());

    let unsupported_cron = JobOptions {
        group_max_size: Some(5),
        ..Default::default()
    };
    assert!(unsupported_cron.validate_cron_options().is_err());
}
