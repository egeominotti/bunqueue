use rmpv::Value;

use crate::wire::{MAX_SAFE_INT, get, prepare_outgoing};
use crate::{Backoff, Connection, ConnectionOptions, Deduplication, Error, Job, JobOptions};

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

#[test]
fn weight_option_validates_bounds_and_omits_default_or_unit_values() {
    for bulk in [false, true] {
        let omitted = JobOptions::default().to_wire(bulk).expect("default weight");
        assert_eq!(get(&omitted, "weight"), None);

        let unit = JobOptions::default()
            .weight(1)
            .to_wire(bulk)
            .expect("unit weight");
        assert_eq!(get(&unit, "weight"), None);

        let weighted = JobOptions::default()
            .weight(750)
            .to_wire(bulk)
            .expect("weighted");
        assert_eq!(get(&weighted, "weight").and_then(Value::as_u64), Some(750));

        let max_safe = JobOptions::default()
            .weight(MAX_SAFE_INT)
            .to_wire(bulk)
            .expect("max safe weight");
        assert_eq!(
            get(&max_safe, "weight").and_then(Value::as_u64),
            Some(MAX_SAFE_INT)
        );
        let prepared = prepare_outgoing(Value::Map(max_safe)).expect("wire safe max weight");
        let Value::Map(entries) = prepared else {
            panic!("expected prepared map");
        };
        assert_eq!(
            get(&entries, "weight"),
            Some(&Value::F64(MAX_SAFE_INT as f64))
        );

        for invalid in [0_u64, MAX_SAFE_INT + 1, u64::MAX] {
            let err = JobOptions::default()
                .weight(invalid)
                .to_wire(bulk)
                .expect_err("invalid weight must fail");
            assert!(
                matches!(err, Error::Command(ref message) if message.contains("weight")),
                "expected weight validation error for {invalid}, got {err:?}"
            );
        }
    }

    let cron_err = JobOptions::default()
        .weight(5)
        .validate_cron_options()
        .expect_err("scheduler weight must fail");
    assert!(matches!(cron_err, Error::Command(ref message) if message.contains("weight")));
}

#[test]
fn job_weight_parses_integer_and_float64_and_ignores_invalid_values() {
    let conn = Connection::new(ConnectionOptions::default());
    let make = |entries: Vec<(Value, Value)>| Job::new(entries, conn.clone(), None);

    assert_eq!(make(Vec::new()).weight(), None);
    assert_eq!(
        make(vec![(Value::from("weight"), Value::from(1_u64))]).weight(),
        Some(1)
    );
    assert_eq!(
        make(vec![(Value::from("weight"), Value::from(750_u64))]).weight(),
        Some(750)
    );
    assert_eq!(
        make(vec![(
            Value::from("weight"),
            Value::F64(MAX_SAFE_INT as f64)
        )])
        .weight(),
        Some(MAX_SAFE_INT)
    );
    for invalid in [
        Value::from(0_u64),
        Value::from(-5_i64),
        Value::from(MAX_SAFE_INT + 1),
        Value::F64((MAX_SAFE_INT + 1) as f64),
        Value::F64(1.5),
        Value::F64(f64::NAN),
        Value::from("500"),
    ] {
        assert_eq!(
            make(vec![(Value::from("weight"), invalid.clone())]).weight(),
            None,
            "invalid raw weight {invalid:?} must return None"
        );
    }
    conn.close();
}
