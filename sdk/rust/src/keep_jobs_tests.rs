use rmpv::Value;
use serde_json::json;

use crate::flow_plan::{plan_chain, plan_tree};
use crate::wire::{MAX_SAFE_INT, get};
use crate::{ChainStep, Connection, ConnectionOptions, Error, FlowJob, Job, JobOptions, KeepJobs};

fn policy(age: Option<f64>, count: Option<i64>, limit: Option<i64>) -> KeepJobs {
    KeepJobs::Policy { age, count, limit }
}

#[test]
fn keep_jobs_validation_accepts_valid_and_rejects_invalid_values() {
    let max_safe = MAX_SAFE_INT as i64;
    for valid in [
        KeepJobs::Bool(false),
        KeepJobs::Bool(true),
        KeepJobs::Count(-1),
        KeepJobs::Count(0),
        KeepJobs::Count(100),
        KeepJobs::Count(max_safe),
        policy(None, None, None),
        policy(Some(0.0), Some(-1), Some(1)),
        policy(Some(3_600.5), Some(500), Some(1_000)),
    ] {
        assert!(
            valid.validate("removeOnComplete").is_ok(),
            "valid: {valid:?}"
        );
    }

    for invalid in [
        KeepJobs::Count(-2),
        KeepJobs::Count(i64::MIN),
        KeepJobs::Count(max_safe + 1),
        KeepJobs::from(u64::MAX),
        policy(Some(-0.1), None, None),
        policy(Some(f64::NAN), None, None),
        policy(Some(f64::INFINITY), None, None),
        policy(None, Some(-2), None),
        policy(None, Some(max_safe + 1), None),
        policy(None, None, Some(0)),
        policy(None, None, Some(-5)),
        policy(None, None, Some(max_safe + 1)),
    ] {
        let err = invalid
            .validate("removeOnFail")
            .expect_err("expected validation error");
        assert!(
            matches!(err, Error::Command(ref msg) if msg.contains("removeOnFail")),
            "unexpected error for {invalid:?}: {err:?}"
        );
    }
}

#[test]
fn keep_jobs_normalize_is_active_and_from_conversions() {
    assert_eq!(KeepJobs::from(true), KeepJobs::Bool(true));
    assert_eq!(KeepJobs::from(false), KeepJobs::Bool(false));
    assert_eq!(KeepJobs::from(-1_i64), KeepJobs::Count(-1));
    assert_eq!(KeepJobs::from(5_u64), KeepJobs::Count(5));
    assert_eq!(KeepJobs::from(42_usize), KeepJobs::Count(42));

    assert!(!KeepJobs::Bool(false).is_active());
    assert!(!KeepJobs::Count(-1).is_active());
    assert_eq!(KeepJobs::Count(-1).normalize(), KeepJobs::Bool(false));
    assert!(KeepJobs::Bool(true).is_active());
    assert!(KeepJobs::Count(0).is_active());
    assert_eq!(KeepJobs::Count(0).normalize(), KeepJobs::Count(0));
    assert!(KeepJobs::Count(10).is_active());
    assert!(policy(Some(60.0), None, None).is_active());
}

#[test]
fn keep_jobs_serde_round_trips_bool_int_and_policy_omitting_none_fields() {
    let cases = [
        (KeepJobs::Bool(true), json!(true)),
        (KeepJobs::Bool(false), json!(false)),
        (KeepJobs::Count(-1), json!(-1)),
        (KeepJobs::Count(0), json!(0)),
        (KeepJobs::Count(25), json!(25)),
        (
            policy(Some(3600.0), None, Some(500)),
            json!({ "age": 3600.0, "limit": 500 }),
        ),
        (policy(None, Some(2), None), json!({ "count": 2 })),
        (policy(None, None, None), json!({})),
    ];

    for (item, expected_json) in cases {
        let serialized = serde_json::to_value(&item).expect("serialize KeepJobs");
        assert_eq!(serialized, expected_json);
        let decoded: KeepJobs = serde_json::from_value(serialized).expect("deserialize KeepJobs");
        assert_eq!(decoded, item);
    }

    let with_extra: KeepJobs =
        serde_json::from_value(json!({ "age": 60, "count": 5, "unknown": true }))
            .expect("ignore unknown policy keys");
    assert_eq!(with_extra, policy(Some(60.0), Some(5), None));

    assert!(serde_json::from_value::<KeepJobs>(json!(1.5)).is_err());
    assert!(serde_json::from_value::<KeepJobs>(json!("invalid")).is_err());
    assert!(serde_json::from_value::<KeepJobs>(json!([1, 2])).is_err());
}

#[test]
fn job_options_preserve_bool_compat_and_prefer_keep_jobs_policy_across_wires() {
    let legacy = JobOptions {
        remove_on_complete: Some(true),
        remove_on_fail: Some(false),
        ..Default::default()
    };
    let single = legacy.to_wire(false).expect("legacy single");
    assert_eq!(get(&single, "removeOnComplete"), Some(&Value::from(true)));
    assert_eq!(get(&single, "removeOnFail"), Some(&Value::from(false)));

    let policy_opts = JobOptions {
        remove_on_complete: Some(false),
        ..Default::default()
    }
    .with_remove_on_complete_policy(KeepJobs::Count(2))
    .with_remove_on_fail_policy(policy(Some(300.0), Some(10), Some(50)));

    for bulk in [false, true] {
        let wire = policy_opts.to_wire(bulk).expect("policy wire");
        assert_eq!(get(&wire, "removeOnComplete"), Some(&Value::from(2_i64)));
        let fail_map = get(&wire, "removeOnFail")
            .and_then(Value::as_map)
            .expect("removeOnFail map");
        assert_eq!(get(fail_map, "age"), Some(&Value::from(300.0_f64)));
        assert_eq!(get(fail_map, "count"), Some(&Value::from(10_i64)));
        assert_eq!(get(fail_map, "limit"), Some(&Value::from(50_i64)));
    }

    assert!(policy_opts.validate_cron_options().is_ok());
    let cron = policy_opts.cron_options();
    let cron_map = cron.as_map().expect("cron map");
    assert_eq!(get(cron_map, "removeOnComplete"), Some(&Value::from(2_i64)));
    assert!(
        get(cron_map, "removeOnFail")
            .and_then(Value::as_map)
            .is_some()
    );

    let invalid = JobOptions::default().with_remove_on_complete_policy(-2_i64);
    assert!(invalid.to_wire(false).is_err());
    assert!(invalid.to_wire(true).is_err());
    assert!(invalid.validate_cron_options().is_err());
    assert!(
        plan_tree(FlowJob {
            name: "root".into(),
            queue_name: "q".into(),
            data: Value::Nil,
            options: invalid.clone(),
            children: Vec::new(),
        })
        .is_err()
    );
    assert!(
        plan_chain(vec![ChainStep {
            name: "step".into(),
            queue_name: "q".into(),
            data: Value::Nil,
            options: invalid,
        }])
        .is_err()
    );
}

#[test]
fn job_parses_bool_int_float_and_policy_retention_from_wire_without_failing() {
    let conn = Connection::new(ConnectionOptions::default());
    let make = |entries: Vec<(Value, Value)>| Job::new(entries, conn.clone(), None);

    let bool_job = make(vec![
        (Value::from("removeOnComplete"), Value::from(true)),
        (Value::from("removeOnFail"), Value::from(false)),
    ]);
    assert_eq!(bool_job.remove_on_complete(), Some(KeepJobs::Bool(true)));
    assert_eq!(bool_job.remove_on_fail(), Some(KeepJobs::Bool(false)));

    let int_job = make(vec![
        (Value::from("removeOnComplete"), Value::from(0_i64)),
        (Value::from("removeOnFail"), Value::F64(5.0)),
    ]);
    assert_eq!(int_job.remove_on_complete(), Some(KeepJobs::Count(0)));
    assert_eq!(int_job.remove_on_fail(), Some(KeepJobs::Count(5)));

    let policy_job = make(vec![
        (
            Value::from("removeOnComplete"),
            Value::Map(vec![
                (Value::from("age"), Value::from(60_i64)),
                (Value::from("count"), Value::from(2_i64)),
                (Value::from("limit"), Value::from(100_i64)),
            ]),
        ),
        (
            Value::from("removeOnFail"),
            Value::Map(vec![(Value::from("count"), Value::from(3_i64))]),
        ),
    ]);
    assert_eq!(
        policy_job.remove_on_complete(),
        Some(policy(Some(60.0), Some(2), Some(100)))
    );
    assert_eq!(
        policy_job.remove_on_fail(),
        Some(policy(None, Some(3), None))
    );

    let malformed_job = make(vec![
        (Value::from("removeOnComplete"), Value::from("bogus")),
        (
            Value::from("removeOnFail"),
            Value::Map(vec![(Value::from("limit"), Value::from(0_i64))]),
        ),
    ]);
    assert_eq!(malformed_job.remove_on_complete(), None);
    assert_eq!(malformed_job.remove_on_fail(), None);
    conn.close();
}
