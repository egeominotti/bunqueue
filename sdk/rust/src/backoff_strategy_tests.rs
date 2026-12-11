use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use rmpv::Value;

use crate::flow_plan::plan_tree;
use crate::wire::get;
use crate::worker_keep_jobs_tests::spawn_mock_server;
use crate::worker_pool_tests::{mock_field, mock_ok_reply};
use crate::{
    Backoff, ConnectionOptions, Error, FlowJob, JobOptions, ProcessError, TelemetryCallback,
    TelemetryEvent, Worker, WorkerOptions,
};

fn pullb_job_reply(rid: String, job: Value, token: &str) -> Value {
    Value::Map(vec![
        (Value::from("ok"), Value::from(true)),
        (Value::from("reqId"), Value::from(rid)),
        (Value::from("jobs"), Value::Array(vec![job])),
        (
            Value::from("tokens"),
            Value::Array(vec![Value::from(token)]),
        ),
    ])
}

fn job_with_backoff(id: &str, attempts: i64, max_attempts: i64, kind: Option<&str>) -> Value {
    let mut entries = vec![
        (Value::from("id"), Value::from(id)),
        (Value::from("name"), Value::from(id)),
        (Value::from("attempts"), Value::from(attempts)),
        (Value::from("maxAttempts"), Value::from(max_attempts)),
    ];
    if let Some(kind) = kind {
        entries.push((
            Value::from("backoffConfig"),
            Value::Map(vec![(Value::from("type"), Value::from(kind))]),
        ));
    }
    Value::Map(entries)
}

#[test]
fn backoff_custom_validation_helpers_and_wire_encoding() {
    let minimal = Backoff::custom("linear150");
    assert!(minimal.validate().is_ok());
    let minimal_opts = JobOptions {
        backoff: Some(minimal),
        ..Default::default()
    };
    let wire = minimal_opts.to_wire(false).expect("minimal custom wire");
    let map = get(&wire, "backoff").and_then(Value::as_map).unwrap();
    assert_eq!(get(map, "type").and_then(Value::as_str), Some("linear150"));
    assert!(get(map, "delay").is_none());
    assert!(get(map, "maxDelay").is_none());
    assert!(get(map, "jitter").is_none());

    let full = Backoff::exponential(250)
        .with_max_delay(5_000)
        .with_jitter(0.5);
    assert!(full.validate().is_ok());
    let full_opts = JobOptions {
        backoff: Some(full),
        ..Default::default()
    };
    for bulk in [false, true] {
        let wire = full_opts.to_wire(bulk).expect("full custom wire");
        let map = get(&wire, "backoff").and_then(Value::as_map).unwrap();
        assert_eq!(
            get(map, "type").and_then(Value::as_str),
            Some("exponential")
        );
        assert_eq!(get(map, "delay").and_then(Value::as_i64), Some(250));
        assert_eq!(get(map, "maxDelay").and_then(Value::as_i64), Some(5_000));
        assert_eq!(get(map, "jitter").and_then(Value::as_f64), Some(0.5));
    }

    let zero_jitter = Backoff::fixed(100).with_jitter(0.0);
    let zero_opts = JobOptions {
        backoff: Some(zero_jitter),
        ..Default::default()
    };
    assert!(zero_opts.validate_cron_options().is_ok());
    let cron = zero_opts.cron_options();
    let cron_map = get(cron.as_map().unwrap(), "backoff")
        .and_then(Value::as_map)
        .unwrap();
    assert_eq!(get(cron_map, "type").and_then(Value::as_str), Some("fixed"));
    assert_eq!(get(cron_map, "jitter").and_then(Value::as_f64), Some(0.0));

    for invalid in [
        Backoff::custom(""),
        Backoff::custom("   "),
        Backoff::fixed(100).with_jitter(-0.01),
        Backoff::fixed(100).with_jitter(1.01),
        Backoff::fixed(100).with_jitter(f64::NAN),
        Backoff::fixed(100).with_jitter(f64::INFINITY),
        Backoff::fixed(100).with_jitter(f64::NEG_INFINITY),
        Backoff::Milliseconds(-1),
    ] {
        assert!(invalid.validate().is_err(), "must reject {invalid:?}");
        let opts = JobOptions {
            backoff: Some(invalid),
            ..Default::default()
        };
        assert!(matches!(opts.to_wire(false), Err(Error::Command(_))));
        assert!(matches!(opts.to_wire(true), Err(Error::Command(_))));
        assert!(matches!(
            opts.validate_cron_options(),
            Err(Error::Command(_))
        ));
        let flow = FlowJob {
            name: "n".into(),
            queue_name: "q".into(),
            data: Value::Nil,
            options: opts,
            children: Vec::new(),
        };
        assert!(matches!(plan_tree(flow), Err(Error::Command(_))));
    }
}

#[test]
fn backoff_strategy_variant_backwards_compatibility() {
    let legacy = Backoff::Strategy {
        kind: "exponential".into(),
        delay: 200,
        max_delay: Some(4_000),
    };
    assert!(legacy.validate().is_ok());
    let wire = JobOptions {
        backoff: Some(legacy.clone()),
        ..Default::default()
    }
    .to_wire(false)
    .expect("legacy strategy");
    let map = get(&wire, "backoff").and_then(Value::as_map).unwrap();
    assert_eq!(
        get(map, "type").and_then(Value::as_str),
        Some("exponential")
    );
    assert_eq!(get(map, "delay").and_then(Value::as_i64), Some(200));
    assert_eq!(get(map, "maxDelay").and_then(Value::as_i64), Some(4_000));
    assert!(get(map, "jitter").is_none());

    let upgraded = legacy.with_jitter(0.25);
    assert!(matches!(
        upgraded,
        Backoff::Custom {
            delay: Some(200),
            max_delay: Some(4_000),
            jitter: Some(j),
            ..
        } if (j - 0.25).abs() < f64::EPSILON
    ));
}

type FailRecord = (String, Option<i64>, Option<bool>);
type StrategyCall = (String, i64, String);

#[test]
fn worker_backoff_strategy_handles_delay_zero_abort_fallbacks_and_bypasses() {
    let cases = vec![
        ("pos", 1, 4, Some("linear"), false),
        ("zero", 0, 3, Some("zero"), false),
        ("abort", 0, 3, Some("abort"), false),
        ("neg", 0, 3, Some("bad-neg"), false),
        ("panic", 0, 3, Some("boom"), false),
        ("fixed", 0, 3, Some("fixed"), false),
        ("exp", 0, 3, Some("exponential"), false),
        ("final", 2, 3, Some("linear"), false),
        ("unrec", 0, 3, Some("linear"), true),
    ];
    let round = Arc::new(AtomicUsize::new(0));
    let fails: Arc<Mutex<Vec<FailRecord>>> = Arc::new(Mutex::new(Vec::new()));
    let (round_s, fails_s) = (round.clone(), fails.clone());
    let cases_s = cases.clone();

    let (port, stop, server) = spawn_mock_server(move |cmd, rid, req| match cmd {
        "PULLB" => {
            let idx = round_s.fetch_add(1, Ordering::SeqCst);
            let (id, attempts, max_attempts, kind, _) = cases_s[idx];
            pullb_job_reply(
                rid,
                job_with_backoff(id, attempts, max_attempts, kind),
                &format!("tok-{idx}"),
            )
        }
        "FAIL" => {
            let id = mock_field(req, "id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let retry_delay = mock_field(req, "retryDelay").and_then(Value::as_i64);
            let unrecoverable = mock_field(req, "unrecoverable").and_then(Value::as_bool);
            fails_s
                .lock()
                .unwrap()
                .push((id, retry_delay, unrecoverable));
            mock_ok_reply(rid)
        }
        _ => mock_ok_reply(rid),
    });

    let calls: Arc<Mutex<Vec<StrategyCall>>> = Arc::new(Mutex::new(Vec::new()));
    let calls_cb = calls.clone();
    let telemetry_errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let tel_cb_ref = telemetry_errors.clone();
    let telemetry: TelemetryCallback = Arc::new(move |event| {
        if let TelemetryEvent::Error { operation, message } = event {
            if operation == "worker:backoff_strategy" {
                tel_cb_ref.lock().unwrap().push(message);
            }
        }
    });

    let worker = Worker::new(
        "backoff-strategy-wire",
        |job| {
            if job.id() == "unrec" {
                Err(ProcessError::unrecoverable("fatal"))
            } else {
                Err(ProcessError::retryable("transient"))
            }
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
                telemetry: Some(telemetry),
                ..Default::default()
            },
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 10,
            heartbeat_interval: None,
            ..Default::default()
        }
        .with_backoff_strategy(move |attempts, kind, err, job| {
            assert!(!err.message().is_empty());
            calls_cb
                .lock()
                .unwrap()
                .push((job.id(), attempts, kind.to_owned()));
            match kind {
                "linear" => attempts * 150,
                "zero" => 0,
                "abort" => -1,
                "bad-neg" => -5,
                "boom" => panic!("strategy exploded"),
                _ => 999,
            }
        }),
    );

    for _ in 0..cases.len() {
        assert_eq!(worker.run_once().expect("run_once"), 1);
    }
    worker.close();
    stop.store(true, Ordering::Release);
    server.join().expect("mock server");

    assert_eq!(
        *fails.lock().unwrap(),
        vec![
            ("pos".into(), Some(300), Some(false)),
            ("zero".into(), Some(0), Some(false)),
            ("abort".into(), None, Some(true)),
            ("neg".into(), None, Some(false)),
            ("panic".into(), None, Some(false)),
            ("fixed".into(), None, Some(false)),
            ("exp".into(), None, Some(false)),
            ("final".into(), None, Some(false)),
            ("unrec".into(), None, Some(true)),
        ]
    );
    assert_eq!(
        *calls.lock().unwrap(),
        vec![
            ("pos".into(), 2, "linear".into()),
            ("zero".into(), 1, "zero".into()),
            ("abort".into(), 1, "abort".into()),
            ("neg".into(), 1, "bad-neg".into()),
            ("panic".into(), 1, "boom".into()),
        ]
    );
    assert_eq!(telemetry_errors.lock().unwrap().len(), 2);
}
