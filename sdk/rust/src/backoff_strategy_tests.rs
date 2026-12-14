use std::sync::{Arc, Mutex};

use rmpv::Value;

use crate::flow_plan::plan_tree;
use crate::real_test_broker::{RealBroker, RealTcpProxy, frame_cmd, unique_queue};
use crate::wire::get;
use crate::{
    Backoff, ConnectionOptions, Error, FlowJob, JobOptions, ProcessError, Queue, TelemetryCallback,
    TelemetryEvent, Worker, WorkerOptions,
};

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
    let broker = RealBroker::start();
    let proxy = RealTcpProxy::start(broker.port, None, None);
    let qname = unique_queue("backoff-strategy-wire");
    let queue = Queue::new(
        qname.clone(),
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: broker.port,
            ..Default::default()
        },
    );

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
        qname,
        |job| {
            if job.name() == "unrec" {
                Err(ProcessError::unrecoverable("fatal"))
            } else {
                Err(ProcessError::retryable("transient"))
            }
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                telemetry: Some(telemetry),
                ..Default::default()
            },
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 50,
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
                "linear" => {
                    if attempts == 1 {
                        0
                    } else {
                        attempts * 150
                    }
                }
                "zero" => 0,
                "abort" => -1,
                "bad-neg" => -5,
                "boom" => panic!("strategy exploded"),
                _ => 999,
            }
        }),
    );

    // 1. "pos": attempt 1 retries immediately (0ms), attempt 2 returns 2 * 150 = 300ms delay.
    let pos = queue
        .add(
            "pos",
            Value::Nil,
            JobOptions {
                attempts: Some(4),
                backoff: Some(Backoff::custom("linear")),
                ..Default::default()
            },
        )
        .expect("enqueue pos");
    assert_eq!(worker.run_once().expect("pos attempt 1"), 1);
    assert_eq!(worker.run_once().expect("pos attempt 2"), 1);
    assert_eq!(queue.get_state(&pos.id()).expect("pos state"), "delayed");
    queue.obliterate().expect("clean pos");

    // 2. "zero": returns 0ms retry delay.
    let zero = queue
        .add(
            "zero",
            Value::Nil,
            JobOptions {
                attempts: Some(3),
                backoff: Some(Backoff::custom("zero")),
                ..Default::default()
            },
        )
        .expect("enqueue zero");
    assert_eq!(worker.run_once().expect("zero"), 1);
    queue.obliterate().expect("clean zero");

    // 3. "abort": strategy returns -1 -> unrecoverable FAIL -> broker moves to failed.
    let abort = queue
        .add(
            "abort",
            Value::Nil,
            JobOptions {
                attempts: Some(3),
                backoff: Some(Backoff::custom("abort")),
                ..Default::default()
            },
        )
        .expect("enqueue abort");
    assert_eq!(worker.run_once().expect("abort"), 1);
    assert_eq!(queue.get_state(&abort.id()).expect("abort state"), "failed");
    queue.obliterate().expect("clean abort");

    // 4. "neg": invalid negative delay -> telemetry error + broker fallback.
    let neg = queue
        .add(
            "neg",
            Value::Nil,
            JobOptions {
                attempts: Some(3),
                backoff: Some(Backoff::custom("bad-neg")),
                ..Default::default()
            },
        )
        .expect("enqueue neg");
    assert_eq!(worker.run_once().expect("neg"), 1);
    queue.obliterate().expect("clean neg");

    // 5. "panic": strategy panics -> caught, telemetry error + broker fallback.
    let panic_job = queue
        .add(
            "panic",
            Value::Nil,
            JobOptions {
                attempts: Some(3),
                backoff: Some(Backoff::custom("boom")),
                ..Default::default()
            },
        )
        .expect("enqueue panic");
    assert_eq!(worker.run_once().expect("panic"), 1);
    queue.obliterate().expect("clean panic");

    // 6. "fixed": built-in fixed backoff bypasses custom strategy.
    let fixed = queue
        .add(
            "fixed",
            Value::Nil,
            JobOptions {
                attempts: Some(3),
                backoff: Some(Backoff::fixed(100)),
                ..Default::default()
            },
        )
        .expect("enqueue fixed");
    assert_eq!(worker.run_once().expect("fixed"), 1);
    queue.obliterate().expect("clean fixed");

    // 7. "exp": built-in exponential backoff bypasses custom strategy.
    let exp = queue
        .add(
            "exp",
            Value::Nil,
            JobOptions {
                attempts: Some(3),
                backoff: Some(Backoff::exponential(100)),
                ..Default::default()
            },
        )
        .expect("enqueue exp");
    assert_eq!(worker.run_once().expect("exp"), 1);
    queue.obliterate().expect("clean exp");

    // 8. "final": last attempt (attempts=1) bypasses custom strategy.
    let final_job = queue
        .add(
            "final",
            Value::Nil,
            JobOptions {
                attempts: Some(1),
                backoff: Some(Backoff::custom("linear")),
                ..Default::default()
            },
        )
        .expect("enqueue final");
    assert_eq!(worker.run_once().expect("final"), 1);
    assert_eq!(
        queue.get_state(&final_job.id()).expect("final state"),
        "failed"
    );
    queue.obliterate().expect("clean final");

    // 9. "unrec": ProcessError::unrecoverable bypasses custom strategy.
    let unrec = queue
        .add(
            "unrec",
            Value::Nil,
            JobOptions {
                attempts: Some(3),
                backoff: Some(Backoff::custom("linear")),
                ..Default::default()
            },
        )
        .expect("enqueue unrec");
    assert_eq!(worker.run_once().expect("unrec"), 1);
    assert_eq!(queue.get_state(&unrec.id()).expect("unrec state"), "failed");

    worker.close();

    let fails: Vec<FailRecord> = proxy
        .recorded_commands()
        .iter()
        .filter(|cmd| frame_cmd(cmd) == "FAIL")
        .map(|cmd| {
            let map = cmd.as_map().unwrap();
            let id = get(map, "id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let retry_delay = get(map, "retryDelay").and_then(Value::as_i64);
            let unrecoverable = get(map, "unrecoverable").and_then(Value::as_bool);
            (id, retry_delay, unrecoverable)
        })
        .collect();

    assert_eq!(
        fails,
        vec![
            (pos.id(), Some(0), Some(false)),
            (pos.id(), Some(300), Some(false)),
            (zero.id(), Some(0), Some(false)),
            (abort.id(), None, Some(true)),
            (neg.id(), None, Some(false)),
            (panic_job.id(), None, Some(false)),
            (fixed.id(), None, Some(false)),
            (exp.id(), None, Some(false)),
            (final_job.id(), None, Some(false)),
            (unrec.id(), None, Some(true)),
        ]
    );
    assert_eq!(
        *calls.lock().unwrap(),
        vec![
            (pos.id(), 1, "linear".into()),
            (pos.id(), 2, "linear".into()),
            (zero.id(), 1, "zero".into()),
            (abort.id(), 1, "abort".into()),
            (neg.id(), 1, "bad-neg".into()),
            (panic_job.id(), 1, "boom".into()),
        ]
    );
    assert_eq!(telemetry_errors.lock().unwrap().len(), 2);

    queue.obliterate().expect("cleanup queue");
    queue.close();
}
