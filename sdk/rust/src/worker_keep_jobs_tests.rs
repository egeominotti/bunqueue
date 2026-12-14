use std::sync::{Arc, Barrier};

use rmpv::Value;

use crate::real_test_broker::{RealBroker, RealTcpProxy, frame_cmd, unique_queue};
use crate::wire::get;
use crate::{
    ConnectionOptions, Error, JobOptions, KeepJobs, ProcessError, Queue, Worker, WorkerOptions,
};

#[test]
fn worker_rejects_invalid_keep_jobs_before_opening_socket() {
    let bad_complete = Worker::new(
        "q-bad-roc",
        |_| Ok(Value::Nil),
        WorkerOptions::default().with_remove_on_complete(-2_i64),
    );
    assert!(matches!(
        bad_complete.run(),
        Err(Error::Command(ref msg)) if msg.contains("removeOnComplete")
    ));
    assert!(matches!(
        bad_complete.run_once(),
        Err(Error::Command(ref msg)) if msg.contains("removeOnComplete")
    ));

    let bad_fail = Worker::new(
        "q-bad-rof",
        |_| Ok(Value::Nil),
        WorkerOptions::default().with_remove_on_fail(KeepJobs::Policy {
            age: None,
            count: None,
            limit: Some(0),
        }),
    );
    assert!(matches!(
        bad_fail.run(),
        Err(Error::Command(ref msg)) if msg.contains("removeOnFail")
    ));
    assert!(matches!(
        bad_fail.run_once(),
        Err(Error::Command(ref msg)) if msg.contains("removeOnFail")
    ));
}

#[test]
fn worker_forwards_keep_jobs_on_ack_ackb_and_fail_and_updates_counts() {
    let broker = RealBroker::start();
    let proxy = RealTcpProxy::start(broker.port, None, None);
    let qname = unique_queue("keep-jobs-wire");
    let queue = Queue::new(
        qname.clone(),
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: broker.port,
            ..Default::default()
        },
    );

    let barrier = Arc::new(Barrier::new(2));
    let bar_p = barrier.clone();
    let worker = Worker::new(
        qname,
        move |job| {
            let name = job.name();
            if name.starts_with("batch-") {
                bar_p.wait();
                return Ok(Value::from("ok"));
            }
            if name == "fail-1" {
                return Err(ProcessError::unrecoverable("boom"));
            }
            Ok(Value::from("ok"))
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                ..Default::default()
            },
            concurrency: 2,
            batch_size: 2,
            poll_timeout_ms: 50,
            heartbeat_interval: None,
            ..Default::default()
        }
        .with_remove_on_complete(KeepJobs::Policy {
            age: None,
            count: Some(2),
            limit: None,
        })
        .with_remove_on_fail(KeepJobs::Count(3)),
    );

    queue
        .add("single-ok", Value::Nil, JobOptions::default())
        .expect("enqueue single-ok");
    assert_eq!(worker.run_once().expect("single ACK"), 1);
    assert_eq!(worker.processed_count(), 1);
    assert_eq!(worker.failed_count(), 0);

    queue
        .add("batch-1", Value::Nil, JobOptions::default())
        .expect("enqueue batch-1");
    queue
        .add("batch-2", Value::Nil, JobOptions::default())
        .expect("enqueue batch-2");
    assert_eq!(worker.run_once().expect("batch ACKB"), 2);
    assert_eq!(worker.processed_count(), 3);

    queue
        .add("fail-1", Value::Nil, JobOptions::default())
        .expect("enqueue fail-1");
    assert_eq!(worker.run_once().expect("FAIL"), 1);
    assert_eq!(worker.failed_count(), 1);

    worker.close();

    let recorded = proxy.recorded_commands();
    let ack_policies: Vec<Option<Value>> = recorded
        .iter()
        .filter(|cmd| frame_cmd(cmd) == "ACK")
        .map(|cmd| get(cmd.as_map().unwrap(), "removeOnComplete").cloned())
        .collect();
    let ackb_policies: Vec<Option<Value>> = recorded
        .iter()
        .filter(|cmd| frame_cmd(cmd) == "ACKB")
        .map(|cmd| get(cmd.as_map().unwrap(), "removeOnCompletes").cloned())
        .collect();
    let fail_policies: Vec<Option<Value>> = recorded
        .iter()
        .filter(|cmd| frame_cmd(cmd) == "FAIL")
        .map(|cmd| get(cmd.as_map().unwrap(), "removeOnFail").cloned())
        .collect();

    let expected_roc = Value::Map(vec![(Value::from("count"), Value::from(2_i64))]);
    assert_eq!(ack_policies, vec![Some(expected_roc.clone())]);
    assert_eq!(
        ackb_policies,
        vec![Some(Value::Array(vec![expected_roc.clone(), expected_roc]))]
    );
    assert_eq!(fail_policies, vec![Some(Value::from(3_i64))]);

    queue.obliterate().expect("cleanup queue");
    queue.close();
}

#[test]
fn worker_omits_inactive_keep_jobs_on_ack_and_fail() {
    let broker = RealBroker::start();
    let proxy = RealTcpProxy::start(broker.port, None, None);
    let qname = unique_queue("keep-jobs-inactive");
    let queue = Queue::new(
        qname.clone(),
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: broker.port,
            ..Default::default()
        },
    );

    let worker = Worker::new(
        qname,
        |job| {
            if job.name() == "fail-1" {
                Err(ProcessError::unrecoverable("err"))
            } else {
                Ok(Value::Nil)
            }
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                ..Default::default()
            },
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 50,
            heartbeat_interval: None,
            ..Default::default()
        }
        .with_remove_on_complete(KeepJobs::Count(-1))
        .with_remove_on_fail(KeepJobs::Bool(false)),
    );

    queue
        .add("ok-1", Value::Nil, JobOptions::default())
        .expect("enqueue ok-1");
    assert_eq!(worker.run_once().expect("ACK"), 1);

    queue
        .add("fail-1", Value::Nil, JobOptions::default())
        .expect("enqueue fail-1");
    assert_eq!(worker.run_once().expect("FAIL"), 1);
    worker.close();

    let recorded = proxy.recorded_commands();
    let acks: Vec<_> = recorded
        .iter()
        .filter(|cmd| frame_cmd(cmd) == "ACK")
        .collect();
    let fails: Vec<_> = recorded
        .iter()
        .filter(|cmd| frame_cmd(cmd) == "FAIL")
        .collect();
    assert_eq!(acks.len(), 1);
    assert_eq!(fails.len(), 1);
    assert_eq!(get(acks[0].as_map().unwrap(), "removeOnComplete"), None);
    assert_eq!(get(fails[0].as_map().unwrap(), "removeOnFail"), None);

    queue.obliterate().expect("cleanup queue");
    queue.close();
}
