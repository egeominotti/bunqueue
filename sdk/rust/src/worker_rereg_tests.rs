use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use rmpv::Value;

use crate::real_test_broker::{ProxyAction, RealBroker, RealTcpProxy, unique_queue};
use crate::{ConnectionOptions, JobOptions, Queue, TelemetryCallback, TelemetryEvent};

#[test]
fn force_reregister_failure_keeps_leased_batch_and_register_lock_serializes() {
    let broker = RealBroker::start();
    let qname = unique_queue("rereg-keep");
    let queue = Queue::new(
        qname.clone(),
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: broker.port,
            ..Default::default()
        },
    );
    let j1 = queue
        .add("keep-1", Value::Nil, JobOptions::default())
        .expect("enqueue keep-1");
    let j2 = queue
        .add("keep-2", Value::Nil, JobOptions::default())
        .expect("enqueue keep-2");

    let reg_calls = Arc::new(AtomicUsize::new(0));
    let acks = Arc::new(AtomicUsize::new(0));
    let (reg_p, acks_p) = (reg_calls.clone(), acks.clone());

    let proxy = RealTcpProxy::start(
        broker.port,
        Some(Arc::new(move |cmd, _req| match cmd {
            "RegisterWorker" => {
                let n = reg_p.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    ProxyAction::Delay(Duration::from_millis(25))
                } else if n == 1 {
                    ProxyAction::Forward
                } else {
                    ProxyAction::Reply(Value::Map(vec![
                        (Value::from("ok"), Value::from(false)),
                        (Value::from("error"), Value::from("rereg fail")),
                    ]))
                }
            }
            "ACK" => {
                acks_p.fetch_add(1, Ordering::SeqCst);
                ProxyAction::Forward
            }
            _ => ProxyAction::Forward,
        })),
        None,
    );

    let sync_slot: Arc<Mutex<Option<Arc<crate::worker_state::WorkerSync>>>> =
        Arc::new(Mutex::new(None));
    let pull_finished = Arc::new(AtomicUsize::new(0));
    let rereg_errors = Arc::new(AtomicUsize::new(0));
    let (slot_c, pf_c, re_c) = (
        sync_slot.clone(),
        pull_finished.clone(),
        rereg_errors.clone(),
    );
    let telemetry: TelemetryCallback = Arc::new(move |event| match event {
        TelemetryEvent::CommandFinished {
            command, ok: true, ..
        } if command == "PULLB" => {
            if pf_c.fetch_add(1, Ordering::SeqCst) == 1 {
                let sync = slot_c.lock().unwrap().clone();
                if let Some(sync) = sync {
                    sync.set_last_pull_generation(0);
                }
            }
        }
        TelemetryEvent::Error { operation, .. } if operation.ends_with(":reregister") => {
            re_c.fetch_add(1, Ordering::SeqCst);
        }
        _ => {}
    });
    let worker = crate::Worker::new(
        qname,
        |_| Ok(Value::from("ok")),
        crate::WorkerOptions {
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
        },
    );
    *sync_slot.lock().unwrap() = Some(worker.sync.clone());

    let handles: Vec<_> = (0..6)
        .map(|_| {
            let w = worker.clone();
            thread::spawn(move || w.ensure_registered())
        })
        .collect();
    for h in handles {
        h.join().expect("reg thread").expect("ensure_registered");
    }
    assert_eq!(reg_calls.load(Ordering::SeqCst), 1);

    assert_eq!(worker.run_once().expect("poll 1"), 1);
    worker.pull_connection.disconnect();
    worker
        .pull_connection
        .ensure_connected()
        .expect("reconnect pull to gen 1");
    assert_eq!(
        worker
            .run_once()
            .expect("leased batch must still be processed when force_reregister fails"),
        1
    );
    assert_eq!(acks.load(Ordering::SeqCst), 2);
    assert_eq!(rereg_errors.load(Ordering::SeqCst), 1);
    assert_eq!(worker.sync.registered_generation(), -1);
    assert_eq!(queue.get_state(&j1.id()).expect("j1 state"), "completed");
    assert_eq!(queue.get_state(&j2.id()).expect("j2 state"), "completed");

    *sync_slot.lock().unwrap() = None;
    worker.close();
    queue.obliterate().expect("cleanup queue");
    queue.close();
}
