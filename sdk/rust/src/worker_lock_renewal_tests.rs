use std::sync::{Arc, Mutex};
use std::time::Duration;

use rmpv::Value;

use crate::real_test_broker::{ProxyAction, RealBroker, RealTcpProxy, unique_queue};
use crate::wire::{command, get, map};
use crate::worker_outcome::extract_pulled_batch;
use crate::worker_state::ActiveLease;
use crate::{Connection, ConnectionOptions, JobOptions, Queue, Worker, WorkerOptions};

fn pull_real_lease(conn: &Connection, queue: &Queue, qname: &str, name: &str) -> (String, String) {
    queue
        .add(name, Value::Nil, JobOptions::default())
        .expect("enqueue job");
    let resp = conn
        .call(command(
            "PULLB",
            map([
                ("queue", Value::from(qname)),
                ("count", Value::from(1_i64)),
                ("timeout", Value::from(500_i64)),
                ("owner", Value::from("lock-renewal-test")),
                ("lockTtl", Value::from(30_000_i64)),
            ]),
        ))
        .expect("real PULLB");
    let batch = extract_pulled_batch(resp).expect("extract lease");
    assert_eq!(batch.len(), 1);
    let id = get(&batch[0].0, "id")
        .and_then(Value::as_str)
        .expect("job id")
        .to_owned();
    (id, batch[0].1.clone())
}

fn expire_lease_via_ack(conn: &Connection, id: &str, token: &str) {
    conn.call(command(
        "ACK",
        map([
            ("id", Value::from(id)),
            ("token", Value::from(token)),
            ("result", Value::Nil),
        ]),
    ))
    .expect("complete job to invalidate active lease");
}

fn strip_stale_from_response(resp: &Value) -> Option<Value> {
    let entries = resp.as_map()?;
    let mut found_stale = false;
    let rebuilt: Vec<(Value, Value)> = entries
        .iter()
        .map(|(k, v)| {
            if k.as_str() == Some("data") {
                if let Some(data_entries) = v.as_map() {
                    let filtered: Vec<(Value, Value)> = data_entries
                        .iter()
                        .filter(|(dk, _)| {
                            if dk.as_str() == Some("stale") {
                                found_stale = true;
                                false
                            } else {
                                true
                            }
                        })
                        .cloned()
                        .collect();
                    return (k.clone(), Value::Map(filtered));
                }
            }
            (k.clone(), v.clone())
        })
        .collect();
    found_stale.then_some(Value::Map(rebuilt))
}

#[test]
fn lock_renewal_failed_emits_once_per_delivery_and_handles_legacy_fallback_and_panics() {
    let broker = RealBroker::start();
    let qname = unique_queue("q-rust-223");
    let direct_opts = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: broker.port,
        ..Default::default()
    };
    let queue = Queue::new(qname.clone(), direct_opts.clone());
    let broker_conn = Connection::new(direct_opts);

    let mode = Arc::new(Mutex::new("explicit".to_owned()));
    let mode_req = mode.clone();
    let mode_resp = mode.clone();

    let proxy = RealTcpProxy::start(
        broker.port,
        Some(Arc::new(move |cmd, _req| {
            if cmd == "JobHeartbeat" && *mode_req.lock().unwrap() == "probe_err" {
                return ProxyAction::Reply(Value::Map(vec![
                    (Value::from("ok"), Value::from(false)),
                    (Value::from("error"), Value::from("Internal server error")),
                ]));
            }
            ProxyAction::Forward
        })),
        Some(Arc::new(move |resp| {
            let m = mode_resp.lock().unwrap().clone();
            if m == "legacy" || m == "probe_err" {
                if let Some(stripped) = strip_stale_from_response(resp) {
                    return ProxyAction::Reply(stripped);
                }
            }
            ProxyAction::Forward
        })),
    );

    let failed: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let renewed: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let failed_cb = failed.clone();
    let renewed_cb = renewed.clone();

    let worker = Worker::new(
        qname.clone(),
        |_| Ok(Value::from("ok")),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy.port,
                command_timeout: Duration::from_secs(2),
                ..Default::default()
            },
            heartbeat_interval: None,
            on_lock_renewal_failed: Some(Arc::new(move |ids| {
                failed_cb.lock().unwrap().push(ids);
                panic!("user callback panic must be isolated");
            })),
            on_locks_renewed: Some(Arc::new(move |ids| {
                renewed_cb.lock().unwrap().push(ids);
            })),
            ..Default::default()
        },
    );
    assert!(!worker.id().is_empty());

    // 1. Explicit stale list from the real broker: j1 active, j2 already completed/stale.
    let (j1, t1) = pull_real_lease(&broker_conn, &queue, &qname, "j1");
    let (j2, t2) = pull_real_lease(&broker_conn, &queue, &qname, "j2");
    expire_lease_via_ack(&broker_conn, &j2, &t2);
    {
        let mut st = worker.sync.lock_state();
        st.active_leases.push(ActiveLease {
            delivery_id: 1,
            job_id: j1.clone(),
            token: t1,
            lock_lost: false,
        });
        st.active_leases.push(ActiveLease {
            delivery_id: 2,
            job_id: j2.clone(),
            token: t2,
            lock_lost: false,
        });
    }

    assert!(worker.send_active_job_heartbeats());
    assert!(worker.send_active_job_heartbeats()); // j2 already lost -> at-most-once
    assert_eq!(*failed.lock().unwrap(), vec![vec![j2.clone()]]);
    assert_eq!(*renewed.lock().unwrap(), vec![vec![j1.clone()], vec![j1]]);

    // 2. Older-broker fallback when `stale` is omitted with `count < len` (proxy strips `stale`,
    // then real broker handles per-item `JobHeartbeat` probes).
    *mode.lock().unwrap() = "legacy".into();
    let (j3, t3) = pull_real_lease(&broker_conn, &queue, &qname, "j3");
    let (j4, t4) = pull_real_lease(&broker_conn, &queue, &qname, "j4");
    expire_lease_via_ack(&broker_conn, &j4, &t4);
    {
        let mut st = worker.sync.lock_state();
        st.active_leases.clear();
        st.active_leases.push(ActiveLease {
            delivery_id: 3,
            job_id: j3.clone(),
            token: t3,
            lock_lost: false,
        });
        st.active_leases.push(ActiveLease {
            delivery_id: 4,
            job_id: j4.clone(),
            token: t4,
            lock_lost: false,
        });
    }
    assert!(worker.send_active_job_heartbeats());
    assert_eq!(*failed.lock().unwrap(), vec![vec![j2], vec![j4]]);
    assert_eq!(renewed.lock().unwrap().last(), Some(&vec![j3]));

    // 3. Same-jobId redelivery in one tick against real broker: stale old token MUST NOT kill healthy new token.
    *mode.lock().unwrap() = "explicit".into();
    let (j_dup, tok_new) = pull_real_lease(&broker_conn, &queue, &qname, "j-dup");
    {
        let mut st = worker.sync.lock_state();
        st.active_leases.clear();
        st.active_leases.push(ActiveLease {
            delivery_id: 10,
            job_id: j_dup.clone(),
            token: "tok-old".into(),
            lock_lost: false,
        });
        st.active_leases.push(ActiveLease {
            delivery_id: 11,
            job_id: j_dup.clone(),
            token: tok_new,
            lock_lost: false,
        });
    }
    assert!(worker.send_active_job_heartbeats());
    {
        let st = worker.sync.lock_state();
        let old = st
            .active_leases
            .iter()
            .find(|l| l.delivery_id == 10)
            .unwrap();
        let new = st
            .active_leases
            .iter()
            .find(|l| l.delivery_id == 11)
            .unwrap();
        assert!(old.lock_lost);
        assert!(!new.lock_lost);
    }
    assert_eq!(failed.lock().unwrap().last(), Some(&vec![j_dup.clone()]));
    assert_eq!(renewed.lock().unwrap().last(), Some(&vec![j_dup]));

    // 4. Older-broker fallback probe with transient server error must NOT mark lock_lost.
    *mode.lock().unwrap() = "probe_err".into();
    let failed_before = failed.lock().unwrap().len();
    let (j_p1, tp1) = pull_real_lease(&broker_conn, &queue, &qname, "j-p1");
    let (j_p2, tp2) = pull_real_lease(&broker_conn, &queue, &qname, "j-p2");
    expire_lease_via_ack(&broker_conn, &j_p2, &tp2);
    {
        let mut st = worker.sync.lock_state();
        st.active_leases.clear();
        st.active_leases.push(ActiveLease {
            delivery_id: 20,
            job_id: j_p1,
            token: tp1,
            lock_lost: false,
        });
        st.active_leases.push(ActiveLease {
            delivery_id: 21,
            job_id: j_p2,
            token: tp2,
            lock_lost: false,
        });
    }
    assert!(worker.send_active_job_heartbeats());
    assert_eq!(failed.lock().unwrap().len(), failed_before);
    {
        let st = worker.sync.lock_state();
        assert!(st.active_leases.iter().all(|l| !l.lock_lost));
    }

    worker.close();
    broker_conn.close();
    queue.obliterate().expect("cleanup queue");
    queue.close();
}
