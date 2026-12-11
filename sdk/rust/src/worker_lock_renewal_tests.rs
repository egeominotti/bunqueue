use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use rmpv::{Value, decode::read_value, encode::write_value};

use crate::worker_state::ActiveLease;
use crate::{ConnectionOptions, Worker, WorkerOptions};

fn read_frame(stream: &mut std::net::TcpStream) -> Option<Vec<(Value, Value)>> {
    let mut hdr = [0_u8; 4];
    stream.read_exact(&mut hdr).ok()?;
    let mut body = vec![0_u8; u32::from_be_bytes(hdr) as usize];
    stream.read_exact(&mut body).ok()?;
    match read_value(&mut body.as_slice()).ok()? {
        Value::Map(m) => Some(m),
        _ => None,
    }
}

fn write_frame(stream: &mut std::net::TcpStream, entries: Vec<(Value, Value)>) {
    let mut body = Vec::new();
    write_value(&mut body, &Value::Map(entries)).unwrap();
    let len = u32::try_from(body.len()).unwrap().to_be_bytes();
    let _ = stream.write_all(&len);
    let _ = stream.write_all(&body);
}

#[test]
fn lock_renewal_failed_emits_once_per_delivery_and_handles_legacy_fallback_and_panics() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let mode = Arc::new(Mutex::new("explicit".to_owned()));
    let mode_srv = mode.clone();

    let server = thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        while let Some(map) = read_frame(&mut stream) {
            let cmd = map
                .iter()
                .find(|(k, _)| k.as_str() == Some("cmd"))
                .and_then(|(_, v)| v.as_str())
                .unwrap_or("");
            let req_id = map
                .iter()
                .find(|(k, _)| k.as_str() == Some("reqId"))
                .map(|(_, v)| v.clone())
                .unwrap_or(Value::Nil);
            let m = mode_srv.lock().unwrap().clone();
            let reply = match cmd {
                "JobHeartbeatB" if m == "explicit" => vec![
                    (Value::from("ok"), Value::from(true)),
                    (Value::from("reqId"), req_id),
                    (
                        Value::from("data"),
                        Value::Map(vec![
                            (Value::from("ok"), Value::from(true)),
                            (Value::from("count"), Value::from(1)),
                            (Value::from("stale"), Value::Array(vec![Value::from("j2")])),
                        ]),
                    ),
                ],
                "JobHeartbeatB" if m == "dup" => {
                    let ids: Vec<String> = map
                        .iter()
                        .find(|(k, _)| k.as_str() == Some("ids"))
                        .and_then(|(_, v)| v.as_array())
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|v| v.as_str().map(str::to_owned))
                                .collect()
                        })
                        .unwrap_or_default();
                    let toks: Vec<String> = map
                        .iter()
                        .find(|(k, _)| k.as_str() == Some("tokens"))
                        .and_then(|(_, v)| v.as_array())
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|v| v.as_str().map(str::to_owned))
                                .collect()
                        })
                        .unwrap_or_default();
                    let stale: Vec<Value> = ids
                        .iter()
                        .zip(toks.iter())
                        .filter(|(_, tok)| tok.as_str() == "tok-old")
                        .map(|(id, _)| Value::from(id.clone()))
                        .collect();
                    let mut data = vec![
                        (Value::from("ok"), Value::from(true)),
                        (
                            Value::from("count"),
                            Value::from((ids.len() - stale.len()) as u64),
                        ),
                    ];
                    if !stale.is_empty() {
                        data.push((Value::from("stale"), Value::Array(stale)));
                    }
                    vec![
                        (Value::from("ok"), Value::from(true)),
                        (Value::from("reqId"), req_id),
                        (Value::from("data"), Value::Map(data)),
                    ]
                }
                "JobHeartbeatB" => vec![
                    (Value::from("ok"), Value::from(true)),
                    (Value::from("reqId"), req_id),
                    (
                        Value::from("data"),
                        Value::Map(vec![
                            (Value::from("ok"), Value::from(true)),
                            (Value::from("count"), Value::from(1)),
                        ]),
                    ),
                ],
                "JobHeartbeat" if m == "probe_err" => vec![
                    (Value::from("ok"), Value::from(false)),
                    (Value::from("reqId"), req_id),
                    (Value::from("error"), Value::from("Internal server error")),
                ],
                "JobHeartbeat" => {
                    let id = map
                        .iter()
                        .find(|(k, _)| k.as_str() == Some("id"))
                        .and_then(|(_, v)| v.as_str())
                        .unwrap_or("");
                    if id == "j4" {
                        vec![
                            (Value::from("ok"), Value::from(false)),
                            (Value::from("reqId"), req_id),
                            (Value::from("error"), Value::from("invalid token")),
                        ]
                    } else {
                        vec![
                            (Value::from("ok"), Value::from(true)),
                            (Value::from("reqId"), req_id),
                        ]
                    }
                }
                _ => vec![
                    (Value::from("ok"), Value::from(true)),
                    (Value::from("reqId"), req_id),
                ],
            };
            write_frame(&mut stream, reply);
        }
    });

    let failed: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let renewed: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let failed_cb = failed.clone();
    let renewed_cb = renewed.clone();

    let worker = Worker::new(
        "q-rust-223",
        |_| Ok(Value::from("ok")),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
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

    {
        let mut st = worker.sync.lock_state();
        st.active_leases.push(ActiveLease {
            delivery_id: 1,
            job_id: "j1".into(),
            token: "t1".into(),
            lock_lost: false,
        });
        st.active_leases.push(ActiveLease {
            delivery_id: 2,
            job_id: "j2".into(),
            token: "t2".into(),
            lock_lost: false,
        });
    }

    assert!(worker.send_active_job_heartbeats());
    assert!(worker.send_active_job_heartbeats()); // j2 already lost -> at-most-once
    assert_eq!(*failed.lock().unwrap(), vec![vec!["j2".to_owned()]]);
    assert_eq!(
        *renewed.lock().unwrap(),
        vec![vec!["j1".to_owned()], vec!["j1".to_owned()]]
    );

    // Older-broker fallback when `stale` is omitted with `count < len`
    *mode.lock().unwrap() = "legacy".into();
    {
        let mut st = worker.sync.lock_state();
        st.active_leases.clear();
        st.active_leases.push(ActiveLease {
            delivery_id: 3,
            job_id: "j3".into(),
            token: "t3".into(),
            lock_lost: false,
        });
        st.active_leases.push(ActiveLease {
            delivery_id: 4,
            job_id: "j4".into(),
            token: "t4".into(),
            lock_lost: false,
        });
    }
    assert!(worker.send_active_job_heartbeats());
    assert_eq!(
        *failed.lock().unwrap(),
        vec![vec!["j2".to_owned()], vec!["j4".to_owned()]]
    );
    assert_eq!(renewed.lock().unwrap().last(), Some(&vec!["j3".to_owned()]));

    // Same-jobId redelivery in one tick: stale old token MUST NOT kill healthy new token
    *mode.lock().unwrap() = "dup".into();
    {
        let mut st = worker.sync.lock_state();
        st.active_leases.clear();
        st.active_leases.push(ActiveLease {
            delivery_id: 10,
            job_id: "j-dup".into(),
            token: "tok-old".into(),
            lock_lost: false,
        });
        st.active_leases.push(ActiveLease {
            delivery_id: 11,
            job_id: "j-dup".into(),
            token: "tok-new".into(),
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
    assert_eq!(
        failed.lock().unwrap().last(),
        Some(&vec!["j-dup".to_owned()])
    );
    assert_eq!(
        renewed.lock().unwrap().last(),
        Some(&vec!["j-dup".to_owned()])
    );

    // Older-broker fallback probe with transient server error must NOT mark lock_lost
    *mode.lock().unwrap() = "probe_err".into();
    let failed_before = failed.lock().unwrap().len();
    {
        let mut st = worker.sync.lock_state();
        st.active_leases.clear();
        st.active_leases.push(ActiveLease {
            delivery_id: 20,
            job_id: "j-p1".into(),
            token: "tp1".into(),
            lock_lost: false,
        });
        st.active_leases.push(ActiveLease {
            delivery_id: 21,
            job_id: "j-p2".into(),
            token: "tp2".into(),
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
    let _ = server.join();
}
