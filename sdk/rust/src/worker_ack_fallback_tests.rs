use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::Duration;

use rmpv::Value;

use crate::worker_ack_batch::AckBatcher;
use crate::worker_pool::PoolContext;
use crate::worker_pool_tests::{mock_field, mock_ok_reply, read_mock_frame, write_mock_frame};
use crate::worker_runtime::WorkerStats;
use crate::worker_state::WorkerSync;
use crate::{Connection, ConnectionOptions, Error, Worker, WorkerOptions};

fn spawn_ack_server(
    handler: impl Fn(&str, String, &Value) -> Value + Send + Sync + 'static,
) -> (u16, Arc<AtomicBool>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nb");
    let stop = Arc::new(AtomicBool::new(false));
    let (stop_s, handler) = (stop.clone(), Arc::new(handler));
    let server = thread::spawn(move || {
        let mut conns = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut s, _)) => {
                    let _ = s.set_nonblocking(false);
                    let _ = s.set_read_timeout(Some(Duration::from_secs(3)));
                    let (stop_c, h_c) = (stop_s.clone(), handler.clone());
                    conns.push(thread::spawn(move || {
                        while !stop_c.load(Ordering::Acquire) {
                            let Some(req) = read_mock_frame(&mut s) else {
                                continue;
                            };
                            let cmd = mock_field(&req, "cmd")
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            let rid = mock_field(&req, "reqId")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            write_mock_frame(&mut s, &h_c(cmd, rid, &req));
                        }
                    }));
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
        for c in conns {
            let _ = c.join();
        }
    });
    (port, stop, server)
}

#[test]
fn ackb_serialization_error_falls_back_to_per_item_ack_mixed_and_oversized() {
    let pull_round = Arc::new(AtomicUsize::new(0));
    let ackb_seen = Arc::new(AtomicUsize::new(0));
    let ack_ids = Arc::new(Mutex::new(Vec::<String>::new()));
    let (round_s, ackb_s, ack_ids_s) = (pull_round.clone(), ackb_seen.clone(), ack_ids.clone());

    let (port, stop, server) = spawn_ack_server(move |cmd, rid, req| match cmd {
        "PULLB" => {
            let items: &[(&str, &str)] = match round_s.fetch_add(1, Ordering::SeqCst) {
                0 => &[("good-1", "t1"), ("bad-ext", "t2")],
                _ => &[("big-1", "t3"), ("big-2", "t4")],
            };
            let jobs = items
                .iter()
                .map(|(id, _)| {
                    Value::Map(vec![
                        (Value::from("id"), Value::from(*id)),
                        (Value::from("name"), Value::from(*id)),
                    ])
                })
                .collect();
            let tokens = items.iter().map(|(_, t)| Value::from(*t)).collect();
            Value::Map(vec![
                (Value::from("ok"), Value::from(true)),
                (Value::from("reqId"), Value::from(rid)),
                (Value::from("jobs"), Value::Array(jobs)),
                (Value::from("tokens"), Value::Array(tokens)),
            ])
        }
        "ACKB" => {
            ackb_s.fetch_add(1, Ordering::SeqCst);
            mock_ok_reply(rid)
        }
        "ACK" => {
            if let Some(id) = mock_field(req, "id").and_then(Value::as_str) {
                ack_ids_s.lock().unwrap().push(id.to_owned());
            }
            mock_ok_reply(rid)
        }
        _ => mock_ok_reply(rid),
    });

    let bar = Arc::new(Barrier::new(2));
    let bar_p = bar.clone();
    let worker = Worker::new(
        "ackb-ser-fb",
        move |job| {
            bar_p.wait();
            match job.id().as_str() {
                "good-1" => Ok(Value::from("healthy")),
                "bad-ext" => Ok(Value::Ext(9, vec![1, 2, 3])),
                "big-1" | "big-2" => Ok(Value::Binary(vec![b'x'; 33 * 1024 * 1024])),
                _ => Ok(Value::Nil),
            }
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
                ..Default::default()
            },
            concurrency: 2,
            batch_size: 2,
            poll_timeout_ms: 10,
            heartbeat_interval: None,
            ..Default::default()
        },
    );

    assert!(matches!(worker.run_once(), Err(Error::Serialization(_))));
    assert_eq!(ackb_seen.load(Ordering::Acquire), 0);
    assert_eq!(*ack_ids.lock().unwrap(), vec!["good-1".to_owned()]);
    assert_eq!(worker.stats.snapshot().1, 1);
    assert!(worker.sync.snapshot_active_leases().is_empty());

    assert_eq!(
        worker
            .run_once()
            .expect("two 33 MiB results must fall back to per-item ACK"),
        2
    );
    assert_eq!(ackb_seen.load(Ordering::Acquire), 0);
    let mut seen = ack_ids.lock().unwrap().clone();
    seen.sort();
    assert_eq!(seen, vec!["big-1", "big-2", "good-1"]);
    assert_eq!(worker.stats.snapshot().1, 3);

    worker.close();
    stop.store(true, Ordering::Release);
    server.join().expect("server");
}

#[test]
fn resolve_batch_error_notifies_every_waiter_in_multi_item_batch() {
    let (port, stop, server) = spawn_ack_server(move |cmd, rid, _| match cmd {
        "ACKB" => Value::Map(vec![
            (Value::from("ok"), Value::from(false)),
            (Value::from("reqId"), Value::from(rid)),
            (Value::from("error"), Value::from("Not authenticated")),
        ]),
        _ => mock_ok_reply(rid),
    });
    let opts = WorkerOptions {
        connection: ConnectionOptions {
            host: "127.0.0.1".into(),
            port,
            ..Default::default()
        },
        concurrency: 3,
        batch_size: 3,
        heartbeat_interval: None,
        ..Default::default()
    };
    let ctx = Arc::new(PoolContext {
        id: "w-err".into(),
        pull_connection: Connection::new(opts.connection.clone()),
        command_connection: Connection::new(opts.connection.clone()),
        processor: Arc::new(|_| Ok(Value::Nil)),
        options: opts,
        sync: Arc::new(WorkerSync::new()),
        stats: Arc::new(WorkerStats::new()),
    });
    let batcher = Arc::new(AckBatcher::new());
    batcher.add_producers(3);
    let barrier = Arc::new(Barrier::new(3));
    let handles: Vec<_> = (0..3)
        .map(|i| {
            let (b, c, bar) = (batcher.clone(), ctx.clone(), barrier.clone());
            thread::spawn(move || {
                bar.wait();
                b.settle_ack(&c, i + 1, format!("j-{i}"), format!("t-{i}"), Value::Nil)
            })
        })
        .collect();
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    ctx.command_connection.close();
    ctx.pull_connection.close();
    stop.store(true, Ordering::Release);
    server.join().expect("server");

    for (idx, res) in results.iter().enumerate() {
        assert!(
            matches!(res, Err(Error::Command(msg)) if msg == "Not authenticated"),
            "waiter {idx} must receive Err(Command), got {res:?}"
        );
    }
}
