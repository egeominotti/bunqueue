use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use rmpv::{Value, decode::read_value, encode::write_value};

use crate::worker_state::WorkerSync;
use crate::{ConnectionOptions, Worker, WorkerOptions};

fn read_frame(stream: &mut std::net::TcpStream) -> Option<Value> {
    let mut hdr = [0_u8; 4];
    stream.read_exact(&mut hdr).ok()?;
    let mut body = vec![0_u8; u32::from_be_bytes(hdr) as usize];
    stream.read_exact(&mut body).ok()?;
    read_value(&mut body.as_slice()).ok()
}

fn write_ok(stream: &mut std::net::TcpStream, req_id: String) {
    let reply = Value::Map(vec![
        (Value::from("ok"), Value::from(true)),
        (Value::from("reqId"), Value::from(req_id)),
        (Value::from("data"), Value::Map(Vec::new())),
    ]);
    let mut body = Vec::new();
    write_value(&mut body, &reply).expect("encode reply");
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
    frame.extend_from_slice(&body);
    let _ = stream.write_all(&frame);
    let _ = stream.flush();
}

fn field<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    value.as_map().and_then(|entries| {
        entries
            .iter()
            .find(|(k, _)| k.as_str() == Some(key))
            .map(|(_, v)| v)
    })
}

#[test]
fn skeptic_r1_1_wait_heartbeat_tick_sleeps_while_batch_in_flight_and_exits_on_force_close() {
    // 1A. Stopped with in_flight_batches > 0 and empty active_leases (e.g. after move_to_delayed)
    // must still sleep for the heartbeat interval instead of returning in 0 ns and spinning.
    let sync = Arc::new(WorkerSync::new());
    let done = AtomicBool::new(false);
    let batch_guard = sync.enter_in_flight_batch();
    assert!(!sync.signal_stop_and_check_idle());
    let started = Instant::now();
    let keep_running = sync.wait_heartbeat_tick(Duration::from_millis(80), &done);
    let elapsed = started.elapsed();
    assert!(
        keep_running,
        "wait_heartbeat_tick must keep running while batch is in flight"
    );
    assert!(
        elapsed >= Duration::from_millis(50),
        "wait_heartbeat_tick must sleep while batch is in flight even with empty active_leases (returned in {elapsed:?})"
    );

    // 1B. Dropping the last in_flight_batch while stopped must wake a long heartbeat wait promptly.
    let sync_drop = sync.clone();
    let releaser = thread::spawn(move || {
        thread::sleep(Duration::from_millis(40));
        drop(batch_guard);
    });
    let wake_started = Instant::now();
    let keep_after_drain = sync_drop.wait_heartbeat_tick(Duration::from_secs(10), &done);
    let wake_elapsed = wake_started.elapsed();
    releaser.join().expect("releaser");
    assert!(
        !keep_after_drain,
        "wait_heartbeat_tick must signal exit once stopped and drained"
    );
    assert!(
        wake_elapsed < Duration::from_millis(400),
        "dropping last in_flight_batch while stopped must wake wait_heartbeat_tick promptly (took {wake_elapsed:?})"
    );
}

#[test]
fn skeptic_r1_1_batch_heartbeat_exits_on_force_close_instead_of_spinning() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nb");
    let stop_srv = Arc::new(AtomicBool::new(false));
    let jhb_count = Arc::new(AtomicUsize::new(0));
    let (stop_s, jhb_s) = (stop_srv.clone(), jhb_count.clone());
    let server = thread::spawn(move || {
        let mut conns = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                    let jhb = jhb_s.clone();
                    conns.push(thread::spawn(move || {
                        while let Some(req) = read_frame(&mut stream) {
                            let cmd = field(&req, "cmd").and_then(Value::as_str).unwrap_or("");
                            let id = field(&req, "reqId")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            if cmd == "JobHeartbeatB" {
                                jhb.fetch_add(1, Ordering::SeqCst);
                            }
                            write_ok(&mut stream, id);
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

    let worker = Worker::new(
        "batch-hb-spin",
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
                ..Default::default()
            },
            heartbeat_interval: Some(Duration::from_millis(60)),
            ..Default::default()
        },
    );
    let _batch = worker.sync.enter_in_flight_batch();
    let (_lease, _, _) = worker
        .sync
        .register_active_lease("j-spin".into(), "tok-spin".into());
    let hb = worker
        .start_batch_job_heartbeat()
        .expect("spawn batch hb")
        .expect("batch hb guard");
    thread::sleep(Duration::from_millis(15));
    worker.sync.signal_force_close();
    let exit_deadline = Instant::now() + Duration::from_millis(250);
    while !hb.handle.as_ref().expect("hb handle").is_finished() && Instant::now() < exit_deadline {
        thread::sleep(Duration::from_millis(5));
    }
    let exited_before_drop = hb.handle.as_ref().expect("hb handle").is_finished();
    drop(hb);
    worker.job_heartbeat_connection.close();
    stop_srv.store(true, Ordering::Release);
    server.join().expect("mock server");

    assert!(
        exited_before_drop,
        "start_batch_job_heartbeat thread must exit promptly on force_closing before guard drop"
    );
    assert_eq!(
        jhb_count.load(Ordering::SeqCst),
        0,
        "start_batch_job_heartbeat must exit immediately on force_closing instead of spinning JobHeartbeatB"
    );
}

#[test]
fn skeptic_r1_2_stop_before_lease_registration_keeps_worker_heartbeat_alive() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nb");
    let stop_srv = Arc::new(AtomicBool::new(false));
    let late_jhb = Arc::new(AtomicUsize::new(0));
    let (stop_s, late_s) = (stop_srv.clone(), late_jhb.clone());
    let server = thread::spawn(move || {
        let mut conns = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                    let late = late_s.clone();
                    conns.push(thread::spawn(move || {
                        while let Some(req) = read_frame(&mut stream) {
                            let cmd = field(&req, "cmd").and_then(Value::as_str).unwrap_or("");
                            let id = field(&req, "reqId")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            if cmd == "JobHeartbeatB" {
                                if let Some(ids) = field(&req, "ids").and_then(Value::as_array) {
                                    if ids.iter().any(|v| v.as_str() == Some("j-late")) {
                                        late.fetch_add(1, Ordering::SeqCst);
                                    }
                                }
                            }
                            write_ok(&mut stream, id);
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

    let worker = Worker::new(
        "stop-before-lease",
        |_| Ok(Value::Nil),
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
                ..Default::default()
            },
            heartbeat_interval: Some(Duration::from_millis(30)),
            ..Default::default()
        },
    );
    let hb = worker
        .start_worker_heartbeat()
        .expect("spawn worker hb")
        .expect("worker hb guard");
    let batch_guard = worker.sync.enter_in_flight_batch();
    worker.stop();
    // Let at least one heartbeat tick fire while active_leases is still empty.
    thread::sleep(Duration::from_millis(70));
    let (lease_guard, _, _) = worker
        .sync
        .register_active_lease("j-late".into(), "tok-late".into());
    thread::sleep(Duration::from_millis(120));
    drop(lease_guard);
    drop(batch_guard);
    let drain_deadline = Instant::now() + Duration::from_millis(250);
    while !hb.handle.as_ref().expect("hb handle").is_finished() && Instant::now() < drain_deadline {
        thread::sleep(Duration::from_millis(5));
    }
    let exited_after_drain = hb.handle.as_ref().expect("hb handle").is_finished();
    drop(hb);
    worker.close();
    stop_srv.store(true, Ordering::Release);
    server.join().expect("mock server");

    assert!(
        exited_after_drain,
        "worker heartbeat thread must exit promptly once stopped and in_flight_batches drops to 0"
    );
    assert!(
        late_jhb.load(Ordering::SeqCst) >= 1,
        "worker heartbeat thread must stay alive after stop() while in_flight_batches > 0"
    );
}
