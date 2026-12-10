use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::worker_pool_tests::{mock_field, mock_ok_reply, read_mock_frame, write_mock_frame};
use crate::{ConnectionOptions, Worker, WorkerOptions};

#[test]
fn continuous_pull_bypasses_slow_job_wave_barrier_and_coalesces_ackb() {
    const TOTAL_JOBS: usize = 28;
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nb");

    let stop_srv = Arc::new(AtomicBool::new(false));
    let next_job = Arc::new(AtomicUsize::new(0));
    let settled_acks = Arc::new(AtomicUsize::new(0));
    let single_acks = Arc::new(AtomicUsize::new(0));
    let batch_acks = Arc::new(AtomicUsize::new(0));
    let max_ackb_len = Arc::new(AtomicUsize::new(0));
    let slow_active = Arc::new(AtomicBool::new(false));
    let pulls_while_slow = Arc::new(Mutex::new(Vec::<usize>::new()));

    let (stop_s, next_s, acks_s, sack_s, back_s, max_s, slow_s, pulls_s) = (
        stop_srv.clone(),
        next_job.clone(),
        settled_acks.clone(),
        single_acks.clone(),
        batch_acks.clone(),
        max_ackb_len.clone(),
        slow_active.clone(),
        pulls_while_slow.clone(),
    );

    let server = thread::spawn(move || {
        let mut conns = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_millis(250)));
                    let (stop_c, next_c, acks_c, sack_c, back_c, max_c, slow_c, pulls_c) = (
                        stop_s.clone(),
                        next_s.clone(),
                        acks_s.clone(),
                        sack_s.clone(),
                        back_s.clone(),
                        max_s.clone(),
                        slow_s.clone(),
                        pulls_s.clone(),
                    );
                    conns.push(thread::spawn(move || {
                        while !stop_c.load(Ordering::Acquire) {
                            let Some(req) = read_mock_frame(&mut stream) else {
                                continue;
                            };
                            let cmd = mock_field(&req, "cmd")
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            let req_id = mock_field(&req, "reqId")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            match cmd {
                                "RegisterWorker" | "UnregisterWorker" => {
                                    write_mock_frame(&mut stream, &mock_ok_reply(req_id));
                                }
                                "PULLB" => {
                                    let want = mock_field(&req, "count")
                                        .and_then(Value::as_i64)
                                        .unwrap_or(1)
                                        .max(1)
                                        as usize;
                                    if slow_c.load(Ordering::Acquire) {
                                        pulls_c.lock().unwrap().push(want);
                                    }
                                    let mut jobs = Vec::new();
                                    let mut tokens = Vec::new();
                                    for _ in 0..want {
                                        let idx = next_c.fetch_add(1, Ordering::SeqCst);
                                        if idx >= TOTAL_JOBS {
                                            break;
                                        }
                                        let kind = if idx == 0 { "slow" } else { "fast" };
                                        jobs.push(Value::Map(vec![
                                            (Value::from("id"), Value::from(format!("j-{idx}"))),
                                            (Value::from("name"), Value::from(kind)),
                                        ]));
                                        tokens.push(Value::from(format!("tok-{idx}")));
                                    }
                                    write_mock_frame(
                                        &mut stream,
                                        &Value::Map(vec![
                                            (Value::from("ok"), Value::from(true)),
                                            (Value::from("reqId"), Value::from(req_id)),
                                            (Value::from("jobs"), Value::Array(jobs)),
                                            (Value::from("tokens"), Value::Array(tokens)),
                                        ]),
                                    );
                                }
                                "ACK" => {
                                    sack_c.fetch_add(1, Ordering::SeqCst);
                                    acks_c.fetch_add(1, Ordering::SeqCst);
                                    write_mock_frame(&mut stream, &mock_ok_reply(req_id));
                                }
                                "ACKB" => {
                                    let n = mock_field(&req, "ids")
                                        .and_then(Value::as_array)
                                        .map_or(0, Vec::len);
                                    back_c.fetch_add(1, Ordering::SeqCst);
                                    max_c.fetch_max(n, Ordering::SeqCst);
                                    acks_c.fetch_add(n, Ordering::SeqCst);
                                    write_mock_frame(&mut stream, &mock_ok_reply(req_id));
                                }
                                _ => break,
                            }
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

    let settled_while_slow = Arc::new(AtomicUsize::new(0));
    let (slow_p, acks_p, settled_p) = (
        slow_active.clone(),
        settled_acks.clone(),
        settled_while_slow.clone(),
    );
    let worker = Worker::new(
        "wave-free",
        move |job| {
            if job.name() == "slow" {
                slow_p.store(true, Ordering::Release);
                thread::sleep(Duration::from_millis(120));
                settled_p.store(acks_p.load(Ordering::Acquire), Ordering::Release);
                slow_p.store(false, Ordering::Release);
                Ok(Value::from("slow-done"))
            } else {
                thread::sleep(Duration::from_micros(500));
                Ok(Value::from("fast-done"))
            }
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port,
                ..Default::default()
            },
            concurrency: 4,
            batch_size: 4,
            poll_timeout_ms: 10,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let handle = thread::spawn(move || runner.run());

    let deadline = Instant::now() + Duration::from_secs(5);
    while settled_acks.load(Ordering::Acquire) < TOTAL_JOBS && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    worker.stop();
    handle.join().expect("worker thread").expect("clean stop");
    worker.close();
    stop_srv.store(true, Ordering::Release);
    server.join().expect("mock server");

    assert_eq!(settled_acks.load(Ordering::Acquire), TOTAL_JOBS);
    let fast_during_slow = settled_while_slow.load(Ordering::Acquire);
    assert!(
        fast_during_slow >= 15,
        "fast slots must keep pulling & settling while 120ms slow job runs (expected >= 15 settled, got {fast_during_slow})"
    );
    assert!(
        batch_acks.load(Ordering::Acquire) >= 1 && max_ackb_len.load(Ordering::Acquire) >= 2,
        "concurrent fast completions must coalesce into ACKB (batch_acks={}, max_len={})",
        batch_acks.load(Ordering::Acquire),
        max_ackb_len.load(Ordering::Acquire)
    );
    assert!(
        single_acks.load(Ordering::Acquire) >= 1,
        "lone trailing completion must flush as single ACK for wire compatibility"
    );
    let mid_pulls = pulls_while_slow.lock().unwrap().clone();
    assert!(
        !mid_pulls.is_empty() && mid_pulls.iter().all(|&c| (1..=3).contains(&c)),
        "PULLB while 1 slot busy must request 1..=3 free slots, got {mid_pulls:?}"
    );
}
