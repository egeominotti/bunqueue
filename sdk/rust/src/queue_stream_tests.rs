use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;

use rmpv::{Value, encode::write_value};

use crate::job_stream_tests::{field, kv};
use crate::real_test_broker::{ProxyAction, RealBroker, RealTcpProxy, frame_cmd, unique_queue};
use crate::{
    ConnectionOptions, Error, JobOptions, JobStreamChunk, JobStreamEvent, Queue, Worker,
    WorkerOptions,
};

fn stream_frame(job_id: &str, seq: u64, event: &str, data: &str, ts: i64) -> Value {
    kv([
        ("type", Value::from("stream")),
        ("jobId", Value::from(job_id)),
        (
            "chunk",
            kv([
                ("seq", Value::from(seq)),
                ("event", Value::from(event)),
                ("data", Value::from(data)),
                ("timestamp", Value::from(ts)),
            ]),
        ),
    ])
}

fn encode_framed(value: &Value) -> Vec<u8> {
    let mut body = Vec::new();
    write_value(&mut body, value).expect("encode msgpack");
    let mut out = Vec::with_capacity(4 + body.len());
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(&body);
    out
}

#[test]
fn stream_job_dedups_buffers_pre_ack_unsubscribes_and_surfaces_eof() {
    let broker = RealBroker::start_with_env(&[("AUTH_TOKENS", "secret")]);
    let qname = unique_queue("stream-sub");
    let direct_opts = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: broker.port,
        token: Some("secret".into()),
        ..Default::default()
    };
    let direct_queue = Queue::new(qname.clone(), direct_opts.clone());

    let j1 = direct_queue
        .add("j1", Value::Nil, JobOptions::default())
        .expect("enqueue j1");
    let j2 = direct_queue
        .add("j2", Value::Nil, JobOptions::default())
        .expect("enqueue j2");
    let j3 = direct_queue
        .add("j3", Value::Nil, JobOptions::default())
        .expect("enqueue j3");
    let (j1_id, j2_id, j3_id) = (j1.id(), j2.id(), j3.id());

    let (ready1_tx, ready1_rx) = mpsc::channel();
    let (finish1_tx, finish1_rx) = mpsc::channel();
    let (ready2_tx, ready2_rx) = mpsc::channel();
    let (finish2_tx, finish2_rx) = mpsc::channel();
    let (ready3_tx, ready3_rx) = mpsc::channel();
    let (trigger3_tx, trigger3_rx) = mpsc::channel();

    let (r1_tx, f1_rx) = (
        Arc::new(Mutex::new(Some(ready1_tx))),
        Arc::new(Mutex::new(finish1_rx)),
    );
    let (r2_tx, f2_rx) = (
        Arc::new(Mutex::new(Some(ready2_tx))),
        Arc::new(Mutex::new(finish2_rx)),
    );
    let (r3_tx, t3_rx) = (
        Arc::new(Mutex::new(Some(ready3_tx))),
        Arc::new(Mutex::new(trigger3_rx)),
    );

    let worker = Worker::new(
        qname.clone(),
        move |job| match job.name().as_str() {
            "j1" => {
                job.stream_event("token", Value::from("old"))
                    .expect("j1 seq 1");
                job.stream_event("token", Value::from("A"))
                    .expect("j1 seq 2");
                if let Some(tx) = r1_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let _ = f1_rx.lock().unwrap().recv_timeout(Duration::from_secs(5));
                job.stream_event("token", Value::from("B"))
                    .expect("j1 seq 3");
                Ok(Value::from("AB"))
            }
            "j2" => {
                job.stream_event("token", Value::from("first"))
                    .expect("j2 seq 1");
                job.stream_event("token", Value::from("queued"))
                    .expect("j2 seq 2");
                if let Some(tx) = r2_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let _ = f2_rx.lock().unwrap().recv_timeout(Duration::from_secs(5));
                Ok(Value::from("j2-done"))
            }
            "j3" => {
                if let Some(tx) = r3_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let _ = t3_rx.lock().unwrap().recv_timeout(Duration::from_secs(5));
                job.stream_event("token", Value::from("trigger-eof"))
                    .expect("j3 seq 1");
                Ok(Value::from("j3-done"))
            }
            _ => Ok(Value::Nil),
        },
        WorkerOptions {
            connection: direct_opts,
            concurrency: 3,
            batch_size: 3,
            poll_timeout_ms: 50,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    let runner = worker.clone();
    let worker_handle = thread::spawn(move || runner.run());

    ready1_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("j1 active with seq 1..=2");
    ready2_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("j2 active with seq 1..=2");
    ready3_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("j3 active");

    let j1_resp = j1_id.clone();
    let j3_resp = j3_id.clone();
    let proxy = RealTcpProxy::start(
        broker.port,
        None,
        Some(Arc::new(move |resp| {
            // For j1's real SubscribeJobStream ACK: inject a pre-ACK chunk (seq 2),
            // forward the real ACK, then inject stale (seq 1), duplicate (seq 2),
            // unrelated job ("other"), and server event noise frames to test client filtering.
            if let Some(data) = field(resp, "data") {
                if field(data, "subscribed") == Some(&Value::from(true))
                    && field(data, "id").and_then(Value::as_str) == Some(j1_resp.as_str())
                {
                    let mut raw = Vec::new();
                    raw.extend_from_slice(&encode_framed(&stream_frame(
                        &j1_resp, 2, "token", "A", 100,
                    )));
                    raw.extend_from_slice(&encode_framed(resp));
                    raw.extend_from_slice(&encode_framed(&stream_frame(
                        &j1_resp, 1, "token", "old", 99,
                    )));
                    raw.extend_from_slice(&encode_framed(&stream_frame(
                        &j1_resp, 2, "token", "dup", 100,
                    )));
                    raw.extend_from_slice(&encode_framed(&stream_frame(
                        "other", 9, "token", "x", 101,
                    )));
                    raw.extend_from_slice(&encode_framed(&kv([("type", Value::from("event"))])));
                    return ProxyAction::RawBytes(raw);
                }
            }
            // For j3: drop the TCP socket when the real broker pushes the first live stream frame.
            if field(resp, "type") == Some(&Value::from("stream"))
                && field(resp, "jobId").and_then(Value::as_str) == Some(j3_resp.as_str())
            {
                return ProxyAction::Drop;
            }
            ProxyAction::Forward
        })),
    );

    let queue = Queue::new(
        qname,
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: proxy.port,
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    // 1. Subscribe to j1 after_seq=1: receives pre-ACK chunk 2, filters stale/dup/other/event,
    // then receives real chunk 3 + real streamEnd from the broker.
    let mut sub = queue.stream_job(&j1_id, 1).expect("subscribe j1");
    assert_eq!(sub.job_id(), j1_id.as_str());
    let _ = finish1_tx.send(());
    let events: Vec<_> = (&mut sub)
        .collect::<crate::Result<Vec<_>>>()
        .expect("collect events");
    assert_eq!(sub.last_seen_seq(), 3);
    assert_eq!(sub.next_event().expect("after done"), None);
    sub.close();

    assert_eq!(events.len(), 3);
    assert_eq!(
        events[0],
        JobStreamEvent::Chunk(JobStreamChunk {
            seq: 2,
            event: "token".into(),
            data: Value::from("A"),
            timestamp: 100,
        })
    );
    assert!(matches!(
        &events[1],
        JobStreamEvent::Chunk(c)
            if c.seq == 3 && c.event == "token" && c.data == Value::from("B") && c.timestamp > 0
    ));
    assert_eq!(
        events[2],
        JobStreamEvent::Done {
            job_id: j1_id,
            state: "completed".into(),
            result: Some(Value::from("AB")),
            error: None,
            truncated: false,
        }
    );

    // 2. Subscribe to j2, read first chunk, close early -> sends UnsubscribeJobStream to real broker.
    let mut sub2 = queue.stream_job(&j2_id, 0).expect("subscribe j2");
    assert!(matches!(
        sub2.next_event().expect("first"),
        Some(JobStreamEvent::Chunk(c)) if c.seq == 1
    ));
    sub2.close();
    let _ = finish2_tx.send(());

    // 3. Subscribe to j3, drop wire on first pushed stream chunk -> surfaces EOF as Connection error.
    let mut sub3 = queue.stream_job(&j3_id, 0).expect("subscribe j3");
    let _ = trigger3_tx.send(());
    assert!(matches!(sub3.next_event(), Err(Error::Connection(_))));
    assert_eq!(sub3.next_event().expect("after err"), None);

    queue.close();
    worker.stop();
    worker_handle
        .join()
        .expect("worker thread")
        .expect("clean stop");
    worker.close();

    let recorded = proxy.recorded_commands();
    let auth_count = recorded.iter().filter(|c| frame_cmd(c) == "Auth").count();
    assert_eq!(auth_count, 3, "every dedicated stream connection must Auth");
    let unsub_ids: Vec<String> = recorded
        .iter()
        .filter(|c| frame_cmd(c) == "UnsubscribeJobStream")
        .filter_map(|c| field(c, "id").and_then(Value::as_str).map(str::to_owned))
        .collect();
    assert_eq!(unsub_ids, vec![j2_id]);

    direct_queue.obliterate().expect("cleanup queue");
    direct_queue.close();
}
