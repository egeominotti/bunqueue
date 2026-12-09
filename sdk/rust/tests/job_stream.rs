mod support;

use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bunqueue_client::{
    ConnectionOptions, Error, JobOptions, JobStreamEvent, ProcessError, Queue, TlsOptions, Value,
    Worker, WorkerOptions,
};
use support::Server;

fn unique_queue(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("rust-stream-{prefix}-{nanos}")
}

#[test]
fn live_stream_replay_and_post_completion_rejection() {
    let server = Server::start();
    let queue_name = unique_queue("live");
    let opts = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        ..Default::default()
    };
    let queue = Queue::new(queue_name.clone(), opts.clone());
    let job = queue
        .add("llm", Value::from("prompt"), JobOptions::default())
        .expect("add job");
    let job_id = job.id();

    let subscribed = Arc::new(Barrier::new(2));
    let sub_barrier = subscribed.clone();
    let sub_queue = queue.clone();
    let sub_job_id = job_id.clone();

    let reader = thread::spawn(move || {
        let mut sub = sub_queue.stream_job(&sub_job_id, 0).expect("stream_job");
        sub_barrier.wait();
        let events: Vec<_> = (&mut sub)
            .collect::<bunqueue_client::Result<Vec<_>>>()
            .expect("collect live stream");
        sub.close();
        events
    });

    subscribed.wait();
    let worker = Worker::new(
        queue_name,
        |active| {
            let r1 = active
                .stream_event("token", Value::from("Hello"))
                .map_err(|e| ProcessError::unrecoverable(e.to_string()))?;
            assert_eq!(r1.seq, 1);
            assert_eq!(r1.event, "token");
            thread::sleep(Duration::from_millis(20));
            let r2 = active
                .stream(Value::from(" "))
                .map_err(|e| ProcessError::unrecoverable(e.to_string()))?;
            assert_eq!(r2.seq, 2);
            assert_eq!(r2.event, "chunk");
            thread::sleep(Duration::from_millis(20));
            let r3 = active
                .stream_event("token", Value::from("world"))
                .map_err(|e| ProcessError::unrecoverable(e.to_string()))?;
            assert_eq!(r3.seq, 3);
            Ok(Value::from("Hello world"))
        },
        WorkerOptions {
            connection: opts,
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 200,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    assert_eq!(worker.run_once().expect("run_once"), 1);
    worker.close();

    let live_events = reader.join().expect("join reader");
    assert_eq!(live_events.len(), 4);
    assert!(
        matches!(&live_events[0], JobStreamEvent::Chunk(c) if c.seq == 1 && c.event == "token" && c.data == Value::from("Hello"))
    );
    assert!(
        matches!(&live_events[1], JobStreamEvent::Chunk(c) if c.seq == 2 && c.event == "chunk" && c.data == Value::from(" "))
    );
    assert!(
        matches!(&live_events[2], JobStreamEvent::Chunk(c) if c.seq == 3 && c.event == "token" && c.data == Value::from("world"))
    );
    assert!(matches!(
        &live_events[3],
        JobStreamEvent::Done { state, result, error: None, truncated: false, .. }
            if state == "completed" && *result == Some(Value::from("Hello world"))
    ));

    let snap = queue
        .get_job_stream(&job_id, 1, Some(1))
        .expect("get_job_stream limited");
    assert!(snap.closed);
    assert_eq!(snap.state.as_deref(), Some("completed"));
    assert_eq!(snap.chunks.len(), 1);
    assert_eq!(snap.chunks[0].seq, 2);

    let mut replay = queue.stream_job(&job_id, 1).expect("replay stream_job");
    let replayed: Vec<_> = (&mut replay)
        .collect::<bunqueue_client::Result<Vec<_>>>()
        .expect("collect replay");
    assert_eq!(replayed.len(), 3);
    assert!(matches!(&replayed[0], JobStreamEvent::Chunk(c) if c.seq == 2));
    assert!(matches!(&replayed[1], JobStreamEvent::Chunk(c) if c.seq == 3));
    assert!(matches!(&replayed[2], JobStreamEvent::Done { state, .. } if state == "completed"));

    assert!(matches!(
        job.stream(Value::from("late")),
        Err(Error::Command(_))
    ));
    queue.close();
}

#[test]
fn failed_job_closes_stream_with_error_and_tls_auth_streams_work() {
    let server = Server::start_with_env(&[("AUTH_TOKENS", "stream-secret")]);
    let queue_name = unique_queue("fail-auth");
    let opts = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: server.port,
        token: Some("stream-secret".into()),
        ..Default::default()
    };
    let queue = Queue::new(queue_name.clone(), opts.clone());
    let job = queue
        .add("fail-stream", Value::Nil, JobOptions::default())
        .expect("add failing job");

    let worker = Worker::new(
        queue_name,
        |active| {
            active
                .stream_event("log", Value::from("starting"))
                .map_err(|e| ProcessError::unrecoverable(e.to_string()))?;
            Err(ProcessError::unrecoverable("boom-stream"))
        },
        WorkerOptions {
            connection: opts,
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 200,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    assert_eq!(worker.run_once().expect("run_once"), 1);
    worker.close();

    let snap = queue
        .get_job_stream(&job.id(), 0, None)
        .expect("get_job_stream failed");
    assert!(snap.closed);
    assert_eq!(snap.state.as_deref(), Some("failed"));
    assert_eq!(snap.chunks.len(), 1);
    assert!(
        snap.error
            .as_deref()
            .unwrap_or_default()
            .contains("boom-stream")
    );

    let mut sub = queue.stream_job(&job.id(), 0).expect("stream failed job");
    let events: Vec<_> = (&mut sub)
        .collect::<bunqueue_client::Result<Vec<_>>>()
        .expect("collect failed stream");
    assert_eq!(events.len(), 2);
    assert!(matches!(
        &events[1],
        JobStreamEvent::Done { state, error: Some(err), .. }
            if state == "failed" && err.contains("boom-stream")
    ));
    queue.close();

    // Verify dedicated stream_job connection works over verified TLS.
    let tls_server = Server::start_tls();
    let tls_opts = ConnectionOptions {
        host: "localhost".into(),
        port: tls_server.port,
        tls: Some(TlsOptions {
            ca_file: tls_server.ca_file(),
        }),
        ..Default::default()
    };
    let tls_q_name = unique_queue("tls");
    let tls_queue = Queue::new(tls_q_name.clone(), tls_opts.clone());
    let tls_job = tls_queue
        .add("tls-stream", Value::from("ok"), JobOptions::default())
        .expect("add tls job");
    let tls_worker = Worker::new(
        tls_q_name,
        |active| {
            active
                .stream_event("token", Value::from("secure"))
                .map_err(|e| ProcessError::unrecoverable(e.to_string()))?;
            Ok(Value::from("done"))
        },
        WorkerOptions {
            connection: tls_opts,
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 200,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    assert_eq!(tls_worker.run_once().expect("tls run_once"), 1);
    tls_worker.close();

    let mut tls_sub = tls_queue
        .stream_job(&tls_job.id(), 0)
        .expect("tls stream_job");
    let tls_events: Vec<_> = (&mut tls_sub)
        .collect::<bunqueue_client::Result<Vec<_>>>()
        .expect("collect tls stream");
    assert_eq!(tls_events.len(), 2);
    assert!(matches!(&tls_events[0], JobStreamEvent::Chunk(c) if c.data == Value::from("secure")));
    assert!(matches!(&tls_events[1], JobStreamEvent::Done { state, .. } if state == "completed"));
    tls_queue.close();
}
