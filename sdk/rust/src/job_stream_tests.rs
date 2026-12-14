use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use rmpv::Value;

use crate::real_test_broker::{RealBroker, RealTcpProxy, frame_cmd, unique_queue};
use crate::wire::{MAX_SAFE_INT, get, map};
use crate::{
    Connection, ConnectionOptions, Error, Job, JobOptions, MAX_STREAM_CHUNK_BYTES, Queue, Worker,
    WorkerOptions,
};

pub(crate) fn field<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    value.as_map().and_then(|entries| get(entries, key))
}

pub(crate) fn kv<const N: usize>(pairs: [(&str, Value); N]) -> Value {
    Value::Map(
        pairs
            .into_iter()
            .map(|(k, v)| (Value::from(k), v))
            .collect(),
    )
}

fn make_job(port: u16, id: &str, token: Option<&str>) -> Job {
    let conn = Connection::new(ConnectionOptions {
        host: "127.0.0.1".into(),
        port,
        ..Default::default()
    });
    Job::new(
        map([("id", Value::from(id)), ("queue", Value::from("q"))]),
        conn,
        token.map(str::to_owned),
    )
}

#[test]
fn rejects_invalid_event_and_data_before_io() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind guard");
    let port = listener.local_addr().expect("addr").port();
    listener.set_nonblocking(true).expect("nonblocking");

    let job = make_job(port, "job-1", Some("tok-1"));
    let too_long = "x".repeat(65);
    let too_long_utf16 = "🚀".repeat(33);
    for bad in [
        "",
        "   ",
        "done",
        " done ",
        "tok\nen",
        "tok\ren",
        "tok\0en",
        "token\n",
        too_long.as_str(),
        too_long_utf16.as_str(),
    ] {
        assert!(matches!(
            job.stream_event(bad, Value::from("hi")),
            Err(Error::Command(_))
        ));
    }
    let oversized = Value::from("a".repeat(MAX_STREAM_CHUNK_BYTES - 1));
    assert!(matches!(job.stream(oversized), Err(Error::Command(_))));
    assert!(job.stream(Value::Ext(7, vec![1])).is_err());
    assert!(
        job.stream(Value::Map(vec![(Value::from(1), Value::from("v"))]))
            .is_err()
    );

    let queue = Queue::new(
        "q",
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port,
            ..Default::default()
        },
    );
    assert!(matches!(
        queue.get_job_stream("", 0, None),
        Err(Error::Command(_))
    ));
    assert!(matches!(
        queue.get_job_stream("job-1", MAX_SAFE_INT + 1, None),
        Err(Error::Command(_))
    ));
    assert!(matches!(
        queue.get_job_stream("job-1", 0, Some(0)),
        Err(Error::Command(_))
    ));
    assert!(matches!(queue.stream_job("", 0), Err(Error::Command(_))));
    assert!(matches!(
        queue.stream_job("job-1", MAX_SAFE_INT + 1),
        Err(Error::Command(_))
    ));
    assert!(
        listener.accept().is_err(),
        "must not connect on invalid input"
    );
}

#[test]
fn job_stream_sends_wire_frame_preserving_nil_and_optional_token() {
    let broker = RealBroker::start();
    let proxy = RealTcpProxy::start(broker.port, None, None);
    let qname = unique_queue("stream-wire");
    let queue = Queue::new(
        qname.clone(),
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: broker.port,
            ..Default::default()
        },
    );
    queue
        .add("stream-target", Value::Nil, JobOptions::default())
        .expect("enqueue job");

    let proxy_port = proxy.port;
    let observed_token: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let observed_token_p = observed_token.clone();

    let worker = Worker::new(
        qname,
        move |job| {
            let tok = job.token().expect("active lease token").to_owned();
            *observed_token_p.lock().expect("lock") = Some(tok);

            let r1 = job
                .stream_event("  token  ", Value::Nil)
                .expect("stream nil");
            assert_eq!(r1.seq, 1);
            assert_eq!(r1.event, "token");
            assert!(r1.timestamp > 0);

            let untokened_conn = Connection::new(ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy_port,
                ..Default::default()
            });
            let untokened = Job::new(job.raw().to_vec(), untokened_conn, None);
            let r2 = untokened
                .stream(Value::from("a".repeat(MAX_STREAM_CHUNK_BYTES - 2)))
                .expect("exact 64 KiB");
            assert_eq!(r2.seq, 2);
            assert_eq!(r2.event, "chunk");
            untokened.connection.close();

            Ok(Value::from("done"))
        },
        WorkerOptions {
            connection: ConnectionOptions {
                host: "127.0.0.1".into(),
                port: proxy_port,
                ..Default::default()
            },
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 50,
            heartbeat_interval: None,
            ..Default::default()
        },
    );

    assert_eq!(worker.run_once().expect("process streaming job"), 1);
    worker.close();

    let real_token = observed_token
        .lock()
        .expect("lock")
        .clone()
        .expect("captured token");
    let frames: Vec<Value> = proxy
        .recorded_commands()
        .into_iter()
        .filter(|c| frame_cmd(c) == "StreamChunk")
        .collect();
    assert_eq!(frames.len(), 2);
    assert_eq!(field(&frames[0], "cmd"), Some(&Value::from("StreamChunk")));
    assert_eq!(field(&frames[0], "event"), Some(&Value::from("token")));
    assert_eq!(field(&frames[0], "data"), Some(&Value::Nil));
    assert_eq!(field(&frames[0], "token"), Some(&Value::from(real_token)));
    assert_eq!(field(&frames[1], "event"), Some(&Value::from("chunk")));
    assert_eq!(field(&frames[1], "token"), None);

    queue.obliterate().expect("cleanup queue");
    queue.close();
}

#[test]
fn get_job_stream_clamps_limit_and_parses_result() {
    let broker = RealBroker::start();
    let qname = unique_queue("stream-snap");
    let direct_opts = ConnectionOptions {
        host: "127.0.0.1".into(),
        port: broker.port,
        ..Default::default()
    };
    let direct_queue = Queue::new(qname.clone(), direct_opts.clone());
    let job = direct_queue
        .add("snap-job", Value::Nil, JobOptions::default())
        .expect("enqueue job");

    let worker = Worker::new(
        qname.clone(),
        |active| {
            active
                .stream_event("token", Value::from("hello"))
                .expect("chunk 1");
            active
                .stream_event("token", Value::from("world"))
                .expect("chunk 2");
            Ok(Value::from("Hello world"))
        },
        WorkerOptions {
            connection: direct_opts,
            concurrency: 1,
            batch_size: 1,
            poll_timeout_ms: 50,
            heartbeat_interval: None,
            ..Default::default()
        },
    );
    assert_eq!(worker.run_once().expect("complete job"), 1);
    worker.close();

    let proxy = RealTcpProxy::start(broker.port, None, None);
    let queue = Queue::new(
        qname,
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: proxy.port,
            ..Default::default()
        },
    );
    let snap = queue
        .get_job_stream(&job.id(), 1, Some(5_000))
        .expect("snapshot");
    queue.close();

    assert!(snap.closed && !snap.truncated && snap.error.is_none());
    assert_eq!(snap.state.as_deref(), Some("completed"));
    assert_eq!(snap.result, Some(Value::from("Hello world")));
    assert_eq!(snap.chunks.len(), 1);
    assert_eq!(snap.chunks[0].seq, 2);
    assert_eq!(snap.chunks[0].event, "token");
    assert_eq!(snap.chunks[0].data, Value::from("world"));
    assert!(snap.chunks[0].timestamp > 0);

    let frames: Vec<Value> = proxy
        .recorded_commands()
        .into_iter()
        .filter(|c| frame_cmd(c) == "GetJobStream")
        .collect();
    assert_eq!(frames.len(), 1);
    assert_eq!(field(&frames[0], "cmd"), Some(&Value::from("GetJobStream")));
    assert_eq!(field(&frames[0], "afterSeq"), Some(&Value::from(1)));
    assert_eq!(field(&frames[0], "limit"), Some(&Value::from(1024)));

    direct_queue.obliterate().expect("cleanup queue");
    direct_queue.close();
}
