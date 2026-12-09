use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

use rmpv::{Value, decode::read_value, encode::write_value};

use crate::wire::{MAX_SAFE_INT, Map, get, map};
use crate::{
    Connection, ConnectionOptions, Error, Job, JobStreamChunk, JobStreamReceipt,
    MAX_STREAM_CHUNK_BYTES, Queue,
};

pub(crate) fn read_frame(stream: &mut TcpStream) -> Option<Value> {
    let mut header = [0_u8; 4];
    stream.read_exact(&mut header).ok()?;
    let mut body = vec![0_u8; u32::from_be_bytes(header) as usize];
    stream.read_exact(&mut body).ok()?;
    read_value(&mut body.as_slice()).ok()
}

pub(crate) fn write_frame(stream: &mut TcpStream, value: &Value) {
    let mut body = Vec::new();
    write_value(&mut body, value).expect("encode msgpack frame");
    stream
        .write_all(&(body.len() as u32).to_be_bytes())
        .expect("hdr");
    stream.write_all(&body).expect("body");
    stream.flush().expect("flush");
}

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

pub(crate) fn ok_ack(req: &Value, data: Option<Value>) -> Value {
    let mut entries = vec![
        (Value::from("ok"), Value::from(true)),
        (
            Value::from("reqId"),
            field(req, "reqId").cloned().unwrap_or(Value::Nil),
        ),
    ];
    if let Some(d) = data {
        entries.push((Value::from("data"), d));
    }
    Value::Map(entries)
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
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    let seen: Arc<Mutex<Vec<Map>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_srv = seen.clone();

    let srv = thread::spawn(move || {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().expect("accept");
            while let Some(req) = read_frame(&mut stream) {
                let seq = {
                    let mut guard = seen_srv.lock().expect("lock");
                    guard.push(req.as_map().cloned().unwrap_or_default());
                    guard.len() as u64
                };
                let data = kv([
                    ("seq", Value::F64(seq as f64)),
                    ("event", Value::from("token")),
                    ("timestamp", Value::F64(1_700_000_000_123.0)),
                ]);
                write_frame(&mut stream, &ok_ack(&req, Some(data)));
            }
        }
    });

    let active = make_job(port, "j-1", Some("lease-tok"));
    let r1 = active
        .stream_event("  token  ", Value::Nil)
        .expect("stream nil");
    assert_eq!(
        r1,
        JobStreamReceipt {
            seq: 1,
            event: "token".into(),
            timestamp: 1_700_000_000_123,
        }
    );
    active.connection.close();

    let untokened = make_job(port, "j-2", None);
    let r2 = untokened
        .stream(Value::from("a".repeat(MAX_STREAM_CHUNK_BYTES - 2)))
        .expect("exact 64 KiB");
    assert_eq!(r2.seq, 2);
    untokened.connection.close();

    srv.join().expect("join server");
    let frames = seen.lock().expect("lock");
    assert_eq!(get(&frames[0], "cmd"), Some(&Value::from("StreamChunk")));
    assert_eq!(get(&frames[0], "event"), Some(&Value::from("token")));
    assert_eq!(get(&frames[0], "data"), Some(&Value::Nil));
    assert_eq!(get(&frames[0], "token"), Some(&Value::from("lease-tok")));
    assert_eq!(get(&frames[1], "event"), Some(&Value::from("chunk")));
    assert_eq!(get(&frames[1], "token"), None);
}

#[test]
fn get_job_stream_clamps_limit_and_parses_result() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    let seen: Arc<Mutex<Vec<Map>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_srv = seen.clone();

    let srv = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        let req = read_frame(&mut stream).expect("read GetJobStream");
        seen_srv
            .lock()
            .expect("lock")
            .push(req.as_map().cloned().unwrap_or_default());
        let data = kv([
            (
                "chunks",
                Value::Array(vec![kv([
                    ("seq", Value::from(2)),
                    ("event", Value::from("token")),
                    ("data", Value::from("world")),
                    ("timestamp", Value::F64(1_700_000_000_500.0)),
                ])]),
            ),
            ("closed", Value::from(true)),
            ("state", Value::from("completed")),
            ("result", Value::from("Hello world")),
            ("truncated", Value::from(false)),
        ]);
        write_frame(&mut stream, &ok_ack(&req, Some(data)));
    });

    let queue = Queue::new(
        "q",
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port,
            ..Default::default()
        },
    );
    let snap = queue
        .get_job_stream("job-9", 1, Some(5_000))
        .expect("snapshot");
    queue.close();
    srv.join().expect("join");

    assert!(snap.closed && !snap.truncated && snap.error.is_none());
    assert_eq!(snap.state.as_deref(), Some("completed"));
    assert_eq!(snap.result, Some(Value::from("Hello world")));
    assert_eq!(
        snap.chunks,
        vec![JobStreamChunk {
            seq: 2,
            event: "token".into(),
            data: Value::from("world"),
            timestamp: 1_700_000_000_500,
        }]
    );
    let frames = seen.lock().expect("lock");
    assert_eq!(get(&frames[0], "cmd"), Some(&Value::from("GetJobStream")));
    assert_eq!(get(&frames[0], "afterSeq"), Some(&Value::from(1)));
    assert_eq!(get(&frames[0], "limit"), Some(&Value::from(1024)));
}
