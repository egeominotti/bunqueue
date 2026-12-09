use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use rmpv::Value;

use crate::job_stream_tests::{field, kv, ok_ack, read_frame, write_frame};
use crate::{ConnectionOptions, Error, JobStreamChunk, JobStreamEvent, Queue};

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

fn accept_authed(listener: &TcpListener) -> (TcpStream, Value) {
    let (mut s, _) = listener.accept().expect("accept");
    let auth = read_frame(&mut s).expect("read Auth");
    assert_eq!(field(&auth, "cmd"), Some(&Value::from("Auth")));
    write_frame(&mut s, &ok_ack(&auth, None));
    let sub = read_frame(&mut s).expect("read SubscribeJobStream");
    assert_eq!(field(&sub, "cmd"), Some(&Value::from("SubscribeJobStream")));
    (s, sub)
}

#[test]
fn stream_job_dedups_buffers_pre_ack_unsubscribes_and_surfaces_eof() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock");
    let port = listener.local_addr().expect("addr").port();
    let unsub_seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let unsub_srv = unsub_seen.clone();

    let srv = thread::spawn(move || {
        let (mut s1, sub1) = accept_authed(&listener);
        write_frame(&mut s1, &stream_frame("job-1", 2, "token", "A", 100));
        write_frame(
            &mut s1,
            &ok_ack(&sub1, Some(kv([("subscribed", Value::from(true))]))),
        );
        write_frame(&mut s1, &stream_frame("job-1", 1, "token", "old", 99));
        write_frame(&mut s1, &stream_frame("job-1", 2, "token", "dup", 100));
        write_frame(&mut s1, &stream_frame("other", 9, "token", "x", 101));
        write_frame(&mut s1, &kv([("type", Value::from("event"))]));
        write_frame(&mut s1, &stream_frame("job-1", 3, "token", "B", 102));
        write_frame(
            &mut s1,
            &kv([
                ("type", Value::from("streamEnd")),
                ("jobId", Value::from("job-1")),
                ("state", Value::from("completed")),
                ("result", Value::from("AB")),
            ]),
        );

        let (mut s2, sub2) = accept_authed(&listener);
        write_frame(&mut s2, &ok_ack(&sub2, None));
        write_frame(&mut s2, &stream_frame("job-2", 1, "token", "first", 200));
        write_frame(&mut s2, &stream_frame("job-2", 2, "token", "queued", 201));
        let _ = s2.set_read_timeout(Some(Duration::from_secs(2)));
        if let Some(unsub) = read_frame(&mut s2) {
            if field(&unsub, "cmd") == Some(&Value::from("UnsubscribeJobStream")) {
                if let Some(id) = field(&unsub, "id").and_then(Value::as_str) {
                    unsub_srv.lock().expect("lock").push(id.to_owned());
                }
                write_frame(&mut s2, &ok_ack(&unsub, None));
            }
        }

        let (mut s3, sub3) = accept_authed(&listener);
        write_frame(&mut s3, &ok_ack(&sub3, None));
        drop(s3);
    });

    let queue = Queue::new(
        "q",
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port,
            token: Some("secret".into()),
            ..Default::default()
        },
    );

    let mut sub = queue.stream_job("job-1", 1).expect("subscribe job-1");
    assert_eq!(sub.job_id(), "job-1");
    let events: Vec<_> = (&mut sub)
        .collect::<crate::Result<Vec<_>>>()
        .expect("collect events");
    assert_eq!(sub.last_seen_seq(), 3);
    assert_eq!(sub.next_event().expect("after done"), None);
    sub.close();
    assert_eq!(
        events,
        vec![
            JobStreamEvent::Chunk(JobStreamChunk {
                seq: 2,
                event: "token".into(),
                data: Value::from("A"),
                timestamp: 100,
            }),
            JobStreamEvent::Chunk(JobStreamChunk {
                seq: 3,
                event: "token".into(),
                data: Value::from("B"),
                timestamp: 102,
            }),
            JobStreamEvent::Done {
                job_id: "job-1".into(),
                state: "completed".into(),
                result: Some(Value::from("AB")),
                error: None,
                truncated: false,
            },
        ]
    );

    let mut sub2 = queue.stream_job("job-2", 0).expect("subscribe job-2");
    assert!(matches!(
        sub2.next_event().expect("first"),
        Some(JobStreamEvent::Chunk(c)) if c.seq == 1
    ));
    sub2.close();

    let mut sub3 = queue.stream_job("job-3", 0).expect("subscribe job-3");
    assert!(matches!(sub3.next_event(), Err(Error::Connection(_))));
    assert_eq!(sub3.next_event().expect("after err"), None);

    queue.close();
    srv.join().expect("join");
    assert_eq!(*unsub_seen.lock().expect("lock"), vec!["job-2".to_owned()]);
}
