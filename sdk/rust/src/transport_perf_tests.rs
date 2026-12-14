use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use rmpv::{Value, encode::write_value};

use crate::connection_frame::read_frame_with_deadline;
use crate::real_test_broker::{ProxyAction, RealBroker, RealTcpProxy, ResponseHook, unique_queue};
use crate::transport::DeadlineTcpStream;
use crate::wire::get;
use crate::{ConnectionOptions, Error, JobOptions, Queue};

#[test]
fn deadline_tcp_stream_skips_noop_flush_and_caches_unchanged_timeouts() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind loopback");
    let addr = listener.local_addr().expect("local addr");
    let peer_handle = thread::spawn(move || {
        let (mut server, _) = listener.accept().expect("accept");
        let mut recv = [0_u8; 2];
        if server.read_exact(&mut recv).is_ok() {
            let _ = server.write_all(b"ok");
            // Hold socket open without sending more bytes so stalled read times out.
            thread::sleep(Duration::from_millis(250));
        }
    });

    let client = TcpStream::connect(addr).expect("connect");
    let observer = client.try_clone().expect("clone observer fd");
    let mut stream = DeadlineTcpStream::new(client);

    // 1. Plain flush() must be a no-op without calling setsockopt(SO_SNDTIMEO).
    stream.set_deadline(Some(Instant::now() + Duration::from_secs(5)));
    stream.flush().expect("flush");
    assert_eq!(
        observer.write_timeout().expect("query write_timeout"),
        None,
        "DeadlineTcpStream::flush() must not perform a redundant setsockopt syscall"
    );

    // 2. Back-to-back writes with <= 1ms timeout delta must reuse cached SO_SNDTIMEO.
    stream.set_deadline(Some(Instant::now() + Duration::from_secs(5)));
    assert_eq!(stream.write(b"a").expect("write 1"), 1);
    let wt1 = observer
        .write_timeout()
        .expect("wt1")
        .expect("SO_SNDTIMEO set");
    stream.set_deadline(Some(Instant::now() + Duration::from_secs(5)));
    assert_eq!(stream.write(b"b").expect("write 2"), 1);
    let wt2 = observer
        .write_timeout()
        .expect("wt2")
        .expect("SO_SNDTIMEO cached");
    assert_eq!(
        wt1, wt2,
        "unchanged write timeout within 1ms must not trigger redundant setsockopt"
    );

    // 3. Back-to-back reads under the same frame deadline must reuse cached SO_RCVTIMEO.
    let frame_deadline = Instant::now() + Duration::from_secs(5);
    stream.set_deadline(Some(frame_deadline));
    let mut b1 = [0_u8; 1];
    stream.read_exact(&mut b1).expect("read byte 1");
    let rt1 = observer
        .read_timeout()
        .expect("rt1")
        .expect("SO_RCVTIMEO set");
    stream.read_exact(&mut b1).expect("read byte 2");
    let rt2 = observer
        .read_timeout()
        .expect("rt2")
        .expect("SO_RCVTIMEO cached");
    assert_eq!(
        rt1, rt2,
        "sub-millisecond reads within one frame deadline must reuse cached SO_RCVTIMEO"
    );

    // 4. Lowering deadline to 80ms on a stalled read must update SO_RCVTIMEO and fire TimedOut accurately.
    stream.set_deadline(Some(Instant::now() + Duration::from_millis(80)));
    let started = Instant::now();
    let stalled = stream.read(&mut b1);
    let elapsed = started.elapsed();
    assert!(
        stalled.is_err()
            && matches!(
                stalled.unwrap_err().kind(),
                std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
            ),
        "stalled read must time out when deadline expires"
    );
    assert!(
        elapsed >= Duration::from_millis(50) && elapsed < Duration::from_millis(400),
        "stalled read timeout must fire near 80ms deadline, took {elapsed:?}"
    );
    let rt3 = observer
        .read_timeout()
        .expect("rt3")
        .expect("SO_RCVTIMEO updated");
    assert!(
        rt3 <= Duration::from_millis(120),
        "shortened deadline must update kernel SO_RCVTIMEO, got {rt3:?}"
    );

    peer_handle.join().expect("peer");
}

#[test]
fn default_job_options_to_wire_and_buffered_framing_preserve_exact_parity() {
    assert!(
        JobOptions::default()
            .to_wire(false)
            .expect("default single")
            .is_empty()
    );
    assert!(
        JobOptions::default()
            .to_wire(true)
            .expect("default bulk")
            .is_empty()
    );

    let populated = JobOptions {
        priority: Some(3),
        delay: Some(250),
        attempts: Some(4),
        job_id: Some("cid-1".into()),
        tags: vec!["gpu".into()],
        remove_on_complete: Some(true),
        weight: Some(10),
        ..Default::default()
    };
    let single = populated.to_wire(false).expect("populated single");
    let bulk = populated.to_wire(true).expect("populated bulk");
    assert_eq!(get(&single, "jobId"), Some(&Value::from("cid-1")));
    assert_eq!(get(&single, "customId"), None);
    assert_eq!(get(&bulk, "customId"), Some(&Value::from("cid-1")));
    assert_eq!(get(&bulk, "jobId"), None);
    assert_eq!(get(&single, "priority"), Some(&Value::from(3)));
    assert_eq!(get(&single, "delay"), Some(&Value::from(250)));
    assert_eq!(get(&single, "maxAttempts"), Some(&Value::from(4)));
    assert_eq!(get(&single, "weight"), Some(&Value::from(10_u64)));
    assert_eq!(get(&single, "removeOnComplete"), Some(&Value::from(true)));

    // Buffered Socket::Plain must decode coalesced multi-frame packets and >16KiB payloads without loss.
    let broker = RealBroker::start();
    let qname = unique_queue("coalesced-frame");
    let direct_queue = Queue::new(
        qname.clone(),
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: broker.port,
            command_timeout: Duration::from_secs(5),
            ..Default::default()
        },
    );
    let big_blob = "x".repeat(40_000);
    let added = direct_queue
        .add(
            "big-job",
            Value::Map(vec![(Value::from("blob"), Value::from(big_blob.clone()))]),
            JobOptions::default(),
        )
        .expect("enqueue 40KiB job");

    let on_response: ResponseHook = Arc::new(|resp| {
        let mut coalesced = Vec::new();
        for frame_val in [
            Value::Map(vec![(Value::from("type"), Value::from("event"))]),
            resp.clone(),
        ] {
            let mut body = Vec::new();
            write_value(&mut body, &frame_val).expect("encode");
            coalesced.extend_from_slice(&(body.len() as u32).to_be_bytes());
            coalesced.extend_from_slice(&body);
        }
        ProxyAction::RawBytes(coalesced)
    });
    let proxy = RealTcpProxy::start(broker.port, None, Some(on_response));
    let proxied_queue = Queue::new(
        qname,
        ConnectionOptions {
            host: "127.0.0.1".into(),
            port: proxy.port,
            command_timeout: Duration::from_secs(5),
            ..Default::default()
        },
    );
    let fetched = proxied_queue
        .get_job(&added.id())
        .expect("coalesced event + >16KiB GetJob reply")
        .expect("job exists on real broker");
    let fetched_blob = fetched
        .data()
        .as_map()
        .and_then(|m| get(m, "blob"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    assert_eq!(fetched_blob.as_deref(), Some(big_blob.as_str()));
    proxied_queue.close();
    direct_queue.obliterate().expect("cleanup queue");
    direct_queue.close();

    // Expired deadline on read_frame_with_deadline must return Error::Timeout immediately.
    let (a, _b) = {
        let l = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let c = TcpStream::connect(l.local_addr().unwrap()).unwrap();
        let (s, _) = l.accept().unwrap();
        (c, s)
    };
    let mut plain_sock = crate::transport::Socket::plain(DeadlineTcpStream::new(a));
    let expired = Instant::now()
        .checked_sub(Duration::from_millis(5))
        .unwrap_or_else(Instant::now);
    assert!(matches!(
        read_frame_with_deadline(&mut plain_sock, expired),
        Err(Error::Timeout(_))
    ));
}
