//! Real spawned `bunqueue` broker + transparent loopback TCP fault proxy for unit tests.
#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rmpv::Value;

static STARTUP_LOCK: Mutex<()> = Mutex::new(());
static UNIQUE_COUNTER: AtomicU64 = AtomicU64::new(1);

pub fn unique_queue(prefix: &str) -> String {
    let n = UNIQUE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("rust-{prefix}-{nanos:x}-{n}")
}

pub struct RealBroker {
    child: Option<Child>,
    pub port: u16,
    data_dir: PathBuf,
}

impl RealBroker {
    pub fn start() -> Self {
        Self::start_with_env(&[])
    }

    pub fn start_with_env(extra_env: &[(&str, &str)]) -> Self {
        let _guard = STARTUP_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let tcp_res = TcpListener::bind(("127.0.0.1", 0)).expect("reserve TCP port");
        let http_res = TcpListener::bind(("127.0.0.1", 0)).expect("reserve HTTP port");
        let port = tcp_res.local_addr().expect("tcp addr").port();
        let http_port = http_res.local_addr().expect("http addr").port();
        let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let n = UNIQUE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let data_dir = std::env::temp_dir().join(format!("bunqueue-rust-unit-{nanos}-{n}"));
        std::fs::create_dir_all(&data_dir).expect("create temp data dir");
        drop((tcp_res, http_res));

        let mut command = Command::new("bun");
        command
            .arg("src/main.ts")
            .current_dir(repo)
            .env("HOST", "127.0.0.1")
            .env("TCP_PORT", port.to_string())
            .env("HTTP_PORT", http_port.to_string())
            .env("BUNQUEUE_DATA_PATH", data_dir.join("bunq.db"))
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        for (k, v) in extra_env {
            command.env(k, v);
        }
        let child = command.spawn().expect("spawn real bunqueue server");
        let mut broker = Self {
            child: Some(child),
            port,
            data_dir,
        };
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if let Some(status) = broker
                .child
                .as_mut()
                .and_then(|c| c.try_wait().ok().flatten())
            {
                panic!("real bunqueue broker exited early ({status}) on port {port}");
            }
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                return broker;
            }
            thread::sleep(Duration::from_millis(50));
        }
        panic!("real bunqueue broker did not start within 15s on port {port}");
    }
}

impl Drop for RealBroker {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = std::fs::remove_dir_all(&self.data_dir);
    }
}

pub enum ProxyAction {
    Forward,
    Hold,
    Drop,
    Reply(Value),
    RawBytes(Vec<u8>),
    Delay(Duration),
}

pub type RequestHook = Arc<dyn Fn(&str, &Value) -> ProxyAction + Send + Sync>;
pub type ResponseHook = Arc<dyn Fn(&Value) -> ProxyAction + Send + Sync>;

const MAX_FRAME_SIZE: usize = 64 * 1024 * 1024;

pub fn read_wire_frame(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).ok()?;
    let len = u32::from_be_bytes(hdr) as usize;
    if len == 0 || len > MAX_FRAME_SIZE {
        return None;
    }
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body).ok()?;
    Some(body)
}

pub fn write_wire_raw(stream: &mut TcpStream, body: &[u8]) -> std::io::Result<()> {
    let len = u32::try_from(body.len()).expect("frame fits u32");
    stream.write_all(&len.to_be_bytes())?;
    stream.write_all(body)?;
    stream.flush()
}

pub fn write_wire_value(stream: &mut TcpStream, value: &Value) -> std::io::Result<()> {
    let mut body = Vec::new();
    rmpv::encode::write_value(&mut body, value).expect("encode msgpack");
    write_wire_raw(stream, &body)
}

pub fn frame_cmd(value: &Value) -> &str {
    value
        .as_map()
        .and_then(|m| {
            m.iter()
                .find_map(|(k, v)| (k.as_str() == Some("cmd")).then(|| v.as_str())?)
        })
        .unwrap_or("")
}

fn attach_req_id(req: &Value, reply: Value) -> Value {
    let req_id = req.as_map().and_then(|m| {
        m.iter()
            .find(|(k, _)| k.as_str() == Some("reqId"))
            .map(|(_, v)| v.clone())
    });
    match (req_id, reply) {
        (Some(id), Value::Map(mut entries)) => {
            if !entries.iter().any(|(k, _)| k.as_str() == Some("reqId")) {
                entries.push((Value::from("reqId"), id));
            }
            Value::Map(entries)
        }
        (_, other) => other,
    }
}

fn apply_out_action(
    client_write: &Arc<Mutex<TcpStream>>,
    body: &[u8],
    action: ProxyAction,
    forward_to: Option<&mut TcpStream>,
    req_for_id: Option<&Value>,
) -> bool {
    match action {
        ProxyAction::Hold => true,
        ProxyAction::Drop => false,
        ProxyAction::Reply(val) => {
            let final_val = req_for_id.map_or(val.clone(), |r| attach_req_id(r, val));
            write_wire_value(&mut client_write.lock().expect("lock"), &final_val).is_ok()
        }
        ProxyAction::RawBytes(bytes) => {
            let mut g = client_write.lock().expect("lock");
            g.write_all(&bytes).is_ok() && g.flush().is_ok()
        }
        ProxyAction::Delay(d) => {
            thread::sleep(d);
            match forward_to {
                Some(up) => write_wire_raw(up, body).is_ok(),
                None => write_wire_raw(&mut client_write.lock().expect("lock"), body).is_ok(),
            }
        }
        ProxyAction::Forward => match forward_to {
            Some(up) => write_wire_raw(up, body).is_ok(),
            None => write_wire_raw(&mut client_write.lock().expect("lock"), body).is_ok(),
        },
    }
}

pub struct RealTcpProxy {
    pub port: u16,
    pub commands: Arc<Mutex<Vec<Value>>>,
    stop: Arc<AtomicBool>,
    streams: Arc<Mutex<Vec<TcpStream>>>,
    accept_handle: Option<JoinHandle<()>>,
}

impl RealTcpProxy {
    pub fn start(
        upstream_port: u16,
        on_request: Option<RequestHook>,
        on_response: Option<ResponseHook>,
    ) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind real proxy");
        let port = listener.local_addr().expect("proxy addr").port();
        listener.set_nonblocking(true).expect("nonblocking");
        let commands = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let streams: Arc<Mutex<Vec<TcpStream>>> = Arc::new(Mutex::new(Vec::new()));
        let (c_bg, s_bg, st_bg) = (
            Arc::clone(&commands),
            Arc::clone(&stop),
            Arc::clone(&streams),
        );

        let accept_handle = thread::spawn(move || {
            let mut workers = Vec::new();
            while !s_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((client, _)) => {
                        let _ = client.set_nonblocking(false);
                        if let Ok(d) = client.try_clone() {
                            st_bg.lock().expect("lock").push(d);
                        }
                        let (c, s, st, rh, sh) = (
                            Arc::clone(&c_bg),
                            Arc::clone(&s_bg),
                            Arc::clone(&st_bg),
                            on_request.clone(),
                            on_response.clone(),
                        );
                        workers.push(thread::spawn(move || {
                            proxy_conn(client, upstream_port, c, s, st, rh, sh);
                        }));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
            for w in workers {
                let _ = w.join();
            }
        });
        Self {
            port,
            commands,
            stop,
            streams,
            accept_handle: Some(accept_handle),
        }
    }

    pub fn recorded_commands(&self) -> Vec<Value> {
        self.commands.lock().expect("lock").clone()
    }
}

fn proxy_conn(
    mut client_read: TcpStream,
    upstream_port: u16,
    commands: Arc<Mutex<Vec<Value>>>,
    stop: Arc<AtomicBool>,
    streams: Arc<Mutex<Vec<TcpStream>>>,
    on_request: Option<RequestHook>,
    on_response: Option<ResponseHook>,
) {
    let Ok(mut up_write) = TcpStream::connect(("127.0.0.1", upstream_port)) else {
        let _ = client_read.shutdown(Shutdown::Both);
        return;
    };
    if let Ok(d) = up_write.try_clone() {
        streams.lock().expect("lock").push(d);
    }
    let (Ok(cw_raw), Ok(mut up_read)) = (client_read.try_clone(), up_write.try_clone()) else {
        return;
    };
    let client_write = Arc::new(Mutex::new(cw_raw));
    let (cw_back, stop_back) = (Arc::clone(&client_write), Arc::clone(&stop));
    let back = thread::spawn(move || {
        while !stop_back.load(Ordering::Relaxed) {
            let Some(body) = read_wire_frame(&mut up_read) else {
                break;
            };
            let act = on_response
                .as_ref()
                .and_then(|h| rmpv::decode::read_value(&mut &body[..]).ok().map(|v| h(&v)))
                .unwrap_or(ProxyAction::Forward);
            if !apply_out_action(&cw_back, &body, act, None, None) {
                break;
            }
        }
        let _ = cw_back.lock().expect("lock").shutdown(Shutdown::Both);
    });
    while !stop.load(Ordering::Relaxed) {
        let Some(body) = read_wire_frame(&mut client_read) else {
            break;
        };
        let Ok(val) = rmpv::decode::read_value(&mut &body[..]) else {
            if write_wire_raw(&mut up_write, &body).is_err() {
                break;
            }
            continue;
        };
        commands.lock().expect("lock").push(val.clone());
        let act = on_request
            .as_ref()
            .map_or(ProxyAction::Forward, |h| h(frame_cmd(&val), &val));
        if !apply_out_action(&client_write, &body, act, Some(&mut up_write), Some(&val)) {
            break;
        }
    }
    let _ = up_write.shutdown(Shutdown::Both);
    let _ = client_read.shutdown(Shutdown::Both);
    let _ = back.join();
}

impl Drop for RealTcpProxy {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        for s in self.streams.lock().expect("lock").drain(..) {
            let _ = s.shutdown(Shutdown::Both);
        }
        if let Some(h) = self.accept_handle.take() {
            let _ = h.join();
        }
    }
}
