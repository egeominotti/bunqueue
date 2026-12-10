use std::io::{Read, Write};
use std::time::{Duration, Instant};

use rmpv::{Value, decode::read_value, encode::write_value};

use crate::telemetry::TelemetryEvent;
use crate::transport::Socket;
use crate::wire::{MAX_FRAME_SIZE, Map, as_map, get, normalize, prepare_outgoing};
use crate::wire_depth::{MAX_MSGPACK_DEPTH, validate_msgpack_depth};
use crate::{Error, Result};

const INITIAL_BODY_CAP: usize = 64 * 1024;
const GROW_CHUNK_SIZE: usize = 16 * 1024;
const FRAME_HEADER_LEN: usize = 4;
const MAX_DEADLINE_CLAMP: Duration = Duration::from_secs(365 * 24 * 3600);

struct BoundedVecWriter {
    buf: Vec<u8>,
    max_body: usize,
}

impl BoundedVecWriter {
    fn new(max_body: usize) -> Self {
        Self {
            buf: vec![0_u8; FRAME_HEADER_LEN],
            max_body,
        }
    }

    fn body_len(&self) -> usize {
        self.buf.len() - FRAME_HEADER_LEN
    }

    fn finish(mut self) -> Vec<u8> {
        let len = (self.body_len() as u32).to_be_bytes();
        self.buf[..FRAME_HEADER_LEN].copy_from_slice(&len);
        self.buf
    }
}

impl Write for BoundedVecWriter {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let new_len = self.body_len().checked_add(data.len()).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "frame exceeds the 64 MiB protocol limit",
            )
        })?;
        if new_len > self.max_body {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "frame exceeds the 64 MiB protocol limit",
            ));
        }
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Serializes one outgoing command directly into `[len: u32 BE][msgpack body]`,
/// rejecting frames larger than `MAX_FRAME_SIZE` before unbounded growth.
pub(crate) fn encode_frame(command_map: Map) -> Result<Vec<u8>> {
    encode_frame_with_limit(command_map, MAX_FRAME_SIZE)
}

pub(crate) fn encode_frame_with_limit(command_map: Map, max_body: usize) -> Result<Vec<u8>> {
    let prepared = prepare_outgoing(Value::Map(command_map))?;
    let mut writer = BoundedVecWriter::new(max_body);
    write_value(&mut writer, &prepared).map_err(|error| Error::Serialization(error.to_string()))?;
    ensure_frame_size(writer.body_len())?;
    Ok(writer.finish())
}

pub(crate) fn ensure_frame_size(length: usize) -> Result<()> {
    if length > MAX_FRAME_SIZE {
        Err(Error::Serialization(
            "frame exceeds the 64 MiB protocol limit".into(),
        ))
    } else {
        Ok(())
    }
}

pub(crate) fn deadline_for(timeout: Duration) -> Instant {
    let clamped = timeout.min(MAX_DEADLINE_CLAMP);
    Instant::now()
        .checked_add(clamped)
        .or_else(|| Instant::now().checked_add(Duration::from_secs(3600)))
        .unwrap_or_else(Instant::now)
}

pub(crate) fn write_all_with_deadline(
    socket: &mut Socket,
    mut bytes: &[u8],
    deadline: Instant,
) -> Result<()> {
    socket.set_deadline(Some(deadline));
    while !bytes.is_empty() {
        remaining_until(deadline)?;
        match socket.write(bytes) {
            Ok(0) => {
                return Err(Error::Connection(
                    "socket closed before frame write completed".into(),
                ));
            }
            Ok(written) => bytes = &bytes[written..],
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(classify_io(error)),
        }
    }
    if matches!(socket, Socket::Tls(_)) {
        loop {
            remaining_until(deadline)?;
            match socket.flush() {
                Ok(()) => break,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(classify_io(error)),
            }
        }
    }
    Ok(())
}

pub(crate) fn read_frame_with_deadline(socket: &mut Socket, deadline: Instant) -> Result<Map> {
    read_frame(socket, Some(deadline))
}

pub(crate) fn read_frame(socket: &mut Socket, deadline: Option<Instant>) -> Result<Map> {
    socket.set_deadline(deadline);
    let mut header = [0_u8; FRAME_HEADER_LEN];
    read_exact_with_deadline(
        socket,
        &mut header,
        deadline,
        "unexpected EOF while reading frame header",
    )?;
    let length = u32::from_be_bytes(header) as usize;
    ensure_frame_size(length)?;
    let body = read_frame_body(socket, length, deadline)?;
    validate_msgpack_depth(&body, MAX_MSGPACK_DEPTH)?;
    let decoded = read_value(&mut body.as_slice())
        .map_err(|error| Error::Serialization(error.to_string()))?;
    as_map(normalize(decoded)?)
}

pub(crate) fn is_server_event(frame: &Map) -> bool {
    get(frame, "type").and_then(Value::as_str) == Some("event") && get(frame, "reqId").is_none()
}

fn read_exact_with_deadline(
    socket: &mut Socket,
    mut buf: &mut [u8],
    deadline: Option<Instant>,
    eof_message: &'static str,
) -> Result<()> {
    while !buf.is_empty() {
        if let Some(deadline) = deadline {
            remaining_until(deadline)?;
        }
        match socket.read(buf) {
            Ok(0) => return Err(Error::Connection(eof_message.into())),
            Ok(read) => buf = &mut buf[read..],
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(classify_io(error)),
        }
    }
    Ok(())
}

fn read_frame_body(
    socket: &mut Socket,
    length: usize,
    deadline: Option<Instant>,
) -> Result<Vec<u8>> {
    if length == 0 {
        return Ok(Vec::new());
    }
    if length <= INITIAL_BODY_CAP {
        let mut body = vec![0_u8; length];
        read_exact_with_deadline(
            socket,
            &mut body,
            deadline,
            "unexpected EOF while reading frame body",
        )?;
        return Ok(body);
    }
    let mut body = Vec::with_capacity(INITIAL_BODY_CAP);
    let mut filled = 0_usize;
    while filled < length {
        if let Some(deadline) = deadline {
            remaining_until(deadline)?;
        }
        let step = (length - filled).min(GROW_CHUNK_SIZE);
        body.resize(filled + step, 0);
        match socket.read(&mut body[filled..filled + step]) {
            Ok(0) => {
                return Err(Error::Connection(
                    "unexpected EOF while reading frame body".into(),
                ));
            }
            Ok(read) => {
                filled += read;
                body.truncate(filled);
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {
                body.truncate(filled);
                continue;
            }
            Err(error) => return Err(classify_io(error)),
        }
    }
    Ok(body)
}

fn remaining_until(deadline: Instant) -> Result<Duration> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        Err(Error::Timeout(
            "socket torn down; the next call will reconnect".into(),
        ))
    } else {
        Ok(remaining)
    }
}

pub(crate) fn classify_io(error: std::io::Error) -> Error {
    if matches!(
        error.kind(),
        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
    ) {
        Error::Timeout("socket torn down; the next call will reconnect".into())
    } else {
        Error::Connection(error.to_string())
    }
}

/// Reject a zero timeout before it reaches a socket: std refuses it with
/// InvalidInput, which a round trip treats as a broken stream.
pub(crate) fn require_positive(timeout: Duration, name: &str) -> Result<()> {
    if timeout.is_zero() {
        Err(Error::Connection(format!(
            "{name} must be greater than zero"
        )))
    } else {
        Ok(())
    }
}

pub(crate) fn finish(
    events: &mut Option<&mut Vec<TelemetryEvent>>,
    command: &str,
    request_id: &str,
    duration: Duration,
    ok: bool,
) {
    if let Some(events) = events.as_deref_mut() {
        events.push(TelemetryEvent::CommandFinished {
            command: command.into(),
            request_id: request_id.into(),
            duration,
            ok,
        });
    }
}
