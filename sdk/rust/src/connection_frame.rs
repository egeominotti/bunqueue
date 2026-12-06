use std::io::{Read, Write};
use std::time::{Duration, Instant};

use rmpv::{Value, decode::read_value, encode::write_value};

use crate::telemetry::TelemetryEvent;
use crate::transport::Socket;
use crate::wire::{MAX_FRAME_SIZE, Map, as_map, get, normalize, prepare_outgoing};
use crate::wire_depth::{MAX_MSGPACK_DEPTH, validate_msgpack_depth};
use crate::{Error, Result};

const INITIAL_BODY_CAP: usize = 64 * 1024;
const READ_CHUNK_SIZE: usize = 16 * 1024;

pub(crate) fn encode_frame(command_map: Map) -> Result<Vec<u8>> {
    let mut payload = Vec::new();
    write_value(&mut payload, &prepare_outgoing(Value::Map(command_map))?)
        .map_err(|error| Error::Serialization(error.to_string()))?;
    ensure_frame_size(payload.len())?;
    Ok(payload)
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
    Instant::now()
        .checked_add(timeout)
        .unwrap_or_else(|| Instant::now() + Duration::from_secs(365 * 24 * 3600))
}

pub(crate) fn write_all_with_deadline(
    socket: &mut Socket,
    mut bytes: &[u8],
    deadline: Instant,
) -> Result<()> {
    while !bytes.is_empty() {
        let remaining = remaining_until(deadline)?;
        socket
            .tcp()
            .set_write_timeout(Some(remaining))
            .map_err(classify_io)?;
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
    let remaining = remaining_until(deadline)?;
    socket
        .tcp()
        .set_write_timeout(Some(remaining))
        .map_err(classify_io)?;
    loop {
        match socket.flush() {
            Ok(()) => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {
                let remaining = remaining_until(deadline)?;
                socket
                    .tcp()
                    .set_write_timeout(Some(remaining))
                    .map_err(classify_io)?;
            }
            Err(error) => return Err(classify_io(error)),
        }
    }
}

pub(crate) fn read_frame_with_deadline(socket: &mut Socket, deadline: Instant) -> Result<Map> {
    let mut header = [0_u8; 4];
    read_exact_with_deadline(socket, &mut header, deadline)?;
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
    deadline: Instant,
) -> Result<()> {
    while !buf.is_empty() {
        let remaining = remaining_until(deadline)?;
        socket
            .tcp()
            .set_read_timeout(Some(remaining))
            .map_err(classify_io)?;
        match socket.read(buf) {
            Ok(0) => {
                return Err(Error::Connection(
                    "unexpected EOF while reading frame header".into(),
                ));
            }
            Ok(read) => buf = &mut buf[read..],
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(classify_io(error)),
        }
    }
    Ok(())
}

fn read_frame_body(socket: &mut Socket, length: usize, deadline: Instant) -> Result<Vec<u8>> {
    let mut body = Vec::with_capacity(length.min(INITIAL_BODY_CAP));
    let mut chunk = [0_u8; READ_CHUNK_SIZE];
    while body.len() < length {
        let remaining = remaining_until(deadline)?;
        socket
            .tcp()
            .set_read_timeout(Some(remaining))
            .map_err(classify_io)?;
        let to_read = (length - body.len()).min(READ_CHUNK_SIZE);
        match socket.read(&mut chunk[..to_read]) {
            Ok(0) => {
                return Err(Error::Connection(
                    "unexpected EOF while reading frame body".into(),
                ));
            }
            Ok(read) => body.extend_from_slice(&chunk[..read]),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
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
    events: &mut Vec<TelemetryEvent>,
    command: &str,
    request_id: &str,
    duration: Duration,
    ok: bool,
) {
    events.push(TelemetryEvent::CommandFinished {
        command: command.into(),
        request_id: request_id.into(),
        duration,
        ok,
    });
}
