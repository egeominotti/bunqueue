use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::connection_frame::{
    deadline_for, encode_frame, finish, is_server_event, read_frame, read_frame_with_deadline,
    require_positive, write_all_with_deadline,
};
use crate::telemetry::{TelemetryEvent, emit_all, record_failure};
use crate::wire::{Map, command, get, map};
use crate::{Connection, Error, Result};

const MAX_PRE_ACK_BUFFERED_FRAMES: usize = 4_096;
const UNSUBSCRIBE_TIMEOUT_CAP: Duration = Duration::from_secs(2);

pub(crate) fn is_job_stream_push(frame: &Map) -> bool {
    matches!(
        get(frame, "type").and_then(Value::as_str),
        Some("stream" | "streamEnd")
    ) && get(frame, "reqId").is_none()
}

pub(crate) fn subscribe_on_connection(
    connection: &Connection,
    job_id: &str,
    after_seq: u64,
) -> Result<VecDeque<Map>> {
    let timeout = connection.options().command_timeout;
    if connection.options().telemetry.is_some() {
        let mut events = Vec::with_capacity(4);
        let mut opt = Some(&mut events);
        let result = subscribe_locked(connection, job_id, after_seq, timeout, &mut opt);
        emit_all(connection.options().telemetry.as_ref(), events);
        result
    } else {
        let mut opt = None;
        subscribe_locked(connection, job_id, after_seq, timeout, &mut opt)
    }
}

fn subscribe_locked(
    connection: &Connection,
    job_id: &str,
    after_seq: u64,
    timeout: Duration,
    events: &mut Option<&mut Vec<TelemetryEvent>>,
) -> Result<VecDeque<Map>> {
    let mut inner = connection.lock_inner();
    if let Err(error) = require_positive(timeout, "command_timeout") {
        if let Some(buf) = events.as_deref_mut() {
            record_failure(buf, "command:SubscribeJobStream", Duration::ZERO, &error);
        }
        return Err(error);
    }
    if inner.closed || connection.is_closed() {
        return Err(Error::Closed);
    }
    let next_counter = inner.request_counter.wrapping_add(1) & 0x7fff_ffff;
    let request_id = format!("rust-{next_counter}");
    let cmd = command(
        "SubscribeJobStream",
        map([
            ("id", Value::from(job_id)),
            ("afterSeq", Value::from(after_seq)),
            ("reqId", Value::from(request_id.clone())),
        ]),
    );
    let payload = match encode_frame(cmd) {
        Ok(payload) => payload,
        Err(error) => {
            if let Some(buf) = events.as_deref_mut() {
                record_failure(buf, "command:SubscribeJobStream", Duration::ZERO, &error);
            }
            return Err(error);
        }
    };
    connection.connect_locked(&mut inner, events)?;
    inner.request_counter = next_counter;
    if let Some(buf) = events.as_deref_mut() {
        buf.push(TelemetryEvent::CommandStarted {
            command: "SubscribeJobStream".into(),
            request_id: request_id.clone(),
        });
    }
    let started = events.is_some().then(Instant::now);
    let deadline = deadline_for(timeout);
    let mut buffered = VecDeque::new();
    let outcome = (|| -> Result<Map> {
        let socket = inner
            .socket
            .as_mut()
            .ok_or_else(|| Error::Connection("not connected".into()))?;
        write_all_with_deadline(socket, &payload, deadline)?;
        let reply = loop {
            let frame = read_frame_with_deadline(socket, deadline)?;
            if is_server_event(&frame) {
                continue;
            }
            if is_job_stream_push(&frame) {
                if buffered.len() >= MAX_PRE_ACK_BUFFERED_FRAMES {
                    return Err(Error::Connection(
                        "too many stream frames received before subscribe ACK".into(),
                    ));
                }
                buffered.push_back(frame);
                continue;
            }
            match get(&frame, "reqId").and_then(Value::as_str) {
                Some(id) if id == request_id => break frame,
                Some(_) => {
                    return Err(Error::Connection(
                        "response reqId did not match request".into(),
                    ));
                }
                None => return Err(Error::Connection("response missing reqId".into())),
            }
        };
        socket.set_deadline(None);
        Ok(reply)
    })();
    let response = match outcome {
        Ok(response) => response,
        Err(error) => {
            connection.teardown_locked(&mut inner);
            let elapsed = started.map_or(Duration::ZERO, |t| t.elapsed());
            finish(events, "SubscribeJobStream", &request_id, elapsed, false);
            if let Some(buf) = events.as_deref_mut() {
                record_failure(buf, "command:SubscribeJobStream", elapsed, &error);
            }
            return Err(if connection.is_closed() {
                Error::Closed
            } else {
                error
            });
        }
    };
    if get(&response, "ok").and_then(Value::as_bool) != Some(true) {
        let error = Error::Command(
            get(&response, "error")
                .and_then(Value::as_str)
                .unwrap_or("unknown server error")
                .to_owned(),
        );
        let elapsed = started.map_or(Duration::ZERO, |t| t.elapsed());
        finish(events, "SubscribeJobStream", &request_id, elapsed, false);
        if let Some(buf) = events.as_deref_mut() {
            record_failure(buf, "command:SubscribeJobStream", elapsed, &error);
        }
        return Err(error);
    }
    let elapsed = started.map_or(Duration::ZERO, |t| t.elapsed());
    finish(events, "SubscribeJobStream", &request_id, elapsed, true);
    Ok(buffered)
}

pub(crate) fn read_next_push_frame(connection: &Connection) -> Result<Map> {
    let mut inner = connection.lock_inner();
    if inner.closed || connection.closing.load(Ordering::Acquire) {
        return Err(Error::Closed);
    }
    let outcome = (|| -> Result<Map> {
        let socket = inner
            .socket
            .as_mut()
            .ok_or_else(|| Error::Connection("not connected".into()))?;
        read_frame(socket, None)
    })();
    match outcome {
        Ok(frame) => Ok(frame),
        Err(error) => {
            connection.teardown_locked(&mut inner);
            if connection.closing.load(Ordering::Acquire) {
                Err(Error::Closed)
            } else {
                Err(error)
            }
        }
    }
}

pub(crate) fn best_effort_unsubscribe(connection: &Connection, job_id: &str) {
    let timeout = connection
        .options()
        .command_timeout
        .min(UNSUBSCRIBE_TIMEOUT_CAP);
    if timeout.is_zero() {
        return;
    }
    let mut inner = connection.lock_inner();
    if inner.closed || connection.is_closed() || inner.socket.is_none() {
        return;
    }
    let next_counter = inner.request_counter.wrapping_add(1) & 0x7fff_ffff;
    let request_id = format!("rust-{next_counter}");
    let Ok(payload) = encode_frame(command(
        "UnsubscribeJobStream",
        map([
            ("id", Value::from(job_id)),
            ("reqId", Value::from(request_id.clone())),
        ]),
    )) else {
        return;
    };
    inner.request_counter = next_counter;
    let Some(socket) = inner.socket.as_mut() else {
        return;
    };
    let deadline = deadline_for(timeout);
    if write_all_with_deadline(socket, &payload, deadline).is_err() {
        return;
    }
    while let Ok(frame) = read_frame_with_deadline(socket, deadline) {
        if is_server_event(&frame) || is_job_stream_push(&frame) {
            continue;
        }
        break;
    }
}
