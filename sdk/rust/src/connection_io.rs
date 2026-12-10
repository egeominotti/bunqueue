use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::connection::{Connection, Inner};
use crate::connection_frame::{
    deadline_for, encode_frame, finish, is_server_event, read_frame_with_deadline,
    require_positive, write_all_with_deadline,
};
use crate::telemetry::{TelemetryEvent, record_failure};
use crate::wire::{Map, get};
use crate::{Error, Result};

#[cfg(test)]
pub(crate) use crate::connection_frame::ensure_frame_size;

pub(crate) type Events<'a> = Option<&'a mut Vec<TelemetryEvent>>;

pub(crate) fn push_event(events: &mut Events<'_>, build: impl FnOnce() -> TelemetryEvent) {
    if let Some(buf) = events.as_deref_mut() {
        buf.push(build());
    }
}

pub(crate) fn push_failure(
    events: &mut Events<'_>,
    operation: impl FnOnce() -> String,
    duration: Duration,
    error: &Error,
) {
    if let Some(buf) = events.as_deref_mut() {
        record_failure(buf, operation(), duration, error);
    }
}

pub(crate) fn finish_failed(
    events: &mut Events<'_>,
    cmd: &str,
    req_id: &str,
    started: Option<Instant>,
    op: impl FnOnce() -> String,
    err: &Error,
) {
    let elapsed = started.map_or(Duration::ZERO, |t| t.elapsed());
    finish(events, cmd, req_id, elapsed, false);
    push_failure(events, op, elapsed, err);
}

impl Connection {
    pub(crate) fn call_locked(
        &self,
        inner: &mut Inner,
        command_map: Map,
        timeout: Duration,
        events: &mut Events<'_>,
    ) -> Result<Map> {
        self.execute_call_locked(inner, command_map, timeout, true, events)
    }

    pub(crate) fn call_if_connected_locked(
        &self,
        inner: &mut Inner,
        command_map: Map,
        timeout: Duration,
        events: &mut Events<'_>,
    ) -> Result<Map> {
        self.execute_call_locked(inner, command_map, timeout, false, events)
    }

    fn execute_call_locked(
        &self,
        inner: &mut Inner,
        mut command_map: Map,
        timeout: Duration,
        allow_connect: bool,
        events: &mut Events<'_>,
    ) -> Result<Map> {
        if let Err(error) = require_positive(timeout, "command_timeout") {
            push_failure(events, || "command".into(), Duration::ZERO, &error);
            return Err(error);
        }
        if inner.closed
            || self.closing.load(Ordering::Acquire)
            || (!allow_connect && inner.socket.is_none())
        {
            return Err(Error::Closed);
        }
        let next_counter = inner.request_counter.wrapping_add(1) & 0x7fff_ffff;
        let request_id = format!("rust-{next_counter}");
        let cmd_name = events.is_some().then(|| {
            get(&command_map, "cmd")
                .and_then(Value::as_str)
                .unwrap_or("Unknown")
                .to_owned()
        });
        command_map.retain(|(key, _)| key.as_str() != Some("reqId"));
        command_map.push((Value::from("reqId"), Value::from(request_id.clone())));
        let payload = match encode_frame(command_map) {
            Ok(payload) => payload,
            Err(error) => {
                let name = cmd_name.as_deref().unwrap_or("Unknown");
                push_failure(events, || format!("command:{name}"), Duration::ZERO, &error);
                return Err(error);
            }
        };
        if allow_connect {
            self.connect_locked(inner, events)?;
        }
        inner.request_counter = next_counter;
        let name = cmd_name.as_deref().unwrap_or("Unknown");
        push_event(events, || TelemetryEvent::CommandStarted {
            command: name.to_owned(),
            request_id: request_id.clone(),
        });
        let started = events.is_some().then(Instant::now);
        let response = match self.round_trip_encoded_locked(inner, &payload, &request_id, timeout) {
            Ok(response) => response,
            Err(error) => {
                finish_failed(
                    events,
                    name,
                    &request_id,
                    started,
                    || format!("command:{name}"),
                    &error,
                );
                return Err(error);
            }
        };
        if get(&response, "ok").and_then(Value::as_bool) != Some(true) {
            let error = Error::Command(
                get(&response, "error")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown server error")
                    .to_owned(),
            );
            finish_failed(
                events,
                name,
                &request_id,
                started,
                || format!("command:{name}"),
                &error,
            );
            return Err(error);
        }
        finish(
            events,
            name,
            &request_id,
            started.map_or(Duration::ZERO, |t| t.elapsed()),
            true,
        );
        Ok(response)
    }

    pub(crate) fn round_trip_encoded_locked(
        &self,
        inner: &mut Inner,
        frame: &[u8],
        request_id: &str,
        timeout: Duration,
    ) -> Result<Map> {
        let deadline = deadline_for(timeout);
        let outcome = (|| -> Result<Map> {
            let socket = inner
                .socket
                .as_mut()
                .ok_or_else(|| Error::Connection("not connected".into()))?;
            write_all_with_deadline(socket, frame, deadline)?;
            let reply = loop {
                let frame = read_frame_with_deadline(socket, deadline)?;
                if is_server_event(&frame) {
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
        match outcome {
            Ok(response) => Ok(response),
            Err(error) => {
                self.teardown_locked(inner);
                if self.closing.load(Ordering::Acquire) {
                    Err(Error::Closed)
                } else {
                    Err(error)
                }
            }
        }
    }

    pub(crate) fn teardown_locked(&self, inner: &mut Inner) {
        inner.socket.take();
        self.connected.store(false, Ordering::Release);
        self.lock_close_handle().take();
    }
}
