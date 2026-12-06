use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::connection::{Connection, Inner};
use crate::connection_frame::{
    deadline_for, encode_frame, finish, is_server_event, read_frame_with_deadline,
    require_positive, write_all_with_deadline,
};
use crate::telemetry::{TelemetryEvent, record_failure};
use crate::transport::Socket;
use crate::wire::{Map, command, get, map};
use crate::{Error, Result};

#[cfg(test)]
pub(crate) use crate::connection_frame::ensure_frame_size;

impl Connection {
    pub(crate) fn call_locked(
        &self,
        inner: &mut Inner,
        command_map: Map,
        timeout: Duration,
        events: &mut Vec<TelemetryEvent>,
    ) -> Result<Map> {
        self.execute_call_locked(inner, command_map, timeout, true, events)
    }

    pub(crate) fn call_if_connected_locked(
        &self,
        inner: &mut Inner,
        command_map: Map,
        timeout: Duration,
        events: &mut Vec<TelemetryEvent>,
    ) -> Result<Map> {
        self.execute_call_locked(inner, command_map, timeout, false, events)
    }

    fn execute_call_locked(
        &self,
        inner: &mut Inner,
        mut command_map: Map,
        timeout: Duration,
        allow_connect: bool,
        events: &mut Vec<TelemetryEvent>,
    ) -> Result<Map> {
        if let Err(error) = require_positive(timeout, "command_timeout") {
            record_failure(events, "command", Duration::ZERO, &error);
            return Err(error);
        }
        if inner.closed || self.closing.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        if !allow_connect && inner.socket.is_none() {
            return Err(Error::Closed);
        }
        let next_counter = inner.request_counter.wrapping_add(1) & 0x7fff_ffff;
        let request_id = format!("rust-{next_counter}");
        let name = get(&command_map, "cmd")
            .and_then(Value::as_str)
            .unwrap_or("Unknown")
            .to_owned();
        command_map.retain(|(key, _)| key.as_str() != Some("reqId"));
        command_map.push((Value::from("reqId"), Value::from(request_id.clone())));
        let payload = match encode_frame(command_map) {
            Ok(payload) => payload,
            Err(error) => {
                record_failure(events, format!("command:{name}"), Duration::ZERO, &error);
                return Err(error);
            }
        };
        if allow_connect {
            self.connect_locked(inner, events)?;
        }
        inner.request_counter = next_counter;
        events.push(TelemetryEvent::CommandStarted {
            command: name.clone(),
            request_id: request_id.clone(),
        });
        let started = Instant::now();
        let response = match self.round_trip_encoded_locked(inner, &payload, &request_id, timeout) {
            Ok(response) => response,
            Err(error) => {
                finish(events, &name, &request_id, started.elapsed(), false);
                record_failure(events, format!("command:{name}"), started.elapsed(), &error);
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
            finish(events, &name, &request_id, started.elapsed(), false);
            record_failure(events, format!("command:{name}"), started.elapsed(), &error);
            return Err(error);
        }
        finish(events, &name, &request_id, started.elapsed(), true);
        Ok(response)
    }

    pub(crate) fn connect_locked(
        &self,
        inner: &mut Inner,
        events: &mut Vec<TelemetryEvent>,
    ) -> Result<()> {
        if inner.socket.is_some() {
            return Ok(());
        }
        if inner.closed || self.closing.load(Ordering::SeqCst) {
            return Err(Error::Closed);
        }
        // A zero Duration is rejected by the socket layer only after the
        // socket opened, so every call would open and drop a connection.
        if let Err(error) = require_positive(self.options.connect_timeout, "connect_timeout")
            .and_then(|()| require_positive(self.options.command_timeout, "command_timeout"))
        {
            record_failure(events, "connect", Duration::ZERO, &error);
            return Err(error);
        }
        events.push(TelemetryEvent::Connecting {
            host: self.options.host.clone(),
            port: self.options.port,
        });
        let started = Instant::now();
        let socket = match Socket::open(&self.options, |tcp| {
            let mut close_handle = self.lock_close_handle();
            if inner.closed || self.closing.load(Ordering::SeqCst) {
                return Err(Error::Closed);
            }
            *close_handle = tcp.try_clone().ok();
            Ok(())
        }) {
            Ok(socket) => socket,
            Err(error) => {
                self.lock_close_handle().take();
                if self.closing.load(Ordering::SeqCst) {
                    return Err(Error::Closed);
                }
                record_failure(events, "connect", started.elapsed(), &error);
                return Err(error);
            }
        };
        if inner.closed || self.closing.load(Ordering::SeqCst) {
            self.lock_close_handle().take();
            drop(socket);
            return Err(Error::Closed);
        }
        inner.socket = Some(socket);
        if let Some(token) = &self.options.token {
            self.authenticate_locked(inner, token, events)?;
        }
        if inner.closed || self.closing.load(Ordering::SeqCst) {
            self.teardown_locked(inner);
            return Err(Error::Closed);
        }
        let previous = inner.generation;
        if previous >= 0 {
            events.push(TelemetryEvent::Reconnecting {
                previous_generation: previous,
            });
        }
        inner.generation += 1;
        self.generation.store(inner.generation, Ordering::Release);
        self.connected.store(true, Ordering::Release);
        events.push(TelemetryEvent::Connected {
            generation: inner.generation,
        });
        if self.options.token.is_some() {
            events.push(TelemetryEvent::Authenticated {
                generation: inner.generation,
            });
        }
        Ok(())
    }

    fn authenticate_locked(
        &self,
        inner: &mut Inner,
        token: &str,
        events: &mut Vec<TelemetryEvent>,
    ) -> Result<()> {
        let request_id = "rust-auth";
        let auth = command(
            "Auth",
            map([
                ("token", Value::from(token)),
                ("reqId", Value::from(request_id)),
            ]),
        );
        let payload = match encode_frame(auth) {
            Ok(payload) => payload,
            Err(error) => {
                self.teardown_locked(inner);
                record_failure(events, "auth", Duration::ZERO, &error);
                return Err(error);
            }
        };
        events.push(TelemetryEvent::CommandStarted {
            command: "Auth".into(),
            request_id: request_id.into(),
        });
        let started = Instant::now();
        let response = match self.round_trip_encoded_locked(
            inner,
            &payload,
            request_id,
            self.options.command_timeout,
        ) {
            Ok(response) => response,
            Err(error) => {
                self.teardown_locked(inner);
                finish(events, "Auth", request_id, started.elapsed(), false);
                record_failure(events, "auth", started.elapsed(), &error);
                return Err(error);
            }
        };
        if get(&response, "ok").and_then(Value::as_bool) != Some(true) {
            let message = get(&response, "error")
                .and_then(Value::as_str)
                .unwrap_or("authentication failed")
                .to_owned();
            let error = Error::Auth(message);
            self.teardown_locked(inner);
            finish(events, "Auth", request_id, started.elapsed(), false);
            record_failure(events, "auth", started.elapsed(), &error);
            return Err(error);
        }
        finish(events, "Auth", request_id, started.elapsed(), true);
        Ok(())
    }

    fn round_trip_encoded_locked(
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
                    None => {
                        return Err(Error::Connection("response missing reqId".into()));
                    }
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
