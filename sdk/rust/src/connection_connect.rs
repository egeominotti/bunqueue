use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use rmpv::Value;

use crate::connection::{Connection, Inner};
use crate::connection_frame::{encode_frame, finish, require_positive};
use crate::connection_io::{Events, finish_failed, push_event, push_failure};
use crate::telemetry::TelemetryEvent;
use crate::transport::Socket;
use crate::wire::{command, get, map};
use crate::{Error, Result};

impl Connection {
    pub(crate) fn connect_locked(&self, inner: &mut Inner, events: &mut Events<'_>) -> Result<()> {
        if inner.socket.is_some() {
            return Ok(());
        }
        if inner.closed || self.closing.load(Ordering::SeqCst) {
            return Err(Error::Closed);
        }
        if let Err(error) = require_positive(self.options.connect_timeout, "connect_timeout")
            .and_then(|()| require_positive(self.options.command_timeout, "command_timeout"))
        {
            push_failure(events, || "connect".into(), Duration::ZERO, &error);
            return Err(error);
        }
        push_event(events, || TelemetryEvent::Connecting {
            host: self.options.host.clone(),
            port: self.options.port,
        });
        let started = events.is_some().then(Instant::now);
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
                push_failure(
                    events,
                    || "connect".into(),
                    started.map_or(Duration::ZERO, |t| t.elapsed()),
                    &error,
                );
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
            push_event(events, || TelemetryEvent::Reconnecting {
                previous_generation: previous,
            });
        }
        inner.generation += 1;
        self.generation.store(inner.generation, Ordering::Release);
        self.connected.store(true, Ordering::Release);
        let gen_id = inner.generation;
        push_event(events, || TelemetryEvent::Connected { generation: gen_id });
        if self.options.token.is_some() {
            push_event(events, || TelemetryEvent::Authenticated {
                generation: gen_id,
            });
        }
        Ok(())
    }

    fn authenticate_locked(
        &self,
        inner: &mut Inner,
        token: &str,
        events: &mut Events<'_>,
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
                push_failure(events, || "auth".into(), Duration::ZERO, &error);
                return Err(error);
            }
        };
        push_event(events, || TelemetryEvent::CommandStarted {
            command: "Auth".into(),
            request_id: request_id.into(),
        });
        let started = events.is_some().then(Instant::now);
        let response = match self.round_trip_encoded_locked(
            inner,
            &payload,
            request_id,
            self.options.command_timeout,
        ) {
            Ok(response) => response,
            Err(error) => {
                self.teardown_locked(inner);
                finish_failed(
                    events,
                    "Auth",
                    request_id,
                    started,
                    || "auth".into(),
                    &error,
                );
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
            finish_failed(
                events,
                "Auth",
                request_id,
                started,
                || "auth".into(),
                &error,
            );
            return Err(error);
        }
        finish(
            events,
            "Auth",
            request_id,
            started.map_or(Duration::ZERO, |t| t.elapsed()),
            true,
        );
        Ok(())
    }
}
