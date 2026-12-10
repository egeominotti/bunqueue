use std::fmt;
use std::net::{Shutdown, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::time::Duration;

use rmpv::Value;

use crate::telemetry::{TelemetryCallback, TelemetryEvent, emit_all};
use crate::transport::Socket;
use crate::wire::{command, get, map, value_as_i64};
use crate::{Error, PROTOCOL_VERSION, Result};

#[derive(Clone, Debug, Default)]
pub struct TlsOptions {
    /// PEM bundle added to the system trust store.
    pub ca_file: Option<PathBuf>,
}

#[derive(Clone)]
pub struct ConnectionOptions {
    pub host: String,
    pub port: u16,
    pub token: Option<String>,
    pub tls: Option<TlsOptions>,
    pub connect_timeout: Duration,
    pub command_timeout: Duration,
    pub telemetry: Option<TelemetryCallback>,
}

impl Default for ConnectionOptions {
    fn default() -> Self {
        Self {
            host: "localhost".into(),
            port: 6789,
            token: None,
            tls: None,
            connect_timeout: Duration::from_secs(10),
            command_timeout: Duration::from_secs(30),
            telemetry: None,
        }
    }
}

impl fmt::Debug for ConnectionOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectionOptions")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("tls", &self.tls)
            .field("connect_timeout", &self.connect_timeout)
            .field("command_timeout", &self.command_timeout)
            .field("telemetry", &self.telemetry.as_ref().map(|_| "<callback>"))
            .finish()
    }
}

pub(crate) struct Inner {
    pub(crate) socket: Option<Socket>,
    pub(crate) generation: i64,
    pub(crate) request_counter: u32,
    pub(crate) closed: bool,
}

/// A cloneable, mutex-serialized TCP connection with lazy reconnect.
#[derive(Clone)]
pub struct Connection {
    pub(crate) options: ConnectionOptions,
    pub(crate) inner: Arc<Mutex<Inner>>,
    pub(crate) close_handle: Arc<Mutex<Option<TcpStream>>>,
    pub(crate) closing: Arc<AtomicBool>,
    pub(crate) connected: Arc<AtomicBool>,
    pub(crate) generation: Arc<AtomicI64>,
}

impl Connection {
    pub fn new(options: ConnectionOptions) -> Self {
        Self {
            options,
            inner: Arc::new(Mutex::new(Inner {
                socket: None,
                generation: -1,
                request_counter: 0,
                closed: false,
            })),
            close_handle: Arc::new(Mutex::new(None)),
            closing: Arc::new(AtomicBool::new(false)),
            connected: Arc::new(AtomicBool::new(false)),
            generation: Arc::new(AtomicI64::new(-1)),
        }
    }

    pub fn options(&self) -> &ConnectionOptions {
        &self.options
    }

    pub fn generation(&self) -> i64 {
        self.generation.load(Ordering::Acquire)
    }

    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closing.load(Ordering::Acquire)
    }

    pub fn ensure_connected(&self) -> Result<()> {
        self.with_telemetry(|mut events| {
            let mut inner = self.lock_inner();
            self.connect_locked(&mut inner, &mut events)
        })
    }

    /// Sends one protocol command. Calls are safe from multiple threads.
    pub fn call(&self, command: crate::Message) -> Result<crate::Message> {
        self.call_timeout(command, self.options.command_timeout)
    }

    pub fn call_timeout(
        &self,
        command_map: crate::Message,
        timeout: Duration,
    ) -> Result<crate::Message> {
        self.with_telemetry(|mut events| {
            let mut inner = self.lock_inner();
            self.call_locked(&mut inner, command_map, timeout, &mut events)
        })
    }

    pub(crate) fn try_call_if_connected_timeout(
        &self,
        command_map: crate::Message,
        timeout: Duration,
    ) -> Result<crate::Message> {
        self.with_telemetry(|mut events| match self.inner.try_lock() {
            Ok(mut inner) => {
                self.call_if_connected_locked(&mut inner, command_map, timeout, &mut events)
            }
            Err(TryLockError::WouldBlock) => Err(Error::Timeout("connection is busy".into())),
            Err(TryLockError::Poisoned(poisoned)) => {
                self.inner.clear_poison();
                let mut inner = poisoned.into_inner();
                self.teardown_locked(&mut inner);
                Err(Error::Closed)
            }
        })
    }

    fn with_telemetry<T>(
        &self,
        f: impl FnOnce(Option<&mut Vec<TelemetryEvent>>) -> Result<T>,
    ) -> Result<T> {
        if self.options.telemetry.is_some() {
            let mut events = Vec::with_capacity(4);
            let result = f(Some(&mut events));
            emit_all(self.options.telemetry.as_ref(), events);
            result
        } else {
            f(None)
        }
    }

    pub fn hello(&self) -> Result<crate::Message> {
        self.call(command(
            "Hello",
            map([
                ("protocolVersion", Value::from(PROTOCOL_VERSION)),
                (
                    "capabilities",
                    Value::Array(vec![Value::from("separate-job-name")]),
                ),
            ]),
        ))
    }

    pub fn protocol_version(&self) -> Result<i64> {
        let response = self.hello()?;
        Ok(get(&response, "protocolVersion")
            .and_then(value_as_i64)
            .unwrap_or(0))
    }

    pub fn capabilities(&self) -> Result<Vec<String>> {
        let response = self.hello()?;
        Ok(get(&response, "capabilities")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default())
    }

    pub fn ping(&self) -> Result<bool> {
        let response = self.call(command("Ping", Vec::new()))?;
        Ok(get(&response, "data")
            .and_then(Value::as_map)
            .and_then(|data| {
                data.iter()
                    .find(|(key, _)| key.as_str() == Some("pong"))
                    .and_then(|(_, value)| value.as_bool())
            })
            == Some(true))
    }

    /// Permanently closes this connection and rejects later calls.
    pub fn close(&self) {
        let was_closing = self.closing.swap(true, Ordering::SeqCst);
        self.connected.store(false, Ordering::Release);
        if let Some(stream) = self.lock_close_handle().take() {
            let _ = stream.shutdown(Shutdown::Both);
        }
        {
            let mut inner = self.lock_inner();
            inner.closed = true;
            self.teardown_locked(&mut inner);
        }
        if !was_closing {
            emit_all(self.options.telemetry.as_ref(), [TelemetryEvent::Closed]);
        }
    }

    /// Shuts down any active TCP socket to wake an in-flight call without permanently closing.
    pub(crate) fn interrupt(&self) {
        if let Some(stream) = self.lock_close_handle().take() {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    /// Drops the active socket so the next command opens a fresh generation.
    pub(crate) fn disconnect(&self) {
        let mut inner = self.lock_inner();
        self.teardown_locked(&mut inner);
    }

    pub(crate) fn lock_inner(&self) -> MutexGuard<'_, Inner> {
        match self.inner.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                self.inner.clear_poison();
                let mut guard = poisoned.into_inner();
                self.teardown_locked(&mut guard);
                guard
            }
        }
    }

    pub(crate) fn lock_close_handle(&self) -> MutexGuard<'_, Option<TcpStream>> {
        match self.close_handle.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                self.close_handle.clear_poison();
                poisoned.into_inner()
            }
        }
    }
}
