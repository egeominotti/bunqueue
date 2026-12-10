use std::fs::File;
use std::io::{BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};

use crate::connection_frame::deadline_for;
use crate::{ConnectionOptions, Error, Result};

const SOCKET_READ_BUF_CAP: usize = 16 * 1024;
const TIMEOUT_CACHE_TOLERANCE: Duration = Duration::from_millis(1);
const EXACT_SMALL_TIMEOUT: Duration = Duration::from_millis(5);

fn timeout_reusable(cached: Option<Option<Duration>>, target: Option<Duration>) -> bool {
    match (cached, target) {
        (Some(None), None) => true,
        (Some(Some(applied)), Some(want)) => {
            want > EXACT_SMALL_TIMEOUT && applied.abs_diff(want) <= TIMEOUT_CACHE_TOLERANCE
        }
        _ => false,
    }
}

/// A `TcpStream` wrapper that enforces one shared read/write deadline while
/// caching applied socket timeouts to skip redundant `setsockopt` syscalls.
pub(crate) struct DeadlineTcpStream {
    stream: TcpStream,
    deadline: Option<Instant>,
    last_read_timeout: Option<Option<Duration>>,
    last_write_timeout: Option<Option<Duration>>,
}

impl DeadlineTcpStream {
    pub(crate) fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            deadline: None,
            last_read_timeout: None,
            last_write_timeout: None,
        }
    }

    pub(crate) fn set_deadline(&mut self, deadline: Option<Instant>) {
        self.deadline = deadline;
    }

    fn remaining_timeout(&self) -> std::io::Result<Option<Duration>> {
        let Some(deadline) = self.deadline else {
            return Ok(None);
        };
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "socket deadline exceeded",
            ));
        }
        Ok(Some(remaining.max(Duration::from_micros(1))))
    }

    fn apply_read_timeout(&mut self) -> std::io::Result<()> {
        let timeout = self.remaining_timeout()?;
        if !timeout_reusable(self.last_read_timeout, timeout) {
            self.stream.set_read_timeout(timeout)?;
            self.last_read_timeout = Some(timeout);
        }
        Ok(())
    }

    fn apply_write_timeout(&mut self) -> std::io::Result<()> {
        let timeout = self.remaining_timeout()?;
        if !timeout_reusable(self.last_write_timeout, timeout) {
            self.stream.set_write_timeout(timeout)?;
            self.last_write_timeout = Some(timeout);
        }
        Ok(())
    }
}

impl Read for DeadlineTcpStream {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        loop {
            self.apply_read_timeout()?;
            match self.stream.read(buffer) {
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                other => return other,
            }
        }
    }
}

impl Write for DeadlineTcpStream {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        loop {
            self.apply_write_timeout()?;
            match self.stream.write(buffer) {
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                other => return other,
            }
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(crate) enum Socket {
    Plain(BufReader<DeadlineTcpStream>),
    Tls(Box<StreamOwned<ClientConnection, DeadlineTcpStream>>),
}

impl Socket {
    pub(crate) fn plain(stream: DeadlineTcpStream) -> Self {
        Self::Plain(BufReader::with_capacity(SOCKET_READ_BUF_CAP, stream))
    }

    pub(crate) fn open(
        options: &ConnectionOptions,
        on_tcp_connected: impl FnOnce(&TcpStream) -> Result<()>,
    ) -> Result<Self> {
        let tls_setup = match &options.tls {
            Some(tls) => {
                let config = build_tls_config(tls.ca_file.as_deref())?;
                let server_name = ServerName::try_from(options.host.clone())
                    .map_err(|error| Error::Connection(error.to_string()))?;
                Some((config, server_name))
            }
            None => None,
        };
        let deadline = deadline_for(options.connect_timeout);
        let addresses: Vec<_> = (options.host.as_str(), options.port)
            .to_socket_addrs()
            .map_err(|error| Error::Connection(error.to_string()))?
            .collect();
        if addresses.is_empty() {
            return Err(Error::Connection("host resolved to no addresses".into()));
        }
        let tcp = connect_any(&addresses, deadline)?;
        tcp.set_nodelay(true)
            .map_err(|error| Error::Connection(error.to_string()))?;
        on_tcp_connected(&tcp)?;
        let deadline_tcp = DeadlineTcpStream::new(tcp);
        let Some((config, server_name)) = tls_setup else {
            return Ok(Self::plain(deadline_tcp));
        };
        let connection = ClientConnection::new(Arc::new(config), server_name)
            .map_err(|error| Error::Connection(error.to_string()))?;
        let mut stream = StreamOwned::new(connection, deadline_tcp);
        complete_tls_handshake(&mut stream, deadline)?;
        Ok(Self::Tls(Box::new(stream)))
    }

    pub(crate) fn set_deadline(&mut self, deadline: Option<Instant>) {
        match self {
            Self::Plain(reader) => reader.get_mut().set_deadline(deadline),
            Self::Tls(stream) => stream.sock.set_deadline(deadline),
        }
    }
}

fn connect_any(addresses: &[std::net::SocketAddr], deadline: Instant) -> Result<TcpStream> {
    let mut last_error: Option<std::io::Error> = None;
    for (index, address) in addresses.iter().enumerate() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Error::Timeout("connect timed out".into()));
        }
        let remaining_addrs = (addresses.len() - index) as u32;
        let per_addr = (remaining / remaining_addrs)
            .max(Duration::from_nanos(1))
            .min(remaining);
        match TcpStream::connect_timeout(address, per_addr) {
            Ok(tcp) => return Ok(tcp),
            Err(error) => last_error = Some(error),
        }
    }
    match last_error {
        Some(error) => Err(classify_connect_io(error, "connect timed out")),
        None => Err(Error::Connection("host resolved to no addresses".into())),
    }
}

pub(crate) fn build_tls_config(ca_file: Option<&std::path::Path>) -> Result<ClientConfig> {
    let loaded = rustls_native_certs::load_native_certs();
    let mut roots = RootCertStore::empty();
    roots.add_parsable_certificates(loaded.certs);
    if let Some(path) = ca_file {
        let mut reader =
            BufReader::new(File::open(path).map_err(|error| Error::Connection(error.to_string()))?);
        let mut loaded_count = 0_usize;
        for certificate in rustls_pemfile::certs(&mut reader) {
            roots
                .add(certificate.map_err(|error| Error::Connection(error.to_string()))?)
                .map_err(|error| Error::Connection(error.to_string()))?;
            loaded_count += 1;
        }
        if loaded_count == 0 {
            return Err(Error::Connection(format!(
                "CA file contained no valid PEM certificates: {}",
                path.display()
            )));
        }
    }
    let provider = rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()));
    ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|error| Error::Connection(error.to_string()))
        .map(|builder| builder.with_root_certificates(roots).with_no_client_auth())
}

fn complete_tls_handshake(
    stream: &mut StreamOwned<ClientConnection, DeadlineTcpStream>,
    deadline: Instant,
) -> Result<()> {
    stream.sock.set_deadline(Some(deadline));
    while stream.conn.is_handshaking() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            stream.sock.set_deadline(None);
            return Err(Error::Timeout("TLS handshake timed out".into()));
        }
        match stream.conn.complete_io(&mut stream.sock) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => {
                stream.sock.set_deadline(None);
                return Err(classify_connect_io(error, "TLS handshake timed out"));
            }
        }
    }
    stream.sock.set_deadline(None);
    Ok(())
}

fn classify_connect_io(error: std::io::Error, timeout_message: &str) -> Error {
    if matches!(
        error.kind(),
        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
    ) {
        Error::Timeout(timeout_message.into())
    } else {
        Error::Connection(error.to_string())
    }
}

impl Read for Socket {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(reader) => reader.read(buffer),
            Self::Tls(stream) => stream.read(buffer),
        }
    }
}

impl Write for Socket {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(reader) => reader.get_mut().write(buffer),
            Self::Tls(stream) => stream.write(buffer),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(_) => Ok(()),
            Self::Tls(stream) => stream.flush(),
        }
    }
}
