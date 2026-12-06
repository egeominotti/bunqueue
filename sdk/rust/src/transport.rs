use std::fs::File;
use std::io::{BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};

use crate::connection_frame::deadline_for;
use crate::{ConnectionOptions, Error, Result};

pub(crate) enum Socket {
    Plain(TcpStream),
    Tls(Box<StreamOwned<ClientConnection, TcpStream>>),
}

impl Socket {
    pub(crate) fn open(options: &ConnectionOptions) -> Result<Self> {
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
        let Some((config, server_name)) = tls_setup else {
            return Ok(Self::Plain(tcp));
        };
        let connection = ClientConnection::new(Arc::new(config), server_name)
            .map_err(|error| Error::Connection(error.to_string()))?;
        let mut stream = StreamOwned::new(connection, tcp);
        complete_tls_handshake(&mut stream, deadline)?;
        Ok(Self::Tls(Box::new(stream)))
    }

    pub(crate) fn tcp(&self) -> &TcpStream {
        match self {
            Self::Plain(stream) => stream,
            Self::Tls(stream) => stream.get_ref(),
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

fn build_tls_config(ca_file: Option<&std::path::Path>) -> Result<ClientConfig> {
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
    Ok(ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth())
}

fn complete_tls_handshake(
    stream: &mut StreamOwned<ClientConnection, TcpStream>,
    deadline: Instant,
) -> Result<()> {
    while stream.conn.is_handshaking() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Error::Timeout("TLS handshake timed out".into()));
        }
        stream
            .sock
            .set_read_timeout(Some(remaining))
            .map_err(|error| Error::Connection(error.to_string()))?;
        stream
            .sock
            .set_write_timeout(Some(remaining))
            .map_err(|error| Error::Connection(error.to_string()))?;
        match stream.conn.complete_io(&mut stream.sock) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(classify_connect_io(error, "TLS handshake timed out")),
        }
    }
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
            Self::Plain(stream) => stream.read(buffer),
            Self::Tls(stream) => stream.read(buffer),
        }
    }
}

impl Write for Socket {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.write(buffer),
            Self::Tls(stream) => stream.write(buffer),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(stream) => stream.flush(),
            Self::Tls(stream) => stream.flush(),
        }
    }
}
