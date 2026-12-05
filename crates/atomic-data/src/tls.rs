//! Mutual TLS for every connection in a cluster.
//!
//! One [`TlsContext`] holds the server side (acceptor) and the client side (connector) of a
//! process's TLS identity, built from three PEM files: the cluster CA, this node's
//! certificate chain, and its private key. Every listener (task port, signal port, shuffle
//! HTTP, map-output tracker, worker registration) accepts through it and every dialer
//! (task dispatch, handshake probe, shuffle fetch, tracker client, `atomic stop`) connects
//! through it, so there is a single place where peers are authenticated.
//!
//! Peers are authenticated in both directions:
//!
//! - A server demands a client certificate signed by the cluster CA.
//! - A client verifies the server certificate against the cluster CA and against the
//!   server's identity: the IP address or host name it dialled, or, when
//!   [`TlsFiles::server_name`] is set, that one shared name.
//!
//! When a context is configured nothing falls back to plaintext. A peer that does not speak
//! TLS, or a URI that says `http://`, is an error ([`TlsError::PeerPlaintext`],
//! [`TlsError::DowngradeRefused`]); a peer that requires TLS when this process has none is
//! reported as [`TlsError::PeerRequiresTls`].

use std::fmt;
use std::io::{self, BufReader};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, ServerConfig, StreamOwned};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// The crypto provider every Atomic TLS configuration names.
///
/// A configuration built with `ClientConfig::builder()` picks the provider from rustls's
/// crate features and panics when two are enabled. Another dependency in the build, such as an
/// HTTP client for object stores, may enable the second one, so Atomic names its own.
pub fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// How long a TLS handshake may take before the connection is dropped.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Failures raised while loading TLS material or while securing a connection.
#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    #[error("cannot read TLS {what} {path}: {source}")]
    Read {
        what: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },

    #[error("TLS {what} {path} contains no {expected}")]
    Empty {
        what: &'static str,
        path: PathBuf,
        expected: &'static str,
    },

    #[error("invalid TLS material: {0}")]
    Invalid(String),

    #[error("'{0}' is not a valid TLS server name or IP address")]
    ServerName(String),

    #[error("cannot connect to {peer}: {source}")]
    Connect {
        peer: String,
        #[source]
        source: io::Error,
    },

    #[error("TLS handshake with {peer} failed: {reason}")]
    Handshake { peer: String, reason: String },

    #[error(
        "{peer} closed the connection during the TLS handshake; \
         it may not have TLS enabled, or it was only probing the port"
    )]
    PeerClosed { peer: String },

    #[error("TLS handshake with {peer} timed out after {timeout:?}")]
    HandshakeTimeout { peer: String, timeout: Duration },

    #[error("the certificate of {peer} was not accepted: {reason}")]
    PeerCertificate { peer: String, reason: String },

    #[error("{peer} rejected this process's TLS identity: {alert}")]
    PeerRejected { peer: String, alert: String },

    #[error(
        "{peer} does not speak TLS but TLS is configured here; \
         enable TLS on that peer or remove the TLS settings from this process"
    )]
    PeerPlaintext { peer: String },

    #[error(
        "{peer} requires TLS but this process has no TLS configuration; \
         set ATOMIC_TLS_CA_CERT, ATOMIC_TLS_CERT and ATOMIC_TLS_KEY"
    )]
    PeerRequiresTls { peer: String },

    #[error(
        "refusing a plaintext connection to {uri}: TLS is configured and a downgrade is not allowed"
    )]
    DowngradeRefused { uri: String },
}

pub type TlsResult<T> = Result<T, TlsError>;

/// Paths of one node's TLS identity.
#[derive(Clone, Debug)]
pub struct TlsFiles {
    /// Cluster CA certificate (PEM). Signs every node certificate.
    pub ca_cert: PathBuf,
    /// This node's certificate chain (PEM). Must allow both server and client use.
    pub cert: PathBuf,
    /// This node's private key (PEM; PKCS#8, PKCS#1 or SEC1).
    pub key: PathBuf,
    /// When set, clients verify every server certificate against this one DNS name instead
    /// of the address they dialled. Every node certificate must then carry it as a SAN.
    pub server_name: Option<String>,
}

/// The TLS identity of this process, shared by every listener and dialer.
#[derive(Clone)]
pub struct TlsContext {
    acceptor: TlsAcceptor,
    connector: TlsConnector,
    client_config: Arc<ClientConfig>,
    server_name: Option<ServerName<'static>>,
}

impl fmt::Debug for TlsContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsContext")
            .field("server_name", &self.server_name)
            .finish_non_exhaustive()
    }
}

impl TlsContext {
    /// Load the CA, certificate and key and build both sides of the context.
    ///
    /// # Errors
    ///
    /// Fails when a file cannot be read, holds no PEM item of the expected kind, or the
    /// certificate and key do not match.
    pub fn from_files(files: &TlsFiles) -> TlsResult<Self> {
        let chain = load_certs("certificate", &files.cert)?;
        let key = load_key(&files.key)?;
        let roots = load_roots(&files.ca_cert)?;

        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots.clone()),
            crypto_provider(),
        )
        .build()
        .map_err(|e| TlsError::Invalid(e.to_string()))?;
        let server = ServerConfig::builder_with_provider(crypto_provider())
            .with_safe_default_protocol_versions()
            .map_err(|e| TlsError::Invalid(e.to_string()))?
            .with_client_cert_verifier(verifier)
            .with_single_cert(chain.clone(), key.clone_key())
            .map_err(|e| TlsError::Invalid(e.to_string()))?;
        let client = ClientConfig::builder_with_provider(crypto_provider())
            .with_safe_default_protocol_versions()
            .map_err(|e| TlsError::Invalid(e.to_string()))?
            .with_root_certificates(roots)
            .with_client_auth_cert(chain, key)
            .map_err(|e| TlsError::Invalid(e.to_string()))?;

        let server_name = files
            .server_name
            .as_deref()
            .map(parse_server_name)
            .transpose()?;
        let client = Arc::new(client);
        Ok(Self {
            acceptor: TlsAcceptor::from(Arc::new(server)),
            connector: TlsConnector::from(Arc::clone(&client)),
            client_config: client,
            server_name,
        })
    }

    /// The identity a client expects of the server it dialled at `host` (an IP address or a
    /// host name): the configured shared name when there is one, otherwise `host` itself.
    ///
    /// # Errors
    ///
    /// [`TlsError::ServerName`] when `host` is neither an IP address nor a valid DNS name.
    pub fn server_name_for(&self, host: &str) -> TlsResult<ServerName<'static>> {
        match &self.server_name {
            Some(name) => Ok(name.clone()),
            None => parse_server_name(host),
        }
    }

    /// Run the server side of the handshake on `io`, requiring a CA-signed client
    /// certificate. `peer` names the remote end for error messages.
    ///
    /// # Errors
    ///
    /// A [`TlsError`] when the peer speaks plaintext, presents no or an untrusted
    /// certificate, or stalls past [`HANDSHAKE_TIMEOUT`].
    pub async fn accept<IO>(
        &self,
        peer: &str,
        io: IO,
    ) -> TlsResult<tokio_rustls::server::TlsStream<IO>>
    where
        IO: AsyncRead + AsyncWrite + Unpin,
    {
        match tokio::time::timeout(HANDSHAKE_TIMEOUT, self.acceptor.accept(io)).await {
            Err(_) => Err(TlsError::HandshakeTimeout {
                peer: peer.to_string(),
                timeout: HANDSHAKE_TIMEOUT,
            }),
            Ok(Err(e)) => Err(classify_handshake(peer, e)),
            Ok(Ok(stream)) => Ok(stream),
        }
    }

    /// Run the client side of the handshake on `io`, verifying the server certificate
    /// against the CA and against [`server_name_for`](Self::server_name_for)`(host)`.
    ///
    /// With TLS 1.3 the server checks the client certificate after this returns, so a
    /// rejected client identity surfaces on the first read; see [`classify_io`].
    ///
    /// # Errors
    ///
    /// A [`TlsError`] when the peer speaks plaintext, its certificate does not verify, or
    /// the handshake stalls past [`HANDSHAKE_TIMEOUT`].
    pub async fn connect<IO>(
        &self,
        host: &str,
        io: IO,
    ) -> TlsResult<tokio_rustls::client::TlsStream<IO>>
    where
        IO: AsyncRead + AsyncWrite + Unpin,
    {
        let name = self.server_name_for(host)?;
        match tokio::time::timeout(HANDSHAKE_TIMEOUT, self.connector.connect(name, io)).await {
            Err(_) => Err(TlsError::HandshakeTimeout {
                peer: host.to_string(),
                timeout: HANDSHAKE_TIMEOUT,
            }),
            Ok(Err(e)) => Err(classify_handshake(host, e)),
            Ok(Ok(stream)) => Ok(stream),
        }
    }

    /// Blocking counterpart of [`connect`](Self::connect): dial `addr` and complete the
    /// handshake. `host` is the name used to verify the server certificate; `timeout`
    /// bounds the TCP connect and every later read and write.
    ///
    /// # Errors
    ///
    /// A [`TlsError`] on connect failure or handshake failure.
    pub fn connect_blocking(
        &self,
        host: &str,
        addr: SocketAddr,
        timeout: Duration,
    ) -> TlsResult<StreamOwned<ClientConnection, TcpStream>> {
        let name = self.server_name_for(host)?;
        let handshake_err = |e: io::Error| classify_handshake(host, e);
        let mut tcp =
            TcpStream::connect_timeout(&addr, timeout).map_err(|source| TlsError::Connect {
                peer: addr.to_string(),
                source,
            })?;
        tcp.set_read_timeout(Some(timeout)).map_err(handshake_err)?;
        tcp.set_write_timeout(Some(timeout))
            .map_err(handshake_err)?;
        let mut conn = ClientConnection::new(Arc::clone(&self.client_config), name)
            .map_err(|e| TlsError::Invalid(e.to_string()))?;
        while conn.is_handshaking() {
            conn.complete_io(&mut tcp).map_err(handshake_err)?;
        }
        Ok(StreamOwned::new(conn, tcp))
    }
}

/// `true` when `bytes` begin like a TLS record (handshake or alert, protocol version 3.x).
///
/// A process without TLS that receives such bytes where it expected a transport frame has
/// reached a TLS-only peer.
pub fn looks_like_tls_record(bytes: &[u8]) -> bool {
    matches!(bytes, [0x15 | 0x16, 0x03, 0x00..=0x04, ..])
}

/// Turn an I/O error raised on an established TLS stream into a [`TlsError`] when it is
/// really a TLS failure (the peer sent an alert, or sent bytes that are not TLS). Returns
/// `None` for an ordinary I/O error.
pub fn classify_io(peer: &str, err: &io::Error) -> Option<TlsError> {
    let tls = match rustls_cause(err)? {
        rustls::Error::AlertReceived(alert) => TlsError::PeerRejected {
            peer: peer.to_string(),
            alert: format!("{alert:?}"),
        },
        rustls::Error::InvalidMessage(_) => TlsError::PeerPlaintext {
            peer: peer.to_string(),
        },
        rustls::Error::InvalidCertificate(reason) => TlsError::PeerCertificate {
            peer: peer.to_string(),
            reason: format!("{reason:?}"),
        },
        other => TlsError::Handshake {
            peer: peer.to_string(),
            reason: other.to_string(),
        },
    };
    Some(tls)
}

/// Like [`classify_io`], for an error that wraps an I/O error somewhere in its
/// [`source`](std::error::Error::source) chain, such as a `hyper::Error`.
pub fn classify_chain(peer: &str, err: &(dyn std::error::Error + 'static)) -> Option<TlsError> {
    let mut current = Some(err);
    while let Some(e) = current {
        if let Some(tls) = e
            .downcast_ref::<io::Error>()
            .and_then(|io_err| classify_io(peer, io_err))
        {
            return Some(tls);
        }
        current = e.source();
    }
    None
}

impl TlsError {
    /// `true` when retrying the same connection cannot help: the two ends are configured
    /// incompatibly or one rejected the other's identity.
    pub fn is_permanent(&self) -> bool {
        !matches!(
            self,
            TlsError::Connect { .. }
                | TlsError::Handshake { .. }
                | TlsError::HandshakeTimeout { .. }
                | TlsError::PeerClosed { .. }
        )
    }

    /// Log a connection a server turned away, naming `server` (for example a port).
    ///
    /// A peer that connects and leaves without a handshake is a health probe or a port scan
    /// and is logged quietly; every other refusal is a warning.
    pub fn log_refused(&self, server: &str) {
        match self {
            TlsError::PeerClosed { .. } => log::debug!("{server}: {self}"),
            _ => log::warn!("{server} refused a connection: {self}"),
        }
    }
}

fn classify_handshake(peer: &str, err: io::Error) -> TlsError {
    if let Some(tls) = classify_io(peer, &err) {
        return tls;
    }
    if err.kind() == io::ErrorKind::UnexpectedEof {
        return TlsError::PeerClosed {
            peer: peer.to_string(),
        };
    }
    TlsError::Handshake {
        peer: peer.to_string(),
        reason: err.to_string(),
    }
}

fn rustls_cause(err: &io::Error) -> Option<&rustls::Error> {
    err.get_ref()?.downcast_ref::<rustls::Error>()
}

fn parse_server_name(name: &str) -> TlsResult<ServerName<'static>> {
    ServerName::try_from(name.to_string()).map_err(|_| TlsError::ServerName(name.to_string()))
}

fn open(what: &'static str, path: &Path) -> TlsResult<BufReader<std::fs::File>> {
    std::fs::File::open(path)
        .map(BufReader::new)
        .map_err(|source| TlsError::Read {
            what,
            path: path.to_path_buf(),
            source,
        })
}

fn load_certs(what: &'static str, path: &Path) -> TlsResult<Vec<CertificateDer<'static>>> {
    let certs = rustls_pemfile::certs(&mut open(what, path)?)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|source| TlsError::Read {
            what,
            path: path.to_path_buf(),
            source,
        })?;
    if certs.is_empty() {
        return Err(TlsError::Empty {
            what,
            path: path.to_path_buf(),
            expected: "certificate",
        });
    }
    Ok(certs)
}

fn load_key(path: &Path) -> TlsResult<PrivateKeyDer<'static>> {
    rustls_pemfile::private_key(&mut open("private key", path)?)
        .map_err(|source| TlsError::Read {
            what: "private key",
            path: path.to_path_buf(),
            source,
        })?
        .ok_or_else(|| TlsError::Empty {
            what: "private key",
            path: path.to_path_buf(),
            expected: "private key",
        })
}

fn load_roots(path: &Path) -> TlsResult<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for cert in load_certs("CA certificate", path)? {
        roots
            .add(cert)
            .map_err(|e| TlsError::Invalid(e.to_string()))?;
    }
    Ok(roots)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tls_record_detected() {
        assert!(looks_like_tls_record(&[0x15, 0x03, 0x03, 0x00, 0x02]));
        assert!(looks_like_tls_record(&[0x16, 0x03, 0x01, 0x02, 0x00]));
        assert!(!looks_like_tls_record(b"ATOM\x01"));
        assert!(!looks_like_tls_record(&[0x15]));
    }

    #[test]
    fn test_missing_file() {
        let files = TlsFiles {
            ca_cert: PathBuf::from("/nonexistent/ca.pem"),
            cert: PathBuf::from("/nonexistent/cert.pem"),
            key: PathBuf::from("/nonexistent/key.pem"),
            server_name: None,
        };
        assert!(matches!(
            TlsContext::from_files(&files),
            Err(TlsError::Read { .. })
        ));
    }

    #[test]
    fn test_bad_server_name() {
        assert!(matches!(
            parse_server_name("not a name!"),
            Err(TlsError::ServerName(_))
        ));
        assert!(parse_server_name("10.1.2.3").is_ok());
        assert!(parse_server_name("atomic-node").is_ok());
    }
}
