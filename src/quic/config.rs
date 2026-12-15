//! Configuration shared by both backends.
//!
//! Certificates and keys are `rustls-pki-types` values. The quinn backend
//! hands them to rustls; the quiche backend loads them into BoringSSL.

use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use std::time::Duration;

/// Transport settings that both backends understand.
#[derive(Debug, Clone)]
pub struct TransportConfig {
    /// Close the connection after this long without packets.
    pub idle_timeout: Duration,
    /// Send a PING this often to keep an idle connection open.
    pub keep_alive: Option<Duration>,
    /// Streams the peer may open in each direction.
    pub max_bidi_streams: u64,
    pub max_uni_streams: u64,
    /// Bytes the peer may send on the whole connection / one stream.
    pub max_data: u64,
    pub max_stream_data: u64,
    /// Enable QUIC datagrams (RFC 9221).
    pub datagrams: bool,
}

impl Default for TransportConfig {
    fn default() -> Self {
        Self {
            idle_timeout: Duration::from_secs(30),
            keep_alive: Some(Duration::from_secs(10)),
            max_bidi_streams: 256,
            max_uni_streams: 1024,
            max_data: 16 * 1024 * 1024,
            max_stream_data: 4 * 1024 * 1024,
            datagrams: true,
        }
    }
}

/// How a client checks the server's certificate.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// ALPN protocols to offer, most preferred first.
    pub alpn: Vec<Vec<u8>>,
    /// Trust the public Web PKI roots.
    pub web_pki_roots: bool,
    /// Extra trusted roots (for example a test CA or a self-signed server).
    pub extra_roots: Vec<CertificateDer<'static>>,
    /// Accept any server certificate. Only for testing against relays with
    /// self-signed certificates: anyone on the path can read and change the
    /// session.
    pub skip_verify: bool,
    pub transport: TransportConfig,
}

impl ClientConfig {
    /// Public Web PKI roots and the given ALPN protocols.
    pub fn new(alpn: Vec<Vec<u8>>) -> Self {
        Self {
            alpn,
            web_pki_roots: true,
            extra_roots: Vec::new(),
            skip_verify: false,
            transport: TransportConfig::default(),
        }
    }

    /// Trust only `roots`.
    pub fn with_roots(alpn: Vec<Vec<u8>>, roots: Vec<CertificateDer<'static>>) -> Self {
        Self {
            alpn,
            web_pki_roots: false,
            extra_roots: roots,
            skip_verify: false,
            transport: TransportConfig::default(),
        }
    }
}

/// A server's certificate, key and protocols.
#[derive(Debug)]
pub struct ServerConfig {
    /// ALPN protocols the server accepts, most preferred first.
    pub alpn: Vec<Vec<u8>>,
    /// Leaf certificate first.
    pub cert_chain: Vec<CertificateDer<'static>>,
    pub key: PrivateKeyDer<'static>,
    pub transport: TransportConfig,
}

impl Clone for ServerConfig {
    fn clone(&self) -> Self {
        Self {
            alpn: self.alpn.clone(),
            cert_chain: self.cert_chain.clone(),
            key: self.key.clone_key(),
            transport: self.transport.clone(),
        }
    }
}

impl ServerConfig {
    pub fn new(
        alpn: Vec<Vec<u8>>,
        cert_chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> Self {
        Self {
            alpn,
            cert_chain,
            key,
            transport: TransportConfig::default(),
        }
    }
}
