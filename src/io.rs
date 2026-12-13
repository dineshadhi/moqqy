//! A small blocking driver: one UDP socket, one connection, one session.
//!
//! Everything else in moqqy is sans-io. This module is the thinnest loop that
//! turns it into a working client, for examples, tests and tools that do not
//! want an async runtime. It uses only `std::net::UdpSocket`. Applications
//! with their own event loop should drive [`Endpoint`] and [`Session`]
//! themselves; this file shows how in under 200 lines.

use crate::quic::{Backend, ClientConfig, Endpoint, Transmit};
use crate::session::{Session, SessionConfig, SessionEvent, Transport, ALPN, H3_ALPN};
use rustls_pki_types::CertificateDer;
use std::collections::VecDeque;
use std::net::{SocketAddr, ToSocketAddrs, UdpSocket};
use std::time::{Duration, Instant};

/// The driver failed.
#[derive(Debug, thiserror::Error)]
pub enum IoError {
    #[error("bad URL: {0}")]
    Url(String),
    #[error("network: {0}")]
    Net(#[from] std::io::Error),
    #[error("QUIC: {0}")]
    Quic(#[from] crate::quic::Error),
    #[error("session closed: {0}")]
    Closed(String),
    #[error("timed out")]
    Timeout,
}

/// Options for [`Client::connect`].
#[derive(Debug, Clone, Default)]
pub struct ClientOptions {
    /// Which QUIC library to use. Defaults to the first one compiled in.
    pub backend: Option<Backend>,
    /// Trust these roots as well as the Web PKI (for a local relay).
    pub extra_roots: Vec<CertificateDer<'static>>,
    /// Sent as MOQT_IMPLEMENTATION.
    pub implementation: Option<String>,
    /// Connect to this address instead of resolving the URL's host. The
    /// host still names the server for TLS.
    pub remote: Option<SocketAddr>,
}

/// The host's first IPv4 address, or its first address if it has none.
/// Many hosts resolve `localhost` and dual-stack names to IPv6 first, where
/// UDP often goes nowhere; trying addresses in turn would cost a handshake
/// timeout each, so prefer IPv4.
fn resolve(host: &str, port: u16) -> Result<SocketAddr, IoError> {
    let addrs: Vec<SocketAddr> = (host.trim_start_matches('[').trim_end_matches(']'), port)
        .to_socket_addrs()?
        .collect();
    addrs
        .iter()
        .find(|a| a.is_ipv4())
        .or(addrs.first())
        .copied()
        .ok_or_else(|| IoError::Url(format!("{host} has no address")))
}

/// A connected MoQT client.
///
/// The URL picks the transport: `https://host[:port]/path` is WebTransport
/// over HTTP/3, `moqt://host[:port]/path` is raw QUIC with ALPN `moqt-18`.
/// The default port is 443 for both.
pub struct Client {
    sock: UdpSocket,
    ep: Endpoint,
    session: Session,
    out: Vec<u8>,
    inbuf: Vec<u8>,
    events: VecDeque<SessionEvent>,
}

impl Client {
    /// Connects and waits until the MoQT session is ready.
    pub fn connect(
        url: &str,
        options: ClientOptions,
        timeout: Duration,
    ) -> Result<Client, IoError> {
        let url = url::Url::parse(url).map_err(|e| IoError::Url(e.to_string()))?;
        let webtransport = match url.scheme() {
            "https" => true,
            "moqt" => false,
            s => return Err(IoError::Url(format!("scheme {s} (use https or moqt)"))),
        };
        let host = url
            .host_str()
            .ok_or_else(|| IoError::Url("no host".into()))?
            .to_string();
        let port = url.port().unwrap_or(443);
        let remote = match options.remote {
            Some(r) => r,
            None => resolve(&host, port)?,
        };
        let local: SocketAddr = if remote.is_ipv4() {
            "0.0.0.0:0"
        } else {
            "[::]:0"
        }
        .parse()
        .expect("literal");
        let sock = UdpSocket::bind(local)?;
        let local = sock.local_addr()?;

        let alpn = if webtransport { H3_ALPN } else { ALPN };
        let mut config = ClientConfig::new(vec![alpn.to_vec()]);
        config.extra_roots = options.extra_roots.clone();
        config.transport.keep_alive = Some(Duration::from_secs(5));
        let backend = options.backend.unwrap_or_default();
        let mut ep = Endpoint::client(backend, local, config)?;
        let conn = ep.connect(Instant::now(), remote, &host)?;

        let transport = if webtransport {
            Transport::webtransport_client(conn, &url).map_err(|e| IoError::Url(e.to_string()))?
        } else {
            Transport::quic(conn)
        };
        let mut path = url.path().to_string();
        if let Some(q) = url.query() {
            path.push('?');
            path.push_str(q);
        }
        let authority = match url.port() {
            Some(p) => format!("{host}:{p}"),
            None => host.clone(),
        };
        let session = Session::client(
            transport,
            SessionConfig {
                path: Some(path),
                authority: Some(authority),
                implementation: options.implementation,
            },
        );
        let mut c = Client {
            sock,
            ep,
            session,
            out: Vec::with_capacity(1500),
            inbuf: vec![0; 65536],
            events: VecDeque::new(),
        };
        let deadline = Instant::now() + timeout;
        while !c.session.is_ready() {
            let left = deadline
                .checked_duration_since(Instant::now())
                .ok_or(IoError::Timeout)?;
            c.drive(left)?;
            if c.session.is_closed() {
                let reason = c.events.iter().rev().find_map(|e| match e {
                    SessionEvent::Closed { reason } => Some(reason.clone()),
                    _ => None,
                });
                return Err(IoError::Closed(reason.unwrap_or_default()));
            }
        }
        Ok(c)
    }

    /// The session and its endpoint, to call [`Session`] methods. Call
    /// [`Client::flush`] or [`Client::poll`] afterwards to send what they
    /// queued.
    pub fn session(&mut self) -> (&mut Session, &mut Endpoint) {
        (&mut self.session, &mut self.ep)
    }

    /// Runs the connection until an event arrives or `timeout` passes.
    /// Returns `Ok(None)` on timeout.
    pub fn poll(&mut self, timeout: Duration) -> Result<Option<SessionEvent>, IoError> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(e) = self.events.pop_front() {
                return Ok(Some(e));
            }
            if self.session.is_closed() {
                return Err(IoError::Closed("session is closed".into()));
            }
            let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                self.flush()?;
                return Ok(None);
            };
            self.drive(left)?;
        }
    }

    /// Sends every packet that is ready.
    pub fn flush(&mut self) -> Result<(), IoError> {
        let now = Instant::now();
        while let Some(Transmit { destination, len }) = self.ep.poll_transmit(now, &mut self.out) {
            match self.sock.send_to(&self.out[..len], destination) {
                Ok(_) => {}
                // A full socket buffer drops the packet; QUIC resends it.
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    /// Closes the session and lets the close reach the peer.
    pub fn close(mut self, code: u64, reason: &str) -> Result<(), IoError> {
        self.session
            .close(&mut self.ep, Instant::now(), code, reason);
        self.pump();
        self.flush()
    }

    /// One turn: send, wait for a packet or a timer (at most `max`), then
    /// hand what happened to the session.
    fn drive(&mut self, max: Duration) -> Result<(), IoError> {
        self.flush()?;
        let now = Instant::now();
        let mut wait = max;
        if let Some(t) = self.ep.poll_timeout() {
            wait = wait.min(t.saturating_duration_since(now));
        }
        // Zero means "no timeout" to std; wait at least a millisecond.
        self.sock
            .set_read_timeout(Some(wait.max(Duration::from_millis(1))))?;
        match self.sock.recv_from(&mut self.inbuf) {
            Ok((n, from)) => {
                let now = Instant::now();
                self.ep.handle_datagram(now, from, &self.inbuf[..n]);
                // Take whatever else is already queued without waiting.
                self.sock.set_nonblocking(true)?;
                while let Ok((n, from)) = self.sock.recv_from(&mut self.inbuf) {
                    self.ep.handle_datagram(now, from, &self.inbuf[..n]);
                }
                self.sock.set_nonblocking(false)?;
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(e) => return Err(e.into()),
        }
        let now = Instant::now();
        if self.ep.poll_timeout().is_some_and(|t| t <= now) {
            self.ep.handle_timeout(now);
        }
        self.pump();
        self.flush()
    }

    fn pump(&mut self) {
        let now = Instant::now();
        while let Some((h, e)) = self.ep.poll_event() {
            self.session.handle(&mut self.ep, now, h, &e);
        }
        while let Some(e) = self.session.poll_event() {
            self.events.push_back(e);
        }
    }
}
