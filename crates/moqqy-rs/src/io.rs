//! Small blocking drivers over one UDP socket: [`Client`] runs one session
//! to a server or relay, [`Server`] accepts many.
//!
//! Everything else in moqqy is sans-io. This module is the thinnest loop that
//! turns it into a working client or server, for examples, tests and tools
//! that do not want an async runtime. It uses only `std::net::UdpSocket`.
//! The `tokio` feature adds async twins of both in `moqqy::tokio`.
//! Applications with their own event loop should drive [`Endpoint`] and
//! [`Session`] themselves; this file shows how.

use crate::quic::{
    Backend, ClientConfig, ConnectionHandle, ConnectionStats, Endpoint, Event, ServerConfig,
    Transmit,
};
use crate::session::{Session, SessionConfig, SessionEvent, Transport, ALPN, H3_ALPN};
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use std::collections::{BTreeMap, VecDeque};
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
    /// Accept any server certificate (testing only; see
    /// [`ClientConfig::skip_verify`]).
    pub skip_verify: bool,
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
    let addrs: Vec<SocketAddr> = (bare_host(host), port).to_socket_addrs()?.collect();
    prefer_ipv4(host, &addrs)
}

/// The host without the brackets an IPv6 literal has in a URL.
pub(crate) fn bare_host(host: &str) -> &str {
    host.trim_start_matches('[').trim_end_matches(']')
}

/// The first IPv4 address, or the first address.
pub(crate) fn prefer_ipv4(host: &str, addrs: &[SocketAddr]) -> Result<SocketAddr, IoError> {
    addrs
        .iter()
        .find(|a| a.is_ipv4())
        .or(addrs.first())
        .copied()
        .ok_or_else(|| IoError::Url(format!("{host} has no address")))
}

/// A parsed client URL: which transport, which host.
pub(crate) struct Target {
    url: url::Url,
    webtransport: bool,
    pub(crate) host: String,
    pub(crate) port: u16,
}

impl Target {
    pub(crate) fn parse(url: &str) -> Result<Target, IoError> {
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
        Ok(Target {
            url,
            webtransport,
            host,
            port,
        })
    }

    /// The local address to bind for reaching `remote`.
    pub(crate) fn local_for(remote: SocketAddr) -> SocketAddr {
        if remote.is_ipv4() {
            SocketAddr::from(([0; 4], 0))
        } else {
            SocketAddr::from(([0; 8], 0))
        }
    }

    /// Starts the QUIC handshake and makes the session.
    pub(crate) fn start(
        &self,
        options: ClientOptions,
        local: SocketAddr,
        remote: SocketAddr,
    ) -> Result<(Endpoint, Session), IoError> {
        let alpn = if self.webtransport { H3_ALPN } else { ALPN };
        let mut config = ClientConfig::new(vec![alpn.to_vec()]);
        config.extra_roots = options.extra_roots;
        config.skip_verify = options.skip_verify;
        config.transport.keep_alive = Some(Duration::from_secs(5));
        let backend = options.backend.unwrap_or_default();
        let mut ep = Endpoint::client(backend, local, config)?;
        let conn = ep.connect(Instant::now(), remote, &self.host)?;
        let transport = if self.webtransport {
            Transport::webtransport_client(conn, &self.url)
                .map_err(|e| IoError::Url(e.to_string()))?
        } else {
            Transport::quic(conn)
        };
        let mut path = self.url.path().to_string();
        if let Some(q) = self.url.query() {
            path.push('?');
            path.push_str(q);
        }
        let authority = match self.url.port() {
            Some(p) => format!("{}:{p}", self.host),
            None => self.host.clone(),
        };
        let session = Session::client(
            transport,
            SessionConfig {
                path: Some(path),
                authority: Some(authority),
                implementation: options.implementation,
            },
        );
        Ok((ep, session))
    }
}

/// Hands the endpoint's events to a client session and collects what the
/// session reports.
pub(crate) fn pump_client(
    ep: &mut Endpoint,
    session: &mut Session,
    events: &mut VecDeque<SessionEvent>,
) {
    let now = Instant::now();
    while let Some((h, e)) = ep.poll_event() {
        session.handle(ep, now, h, &e);
    }
    session.handle_timeout(now);
    while let Some(e) = session.poll_event() {
        events.push_back(e);
    }
}

/// The reason in the last `Closed` event, for a handshake that failed.
pub(crate) fn closed_reason(events: &VecDeque<SessionEvent>) -> String {
    events
        .iter()
        .rev()
        .find_map(|e| match e {
            SessionEvent::Closed { reason } => Some(reason.clone()),
            _ => None,
        })
        .unwrap_or_default()
}

/// A connected MoQT client.
///
/// The URL picks the transport: `https://host[:port]/path` is WebTransport
/// over HTTP/3, `moqt://host[:port]/path` is raw QUIC with ALPN `moqt-18`.
/// The default port is 443 for both.
pub struct Client {
    io: Socket,
    ep: Endpoint,
    session: Session,
    events: VecDeque<SessionEvent>,
}

impl Client {
    /// Connects and waits until the MoQT session is ready.
    pub fn connect(
        url: &str,
        options: ClientOptions,
        timeout: Duration,
    ) -> Result<Client, IoError> {
        let target = Target::parse(url)?;
        let remote = match options.remote {
            Some(r) => r,
            None => resolve(&target.host, target.port)?,
        };
        let sock = UdpSocket::bind(Target::local_for(remote))?;
        let (ep, session) = target.start(options, sock.local_addr()?, remote)?;
        let mut c = Client {
            io: Socket::new(sock),
            ep,
            session,
            events: VecDeque::new(),
        };
        let deadline = Instant::now() + timeout;
        while !c.session.is_ready() {
            let left = deadline
                .checked_duration_since(Instant::now())
                .ok_or(IoError::Timeout)?;
            c.drive(left)?;
            if c.session.is_closed() {
                return Err(IoError::Closed(closed_reason(&c.events)));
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

    /// The session's id, as [`crate::pubsub`] names it.
    pub fn id(&self) -> SessionId {
        self.session.connection()
    }

    /// The connection's round-trip time, loss and traffic counters.
    pub fn stats(&self) -> Option<ConnectionStats> {
        self.ep.stats(self.session.connection())
    }

    /// Bytes the session holds for its streams that QUIC flow control has
    /// not taken yet: how far sending is behind.
    pub fn queued_bytes(&self) -> usize {
        self.session.buffered_total()
    }

    /// Whether the session runs over WebTransport rather than raw QUIC.
    pub fn is_webtransport(&self) -> bool {
        self.session.transport().is_webtransport()
    }

    /// The address of the server or relay.
    pub fn remote_address(&self) -> Option<SocketAddr> {
        self.ep.remote_address(self.session.connection())
    }

    /// WebTransport: the header fields of the server's answer to the
    /// CONNECT, such as a CDN's `cf-ray`. Empty over raw QUIC.
    pub fn response_headers(&self) -> &[(String, String)] {
        self.session.transport().response_headers()
    }

    /// The software the server named in its SETUP, if any.
    pub fn peer_implementation(&self) -> Option<String> {
        self.session.peer_implementation()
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
        self.io.flush(&mut self.ep)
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
        self.io
            .turn(&mut self.ep, max, self.session.poll_timeout())?;
        self.pump();
        self.flush()
    }

    fn pump(&mut self) {
        pump_client(&mut self.ep, &mut self.session, &mut self.events);
    }
}

/// One UDP socket and the buffers to move packets between it and an
/// [`Endpoint`]. Shared by [`Client`] and [`Server`].
struct Socket {
    sock: UdpSocket,
    out: Vec<u8>,
    inbuf: Vec<u8>,
}

impl Socket {
    fn new(sock: UdpSocket) -> Socket {
        Socket {
            sock,
            out: Vec::with_capacity(1500),
            inbuf: vec![0; 65536],
        }
    }

    /// Sends every packet the endpoint has ready.
    fn flush(&mut self, ep: &mut Endpoint) -> Result<(), IoError> {
        let now = Instant::now();
        while let Some(Transmit { destination, len }) = ep.poll_transmit(now, &mut self.out) {
            match self.sock.send_to(&self.out[..len], destination) {
                Ok(_) => {}
                // A full socket buffer drops the packet; QUIC resends it.
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                // One peer we cannot reach; the endpoint will time it out.
                Err(e) if is_unreachable(&e) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    /// Sends, then waits for a packet or the endpoint's next timer (at most
    /// `max`), and feeds the endpoint what arrived. The endpoint's events
    /// are left for the caller to take.
    fn turn(
        &mut self,
        ep: &mut Endpoint,
        max: Duration,
        session_deadline: Option<Instant>,
    ) -> Result<(), IoError> {
        self.flush(ep)?;
        let now = Instant::now();
        let mut wait = max;
        for t in ep.poll_timeout().into_iter().chain(session_deadline) {
            wait = wait.min(t.saturating_duration_since(now));
        }
        // Zero means "no timeout" to std; wait at least a millisecond.
        self.sock
            .set_read_timeout(Some(wait.max(Duration::from_millis(1))))?;
        match self.sock.recv_from(&mut self.inbuf) {
            Ok((n, from)) => {
                let now = Instant::now();
                ep.handle_datagram(now, from, &self.inbuf[..n]);
                // Take whatever else is already queued without waiting.
                self.sock.set_nonblocking(true)?;
                while let Ok((n, from)) = self.sock.recv_from(&mut self.inbuf) {
                    ep.handle_datagram(now, from, &self.inbuf[..n]);
                }
                self.sock.set_nonblocking(false)?;
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(e) if is_unreachable(&e) => {}
            Err(e) => return Err(e.into()),
        }
        let now = Instant::now();
        if ep.poll_timeout().is_some_and(|t| t <= now) {
            ep.handle_timeout(now);
        }
        Ok(())
    }
}

/// Whether a socket error is about one peer rather than the socket.
///
/// On some systems an ICMP error from a peer that went away, or a route to
/// it that disappeared, surfaces on the next send or receive. It says
/// nothing about the other peers, so the drivers carry on and let the
/// endpoint time that peer out instead of failing every session.
pub(crate) fn is_unreachable(e: &std::io::Error) -> bool {
    use std::io::ErrorKind::*;
    matches!(
        e.kind(),
        ConnectionReset
            | ConnectionRefused
            | HostUnreachable
            | NetworkUnreachable
            | PermissionDenied
    )
}

/// Names one session on a [`Server`]. It is the session's QUIC connection.
pub type SessionId = ConnectionHandle;

/// Options for [`Server::bind`].
#[derive(Debug)]
pub struct ServerOptions {
    /// Which QUIC library to use. Defaults to the first one compiled in.
    pub backend: Option<Backend>,
    /// The server's certificate, leaf first.
    pub cert_chain: Vec<CertificateDer<'static>>,
    /// The leaf certificate's private key.
    pub key: PrivateKeyDer<'static>,
    /// Accept MoQT over raw QUIC (ALPN `moqt-18`, `moqt://` URLs).
    pub raw_quic: bool,
    /// Accept MoQT over WebTransport (ALPN `h3`, `https://` URLs).
    pub webtransport: bool,
    /// How long a connection may stay silent before it is dropped.
    pub idle_timeout: Duration,
}

impl ServerOptions {
    /// Both transports, the default backend, a 30 second idle timeout.
    pub fn new(cert_chain: Vec<CertificateDer<'static>>, key: PrivateKeyDer<'static>) -> Self {
        ServerOptions {
            backend: None,
            cert_chain,
            key,
            raw_quic: true,
            webtransport: true,
            idle_timeout: Duration::from_secs(30),
        }
    }
}

/// A MoQT server on one UDP socket, for raw QUIC and WebTransport clients
/// on the same port.
///
/// Each client gets its own [`Session`], named by a [`SessionId`].
/// [`Server::poll`] runs the socket and hands back the next event from any
/// session; answer it through [`Server::session`]. Over WebTransport the
/// first event is [`SessionEvent::Requested`] with the client's path, which
/// must be answered with [`Session::accept`] or [`Session::reject`]. Over
/// raw QUIC the path comes in [`SessionEvent::Ready`]'s options.
///
/// A session's last event is [`SessionEvent::Closed`]; after it the id is
/// no longer valid.
pub struct Server {
    io: Socket,
    st: ServerState,
}

/// Everything a server keeps apart from its socket, shared by [`Server`]
/// and the async server.
pub(crate) struct ServerState {
    pub(crate) ep: Endpoint,
    /// Connections whose handshake is still running, with the events they
    /// had before the transport is known.
    handshaking: BTreeMap<ConnectionHandle, Vec<Event>>,
    pub(crate) sessions: BTreeMap<SessionId, Session>,
    pub(crate) events: VecDeque<(SessionId, SessionEvent)>,
}

impl Server {
    /// Listens on `addr` (port 0 picks a free port; see
    /// [`Server::local_addr`]).
    pub fn bind(addr: SocketAddr, options: ServerOptions) -> Result<Server, IoError> {
        let sock = UdpSocket::bind(addr)?;
        let st = ServerState::new(sock.local_addr()?, options)?;
        Ok(Server {
            io: Socket::new(sock),
            st,
        })
    }

    /// The address the socket is bound to.
    pub fn local_addr(&self) -> Result<SocketAddr, IoError> {
        Ok(self.io.sock.local_addr()?)
    }

    /// The open sessions, oldest first.
    pub fn sessions(&self) -> impl Iterator<Item = SessionId> + '_ {
        self.st.sessions.keys().copied()
    }

    /// A session and the shared endpoint, to call [`Session`] methods. Call
    /// [`Server::flush`] or [`Server::poll`] afterwards to send what they
    /// queued.
    pub fn session(&mut self, id: SessionId) -> Option<(&mut Session, &mut Endpoint)> {
        self.st.session(id)
    }

    /// The client's address.
    pub fn remote_address(&self, id: SessionId) -> Option<SocketAddr> {
        self.st.ep.remote_address(id)
    }

    /// Whether the session runs over WebTransport rather than raw QUIC.
    pub fn is_webtransport(&self, id: SessionId) -> Option<bool> {
        Some(self.st.sessions.get(&id)?.transport().is_webtransport())
    }

    /// A session's round-trip time, loss and traffic counters.
    pub fn stats(&self, id: SessionId) -> Option<ConnectionStats> {
        self.st.ep.stats(id)
    }

    /// Runs the socket until any session has an event or `timeout` passes.
    /// Returns `Ok(None)` on timeout.
    pub fn poll(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<(SessionId, SessionEvent)>, IoError> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(e) = self.st.events.pop_front() {
                return Ok(Some(e));
            }
            let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                self.flush()?;
                return Ok(None);
            };
            let deadline = self.st.next_session_deadline();
            self.io.turn(&mut self.st.ep, left, deadline)?;
            self.st.pump();
            self.flush()?;
        }
    }

    /// Sends every packet that is ready.
    pub fn flush(&mut self) -> Result<(), IoError> {
        self.io.flush(&mut self.st.ep)
    }

    /// Closes one session. Its [`SessionEvent::Closed`] still comes from
    /// [`Server::poll`].
    pub fn close(&mut self, id: SessionId, code: u64, reason: &str) {
        self.st.close(id, code, reason);
    }

    /// Closes every session and lets the closes reach the clients.
    pub fn shutdown(mut self, code: u64, reason: &str) -> Result<(), IoError> {
        self.st.close_all(code, reason);
        self.flush()
    }
}

impl ServerOptions {
    /// An error if both transports are off.
    pub(crate) fn check(&self) -> Result<(), IoError> {
        if !self.raw_quic && !self.webtransport {
            return Err(IoError::Quic(crate::quic::Error::Config(
                "enable raw_quic, webtransport or both".into(),
            )));
        }
        Ok(())
    }
}

impl ServerState {
    pub(crate) fn next_session_deadline(&self) -> Option<Instant> {
        self.sessions
            .values()
            .filter_map(Session::poll_timeout)
            .min()
    }

    pub(crate) fn new(local: SocketAddr, options: ServerOptions) -> Result<ServerState, IoError> {
        options.check()?;
        let mut alpn = Vec::new();
        if options.raw_quic {
            alpn.push(ALPN.to_vec());
        }
        if options.webtransport {
            alpn.push(H3_ALPN.to_vec());
        }
        let mut config = ServerConfig::new(alpn, options.cert_chain, options.key);
        config.transport.idle_timeout = options.idle_timeout;
        let ep = Endpoint::server(options.backend.unwrap_or_default(), local, config)?;
        Ok(ServerState {
            ep,
            handshaking: BTreeMap::new(),
            sessions: BTreeMap::new(),
            events: VecDeque::new(),
        })
    }

    pub(crate) fn session(&mut self, id: SessionId) -> Option<(&mut Session, &mut Endpoint)> {
        let s = self.sessions.get_mut(&id)?;
        Some((s, &mut self.ep))
    }

    pub(crate) fn close(&mut self, id: SessionId, code: u64, reason: &str) {
        if let Some(s) = self.sessions.get_mut(&id) {
            s.close(&mut self.ep, Instant::now(), code, reason);
        }
        self.pump();
    }

    pub(crate) fn close_all(&mut self, code: u64, reason: &str) {
        let now = Instant::now();
        for s in self.sessions.values_mut() {
            s.close(&mut self.ep, now, code, reason);
        }
        for &h in self.handshaking.keys() {
            self.ep.close(now, h, 0, reason.as_bytes());
        }
    }

    pub(crate) fn pump(&mut self) {
        let now = Instant::now();
        while let Some((h, e)) = self.ep.poll_event() {
            let closed = matches!(e, Event::Closed(_));
            if let Some(s) = self.sessions.get_mut(&h) {
                s.handle(&mut self.ep, now, h, &e);
                while let Some(ev) = s.poll_event() {
                    self.events.push_back((h, ev));
                }
                if closed {
                    if !self
                        .events
                        .iter()
                        .any(|(id, ev)| *id == h && matches!(ev, SessionEvent::Closed { .. }))
                    {
                        self.events.push_back((
                            h,
                            SessionEvent::Closed {
                                reason: "connection closed".into(),
                            },
                        ));
                    }
                    self.sessions.remove(&h);
                }
                continue;
            }
            match e {
                Event::Accepted { .. } => {
                    self.handshaking.insert(h, Vec::new());
                }
                Event::Connected => {
                    // ALPN chooses the stream parser. Replay early events
                    // only after the chosen transport sees Connected, in
                    // the same order the backend delivered them. Otherwise
                    // a WebTransport prefix could be read as MoQ SETUP.
                    let early = self.handshaking.remove(&h).unwrap_or_default();
                    let transport = match self.ep.alpn(h).as_deref() {
                        Some(a) if a == ALPN => Transport::quic(h),
                        Some(a) if a == H3_ALPN => Transport::webtransport_server(h),
                        _ => {
                            self.ep.close(now, h, 0, b"unsupported ALPN");
                            continue;
                        }
                    };
                    let mut s = Session::server(transport);
                    s.handle(&mut self.ep, now, h, &Event::Connected);
                    for ev in &early {
                        s.handle(&mut self.ep, now, h, ev);
                    }
                    while let Some(ev) = s.poll_event() {
                        self.events.push_back((h, ev));
                    }
                    self.sessions.insert(h, s);
                }
                Event::Closed(_) => {
                    self.handshaking.remove(&h);
                }
                other => {
                    if let Some(early) = self.handshaking.get_mut(&h) {
                        early.push(other);
                    }
                }
            }
        }
        // Sessions closed by us or by a MoQT-level error, whose QUIC
        // connection has not reported Closed yet, are already done.
        let done: Vec<SessionId> = self
            .sessions
            .iter_mut()
            .filter_map(|(&id, s)| {
                s.handle_timeout(now);
                while let Some(ev) = s.poll_event() {
                    self.events.push_back((id, ev));
                }
                s.is_closed().then_some(id)
            })
            .collect();
        for id in done {
            self.sessions.remove(&id);
        }
    }
}

impl crate::pubsub::SessionSet for Client {
    fn session(&mut self, id: SessionId) -> Option<(&mut Session, &mut Endpoint)> {
        (self.session.connection() == id).then_some((&mut self.session, &mut self.ep))
    }
}

impl crate::pubsub::SessionSet for Server {
    fn session(&mut self, id: SessionId) -> Option<(&mut Session, &mut Endpoint)> {
        Server::session(self, id)
    }
}

#[cfg(test)]
mod tests {
    use super::is_unreachable;
    use std::io::{Error, ErrorKind};

    #[test]
    fn errors_about_one_peer_are_not_fatal() {
        for kind in [
            ErrorKind::ConnectionReset,
            ErrorKind::ConnectionRefused,
            ErrorKind::HostUnreachable,
            ErrorKind::NetworkUnreachable,
            ErrorKind::PermissionDenied,
        ] {
            assert!(is_unreachable(&Error::from(kind)), "{kind:?}");
        }
        for kind in [
            ErrorKind::AddrInUse,
            ErrorKind::InvalidInput,
            ErrorKind::Other,
        ] {
            assert!(!is_unreachable(&Error::from(kind)), "{kind:?}");
        }
    }
}
