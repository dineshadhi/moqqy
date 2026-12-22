//! Async drivers on [tokio](https://tokio.rs): [`Client`] runs one session
//! to a server or relay, [`Server`] accepts many. Enable the `tokio`
//! feature to get them.
//!
//! They are the async twins of [`crate::io::Client`] and
//! [`crate::io::Server`], and drive the same sans-io [`Endpoint`] and
//! [`Session`] over a [`tokio::net::UdpSocket`]. Nothing here spawns a
//! task: each driver is a plain value that does its work while you await
//! `next_event`, so it fits in a `tokio::select!` loop next to your own
//! timers and channels, on any runtime flavour.
//!
//! ```no_run
//! # async fn run() -> Result<(), moqqy::io::IoError> {
//! use moqqy::coding::TrackNamespace;
//! use moqqy::message::SubscriptionFilter;
//! use moqqy::pubsub::{Subscriber, SubscriberEvent};
//! use moqqy::tokio::Client;
//! use std::time::Duration;
//!
//! let mut client = Client::connect(
//!     "https://relay.example/moq",
//!     Default::default(),
//!     Duration::from_secs(10),
//! )
//! .await?;
//! let mut sub = Subscriber::new();
//! let (session, ep) = client.session();
//! sub.subscribe(
//!     session,
//!     ep,
//!     TrackNamespace::from_path("moqqy/clock"),
//!     "now",
//!     SubscriptionFilter::LargestObject,
//! )
//! .expect("session is ready");
//! loop {
//!     let event = client.next_event().await?;
//!     if let Some(SubscriberEvent::Object { payload, .. }) = sub.handle(client.id(), &event) {
//!         println!("{}", String::from_utf8_lossy(&payload));
//!     }
//! }
//! # }
//! ```
//!
//! # Cancellation
//!
//! `next_event`, `flush` and `connect` are cancel-safe: dropping the future
//! (say, because another `select!` branch won) loses no event and no
//! packet. Events that arrived wait for the next call, and a packet that
//! was waiting for room in the socket buffer is sent first next time.
//! Calls on [`Session`] queue packets; they go out on the next `flush` or
//! `next_event`.

use crate::io::{
    bare_host, closed_reason, is_unreachable, prefer_ipv4, pump_client, ClientOptions, IoError,
    ServerOptions, ServerState, SessionId, Target,
};
use crate::quic::{ConnectionStats, Endpoint, Transmit};
use crate::session::{Session, SessionEvent};
use ::tokio::net::UdpSocket;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

/// One tokio UDP socket and the buffers to move packets between it and an
/// endpoint.
struct Socket {
    sock: UdpSocket,
    out: Vec<u8>,
    /// A packet taken from the endpoint that the socket had no room for
    /// yet: its length and destination. It goes out before anything else.
    pending: Option<(usize, SocketAddr)>,
    inbuf: Vec<u8>,
}

impl Socket {
    fn new(sock: UdpSocket) -> Socket {
        Socket {
            sock,
            out: Vec::with_capacity(1500),
            pending: None,
            inbuf: vec![0; 65536],
        }
    }

    /// Sends every packet the endpoint has ready, waiting for room in the
    /// socket buffer when it is full. Cancel-safe.
    async fn flush(&mut self, ep: &mut Endpoint) -> Result<(), IoError> {
        loop {
            if self.pending.is_none() {
                let Some(Transmit { destination, len }) =
                    ep.poll_transmit(Instant::now(), &mut self.out)
                else {
                    return Ok(());
                };
                self.pending = Some((len, destination));
            }
            // poll_transmit has already advanced QUIC's send state. Keep
            // the packet in Socket across this await so dropping the future
            // cannot overwrite it on the next flush. Once send_to succeeds
            // there is no suspension point before clearing pending.
            let (len, destination) = self.pending.expect("set above");
            match self.sock.send_to(&self.out[..len], destination).await {
                Ok(_) => {}
                // A peer that went away; the endpoint will time it out.
                Err(e) if is_unreachable(&e) => {}
                Err(e) => return Err(e.into()),
            }
            self.pending = None;
        }
    }

    /// Sends, then waits for a packet or the endpoint's next timer, and
    /// feeds the endpoint what arrived. The endpoint's events are left for
    /// the caller to take. Cancel-safe.
    async fn turn(
        &mut self,
        ep: &mut Endpoint,
        session_deadline: Option<Instant>,
    ) -> Result<(), IoError> {
        self.flush(ep).await?;
        let timer = ep.poll_timeout().into_iter().chain(session_deadline).min();
        let wake = async {
            match timer {
                Some(t) => ::tokio::time::sleep_until(t.into()).await,
                None => std::future::pending().await,
            }
        };
        ::tokio::select! {
            r = self.sock.recv_from(&mut self.inbuf) => match r {
                Ok((n, from)) => {
                    let now = Instant::now();
                    ep.handle_datagram(now, from, &self.inbuf[..n]);
                    // Take whatever else is already queued without waiting.
                    while let Ok((n, from)) = self.sock.try_recv_from(&mut self.inbuf) {
                        ep.handle_datagram(now, from, &self.inbuf[..n]);
                    }
                }
                Err(e) if is_unreachable(&e) => {}
                Err(e) => return Err(e.into()),
            },
            () = wake => {}
        }
        let now = Instant::now();
        if ep.poll_timeout().is_some_and(|t| t <= now) {
            ep.handle_timeout(now);
        }
        Ok(())
    }
}

/// A connected MoQT client, driven by tokio.
///
/// The URL picks the transport, as for [`crate::io::Client`]:
/// `https://host[:port]/path` is WebTransport over HTTP/3,
/// `moqt://host[:port]/path` is raw QUIC. The default port is 443.
pub struct Client {
    io: Socket,
    ep: Endpoint,
    session: Session,
    events: VecDeque<SessionEvent>,
}

impl Client {
    /// Connects and waits until the MoQT session is ready, or `timeout`
    /// passes.
    pub async fn connect(
        url: &str,
        options: ClientOptions,
        timeout: Duration,
    ) -> Result<Client, IoError> {
        ::tokio::time::timeout(timeout, Client::connect_inner(url, options))
            .await
            .map_err(|_| IoError::Timeout)?
    }

    async fn connect_inner(url: &str, options: ClientOptions) -> Result<Client, IoError> {
        let target = Target::parse(url)?;
        let remote = match options.remote {
            Some(r) => r,
            None => {
                let addrs: Vec<SocketAddr> =
                    ::tokio::net::lookup_host((bare_host(&target.host), target.port))
                        .await?
                        .collect();
                prefer_ipv4(&target.host, &addrs)?
            }
        };
        let sock = UdpSocket::bind(Target::local_for(remote)).await?;
        let (ep, session) = target.start(options, sock.local_addr()?, remote)?;
        let mut c = Client {
            io: Socket::new(sock),
            ep,
            session,
            events: VecDeque::new(),
        };
        while !c.session.is_ready() {
            c.drive().await?;
            if c.session.is_closed() {
                return Err(IoError::Closed(closed_reason(&c.events)));
            }
        }
        Ok(c)
    }

    /// The session and its endpoint, to call [`Session`] methods. What they
    /// queue goes out on the next [`Client::flush`] or
    /// [`Client::next_event`].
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

    /// Runs the connection until the session has an event. After the
    /// session closes (its last event is [`SessionEvent::Closed`]), this
    /// returns [`IoError::Closed`]. Cancel-safe; wrap it in
    /// [`tokio::time::timeout`] to give up after a while.
    pub async fn next_event(&mut self) -> Result<SessionEvent, IoError> {
        loop {
            if let Some(e) = self.events.pop_front() {
                return Ok(e);
            }
            if self.session.is_closed() {
                self.flush().await?;
                return Err(IoError::Closed("session is closed".into()));
            }
            self.drive().await?;
        }
    }

    /// Sends every packet that is ready. Cancel-safe.
    pub async fn flush(&mut self) -> Result<(), IoError> {
        self.io.flush(&mut self.ep).await
    }

    /// Closes the session and lets the close reach the peer.
    pub async fn close(mut self, code: u64, reason: &str) -> Result<(), IoError> {
        self.session
            .close(&mut self.ep, Instant::now(), code, reason);
        pump_client(&mut self.ep, &mut self.session, &mut self.events);
        self.flush().await
    }

    async fn drive(&mut self) -> Result<(), IoError> {
        self.io
            .turn(&mut self.ep, self.session.poll_timeout())
            .await?;
        pump_client(&mut self.ep, &mut self.session, &mut self.events);
        self.flush().await
    }
}

/// A MoQT server on one UDP port, driven by tokio, taking clients over raw
/// QUIC and WebTransport as [`ServerOptions`] allows.
///
/// It works like [`crate::io::Server`]: each client gets its own
/// [`Session`], named by a [`SessionId`], and every session's events come
/// out of [`Server::next_event`]. Accept or reject a session when its
/// [`SessionEvent::Requested`] arrives.
pub struct Server {
    io: Socket,
    st: ServerState,
}

impl Server {
    /// Binds the socket and starts listening.
    pub async fn bind(addr: SocketAddr, options: ServerOptions) -> Result<Server, IoError> {
        let sock = UdpSocket::bind(addr).await?;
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

    /// The sessions that are open, including ones still waiting to be
    /// accepted.
    pub fn sessions(&self) -> impl Iterator<Item = SessionId> + '_ {
        self.st.sessions.keys().copied()
    }

    /// A session and the endpoint, to call [`Session`] methods. What they
    /// queue goes out on the next [`Server::flush`] or
    /// [`Server::next_event`].
    pub fn session(&mut self, id: SessionId) -> Option<(&mut Session, &mut Endpoint)> {
        self.st.session(id)
    }

    /// The client's address.
    pub fn remote_address(&self, id: SessionId) -> Option<SocketAddr> {
        self.st.ep.remote_address(id)
    }

    /// Whether the client came over WebTransport (rather than raw QUIC).
    pub fn is_webtransport(&self, id: SessionId) -> Option<bool> {
        Some(self.st.sessions.get(&id)?.transport().is_webtransport())
    }

    /// A session's round-trip time, loss and traffic counters.
    pub fn stats(&self, id: SessionId) -> Option<ConnectionStats> {
        self.st.ep.stats(id)
    }

    /// Runs the socket until any session has an event. Cancel-safe; wrap
    /// it in [`tokio::time::timeout`] or race it in `tokio::select!` to do
    /// other work in between.
    pub async fn next_event(&mut self) -> Result<(SessionId, SessionEvent), IoError> {
        loop {
            if let Some(e) = self.st.events.pop_front() {
                return Ok(e);
            }
            let deadline = self.st.next_session_deadline();
            self.io.turn(&mut self.st.ep, deadline).await?;
            self.st.pump();
            self.flush().await?;
        }
    }

    /// Sends every packet that is ready. Cancel-safe.
    pub async fn flush(&mut self) -> Result<(), IoError> {
        self.io.flush(&mut self.st.ep).await
    }

    /// Closes one session. The close goes out on the next
    /// [`Server::flush`] or [`Server::next_event`].
    pub fn close(&mut self, id: SessionId, code: u64, reason: &str) {
        self.st.close(id, code, reason);
    }

    /// Closes every session and lets the closes reach the clients.
    pub async fn shutdown(mut self, code: u64, reason: &str) -> Result<(), IoError> {
        self.st.close_all(code, reason);
        self.flush().await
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
