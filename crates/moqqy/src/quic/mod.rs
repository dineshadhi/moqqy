//! One sans-io QUIC API over two QUIC stacks.
//!
//! [`Endpoint`] is the whole API. It owns every connection of one UDP
//! socket and never touches the network or a clock itself:
//!
//! * feed each received UDP datagram to [`Endpoint::handle_datagram`],
//! * send whatever [`Endpoint::poll_transmit`] returns,
//! * call [`Endpoint::handle_timeout`] when [`Endpoint::poll_timeout`] says so,
//! * read [`Endpoint::poll_event`] and act on streams through the endpoint.
//!
//! The same calls work with the `quinn` backend (quinn-proto with rustls and
//! aws-lc-rs) and the `quiche` backend (quiche with BoringSSL). Pick one with
//! [`Backend`]; both can be compiled in at once.

mod config;
pub mod loopback;
#[cfg(feature = "quiche")]
mod quiche_backend;
#[cfg(feature = "quinn")]
mod quinn_backend;

pub use config::*;

use bytes::Bytes;
use std::fmt;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

/// Which QUIC stack an endpoint runs on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Backend {
    #[cfg(feature = "quinn")]
    Quinn,
    #[cfg(feature = "quiche")]
    Quiche,
}

impl Backend {
    /// Every backend compiled into this build.
    pub fn all() -> Vec<Backend> {
        vec![
            #[cfg(feature = "quinn")]
            Backend::Quinn,
            #[cfg(feature = "quiche")]
            Backend::Quiche,
        ]
    }

    pub fn name(self) -> &'static str {
        match self {
            #[cfg(feature = "quinn")]
            Backend::Quinn => "quinn",
            #[cfg(feature = "quiche")]
            Backend::Quiche => "quiche",
        }
    }
}

impl Default for Backend {
    fn default() -> Self {
        Backend::all()[0]
    }
}

/// Names one connection of an [`Endpoint`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ConnectionHandle(pub u64);

/// A QUIC stream id (RFC 9000 §2.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StreamId(pub u64);

impl StreamId {
    /// True if the client opened the stream.
    pub fn is_client_initiated(self) -> bool {
        self.0 & 1 == 0
    }

    pub fn is_bidi(self) -> bool {
        self.0 & 2 == 0
    }

    pub fn is_uni(self) -> bool {
        !self.is_bidi()
    }

    /// True if this side opened the stream.
    pub fn is_local(self, side: Side) -> bool {
        self.is_client_initiated() == (side == Side::Client)
    }
}

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Client or server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Client,
    Server,
}

/// Stream direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dir {
    Bi,
    Uni,
}

/// Something that happened on a connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// A server accepted a new connection. Its handshake is still running.
    Accepted { remote: SocketAddr },
    /// The handshake finished; streams and datagrams can be used.
    Connected,
    /// The peer opened a stream.
    StreamOpened(StreamId),
    /// A stream has data, a FIN or a reset to read. Read until `Blocked`,
    /// `Fin` or an error; the next `Readable` comes when more arrives.
    Readable(StreamId),
    /// A stream that could not take more data now can.
    Writable(StreamId),
    /// The peer asked us to stop sending on a stream.
    StreamStopped { id: StreamId, code: u64 },
    /// More streams of this direction can be opened.
    StreamsAvailable(Dir),
    /// A datagram arrived; read it with [`Endpoint::recv_datagram`].
    DatagramReceived,
    /// The connection is over. Its handle is no longer valid after this.
    Closed(CloseReason),
}

/// Why a connection ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CloseReason {
    /// Closed by the application on either side.
    Application {
        remote: bool,
        code: u64,
        reason: Bytes,
    },
    /// Closed by the QUIC layer on either side.
    Transport {
        remote: bool,
        code: u64,
        reason: Bytes,
    },
    /// No packets for longer than the idle timeout.
    TimedOut,
    /// The handshake failed or another local error.
    Other(String),
}

/// An outgoing UDP datagram, written into the buffer given to
/// [`Endpoint::poll_transmit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Transmit {
    pub destination: SocketAddr,
    pub len: usize,
}

/// What a connection has measured about its path and traffic so far, from
/// [`Endpoint::stats`]. Counters run from the start of the connection.
///
/// Fields that are `Option` are `None` until the stack has a value.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConnectionStats {
    /// Smoothed round-trip time.
    pub rtt: Duration,
    /// The lowest round-trip time seen.
    pub min_rtt: Option<Duration>,
    /// The congestion window, in bytes: how much may be in flight.
    pub cwnd: u64,
    /// QUIC packets sent.
    pub sent_packets: u64,
    /// QUIC packets received.
    pub recv_packets: u64,
    /// Sent packets declared lost.
    pub lost_packets: u64,
    /// UDP payload bytes sent.
    pub sent_bytes: u64,
    /// UDP payload bytes received.
    pub recv_bytes: u64,
    /// Bytes in packets declared lost.
    pub lost_bytes: u64,
    /// Stream bytes sent again after a loss, where the stack counts them
    /// (quiche does; quinn does not, and a lost packet's stream data is
    /// what it sends again).
    pub retransmitted_bytes: Option<u64>,
    /// How fast this side can send now, in bytes per second: quiche's
    /// measured delivery rate, or quinn's congestion window per round trip.
    pub estimated_send_rate: Option<u64>,
}

/// Errors from stream and connection calls.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("unknown connection")]
    UnknownConnection,
    #[error("unknown or closed stream")]
    UnknownStream,
    #[error("the peer reset the stream with code {0}")]
    Reset(u64),
    #[error("the peer stopped the stream with code {0}")]
    Stopped(u64),
    #[error("the connection is closed")]
    ConnectionClosed,
    #[error("datagrams are not supported on this connection")]
    DatagramsUnsupported,
    #[error("datagram too large")]
    DatagramTooLarge,
    #[error("configuration error: {0}")]
    Config(String),
    #[error("{0}")]
    Other(String),
}

/// Result of a stream read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Read {
    /// This many bytes were copied in.
    Data(usize),
    /// The stream ended cleanly; nothing more will arrive.
    Fin,
    /// Nothing to read right now.
    Blocked,
}

/// Result of [`Endpoint::read_chunk`]: stream data without a copy where the
/// QUIC stack allows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Chunk {
    /// The next bytes of the stream, in order.
    Data(Bytes),
    /// The stream ended cleanly; nothing more will arrive.
    Fin,
    /// Nothing to read right now.
    Blocked,
}

/// What a backend implements. [`Endpoint`] is a thin wrapper over it.
pub(crate) trait EndpointImpl: Send {
    fn connect(
        &mut self,
        now: Instant,
        remote: SocketAddr,
        server_name: &str,
    ) -> Result<ConnectionHandle, Error>;
    fn handle_datagram(&mut self, now: Instant, from: SocketAddr, data: &[u8]);
    fn poll_transmit(&mut self, now: Instant, buf: &mut Vec<u8>) -> Option<Transmit>;
    fn poll_timeout(&mut self) -> Option<Instant>;
    fn handle_timeout(&mut self, now: Instant);
    fn poll_event(&mut self) -> Option<(ConnectionHandle, Event)>;
    fn alpn(&self, conn: ConnectionHandle) -> Option<Vec<u8>>;
    fn remote_address(&self, conn: ConnectionHandle) -> Option<SocketAddr>;
    fn open_stream(&mut self, conn: ConnectionHandle, dir: Dir) -> Result<Option<StreamId>, Error>;
    fn write(
        &mut self,
        conn: ConnectionHandle,
        id: StreamId,
        data: &[u8],
        fin: bool,
    ) -> Result<usize, Error>;
    fn finish(&mut self, conn: ConnectionHandle, id: StreamId) -> Result<(), Error>;
    fn read(&mut self, conn: ConnectionHandle, id: StreamId, buf: &mut [u8])
        -> Result<Read, Error>;
    fn read_chunk(
        &mut self,
        conn: ConnectionHandle,
        id: StreamId,
        max: usize,
    ) -> Result<Chunk, Error>;
    fn reset(&mut self, conn: ConnectionHandle, id: StreamId, code: u64) -> Result<(), Error>;
    fn stop(&mut self, conn: ConnectionHandle, id: StreamId, code: u64) -> Result<(), Error>;
    fn send_datagram(&mut self, conn: ConnectionHandle, data: Bytes) -> Result<(), Error>;
    fn recv_datagram(&mut self, conn: ConnectionHandle) -> Option<Bytes>;
    fn max_datagram_size(&mut self, conn: ConnectionHandle) -> Option<usize>;
    fn stats(&self, conn: ConnectionHandle) -> Option<ConnectionStats>;
    fn close(&mut self, now: Instant, conn: ConnectionHandle, code: u64, reason: &[u8]);
}

/// A QUIC endpoint: one UDP socket's worth of connections, on either backend.
pub struct Endpoint {
    backend: Backend,
    side: Side,
    inner: Box<dyn EndpointImpl>,
}

impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Endpoint")
            .field("backend", &self.backend)
            .field("side", &self.side)
            .finish()
    }
}

impl Endpoint {
    /// An endpoint that makes outgoing connections.
    ///
    /// `local_addr` is the address of the UDP socket; quiche needs it to
    /// track paths.
    pub fn client(
        backend: Backend,
        local_addr: SocketAddr,
        config: ClientConfig,
    ) -> Result<Self, Error> {
        let inner: Box<dyn EndpointImpl> = match backend {
            #[cfg(feature = "quinn")]
            Backend::Quinn => Box::new(quinn_backend::QuinnEndpoint::client(config)?),
            #[cfg(feature = "quiche")]
            Backend::Quiche => {
                Box::new(quiche_backend::QuicheEndpoint::client(local_addr, config)?)
            }
        };
        let _ = local_addr;
        Ok(Self {
            backend,
            side: Side::Client,
            inner,
        })
    }

    /// An endpoint that accepts incoming connections.
    pub fn server(
        backend: Backend,
        local_addr: SocketAddr,
        config: ServerConfig,
    ) -> Result<Self, Error> {
        let inner: Box<dyn EndpointImpl> = match backend {
            #[cfg(feature = "quinn")]
            Backend::Quinn => Box::new(quinn_backend::QuinnEndpoint::server(config)?),
            #[cfg(feature = "quiche")]
            Backend::Quiche => {
                Box::new(quiche_backend::QuicheEndpoint::server(local_addr, config)?)
            }
        };
        let _ = local_addr;
        Ok(Self {
            backend,
            side: Side::Server,
            inner,
        })
    }

    pub fn backend(&self) -> Backend {
        self.backend
    }

    pub fn side(&self) -> Side {
        self.side
    }

    /// Starts a connection to `remote`. `server_name` is used for SNI and
    /// certificate checks.
    pub fn connect(
        &mut self,
        now: Instant,
        remote: SocketAddr,
        server_name: &str,
    ) -> Result<ConnectionHandle, Error> {
        if self.side != Side::Client {
            return Err(Error::Config("only client endpoints connect".into()));
        }
        self.inner.connect(now, remote, server_name)
    }

    /// Processes one received UDP datagram.
    pub fn handle_datagram(&mut self, now: Instant, from: SocketAddr, data: &[u8]) {
        self.inner.handle_datagram(now, from, data)
    }

    /// Writes the next UDP datagram to send into `buf` (replacing its contents).
    pub fn poll_transmit(&mut self, now: Instant, buf: &mut Vec<u8>) -> Option<Transmit> {
        self.inner.poll_transmit(now, buf)
    }

    /// When [`Endpoint::handle_timeout`] must next be called.
    pub fn poll_timeout(&mut self) -> Option<Instant> {
        self.inner.poll_timeout()
    }

    pub fn handle_timeout(&mut self, now: Instant) {
        self.inner.handle_timeout(now)
    }

    /// The next connection event.
    pub fn poll_event(&mut self) -> Option<(ConnectionHandle, Event)> {
        self.inner.poll_event()
    }

    /// The ALPN protocol both sides agreed on, once known.
    pub fn alpn(&self, conn: ConnectionHandle) -> Option<Vec<u8>> {
        self.inner.alpn(conn)
    }

    pub fn remote_address(&self, conn: ConnectionHandle) -> Option<SocketAddr> {
        self.inner.remote_address(conn)
    }

    /// Opens a stream. `Ok(None)` means the peer's stream limit is reached;
    /// wait for [`Event::StreamsAvailable`].
    pub fn open_stream(
        &mut self,
        conn: ConnectionHandle,
        dir: Dir,
    ) -> Result<Option<StreamId>, Error> {
        self.inner.open_stream(conn, dir)
    }

    /// Writes as much of `data` as flow control allows and returns how much
    /// was taken. With `fin`, the stream is finished once all of `data` is
    /// taken. A short write is followed by [`Event::Writable`].
    pub fn write(
        &mut self,
        conn: ConnectionHandle,
        id: StreamId,
        data: &[u8],
        fin: bool,
    ) -> Result<usize, Error> {
        self.inner.write(conn, id, data, fin)
    }

    /// Finishes the sending side of a stream.
    pub fn finish(&mut self, conn: ConnectionHandle, id: StreamId) -> Result<(), Error> {
        self.inner.finish(conn, id)
    }

    /// Reads stream data in order.
    pub fn read(
        &mut self,
        conn: ConnectionHandle,
        id: StreamId,
        buf: &mut [u8],
    ) -> Result<Read, Error> {
        self.inner.read(conn, id, buf)
    }

    /// Reads the next stream data in order as shared bytes, at most `max`
    /// of them. quinn hands over the bytes it received without copying
    /// them; quiche copies them once.
    pub fn read_chunk(
        &mut self,
        conn: ConnectionHandle,
        id: StreamId,
        max: usize,
    ) -> Result<Chunk, Error> {
        self.inner.read_chunk(conn, id, max)
    }

    /// Abandons the sending side of a stream (RESET_STREAM).
    pub fn reset(&mut self, conn: ConnectionHandle, id: StreamId, code: u64) -> Result<(), Error> {
        self.inner.reset(conn, id, code)
    }

    /// Asks the peer to stop sending on a stream (STOP_SENDING).
    pub fn stop(&mut self, conn: ConnectionHandle, id: StreamId, code: u64) -> Result<(), Error> {
        self.inner.stop(conn, id, code)
    }

    pub fn send_datagram(&mut self, conn: ConnectionHandle, data: Bytes) -> Result<(), Error> {
        self.inner.send_datagram(conn, data)
    }

    pub fn recv_datagram(&mut self, conn: ConnectionHandle) -> Option<Bytes> {
        self.inner.recv_datagram(conn)
    }

    /// Largest datagram payload the connection can send now, if datagrams work.
    pub fn max_datagram_size(&mut self, conn: ConnectionHandle) -> Option<usize> {
        self.inner.max_datagram_size(conn)
    }

    /// The connection's round-trip time, loss and traffic counters, or
    /// `None` for an unknown connection. Cheap enough to call every second.
    pub fn stats(&self, conn: ConnectionHandle) -> Option<ConnectionStats> {
        self.inner.stats(conn)
    }

    /// Closes a connection with an application error code.
    pub fn close(&mut self, now: Instant, conn: ConnectionHandle, code: u64, reason: &[u8]) {
        self.inner.close(now, conn, code, reason)
    }
}
