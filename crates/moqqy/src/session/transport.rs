//! What MoQ Transport runs on: a raw QUIC connection (ALPN `moqt-18`) or a
//! WebTransport session (ALPN `h3`, subprotocol `moqt-18`). Both look the
//! same to the MoQT session.

use crate::quic::{self, Chunk, ConnectionHandle, Dir, Endpoint, Event, Read, StreamId};
use crate::wt::{h3::ConnectRequest, WtConnection, WtError, WtEvent};
use bytes::Bytes;
use std::time::Instant;

/// The MoQ Transport version this crate speaks, as an ALPN and as a
/// WebTransport subprotocol.
pub const ALPN: &[u8] = b"moqt-18";
/// The same, as a string.
pub const PROTOCOL: &str = "moqt-18";
/// The ALPN for WebTransport over HTTP/3.
pub const H3_ALPN: &[u8] = b"h3";

/// A stream or datagram call failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TransportError {
    #[error("not connected yet")]
    NotReady,
    #[error("stream reset by the peer (code {0:?})")]
    Reset(Option<u64>),
    #[error("peer stopped reading (code {0:?})")]
    Stopped(Option<u64>),
    #[error("closed")]
    Closed,
    #[error("{0}")]
    Other(String),
}

impl From<quic::Error> for TransportError {
    fn from(e: quic::Error) -> Self {
        match e {
            quic::Error::Reset(c) => TransportError::Reset(Some(c)),
            quic::Error::Stopped(c) => TransportError::Stopped(Some(c)),
            quic::Error::ConnectionClosed | quic::Error::UnknownConnection => {
                TransportError::Closed
            }
            e => TransportError::Other(e.to_string()),
        }
    }
}

impl From<WtError> for TransportError {
    fn from(e: WtError) -> Self {
        match e {
            WtError::Reset(c) => TransportError::Reset(c.map(u64::from)),
            WtError::Stopped(c) => TransportError::Stopped(c.map(u64::from)),
            WtError::NotReady => TransportError::NotReady,
            WtError::SessionClosed => TransportError::Closed,
            WtError::Quic(q) => q.into(),
            e => TransportError::Other(e.to_string()),
        }
    }
}

/// Transport events, the same for both kinds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransportEvent {
    /// Streams can be opened.
    Ready,
    /// Server over WebTransport: a client wants a session at this path.
    /// Answer with [`Transport::accept`] or [`Transport::reject`].
    Requested(ConnectRequest),
    StreamOpened(StreamId),
    Readable(StreamId),
    Writable(StreamId),
    StreamStopped {
        id: StreamId,
        code: Option<u64>,
    },
    StreamsAvailable(Dir),
    DatagramReceived,
    /// The transport is gone, with a reason for logs.
    Closed(String),
}

/// One MoQT connection's transport.
#[derive(Debug)]
pub enum Transport {
    Quic { conn: ConnectionHandle, ready: bool },
    WebTransport(Box<WtConnection>),
}

impl Transport {
    /// Raw QUIC. The endpoint must use ALPN [`ALPN`].
    pub fn quic(conn: ConnectionHandle) -> Transport {
        Transport::Quic { conn, ready: false }
    }

    /// A WebTransport client for `url`, offering `moqt-18`. The endpoint
    /// must use ALPN [`H3_ALPN`].
    pub fn webtransport_client(
        conn: ConnectionHandle,
        url: &url::Url,
    ) -> Result<Transport, TransportError> {
        let req = ConnectRequest::new(url, vec![PROTOCOL.to_string()])
            .map_err(|e| TransportError::Other(e.to_string()))?;
        Ok(Transport::WebTransport(Box::new(WtConnection::client(
            conn, req,
        ))))
    }

    /// A WebTransport server session on an accepted connection.
    pub fn webtransport_server(conn: ConnectionHandle) -> Transport {
        Transport::WebTransport(Box::new(WtConnection::server(conn)))
    }

    pub fn connection(&self) -> ConnectionHandle {
        match self {
            Transport::Quic { conn, .. } => *conn,
            Transport::WebTransport(w) => w.connection(),
        }
    }

    pub fn is_webtransport(&self) -> bool {
        matches!(self, Transport::WebTransport(_))
    }

    /// WebTransport client: the header fields of the server's answer to the
    /// CONNECT (see [`WtConnection::response_headers`]). Empty over raw QUIC.
    pub fn response_headers(&self) -> &[(String, String)] {
        match self {
            Transport::Quic { .. } => &[],
            Transport::WebTransport(w) => w.response_headers(),
        }
    }

    /// Turns one QUIC event into transport events.
    pub fn handle(
        &mut self,
        ep: &mut Endpoint,
        now: Instant,
        conn: ConnectionHandle,
        event: &Event,
        out: &mut Vec<TransportEvent>,
    ) {
        match self {
            Transport::Quic { conn: mine, ready } => {
                if conn != *mine {
                    return;
                }
                out.push(match event {
                    Event::Connected => {
                        if ep.alpn(conn).as_deref() != Some(ALPN) {
                            ep.close(now, conn, 0x0, b"ALPN is not moqt-18");
                            return;
                        }
                        *ready = true;
                        TransportEvent::Ready
                    }
                    Event::StreamOpened(id) => TransportEvent::StreamOpened(*id),
                    Event::Readable(id) => TransportEvent::Readable(*id),
                    Event::Writable(id) => TransportEvent::Writable(*id),
                    Event::StreamStopped { id, code } => TransportEvent::StreamStopped {
                        id: *id,
                        code: Some(*code),
                    },
                    Event::StreamsAvailable(d) => TransportEvent::StreamsAvailable(*d),
                    Event::DatagramReceived => TransportEvent::DatagramReceived,
                    Event::Closed(r) => TransportEvent::Closed(format!("{r:?}")),
                    Event::Accepted { .. } => return,
                });
            }
            Transport::WebTransport(w) => {
                w.handle(ep, now, conn, event);
                while let Some(e) = w.poll_event() {
                    out.push(match e {
                        WtEvent::SessionRequested(r) => TransportEvent::Requested(r),
                        WtEvent::SessionReady { protocol } => {
                            if protocol.as_deref() != Some(PROTOCOL) {
                                let _ = w.close(ep, 0, "subprotocol is not moqt-18");
                                TransportEvent::Closed(format!(
                                    "peer chose subprotocol {protocol:?}"
                                ))
                            } else {
                                TransportEvent::Ready
                            }
                        }
                        WtEvent::SessionRejected { status } => {
                            TransportEvent::Closed(format!("CONNECT answered {status}"))
                        }
                        WtEvent::StreamOpened(id) => TransportEvent::StreamOpened(id),
                        WtEvent::Readable(id) => TransportEvent::Readable(id),
                        WtEvent::Writable(id) => TransportEvent::Writable(id),
                        WtEvent::StreamStopped { id, code } => TransportEvent::StreamStopped {
                            id,
                            code: code.map(u64::from),
                        },
                        WtEvent::StreamsAvailable(d) => TransportEvent::StreamsAvailable(d),
                        WtEvent::DatagramReceived => TransportEvent::DatagramReceived,
                        WtEvent::SessionClosed { code, reason } => {
                            TransportEvent::Closed(format!("session closed: {code} {reason}"))
                        }
                        WtEvent::ConnectionClosed(r) => TransportEvent::Closed(format!("{r:?}")),
                    });
                }
            }
        }
    }

    /// Server over WebTransport: accepts the session with `moqt-18`.
    pub fn accept(&mut self, ep: &mut Endpoint) -> Result<(), TransportError> {
        match self {
            Transport::WebTransport(w) => Ok(w.accept(ep, Some(PROTOCOL.to_string()))?),
            Transport::Quic { .. } => Ok(()),
        }
    }

    /// Server over WebTransport: refuses the session.
    pub fn reject(&mut self, ep: &mut Endpoint, status: u16) -> Result<(), TransportError> {
        match self {
            Transport::WebTransport(w) => Ok(w.reject(ep, status)?),
            Transport::Quic { .. } => Ok(()),
        }
    }

    pub fn open_stream(
        &mut self,
        ep: &mut Endpoint,
        dir: Dir,
    ) -> Result<Option<StreamId>, TransportError> {
        match self {
            Transport::Quic { conn, ready } => {
                if !*ready {
                    return Err(TransportError::NotReady);
                }
                Ok(ep.open_stream(*conn, dir)?)
            }
            Transport::WebTransport(w) => Ok(w.open_stream(ep, dir)?),
        }
    }

    pub fn write(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        data: &[u8],
        fin: bool,
    ) -> Result<usize, TransportError> {
        match self {
            Transport::Quic { conn, .. } => Ok(ep.write(*conn, id, data, fin)?),
            Transport::WebTransport(w) => Ok(w.write(ep, id, data, fin)?),
        }
    }

    pub fn finish(&mut self, ep: &mut Endpoint, id: StreamId) -> Result<(), TransportError> {
        match self {
            Transport::Quic { conn, .. } => Ok(ep.finish(*conn, id)?),
            Transport::WebTransport(w) => Ok(w.finish(ep, id)?),
        }
    }

    pub fn read(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        buf: &mut [u8],
    ) -> Result<Read, TransportError> {
        match self {
            Transport::Quic { conn, .. } => Ok(ep.read(*conn, id, buf)?),
            Transport::WebTransport(w) => Ok(w.read(ep, id, buf)?),
        }
    }

    /// Reads the next stream data as shared bytes; see [`Endpoint::read_chunk`].
    pub fn read_chunk(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        max: usize,
    ) -> Result<Chunk, TransportError> {
        match self {
            Transport::Quic { conn, .. } => Ok(ep.read_chunk(*conn, id, max)?),
            Transport::WebTransport(w) => Ok(w.read_chunk(ep, id, max)?),
        }
    }

    /// Resets a stream. Over WebTransport the code must fit in 32 bits.
    pub fn reset(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        code: u64,
    ) -> Result<(), TransportError> {
        match self {
            Transport::Quic { conn, .. } => Ok(ep.reset(*conn, id, code)?),
            Transport::WebTransport(w) => Ok(w.reset(ep, id, code as u32)?),
        }
    }

    pub fn stop(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        code: u64,
    ) -> Result<(), TransportError> {
        match self {
            Transport::Quic { conn, .. } => Ok(ep.stop(*conn, id, code)?),
            Transport::WebTransport(w) => Ok(w.stop(ep, id, code as u32)?),
        }
    }

    /// Drops bookkeeping for a finished stream.
    pub fn forget(&mut self, id: StreamId) {
        if let Transport::WebTransport(w) = self {
            w.forget(id);
        }
    }

    /// Our side of `id` is finished: drop its state if it was a
    /// unidirectional stream we opened (nothing more can arrive on it).
    pub fn forget_writer(&mut self, id: StreamId) {
        if id.is_uni() {
            self.forget(id);
        }
    }

    pub fn send_datagram(&mut self, ep: &mut Endpoint, data: Bytes) -> Result<(), TransportError> {
        match self {
            Transport::Quic { conn, .. } => Ok(ep.send_datagram(*conn, data)?),
            Transport::WebTransport(w) => Ok(w.send_datagram(ep, &data)?),
        }
    }

    pub fn recv_datagram(&mut self, ep: &mut Endpoint) -> Option<Bytes> {
        match self {
            Transport::Quic { conn, .. } => ep.recv_datagram(*conn),
            Transport::WebTransport(w) => w.recv_datagram(ep),
        }
    }

    pub fn max_datagram_size(&mut self, ep: &mut Endpoint) -> Option<usize> {
        match self {
            Transport::Quic { conn, .. } => ep.max_datagram_size(*conn),
            Transport::WebTransport(w) => w.max_datagram_size(ep),
        }
    }

    /// Closes the MoQT session and its connection.
    pub fn close(&mut self, ep: &mut Endpoint, now: Instant, code: u64, reason: &str) {
        let conn = self.connection();
        if let Transport::WebTransport(w) = self {
            // The MoQT code travels in the CLOSE_WEBTRANSPORT_SESSION
            // capsule; the HTTP/3 connection itself ends with H3_NO_ERROR.
            let _ = w.close(ep, code as u32, reason);
            ep.close(now, conn, crate::wt::h3::error::NO_ERROR, reason.as_bytes());
            return;
        }
        ep.close(now, conn, code, reason.as_bytes());
    }
}
